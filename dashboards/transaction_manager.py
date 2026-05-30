"""Enterprise LMS Dashboards: Transaction & Rollback Manager.

Domain Code: DSH | Module: dashboards.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_TRANSACTION_MANAGER_VERSION = "2.6.3"
DSH_TRANSACTION_MANAGER_SEED = 193
DSH_TRANSACTION_MANAGER_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_TRANSACTION_MANAGER_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsTransactionManagerDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.68
    series_points: float = 1.65
    cache_hit_pct: float = 23.0
    render_fps: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_transaction_manager_193"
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

class DashboardsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Dashboards (DSH)."""

    def __init__(self):
        self._dashboards_locks: Dict[str, str] = {}
        self._dashboards_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_kpi_widget_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on KpiWidget resource_key for tx_id."""
        holder = self._dashboards_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._dashboards_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._dashboards_journal)
        return True

    def record_telemetry_tile_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._dashboards_journal.append((tx_id, key, dict(previous_state)))

    def rollback_telemetry_tile(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo TelemetryTile mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._dashboards_journal) > mark:
            j_tx, j_key, prev = self._dashboards_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._dashboards_locks.items() if v == tx_id]:
            del self._dashboards_locks[rk]
        return reverted

@dataclass
class DashboardsTransactionManagerKpiWidgetRecord:
    """Transaction & Rollback Manager record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_trma_stage: str = "BOUND"
    refresh_ms_trma: float = 20.5
    dsh_trma_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "trma", "kpi_widget"])
    dsh_trma_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_trma(self, weight: float = 1.23) -> float:
        """Evaluate trma weighted refresh_ms score for KpiWidget."""
        dsh_trma_kpi_wi_raw = (self.refresh_ms_trma * weight) + 1.5
        dsh_trma_kpi_wi_clamped = max(19.0, min(93.0, dsh_trma_kpi_wi_raw))
        return round(dsh_trma_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget transaction_manager invariants and refresh_ms bounds [19.0, 93.0]."""
        dsh_trma_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_trma_kpi_wi_issues.append("DSH-trma-01: missing kpi_widget_id")
        if self.refresh_ms_trma < 19.0 or self.refresh_ms_trma > 93.0:
            dsh_trma_kpi_wi_issues.append(f"DSH-trma-01: refresh_ms={self.refresh_ms_trma} outside [19.0, 93.0]")
        if self.dashboards_trma_stage not in DSH_TRANSACTION_MANAGER_STATES:
            dsh_trma_kpi_wi_issues.append(f"DSH-trma-01: invalid stage {self.dashboards_trma_stage}")
        return len(dsh_trma_kpi_wi_issues) == 0, dsh_trma_kpi_wi_issues


class DashboardsTransactionManagerKpiWidgetProcessor:
    """Transaction & Rollback Manager processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 93
    DSH_KPI_WIDGET_FACTOR = 1.23

    def __init__(self):
        self._dsh_trma_kpi_wi_registry: Dict[str, DashboardsTransactionManagerKpiWidgetRecord] = {}
        self._dsh_trma_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_trma(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsTransactionManagerKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in transaction_manager."""
        dsh_trma_kpi_wi_rec = DashboardsTransactionManagerKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_trma_stage=stage,
            refresh_ms_trma=float(value),
        )
        self._dsh_trma_kpi_wi_registry[rec_id] = dsh_trma_kpi_wi_rec
        self._dsh_trma_kpi_wi_audit.append(f"DSH:trma:KpiWidget:{rec_id}={value:.2f}")
        return dsh_trma_kpi_wi_rec

    def quantiles_kpi_widget_band(self, dsh_trma_kpi_wi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for KpiWidget refresh_ms."""
        if not dsh_trma_kpi_wi_values:
            return {"entity": "KpiWidget", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_trma_kpi_wi_sorted = sorted(round(v * self.DSH_KPI_WIDGET_FACTOR + 1.5, 4) for v in dsh_trma_kpi_wi_values)
        dsh_trma_kpi_wi_k = len(dsh_trma_kpi_wi_sorted) - 1
        dsh_trma_kpi_wi_p25 = dsh_trma_kpi_wi_sorted[int(0.25 * dsh_trma_kpi_wi_k)]
        dsh_trma_kpi_wi_p50 = dsh_trma_kpi_wi_sorted[int(0.50 * dsh_trma_kpi_wi_k)]
        dsh_trma_kpi_wi_p90 = dsh_trma_kpi_wi_sorted[int(0.90 * dsh_trma_kpi_wi_k)]
        return {
            "entity": "KpiWidget",
            "metric": "refresh_ms",
            "p25": dsh_trma_kpi_wi_p25,
            "p50": dsh_trma_kpi_wi_p50,
            "p90": dsh_trma_kpi_wi_p90,
        }

    def filter_kpi_widget_above_trma(self, min_refresh_ms: float = 19.0) -> List[DashboardsTransactionManagerKpiWidgetRecord]:
        """Return KpiWidget records in transaction_manager where refresh_ms_trma >= threshold."""
        return [r for r in self._dsh_trma_kpi_wi_registry.values() if r.refresh_ms_trma >= min_refresh_ms]

    def export_kpi_widget_snapshot_trma(self) -> str:
        """Serialize KpiWidget transaction_manager registry state as JSON snapshot."""
        dsh_trma_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_trma_stage,
                "refresh_ms": r.refresh_ms_trma,
                "score": r.compute_kpi_widget_score_trma(),
            }
            for r in self._dsh_trma_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "transaction_manager", "entity": "KpiWidget", "rows": dsh_trma_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsTransactionManagerTelemetryTileRecord:
    """Transaction & Rollback Manager record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_trma_stage: str = "STREAMING"
    series_points_trma: float = 7.0
    dsh_trma_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "trma", "telemetry_tile"])
    dsh_trma_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_trma(self, weight: float = 1.4) -> float:
        """Evaluate trma weighted series_points score for TelemetryTile."""
        dsh_trma_teleme_raw = (self.series_points_trma * weight) + 2.0
        dsh_trma_teleme_clamped = max(5.0, min(122.0, dsh_trma_teleme_raw))
        return round(dsh_trma_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile transaction_manager invariants and series_points bounds [5.0, 122.0]."""
        dsh_trma_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_trma_teleme_issues.append("DSH-trma-02: missing telemetry_tile_id")
        if self.series_points_trma < 5.0 or self.series_points_trma > 122.0:
            dsh_trma_teleme_issues.append(f"DSH-trma-02: series_points={self.series_points_trma} outside [5.0, 122.0]")
        if self.dashboards_trma_stage not in DSH_TRANSACTION_MANAGER_STATES:
            dsh_trma_teleme_issues.append(f"DSH-trma-02: invalid stage {self.dashboards_trma_stage}")
        return len(dsh_trma_teleme_issues) == 0, dsh_trma_teleme_issues


class DashboardsTransactionManagerTelemetryTileProcessor:
    """Transaction & Rollback Manager processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 122
    DSH_TELEMETRY_TILE_FACTOR = 1.4

    def __init__(self):
        self._dsh_trma_teleme_registry: Dict[str, DashboardsTransactionManagerTelemetryTileRecord] = {}
        self._dsh_trma_teleme_audit: List[str] = []

    def upsert_telemetry_tile_trma(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsTransactionManagerTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in transaction_manager."""
        dsh_trma_teleme_rec = DashboardsTransactionManagerTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_trma_stage=stage,
            series_points_trma=float(value),
        )
        self._dsh_trma_teleme_registry[rec_id] = dsh_trma_teleme_rec
        self._dsh_trma_teleme_audit.append(f"DSH:trma:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_trma_teleme_rec

    def audit_telemetry_tile_drift(self, dsh_trma_teleme_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TelemetryTile threshold drift and integrity digest."""
        dsh_trma_teleme_breaches = [x for x in dsh_trma_teleme_obs if x < 5.0 or x > 122.0]
        dsh_trma_teleme_digest_src = f"DSH:trma:TelemetryTile:{len(dsh_trma_teleme_obs)}:{len(dsh_trma_teleme_breaches)}"
        dsh_trma_teleme_digest = hashlib.sha256(dsh_trma_teleme_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_trma_teleme_ratio = round(len(dsh_trma_teleme_breaches) / float(len(dsh_trma_teleme_obs)), 4) if dsh_trma_teleme_obs else 0.0
        return {
            "entity": "TelemetryTile",
            "total": len(dsh_trma_teleme_obs),
            "breaches": len(dsh_trma_teleme_breaches),
            "breach_ratio": dsh_trma_teleme_ratio,
            "digest": dsh_trma_teleme_digest,
        }

    def filter_telemetry_tile_above_trma(self, min_series_points: float = 8.5) -> List[DashboardsTransactionManagerTelemetryTileRecord]:
        """Return TelemetryTile records in transaction_manager where series_points_trma >= threshold."""
        return [r for r in self._dsh_trma_teleme_registry.values() if r.series_points_trma >= min_series_points]

    def export_telemetry_tile_snapshot_trma(self) -> str:
        """Serialize TelemetryTile transaction_manager registry state as JSON snapshot."""
        dsh_trma_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_trma_stage,
                "series_points": r.series_points_trma,
                "score": r.compute_telemetry_tile_score_trma(),
            }
            for r in self._dsh_trma_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "transaction_manager", "entity": "TelemetryTile", "rows": dsh_trma_teleme_rows}, indent=2)

@dataclass
class DashboardsTransactionManagerChartSeriesRecord:
    """Transaction & Rollback Manager record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_trma_stage: str = "CACHED"
    cache_hit_pct_trma: float = 18.5
    dsh_trma_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "trma", "chart_series"])
    dsh_trma_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_trma(self, weight: float = 1.57) -> float:
        """Evaluate trma weighted cache_hit_pct score for ChartSeries."""
        dsh_trma_chart__raw = (self.cache_hit_pct_trma * weight) + 2.5
        dsh_trma_chart__clamped = max(16.0, min(151.0, dsh_trma_chart__raw))
        return round(dsh_trma_chart__clamped, 4)

    def validate_chart_series_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries transaction_manager invariants and cache_hit_pct bounds [16.0, 151.0]."""
        dsh_trma_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_trma_chart__issues.append("DSH-trma-03: missing chart_series_id")
        if self.cache_hit_pct_trma < 16.0 or self.cache_hit_pct_trma > 151.0:
            dsh_trma_chart__issues.append(f"DSH-trma-03: cache_hit_pct={self.cache_hit_pct_trma} outside [16.0, 151.0]")
        if self.dashboards_trma_stage not in DSH_TRANSACTION_MANAGER_STATES:
            dsh_trma_chart__issues.append(f"DSH-trma-03: invalid stage {self.dashboards_trma_stage}")
        return len(dsh_trma_chart__issues) == 0, dsh_trma_chart__issues


class DashboardsTransactionManagerChartSeriesProcessor:
    """Transaction & Rollback Manager processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 151
    DSH_CHART_SERIES_FACTOR = 1.57

    def __init__(self):
        self._dsh_trma_chart__registry: Dict[str, DashboardsTransactionManagerChartSeriesRecord] = {}
        self._dsh_trma_chart__audit: List[str] = []

    def upsert_chart_series_trma(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsTransactionManagerChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in transaction_manager."""
        dsh_trma_chart__rec = DashboardsTransactionManagerChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_trma_stage=stage,
            cache_hit_pct_trma=float(value),
        )
        self._dsh_trma_chart__registry[rec_id] = dsh_trma_chart__rec
        self._dsh_trma_chart__audit.append(f"DSH:trma:ChartSeries:{rec_id}={value:.2f}")
        return dsh_trma_chart__rec

    def entropy_chart_series_buckets(self, dsh_trma_chart__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ChartSeries."""
        if not dsh_trma_chart__points:
            return {"entity": "ChartSeries", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        dsh_trma_chart__lo, dsh_trma_chart__hi = min(dsh_trma_chart__points), max(dsh_trma_chart__points)
        dsh_trma_chart__span = (dsh_trma_chart__hi - dsh_trma_chart__lo) or 1.0
        dsh_trma_chart__hist = [0] * bins
        for dsh_trma_chart__p in dsh_trma_chart__points:
            dsh_trma_chart__bi = min(bins - 1, int(((dsh_trma_chart__p - dsh_trma_chart__lo) / dsh_trma_chart__span) * bins))
            dsh_trma_chart__hist[dsh_trma_chart__bi] += 1
        dsh_trma_chart__tot = float(len(dsh_trma_chart__points))
        dsh_trma_chart__ent = -sum((c / dsh_trma_chart__tot) * math.log2(c / dsh_trma_chart__tot) for c in dsh_trma_chart__hist if c > 0)
        return {
            "entity": "ChartSeries",
            "bins": dsh_trma_chart__hist,
            "entropy": round(dsh_trma_chart__ent, 4),
        }

    def filter_chart_series_above_trma(self, min_cache_hit_pct: float = 23.0) -> List[DashboardsTransactionManagerChartSeriesRecord]:
        """Return ChartSeries records in transaction_manager where cache_hit_pct_trma >= threshold."""
        return [r for r in self._dsh_trma_chart__registry.values() if r.cache_hit_pct_trma >= min_cache_hit_pct]

    def export_chart_series_snapshot_trma(self) -> str:
        """Serialize ChartSeries transaction_manager registry state as JSON snapshot."""
        dsh_trma_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_trma_stage,
                "cache_hit_pct": r.cache_hit_pct_trma,
                "score": r.compute_chart_series_score_trma(),
            }
            for r in self._dsh_trma_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "transaction_manager", "entity": "ChartSeries", "rows": dsh_trma_chart__rows}, indent=2)

@dataclass
class DashboardsTransactionManagerPortalLayoutRecord:
    """Transaction & Rollback Manager record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_trma_stage: str = "STALE"
    render_fps_trma: float = 5.0
    dsh_trma_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "trma", "portal_layout"])
    dsh_trma_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_trma(self, weight: float = 1.74) -> float:
        """Evaluate trma weighted render_fps score for PortalLayout."""
        dsh_trma_portal_raw = (self.render_fps_trma * weight) + 3.0
        dsh_trma_portal_clamped = max(2.0, min(180.0, dsh_trma_portal_raw))
        return round(dsh_trma_portal_clamped, 4)

    def validate_portal_layout_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout transaction_manager invariants and render_fps bounds [2.0, 180.0]."""
        dsh_trma_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_trma_portal_issues.append("DSH-trma-04: missing portal_layout_id")
        if self.render_fps_trma < 2.0 or self.render_fps_trma > 180.0:
            dsh_trma_portal_issues.append(f"DSH-trma-04: render_fps={self.render_fps_trma} outside [2.0, 180.0]")
        if self.dashboards_trma_stage not in DSH_TRANSACTION_MANAGER_STATES:
            dsh_trma_portal_issues.append(f"DSH-trma-04: invalid stage {self.dashboards_trma_stage}")
        return len(dsh_trma_portal_issues) == 0, dsh_trma_portal_issues


class DashboardsTransactionManagerPortalLayoutProcessor:
    """Transaction & Rollback Manager processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 180
    DSH_PORTAL_LAYOUT_FACTOR = 1.74

    def __init__(self):
        self._dsh_trma_portal_registry: Dict[str, DashboardsTransactionManagerPortalLayoutRecord] = {}
        self._dsh_trma_portal_audit: List[str] = []

    def upsert_portal_layout_trma(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsTransactionManagerPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in transaction_manager."""
        dsh_trma_portal_rec = DashboardsTransactionManagerPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_trma_stage=stage,
            render_fps_trma=float(value),
        )
        self._dsh_trma_portal_registry[rec_id] = dsh_trma_portal_rec
        self._dsh_trma_portal_audit.append(f"DSH:trma:PortalLayout:{rec_id}={value:.2f}")
        return dsh_trma_portal_rec

    def evaluate_portal_layout_cohort(self, dsh_trma_portal_samples: List[float]) -> Dict[str, Any]:
        """Compute PortalLayout cohort dispersion and z-score outlier count."""
        if not dsh_trma_portal_samples:
            return {"entity": "PortalLayout", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_trma_portal_scaled = [round((v * self.DSH_PORTAL_LAYOUT_FACTOR) + 3.0, 4) for v in dsh_trma_portal_samples]
        dsh_trma_portal_n = len(dsh_trma_portal_scaled)
        dsh_trma_portal_mean = sum(dsh_trma_portal_scaled) / float(dsh_trma_portal_n)
        dsh_trma_portal_var = sum((x - dsh_trma_portal_mean) ** 2 for x in dsh_trma_portal_scaled) / float(dsh_trma_portal_n)
        dsh_trma_portal_std = math.sqrt(dsh_trma_portal_var) or 1e-6
        dsh_trma_portal_outliers = sum(1 for x in dsh_trma_portal_scaled if abs(x - dsh_trma_portal_mean) > 2.0 * dsh_trma_portal_std)
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "count": dsh_trma_portal_n,
            "mean": round(dsh_trma_portal_mean, 4),
            "std_dev": round(dsh_trma_portal_std, 4),
            "outliers": dsh_trma_portal_outliers,
        }

    def filter_portal_layout_above_trma(self, min_render_fps: float = 12.5) -> List[DashboardsTransactionManagerPortalLayoutRecord]:
        """Return PortalLayout records in transaction_manager where render_fps_trma >= threshold."""
        return [r for r in self._dsh_trma_portal_registry.values() if r.render_fps_trma >= min_render_fps]

    def export_portal_layout_snapshot_trma(self) -> str:
        """Serialize PortalLayout transaction_manager registry state as JSON snapshot."""
        dsh_trma_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_trma_stage,
                "render_fps": r.render_fps_trma,
                "score": r.compute_portal_layout_score_trma(),
            }
            for r in self._dsh_trma_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "transaction_manager", "entity": "PortalLayout", "rows": dsh_trma_portal_rows}, indent=2)

@dataclass
class DashboardsTransactionManagerFilterPresetRecord:
    """Transaction & Rollback Manager record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_trma_stage: str = "BOUND"
    refresh_ms_trma: float = 16.5
    dsh_trma_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "trma", "filter_preset"])
    dsh_trma_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_trma(self, weight: float = 1.06) -> float:
        """Evaluate trma weighted refresh_ms score for FilterPreset."""
        dsh_trma_filter_raw = (self.refresh_ms_trma * weight) + 3.5
        dsh_trma_filter_clamped = max(13.0, min(59.0, dsh_trma_filter_raw))
        return round(dsh_trma_filter_clamped, 4)

    def validate_filter_preset_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset transaction_manager invariants and refresh_ms bounds [13.0, 59.0]."""
        dsh_trma_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_trma_filter_issues.append("DSH-trma-05: missing filter_preset_id")
        if self.refresh_ms_trma < 13.0 or self.refresh_ms_trma > 59.0:
            dsh_trma_filter_issues.append(f"DSH-trma-05: refresh_ms={self.refresh_ms_trma} outside [13.0, 59.0]")
        if self.dashboards_trma_stage not in DSH_TRANSACTION_MANAGER_STATES:
            dsh_trma_filter_issues.append(f"DSH-trma-05: invalid stage {self.dashboards_trma_stage}")
        return len(dsh_trma_filter_issues) == 0, dsh_trma_filter_issues


class DashboardsTransactionManagerFilterPresetProcessor:
    """Transaction & Rollback Manager processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 59
    DSH_FILTER_PRESET_FACTOR = 1.06

    def __init__(self):
        self._dsh_trma_filter_registry: Dict[str, DashboardsTransactionManagerFilterPresetRecord] = {}
        self._dsh_trma_filter_audit: List[str] = []

    def upsert_filter_preset_trma(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsTransactionManagerFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in transaction_manager."""
        dsh_trma_filter_rec = DashboardsTransactionManagerFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_trma_stage=stage,
            refresh_ms_trma=float(value),
        )
        self._dsh_trma_filter_registry[rec_id] = dsh_trma_filter_rec
        self._dsh_trma_filter_audit.append(f"DSH:trma:FilterPreset:{rec_id}={value:.2f}")
        return dsh_trma_filter_rec

    def smooth_filter_preset_series(self, dsh_trma_filter_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over FilterPreset refresh_ms time series."""
        if not dsh_trma_filter_series:
            return {"entity": "FilterPreset", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        dsh_trma_filter_ema = dsh_trma_filter_series[0] * self.DSH_FILTER_PRESET_FACTOR
        dsh_trma_filter_prev = dsh_trma_filter_ema
        for dsh_trma_filter_pt in dsh_trma_filter_series[1:]:
            dsh_trma_filter_prev = dsh_trma_filter_ema
            dsh_trma_filter_adj = (dsh_trma_filter_pt * self.DSH_FILTER_PRESET_FACTOR) + 3.5
            dsh_trma_filter_ema = (alpha * dsh_trma_filter_adj) + ((1.0 - alpha) * dsh_trma_filter_ema)
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "ema": round(dsh_trma_filter_ema, 4),
            "slope": round(dsh_trma_filter_ema - dsh_trma_filter_prev, 4),
        }

    def filter_filter_preset_above_trma(self, min_refresh_ms: float = 27.0) -> List[DashboardsTransactionManagerFilterPresetRecord]:
        """Return FilterPreset records in transaction_manager where refresh_ms_trma >= threshold."""
        return [r for r in self._dsh_trma_filter_registry.values() if r.refresh_ms_trma >= min_refresh_ms]

    def export_filter_preset_snapshot_trma(self) -> str:
        """Serialize FilterPreset transaction_manager registry state as JSON snapshot."""
        dsh_trma_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_trma_stage,
                "refresh_ms": r.refresh_ms_trma,
                "score": r.compute_filter_preset_score_trma(),
            }
            for r in self._dsh_trma_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "transaction_manager", "entity": "FilterPreset", "rows": dsh_trma_filter_rows}, indent=2)

@dataclass
class DashboardsTransactionManagerRefreshCursorRecord:
    """Transaction & Rollback Manager record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_trma_stage: str = "STREAMING"
    series_points_trma: float = 28.0
    dsh_trma_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "trma", "refresh_cursor"])
    dsh_trma_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_trma(self, weight: float = 1.23) -> float:
        """Evaluate trma weighted series_points score for RefreshCursor."""
        dsh_trma_refres_raw = (self.series_points_trma * weight) + 4.0
        dsh_trma_refres_clamped = max(24.0, min(88.0, dsh_trma_refres_raw))
        return round(dsh_trma_refres_clamped, 4)

    def validate_refresh_cursor_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor transaction_manager invariants and series_points bounds [24.0, 88.0]."""
        dsh_trma_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_trma_refres_issues.append("DSH-trma-06: missing refresh_cursor_id")
        if self.series_points_trma < 24.0 or self.series_points_trma > 88.0:
            dsh_trma_refres_issues.append(f"DSH-trma-06: series_points={self.series_points_trma} outside [24.0, 88.0]")
        if self.dashboards_trma_stage not in DSH_TRANSACTION_MANAGER_STATES:
            dsh_trma_refres_issues.append(f"DSH-trma-06: invalid stage {self.dashboards_trma_stage}")
        return len(dsh_trma_refres_issues) == 0, dsh_trma_refres_issues


class DashboardsTransactionManagerRefreshCursorProcessor:
    """Transaction & Rollback Manager processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 88
    DSH_REFRESH_CURSOR_FACTOR = 1.23

    def __init__(self):
        self._dsh_trma_refres_registry: Dict[str, DashboardsTransactionManagerRefreshCursorRecord] = {}
        self._dsh_trma_refres_audit: List[str] = []

    def upsert_refresh_cursor_trma(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsTransactionManagerRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in transaction_manager."""
        dsh_trma_refres_rec = DashboardsTransactionManagerRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_trma_stage=stage,
            series_points_trma=float(value),
        )
        self._dsh_trma_refres_registry[rec_id] = dsh_trma_refres_rec
        self._dsh_trma_refres_audit.append(f"DSH:trma:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_trma_refres_rec

    def quantiles_refresh_cursor_band(self, dsh_trma_refres_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RefreshCursor series_points."""
        if not dsh_trma_refres_values:
            return {"entity": "RefreshCursor", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_trma_refres_sorted = sorted(round(v * self.DSH_REFRESH_CURSOR_FACTOR + 4.0, 4) for v in dsh_trma_refres_values)
        dsh_trma_refres_k = len(dsh_trma_refres_sorted) - 1
        dsh_trma_refres_p25 = dsh_trma_refres_sorted[int(0.25 * dsh_trma_refres_k)]
        dsh_trma_refres_p50 = dsh_trma_refres_sorted[int(0.50 * dsh_trma_refres_k)]
        dsh_trma_refres_p90 = dsh_trma_refres_sorted[int(0.90 * dsh_trma_refres_k)]
        return {
            "entity": "RefreshCursor",
            "metric": "series_points",
            "p25": dsh_trma_refres_p25,
            "p50": dsh_trma_refres_p50,
            "p90": dsh_trma_refres_p90,
        }

    def filter_refresh_cursor_above_trma(self, min_series_points: float = 41.5) -> List[DashboardsTransactionManagerRefreshCursorRecord]:
        """Return RefreshCursor records in transaction_manager where series_points_trma >= threshold."""
        return [r for r in self._dsh_trma_refres_registry.values() if r.series_points_trma >= min_series_points]

    def export_refresh_cursor_snapshot_trma(self) -> str:
        """Serialize RefreshCursor transaction_manager registry state as JSON snapshot."""
        dsh_trma_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_trma_stage,
                "series_points": r.series_points_trma,
                "score": r.compute_refresh_cursor_score_trma(),
            }
            for r in self._dsh_trma_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "transaction_manager", "entity": "RefreshCursor", "rows": dsh_trma_refres_rows}, indent=2)
