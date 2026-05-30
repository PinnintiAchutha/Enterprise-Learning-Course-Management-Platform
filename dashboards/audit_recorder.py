"""Enterprise LMS Dashboards: Cryptographic Audit Recorder.

Domain Code: DSH | Module: dashboards.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_AUDIT_RECORDER_VERSION = "2.6.5"
DSH_AUDIT_RECORDER_SEED = 235
DSH_AUDIT_RECORDER_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_AUDIT_RECORDER_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsAuditRecorderDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.6
    series_points: float = 2.25
    cache_hit_pct: float = 65.0
    render_fps: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_audit_recorder_235"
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

class DashboardsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Dashboards (DSH)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"dsh_audit_recorder_235_genesis").hexdigest()
        self._dashboards_blocks: List[Dict[str, Any]] = []

    def append_kpi_widget_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable KpiWidget audit block linked to previous SHA-256 digest."""
        prev = self._dashboards_blocks[-1]["block_hash"] if self._dashboards_blocks else self._genesis
        seq = len(self._dashboards_blocks) + 1
        body = {
            "seq": seq,
            "domain": "dashboards",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._dashboards_blocks.append(body)
        return body

    def verify_telemetry_tile_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full TelemetryTile ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._dashboards_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class DashboardsAuditRecorderKpiWidgetRecord:
    """Cryptographic Audit Recorder record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_aure_stage: str = "BOUND"
    refresh_ms_aure: float = 11.0
    dsh_aure_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "aure", "kpi_widget"])
    dsh_aure_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_aure(self, weight: float = 1.65) -> float:
        """Evaluate aure weighted refresh_ms score for KpiWidget."""
        dsh_aure_kpi_wi_raw = (self.refresh_ms_aure * weight) + 0.0
        dsh_aure_kpi_wi_clamped = max(11.0, min(135.0, dsh_aure_kpi_wi_raw))
        return round(dsh_aure_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget audit_recorder invariants and refresh_ms bounds [11.0, 135.0]."""
        dsh_aure_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_aure_kpi_wi_issues.append("DSH-aure-01: missing kpi_widget_id")
        if self.refresh_ms_aure < 11.0 or self.refresh_ms_aure > 135.0:
            dsh_aure_kpi_wi_issues.append(f"DSH-aure-01: refresh_ms={self.refresh_ms_aure} outside [11.0, 135.0]")
        if self.dashboards_aure_stage not in DSH_AUDIT_RECORDER_STATES:
            dsh_aure_kpi_wi_issues.append(f"DSH-aure-01: invalid stage {self.dashboards_aure_stage}")
        return len(dsh_aure_kpi_wi_issues) == 0, dsh_aure_kpi_wi_issues


class DashboardsAuditRecorderKpiWidgetProcessor:
    """Cryptographic Audit Recorder processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 135
    DSH_KPI_WIDGET_FACTOR = 1.65

    def __init__(self):
        self._dsh_aure_kpi_wi_registry: Dict[str, DashboardsAuditRecorderKpiWidgetRecord] = {}
        self._dsh_aure_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_aure(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsAuditRecorderKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in audit_recorder."""
        dsh_aure_kpi_wi_rec = DashboardsAuditRecorderKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_aure_stage=stage,
            refresh_ms_aure=float(value),
        )
        self._dsh_aure_kpi_wi_registry[rec_id] = dsh_aure_kpi_wi_rec
        self._dsh_aure_kpi_wi_audit.append(f"DSH:aure:KpiWidget:{rec_id}={value:.2f}")
        return dsh_aure_kpi_wi_rec

    def audit_kpi_widget_drift(self, dsh_aure_kpi_wi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate KpiWidget threshold drift and integrity digest."""
        dsh_aure_kpi_wi_breaches = [x for x in dsh_aure_kpi_wi_obs if x < 11.0 or x > 135.0]
        dsh_aure_kpi_wi_digest_src = f"DSH:aure:KpiWidget:{len(dsh_aure_kpi_wi_obs)}:{len(dsh_aure_kpi_wi_breaches)}"
        dsh_aure_kpi_wi_digest = hashlib.sha256(dsh_aure_kpi_wi_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_aure_kpi_wi_ratio = round(len(dsh_aure_kpi_wi_breaches) / float(len(dsh_aure_kpi_wi_obs)), 4) if dsh_aure_kpi_wi_obs else 0.0
        return {
            "entity": "KpiWidget",
            "total": len(dsh_aure_kpi_wi_obs),
            "breaches": len(dsh_aure_kpi_wi_breaches),
            "breach_ratio": dsh_aure_kpi_wi_ratio,
            "digest": dsh_aure_kpi_wi_digest,
        }

    def filter_kpi_widget_above_aure(self, min_refresh_ms: float = 11.0) -> List[DashboardsAuditRecorderKpiWidgetRecord]:
        """Return KpiWidget records in audit_recorder where refresh_ms_aure >= threshold."""
        return [r for r in self._dsh_aure_kpi_wi_registry.values() if r.refresh_ms_aure >= min_refresh_ms]

    def export_kpi_widget_snapshot_aure(self) -> str:
        """Serialize KpiWidget audit_recorder registry state as JSON snapshot."""
        dsh_aure_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_aure_stage,
                "refresh_ms": r.refresh_ms_aure,
                "score": r.compute_kpi_widget_score_aure(),
            }
            for r in self._dsh_aure_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "audit_recorder", "entity": "KpiWidget", "rows": dsh_aure_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsAuditRecorderTelemetryTileRecord:
    """Cryptographic Audit Recorder record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_aure_stage: str = "STREAMING"
    series_points_aure: float = 22.0
    dsh_aure_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "aure", "telemetry_tile"])
    dsh_aure_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_aure(self, weight: float = 1.82) -> float:
        """Evaluate aure weighted series_points score for TelemetryTile."""
        dsh_aure_teleme_raw = (self.series_points_aure * weight) + 0.0
        dsh_aure_teleme_clamped = max(22.0, min(164.0, dsh_aure_teleme_raw))
        return round(dsh_aure_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile audit_recorder invariants and series_points bounds [22.0, 164.0]."""
        dsh_aure_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_aure_teleme_issues.append("DSH-aure-02: missing telemetry_tile_id")
        if self.series_points_aure < 22.0 or self.series_points_aure > 164.0:
            dsh_aure_teleme_issues.append(f"DSH-aure-02: series_points={self.series_points_aure} outside [22.0, 164.0]")
        if self.dashboards_aure_stage not in DSH_AUDIT_RECORDER_STATES:
            dsh_aure_teleme_issues.append(f"DSH-aure-02: invalid stage {self.dashboards_aure_stage}")
        return len(dsh_aure_teleme_issues) == 0, dsh_aure_teleme_issues


class DashboardsAuditRecorderTelemetryTileProcessor:
    """Cryptographic Audit Recorder processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 164
    DSH_TELEMETRY_TILE_FACTOR = 1.82

    def __init__(self):
        self._dsh_aure_teleme_registry: Dict[str, DashboardsAuditRecorderTelemetryTileRecord] = {}
        self._dsh_aure_teleme_audit: List[str] = []

    def upsert_telemetry_tile_aure(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsAuditRecorderTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in audit_recorder."""
        dsh_aure_teleme_rec = DashboardsAuditRecorderTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_aure_stage=stage,
            series_points_aure=float(value),
        )
        self._dsh_aure_teleme_registry[rec_id] = dsh_aure_teleme_rec
        self._dsh_aure_teleme_audit.append(f"DSH:aure:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_aure_teleme_rec

    def entropy_telemetry_tile_buckets(self, dsh_aure_teleme_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TelemetryTile."""
        if not dsh_aure_teleme_points:
            return {"entity": "TelemetryTile", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        dsh_aure_teleme_lo, dsh_aure_teleme_hi = min(dsh_aure_teleme_points), max(dsh_aure_teleme_points)
        dsh_aure_teleme_span = (dsh_aure_teleme_hi - dsh_aure_teleme_lo) or 1.0
        dsh_aure_teleme_hist = [0] * bins
        for dsh_aure_teleme_p in dsh_aure_teleme_points:
            dsh_aure_teleme_bi = min(bins - 1, int(((dsh_aure_teleme_p - dsh_aure_teleme_lo) / dsh_aure_teleme_span) * bins))
            dsh_aure_teleme_hist[dsh_aure_teleme_bi] += 1
        dsh_aure_teleme_tot = float(len(dsh_aure_teleme_points))
        dsh_aure_teleme_ent = -sum((c / dsh_aure_teleme_tot) * math.log2(c / dsh_aure_teleme_tot) for c in dsh_aure_teleme_hist if c > 0)
        return {
            "entity": "TelemetryTile",
            "bins": dsh_aure_teleme_hist,
            "entropy": round(dsh_aure_teleme_ent, 4),
        }

    def filter_telemetry_tile_above_aure(self, min_series_points: float = 25.5) -> List[DashboardsAuditRecorderTelemetryTileRecord]:
        """Return TelemetryTile records in audit_recorder where series_points_aure >= threshold."""
        return [r for r in self._dsh_aure_teleme_registry.values() if r.series_points_aure >= min_series_points]

    def export_telemetry_tile_snapshot_aure(self) -> str:
        """Serialize TelemetryTile audit_recorder registry state as JSON snapshot."""
        dsh_aure_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_aure_stage,
                "series_points": r.series_points_aure,
                "score": r.compute_telemetry_tile_score_aure(),
            }
            for r in self._dsh_aure_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "audit_recorder", "entity": "TelemetryTile", "rows": dsh_aure_teleme_rows}, indent=2)

@dataclass
class DashboardsAuditRecorderChartSeriesRecord:
    """Cryptographic Audit Recorder record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_aure_stage: str = "CACHED"
    cache_hit_pct_aure: float = 8.0
    dsh_aure_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "aure", "chart_series"])
    dsh_aure_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_aure(self, weight: float = 1.14) -> float:
        """Evaluate aure weighted cache_hit_pct score for ChartSeries."""
        dsh_aure_chart__raw = (self.cache_hit_pct_aure * weight) + 0.0
        dsh_aure_chart__clamped = max(8.0, min(193.0, dsh_aure_chart__raw))
        return round(dsh_aure_chart__clamped, 4)

    def validate_chart_series_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries audit_recorder invariants and cache_hit_pct bounds [8.0, 193.0]."""
        dsh_aure_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_aure_chart__issues.append("DSH-aure-03: missing chart_series_id")
        if self.cache_hit_pct_aure < 8.0 or self.cache_hit_pct_aure > 193.0:
            dsh_aure_chart__issues.append(f"DSH-aure-03: cache_hit_pct={self.cache_hit_pct_aure} outside [8.0, 193.0]")
        if self.dashboards_aure_stage not in DSH_AUDIT_RECORDER_STATES:
            dsh_aure_chart__issues.append(f"DSH-aure-03: invalid stage {self.dashboards_aure_stage}")
        return len(dsh_aure_chart__issues) == 0, dsh_aure_chart__issues


class DashboardsAuditRecorderChartSeriesProcessor:
    """Cryptographic Audit Recorder processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 193
    DSH_CHART_SERIES_FACTOR = 1.14

    def __init__(self):
        self._dsh_aure_chart__registry: Dict[str, DashboardsAuditRecorderChartSeriesRecord] = {}
        self._dsh_aure_chart__audit: List[str] = []

    def upsert_chart_series_aure(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsAuditRecorderChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in audit_recorder."""
        dsh_aure_chart__rec = DashboardsAuditRecorderChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_aure_stage=stage,
            cache_hit_pct_aure=float(value),
        )
        self._dsh_aure_chart__registry[rec_id] = dsh_aure_chart__rec
        self._dsh_aure_chart__audit.append(f"DSH:aure:ChartSeries:{rec_id}={value:.2f}")
        return dsh_aure_chart__rec

    def evaluate_chart_series_cohort(self, dsh_aure_chart__samples: List[float]) -> Dict[str, Any]:
        """Compute ChartSeries cohort dispersion and z-score outlier count."""
        if not dsh_aure_chart__samples:
            return {"entity": "ChartSeries", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_aure_chart__scaled = [round((v * self.DSH_CHART_SERIES_FACTOR) + 0.0, 4) for v in dsh_aure_chart__samples]
        dsh_aure_chart__n = len(dsh_aure_chart__scaled)
        dsh_aure_chart__mean = sum(dsh_aure_chart__scaled) / float(dsh_aure_chart__n)
        dsh_aure_chart__var = sum((x - dsh_aure_chart__mean) ** 2 for x in dsh_aure_chart__scaled) / float(dsh_aure_chart__n)
        dsh_aure_chart__std = math.sqrt(dsh_aure_chart__var) or 1e-6
        dsh_aure_chart__outliers = sum(1 for x in dsh_aure_chart__scaled if abs(x - dsh_aure_chart__mean) > 2.0 * dsh_aure_chart__std)
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "count": dsh_aure_chart__n,
            "mean": round(dsh_aure_chart__mean, 4),
            "std_dev": round(dsh_aure_chart__std, 4),
            "outliers": dsh_aure_chart__outliers,
        }

    def filter_chart_series_above_aure(self, min_cache_hit_pct: float = 15.0) -> List[DashboardsAuditRecorderChartSeriesRecord]:
        """Return ChartSeries records in audit_recorder where cache_hit_pct_aure >= threshold."""
        return [r for r in self._dsh_aure_chart__registry.values() if r.cache_hit_pct_aure >= min_cache_hit_pct]

    def export_chart_series_snapshot_aure(self) -> str:
        """Serialize ChartSeries audit_recorder registry state as JSON snapshot."""
        dsh_aure_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_aure_stage,
                "cache_hit_pct": r.cache_hit_pct_aure,
                "score": r.compute_chart_series_score_aure(),
            }
            for r in self._dsh_aure_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "audit_recorder", "entity": "ChartSeries", "rows": dsh_aure_chart__rows}, indent=2)

@dataclass
class DashboardsAuditRecorderPortalLayoutRecord:
    """Cryptographic Audit Recorder record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_aure_stage: str = "STALE"
    render_fps_aure: float = 19.0
    dsh_aure_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "aure", "portal_layout"])
    dsh_aure_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_aure(self, weight: float = 1.31) -> float:
        """Evaluate aure weighted render_fps score for PortalLayout."""
        dsh_aure_portal_raw = (self.render_fps_aure * weight) + 0.0
        dsh_aure_portal_clamped = max(19.0, min(72.0, dsh_aure_portal_raw))
        return round(dsh_aure_portal_clamped, 4)

    def validate_portal_layout_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout audit_recorder invariants and render_fps bounds [19.0, 72.0]."""
        dsh_aure_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_aure_portal_issues.append("DSH-aure-04: missing portal_layout_id")
        if self.render_fps_aure < 19.0 or self.render_fps_aure > 72.0:
            dsh_aure_portal_issues.append(f"DSH-aure-04: render_fps={self.render_fps_aure} outside [19.0, 72.0]")
        if self.dashboards_aure_stage not in DSH_AUDIT_RECORDER_STATES:
            dsh_aure_portal_issues.append(f"DSH-aure-04: invalid stage {self.dashboards_aure_stage}")
        return len(dsh_aure_portal_issues) == 0, dsh_aure_portal_issues


class DashboardsAuditRecorderPortalLayoutProcessor:
    """Cryptographic Audit Recorder processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 72
    DSH_PORTAL_LAYOUT_FACTOR = 1.31

    def __init__(self):
        self._dsh_aure_portal_registry: Dict[str, DashboardsAuditRecorderPortalLayoutRecord] = {}
        self._dsh_aure_portal_audit: List[str] = []

    def upsert_portal_layout_aure(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsAuditRecorderPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in audit_recorder."""
        dsh_aure_portal_rec = DashboardsAuditRecorderPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_aure_stage=stage,
            render_fps_aure=float(value),
        )
        self._dsh_aure_portal_registry[rec_id] = dsh_aure_portal_rec
        self._dsh_aure_portal_audit.append(f"DSH:aure:PortalLayout:{rec_id}={value:.2f}")
        return dsh_aure_portal_rec

    def smooth_portal_layout_series(self, dsh_aure_portal_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over PortalLayout render_fps time series."""
        if not dsh_aure_portal_series:
            return {"entity": "PortalLayout", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        dsh_aure_portal_ema = dsh_aure_portal_series[0] * self.DSH_PORTAL_LAYOUT_FACTOR
        dsh_aure_portal_prev = dsh_aure_portal_ema
        for dsh_aure_portal_pt in dsh_aure_portal_series[1:]:
            dsh_aure_portal_prev = dsh_aure_portal_ema
            dsh_aure_portal_adj = (dsh_aure_portal_pt * self.DSH_PORTAL_LAYOUT_FACTOR) + 0.0
            dsh_aure_portal_ema = (alpha * dsh_aure_portal_adj) + ((1.0 - alpha) * dsh_aure_portal_ema)
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "ema": round(dsh_aure_portal_ema, 4),
            "slope": round(dsh_aure_portal_ema - dsh_aure_portal_prev, 4),
        }

    def filter_portal_layout_above_aure(self, min_render_fps: float = 29.5) -> List[DashboardsAuditRecorderPortalLayoutRecord]:
        """Return PortalLayout records in audit_recorder where render_fps_aure >= threshold."""
        return [r for r in self._dsh_aure_portal_registry.values() if r.render_fps_aure >= min_render_fps]

    def export_portal_layout_snapshot_aure(self) -> str:
        """Serialize PortalLayout audit_recorder registry state as JSON snapshot."""
        dsh_aure_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_aure_stage,
                "render_fps": r.render_fps_aure,
                "score": r.compute_portal_layout_score_aure(),
            }
            for r in self._dsh_aure_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "audit_recorder", "entity": "PortalLayout", "rows": dsh_aure_portal_rows}, indent=2)

@dataclass
class DashboardsAuditRecorderFilterPresetRecord:
    """Cryptographic Audit Recorder record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_aure_stage: str = "BOUND"
    refresh_ms_aure: float = 5.0
    dsh_aure_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "aure", "filter_preset"])
    dsh_aure_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_aure(self, weight: float = 1.48) -> float:
        """Evaluate aure weighted refresh_ms score for FilterPreset."""
        dsh_aure_filter_raw = (self.refresh_ms_aure * weight) + 0.0
        dsh_aure_filter_clamped = max(5.0, min(101.0, dsh_aure_filter_raw))
        return round(dsh_aure_filter_clamped, 4)

    def validate_filter_preset_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset audit_recorder invariants and refresh_ms bounds [5.0, 101.0]."""
        dsh_aure_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_aure_filter_issues.append("DSH-aure-05: missing filter_preset_id")
        if self.refresh_ms_aure < 5.0 or self.refresh_ms_aure > 101.0:
            dsh_aure_filter_issues.append(f"DSH-aure-05: refresh_ms={self.refresh_ms_aure} outside [5.0, 101.0]")
        if self.dashboards_aure_stage not in DSH_AUDIT_RECORDER_STATES:
            dsh_aure_filter_issues.append(f"DSH-aure-05: invalid stage {self.dashboards_aure_stage}")
        return len(dsh_aure_filter_issues) == 0, dsh_aure_filter_issues


class DashboardsAuditRecorderFilterPresetProcessor:
    """Cryptographic Audit Recorder processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 101
    DSH_FILTER_PRESET_FACTOR = 1.48

    def __init__(self):
        self._dsh_aure_filter_registry: Dict[str, DashboardsAuditRecorderFilterPresetRecord] = {}
        self._dsh_aure_filter_audit: List[str] = []

    def upsert_filter_preset_aure(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsAuditRecorderFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in audit_recorder."""
        dsh_aure_filter_rec = DashboardsAuditRecorderFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_aure_stage=stage,
            refresh_ms_aure=float(value),
        )
        self._dsh_aure_filter_registry[rec_id] = dsh_aure_filter_rec
        self._dsh_aure_filter_audit.append(f"DSH:aure:FilterPreset:{rec_id}={value:.2f}")
        return dsh_aure_filter_rec

    def quantiles_filter_preset_band(self, dsh_aure_filter_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FilterPreset refresh_ms."""
        if not dsh_aure_filter_values:
            return {"entity": "FilterPreset", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_aure_filter_sorted = sorted(round(v * self.DSH_FILTER_PRESET_FACTOR + 0.0, 4) for v in dsh_aure_filter_values)
        dsh_aure_filter_k = len(dsh_aure_filter_sorted) - 1
        dsh_aure_filter_p25 = dsh_aure_filter_sorted[int(0.25 * dsh_aure_filter_k)]
        dsh_aure_filter_p50 = dsh_aure_filter_sorted[int(0.50 * dsh_aure_filter_k)]
        dsh_aure_filter_p90 = dsh_aure_filter_sorted[int(0.90 * dsh_aure_filter_k)]
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "p25": dsh_aure_filter_p25,
            "p50": dsh_aure_filter_p50,
            "p90": dsh_aure_filter_p90,
        }

    def filter_filter_preset_above_aure(self, min_refresh_ms: float = 19.0) -> List[DashboardsAuditRecorderFilterPresetRecord]:
        """Return FilterPreset records in audit_recorder where refresh_ms_aure >= threshold."""
        return [r for r in self._dsh_aure_filter_registry.values() if r.refresh_ms_aure >= min_refresh_ms]

    def export_filter_preset_snapshot_aure(self) -> str:
        """Serialize FilterPreset audit_recorder registry state as JSON snapshot."""
        dsh_aure_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_aure_stage,
                "refresh_ms": r.refresh_ms_aure,
                "score": r.compute_filter_preset_score_aure(),
            }
            for r in self._dsh_aure_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "audit_recorder", "entity": "FilterPreset", "rows": dsh_aure_filter_rows}, indent=2)

@dataclass
class DashboardsAuditRecorderRefreshCursorRecord:
    """Cryptographic Audit Recorder record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_aure_stage: str = "STREAMING"
    series_points_aure: float = 16.0
    dsh_aure_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "aure", "refresh_cursor"])
    dsh_aure_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_aure(self, weight: float = 1.65) -> float:
        """Evaluate aure weighted series_points score for RefreshCursor."""
        dsh_aure_refres_raw = (self.series_points_aure * weight) + 0.0
        dsh_aure_refres_clamped = max(16.0, min(130.0, dsh_aure_refres_raw))
        return round(dsh_aure_refres_clamped, 4)

    def validate_refresh_cursor_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor audit_recorder invariants and series_points bounds [16.0, 130.0]."""
        dsh_aure_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_aure_refres_issues.append("DSH-aure-06: missing refresh_cursor_id")
        if self.series_points_aure < 16.0 or self.series_points_aure > 130.0:
            dsh_aure_refres_issues.append(f"DSH-aure-06: series_points={self.series_points_aure} outside [16.0, 130.0]")
        if self.dashboards_aure_stage not in DSH_AUDIT_RECORDER_STATES:
            dsh_aure_refres_issues.append(f"DSH-aure-06: invalid stage {self.dashboards_aure_stage}")
        return len(dsh_aure_refres_issues) == 0, dsh_aure_refres_issues


class DashboardsAuditRecorderRefreshCursorProcessor:
    """Cryptographic Audit Recorder processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 130
    DSH_REFRESH_CURSOR_FACTOR = 1.65

    def __init__(self):
        self._dsh_aure_refres_registry: Dict[str, DashboardsAuditRecorderRefreshCursorRecord] = {}
        self._dsh_aure_refres_audit: List[str] = []

    def upsert_refresh_cursor_aure(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsAuditRecorderRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in audit_recorder."""
        dsh_aure_refres_rec = DashboardsAuditRecorderRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_aure_stage=stage,
            series_points_aure=float(value),
        )
        self._dsh_aure_refres_registry[rec_id] = dsh_aure_refres_rec
        self._dsh_aure_refres_audit.append(f"DSH:aure:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_aure_refres_rec

    def audit_refresh_cursor_drift(self, dsh_aure_refres_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RefreshCursor threshold drift and integrity digest."""
        dsh_aure_refres_breaches = [x for x in dsh_aure_refres_obs if x < 16.0 or x > 130.0]
        dsh_aure_refres_digest_src = f"DSH:aure:RefreshCursor:{len(dsh_aure_refres_obs)}:{len(dsh_aure_refres_breaches)}"
        dsh_aure_refres_digest = hashlib.sha256(dsh_aure_refres_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_aure_refres_ratio = round(len(dsh_aure_refres_breaches) / float(len(dsh_aure_refres_obs)), 4) if dsh_aure_refres_obs else 0.0
        return {
            "entity": "RefreshCursor",
            "total": len(dsh_aure_refres_obs),
            "breaches": len(dsh_aure_refres_breaches),
            "breach_ratio": dsh_aure_refres_ratio,
            "digest": dsh_aure_refres_digest,
        }

    def filter_refresh_cursor_above_aure(self, min_series_points: float = 33.5) -> List[DashboardsAuditRecorderRefreshCursorRecord]:
        """Return RefreshCursor records in audit_recorder where series_points_aure >= threshold."""
        return [r for r in self._dsh_aure_refres_registry.values() if r.series_points_aure >= min_series_points]

    def export_refresh_cursor_snapshot_aure(self) -> str:
        """Serialize RefreshCursor audit_recorder registry state as JSON snapshot."""
        dsh_aure_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_aure_stage,
                "series_points": r.series_points_aure,
                "score": r.compute_refresh_cursor_score_aure(),
            }
            for r in self._dsh_aure_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "audit_recorder", "entity": "RefreshCursor", "rows": dsh_aure_refres_rows}, indent=2)
