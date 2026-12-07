"""Enterprise LMS Dashboards: Full-Text Search Indexer.

Domain Code: DSH | Module: dashboards.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_SEARCH_INDEXER_VERSION = "2.6.4"
DSH_SEARCH_INDEXER_SEED = 284
DSH_SEARCH_INDEXER_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_SEARCH_INDEXER_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsSearchIndexerDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.59
    series_points: float = 1.7
    cache_hit_pct: float = 24.0
    render_fps: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_search_indexer_284"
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

class DashboardsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Dashboards (DSH)."""

    def __init__(self):
        self._dashboards_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_dsh(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_kpi_widget(self, doc_id: str, text: str) -> int:
        """Index KpiWidget document text into inverted postings."""
        tokens = self._tokenize_dsh(text)
        self._dashboards_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_telemetry_tile(self, query: str, limit: int = 24) -> List[Tuple[str, float]]:
        """Rank matching TelemetryTile documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_dsh(query)
        n_docs = len(self._dashboards_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class DashboardsSearchIndexerKpiWidgetRecord:
    """Full-Text Search Indexer record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_sein_stage: str = "BOUND"
    refresh_ms_sein: float = 10.6
    dsh_sein_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "kpi_widget"])
    dsh_sein_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted refresh_ms score for KpiWidget."""
        dsh_sein_kpi_wi_raw = (self.refresh_ms_sein * weight) + 0.6
        dsh_sein_kpi_wi_clamped = max(10.0, min(184.0, dsh_sein_kpi_wi_raw))
        return round(dsh_sein_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget search_indexer invariants and refresh_ms bounds [10.0, 184.0]."""
        dsh_sein_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_sein_kpi_wi_issues.append("DSH-sein-01: missing kpi_widget_id")
        if self.refresh_ms_sein < 10.0 or self.refresh_ms_sein > 184.0:
            dsh_sein_kpi_wi_issues.append(f"DSH-sein-01: refresh_ms={self.refresh_ms_sein} outside [10.0, 184.0]")
        if self.dashboards_sein_stage not in DSH_SEARCH_INDEXER_STATES:
            dsh_sein_kpi_wi_issues.append(f"DSH-sein-01: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_kpi_wi_issues) == 0, dsh_sein_kpi_wi_issues


class DashboardsSearchIndexerKpiWidgetProcessor:
    """Full-Text Search Indexer processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 184
    DSH_KPI_WIDGET_FACTOR = 1.29

    def __init__(self):
        self._dsh_sein_kpi_wi_registry: Dict[str, DashboardsSearchIndexerKpiWidgetRecord] = {}
        self._dsh_sein_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_sein(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsSearchIndexerKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in search_indexer."""
        dsh_sein_kpi_wi_rec = DashboardsSearchIndexerKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_sein_stage=stage,
            refresh_ms_sein=float(value),
        )
        self._dsh_sein_kpi_wi_registry[rec_id] = dsh_sein_kpi_wi_rec
        self._dsh_sein_kpi_wi_audit.append(f"DSH:sein:KpiWidget:{rec_id}={value:.2f}")
        return dsh_sein_kpi_wi_rec

    def evaluate_kpi_widget_cohort(self, dsh_sein_kpi_wi_samples: List[float]) -> Dict[str, Any]:
        """Compute KpiWidget cohort dispersion and z-score outlier count."""
        if not dsh_sein_kpi_wi_samples:
            return {"entity": "KpiWidget", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_sein_kpi_wi_scaled = [round((v * self.DSH_KPI_WIDGET_FACTOR) + 0.6, 4) for v in dsh_sein_kpi_wi_samples]
        dsh_sein_kpi_wi_n = len(dsh_sein_kpi_wi_scaled)
        dsh_sein_kpi_wi_mean = sum(dsh_sein_kpi_wi_scaled) / float(dsh_sein_kpi_wi_n)
        dsh_sein_kpi_wi_var = sum((x - dsh_sein_kpi_wi_mean) ** 2 for x in dsh_sein_kpi_wi_scaled) / float(dsh_sein_kpi_wi_n)
        dsh_sein_kpi_wi_std = math.sqrt(dsh_sein_kpi_wi_var) or 1e-6
        dsh_sein_kpi_wi_outliers = sum(1 for x in dsh_sein_kpi_wi_scaled if abs(x - dsh_sein_kpi_wi_mean) > 2.0 * dsh_sein_kpi_wi_std)
        return {
            "entity": "KpiWidget",
            "metric": "refresh_ms",
            "count": dsh_sein_kpi_wi_n,
            "mean": round(dsh_sein_kpi_wi_mean, 4),
            "std_dev": round(dsh_sein_kpi_wi_std, 4),
            "outliers": dsh_sein_kpi_wi_outliers,
        }

    def filter_kpi_widget_above_sein(self, min_refresh_ms: float = 10.0) -> List[DashboardsSearchIndexerKpiWidgetRecord]:
        """Return KpiWidget records in search_indexer where refresh_ms_sein >= threshold."""
        return [r for r in self._dsh_sein_kpi_wi_registry.values() if r.refresh_ms_sein >= min_refresh_ms]

    def export_kpi_widget_snapshot_sein(self) -> str:
        """Serialize KpiWidget search_indexer registry state as JSON snapshot."""
        dsh_sein_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_sein_stage,
                "refresh_ms": r.refresh_ms_sein,
                "score": r.compute_kpi_widget_score_sein(),
            }
            for r in self._dsh_sein_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "search_indexer", "entity": "KpiWidget", "rows": dsh_sein_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsSearchIndexerTelemetryTileRecord:
    """Full-Text Search Indexer record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_sein_stage: str = "STREAMING"
    series_points_sein: float = 21.8
    dsh_sein_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "telemetry_tile"])
    dsh_sein_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted series_points score for TelemetryTile."""
        dsh_sein_teleme_raw = (self.series_points_sein * weight) + 0.8
        dsh_sein_teleme_clamped = max(21.0, min(63.0, dsh_sein_teleme_raw))
        return round(dsh_sein_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile search_indexer invariants and series_points bounds [21.0, 63.0]."""
        dsh_sein_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_sein_teleme_issues.append("DSH-sein-02: missing telemetry_tile_id")
        if self.series_points_sein < 21.0 or self.series_points_sein > 63.0:
            dsh_sein_teleme_issues.append(f"DSH-sein-02: series_points={self.series_points_sein} outside [21.0, 63.0]")
        if self.dashboards_sein_stage not in DSH_SEARCH_INDEXER_STATES:
            dsh_sein_teleme_issues.append(f"DSH-sein-02: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_teleme_issues) == 0, dsh_sein_teleme_issues


class DashboardsSearchIndexerTelemetryTileProcessor:
    """Full-Text Search Indexer processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 63
    DSH_TELEMETRY_TILE_FACTOR = 1.46

    def __init__(self):
        self._dsh_sein_teleme_registry: Dict[str, DashboardsSearchIndexerTelemetryTileRecord] = {}
        self._dsh_sein_teleme_audit: List[str] = []

    def upsert_telemetry_tile_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsSearchIndexerTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in search_indexer."""
        dsh_sein_teleme_rec = DashboardsSearchIndexerTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_sein_stage=stage,
            series_points_sein=float(value),
        )
        self._dsh_sein_teleme_registry[rec_id] = dsh_sein_teleme_rec
        self._dsh_sein_teleme_audit.append(f"DSH:sein:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_sein_teleme_rec

    def smooth_telemetry_tile_series(self, dsh_sein_teleme_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over TelemetryTile series_points time series."""
        if not dsh_sein_teleme_series:
            return {"entity": "TelemetryTile", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        dsh_sein_teleme_ema = dsh_sein_teleme_series[0] * self.DSH_TELEMETRY_TILE_FACTOR
        dsh_sein_teleme_prev = dsh_sein_teleme_ema
        for dsh_sein_teleme_pt in dsh_sein_teleme_series[1:]:
            dsh_sein_teleme_prev = dsh_sein_teleme_ema
            dsh_sein_teleme_adj = (dsh_sein_teleme_pt * self.DSH_TELEMETRY_TILE_FACTOR) + 0.8
            dsh_sein_teleme_ema = (alpha * dsh_sein_teleme_adj) + ((1.0 - alpha) * dsh_sein_teleme_ema)
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "ema": round(dsh_sein_teleme_ema, 4),
            "slope": round(dsh_sein_teleme_ema - dsh_sein_teleme_prev, 4),
        }

    def filter_telemetry_tile_above_sein(self, min_series_points: float = 24.5) -> List[DashboardsSearchIndexerTelemetryTileRecord]:
        """Return TelemetryTile records in search_indexer where series_points_sein >= threshold."""
        return [r for r in self._dsh_sein_teleme_registry.values() if r.series_points_sein >= min_series_points]

    def export_telemetry_tile_snapshot_sein(self) -> str:
        """Serialize TelemetryTile search_indexer registry state as JSON snapshot."""
        dsh_sein_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_sein_stage,
                "series_points": r.series_points_sein,
                "score": r.compute_telemetry_tile_score_sein(),
            }
            for r in self._dsh_sein_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "search_indexer", "entity": "TelemetryTile", "rows": dsh_sein_teleme_rows}, indent=2)

@dataclass
class DashboardsSearchIndexerChartSeriesRecord:
    """Full-Text Search Indexer record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_sein_stage: str = "CACHED"
    cache_hit_pct_sein: float = 8.0
    dsh_sein_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "chart_series"])
    dsh_sein_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted cache_hit_pct score for ChartSeries."""
        dsh_sein_chart__raw = (self.cache_hit_pct_sein * weight) + 1.0
        dsh_sein_chart__clamped = max(7.0, min(92.0, dsh_sein_chart__raw))
        return round(dsh_sein_chart__clamped, 4)

    def validate_chart_series_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries search_indexer invariants and cache_hit_pct bounds [7.0, 92.0]."""
        dsh_sein_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_sein_chart__issues.append("DSH-sein-03: missing chart_series_id")
        if self.cache_hit_pct_sein < 7.0 or self.cache_hit_pct_sein > 92.0:
            dsh_sein_chart__issues.append(f"DSH-sein-03: cache_hit_pct={self.cache_hit_pct_sein} outside [7.0, 92.0]")
        if self.dashboards_sein_stage not in DSH_SEARCH_INDEXER_STATES:
            dsh_sein_chart__issues.append(f"DSH-sein-03: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_chart__issues) == 0, dsh_sein_chart__issues


class DashboardsSearchIndexerChartSeriesProcessor:
    """Full-Text Search Indexer processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 92
    DSH_CHART_SERIES_FACTOR = 1.63

    def __init__(self):
        self._dsh_sein_chart__registry: Dict[str, DashboardsSearchIndexerChartSeriesRecord] = {}
        self._dsh_sein_chart__audit: List[str] = []

    def upsert_chart_series_sein(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsSearchIndexerChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in search_indexer."""
        dsh_sein_chart__rec = DashboardsSearchIndexerChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_sein_stage=stage,
            cache_hit_pct_sein=float(value),
        )
        self._dsh_sein_chart__registry[rec_id] = dsh_sein_chart__rec
        self._dsh_sein_chart__audit.append(f"DSH:sein:ChartSeries:{rec_id}={value:.2f}")
        return dsh_sein_chart__rec

    def quantiles_chart_series_band(self, dsh_sein_chart__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ChartSeries cache_hit_pct."""
        if not dsh_sein_chart__values:
            return {"entity": "ChartSeries", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_sein_chart__sorted = sorted(round(v * self.DSH_CHART_SERIES_FACTOR + 1.0, 4) for v in dsh_sein_chart__values)
        dsh_sein_chart__k = len(dsh_sein_chart__sorted) - 1
        dsh_sein_chart__p25 = dsh_sein_chart__sorted[int(0.25 * dsh_sein_chart__k)]
        dsh_sein_chart__p50 = dsh_sein_chart__sorted[int(0.50 * dsh_sein_chart__k)]
        dsh_sein_chart__p90 = dsh_sein_chart__sorted[int(0.90 * dsh_sein_chart__k)]
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "p25": dsh_sein_chart__p25,
            "p50": dsh_sein_chart__p50,
            "p90": dsh_sein_chart__p90,
        }

    def filter_chart_series_above_sein(self, min_cache_hit_pct: float = 14.0) -> List[DashboardsSearchIndexerChartSeriesRecord]:
        """Return ChartSeries records in search_indexer where cache_hit_pct_sein >= threshold."""
        return [r for r in self._dsh_sein_chart__registry.values() if r.cache_hit_pct_sein >= min_cache_hit_pct]

    def export_chart_series_snapshot_sein(self) -> str:
        """Serialize ChartSeries search_indexer registry state as JSON snapshot."""
        dsh_sein_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_sein_stage,
                "cache_hit_pct": r.cache_hit_pct_sein,
                "score": r.compute_chart_series_score_sein(),
            }
            for r in self._dsh_sein_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "search_indexer", "entity": "ChartSeries", "rows": dsh_sein_chart__rows}, indent=2)

@dataclass
class DashboardsSearchIndexerPortalLayoutRecord:
    """Full-Text Search Indexer record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_sein_stage: str = "STALE"
    render_fps_sein: float = 19.2
    dsh_sein_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "portal_layout"])
    dsh_sein_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_sein(self, weight: float = 1.8) -> float:
        """Evaluate sein weighted render_fps score for PortalLayout."""
        dsh_sein_portal_raw = (self.render_fps_sein * weight) + 1.2
        dsh_sein_portal_clamped = max(18.0, min(121.0, dsh_sein_portal_raw))
        return round(dsh_sein_portal_clamped, 4)

    def validate_portal_layout_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout search_indexer invariants and render_fps bounds [18.0, 121.0]."""
        dsh_sein_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_sein_portal_issues.append("DSH-sein-04: missing portal_layout_id")
        if self.render_fps_sein < 18.0 or self.render_fps_sein > 121.0:
            dsh_sein_portal_issues.append(f"DSH-sein-04: render_fps={self.render_fps_sein} outside [18.0, 121.0]")
        if self.dashboards_sein_stage not in DSH_SEARCH_INDEXER_STATES:
            dsh_sein_portal_issues.append(f"DSH-sein-04: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_portal_issues) == 0, dsh_sein_portal_issues


class DashboardsSearchIndexerPortalLayoutProcessor:
    """Full-Text Search Indexer processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 121
    DSH_PORTAL_LAYOUT_FACTOR = 1.8

    def __init__(self):
        self._dsh_sein_portal_registry: Dict[str, DashboardsSearchIndexerPortalLayoutRecord] = {}
        self._dsh_sein_portal_audit: List[str] = []

    def upsert_portal_layout_sein(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsSearchIndexerPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in search_indexer."""
        dsh_sein_portal_rec = DashboardsSearchIndexerPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_sein_stage=stage,
            render_fps_sein=float(value),
        )
        self._dsh_sein_portal_registry[rec_id] = dsh_sein_portal_rec
        self._dsh_sein_portal_audit.append(f"DSH:sein:PortalLayout:{rec_id}={value:.2f}")
        return dsh_sein_portal_rec

    def audit_portal_layout_drift(self, dsh_sein_portal_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PortalLayout threshold drift and integrity digest."""
        dsh_sein_portal_breaches = [x for x in dsh_sein_portal_obs if x < 18.0 or x > 121.0]
        dsh_sein_portal_digest_src = f"DSH:sein:PortalLayout:{len(dsh_sein_portal_obs)}:{len(dsh_sein_portal_breaches)}"
        dsh_sein_portal_digest = hashlib.sha256(dsh_sein_portal_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_sein_portal_ratio = round(len(dsh_sein_portal_breaches) / float(len(dsh_sein_portal_obs)), 4) if dsh_sein_portal_obs else 0.0
        return {
            "entity": "PortalLayout",
            "total": len(dsh_sein_portal_obs),
            "breaches": len(dsh_sein_portal_breaches),
            "breach_ratio": dsh_sein_portal_ratio,
            "digest": dsh_sein_portal_digest,
        }

    def filter_portal_layout_above_sein(self, min_render_fps: float = 28.5) -> List[DashboardsSearchIndexerPortalLayoutRecord]:
        """Return PortalLayout records in search_indexer where render_fps_sein >= threshold."""
        return [r for r in self._dsh_sein_portal_registry.values() if r.render_fps_sein >= min_render_fps]

    def export_portal_layout_snapshot_sein(self) -> str:
        """Serialize PortalLayout search_indexer registry state as JSON snapshot."""
        dsh_sein_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_sein_stage,
                "render_fps": r.render_fps_sein,
                "score": r.compute_portal_layout_score_sein(),
            }
            for r in self._dsh_sein_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "search_indexer", "entity": "PortalLayout", "rows": dsh_sein_portal_rows}, indent=2)

@dataclass
class DashboardsSearchIndexerFilterPresetRecord:
    """Full-Text Search Indexer record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_sein_stage: str = "BOUND"
    refresh_ms_sein: float = 5.4
    dsh_sein_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "filter_preset"])
    dsh_sein_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_sein(self, weight: float = 1.12) -> float:
        """Evaluate sein weighted refresh_ms score for FilterPreset."""
        dsh_sein_filter_raw = (self.refresh_ms_sein * weight) + 1.4
        dsh_sein_filter_clamped = max(4.0, min(150.0, dsh_sein_filter_raw))
        return round(dsh_sein_filter_clamped, 4)

    def validate_filter_preset_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset search_indexer invariants and refresh_ms bounds [4.0, 150.0]."""
        dsh_sein_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_sein_filter_issues.append("DSH-sein-05: missing filter_preset_id")
        if self.refresh_ms_sein < 4.0 or self.refresh_ms_sein > 150.0:
            dsh_sein_filter_issues.append(f"DSH-sein-05: refresh_ms={self.refresh_ms_sein} outside [4.0, 150.0]")
        if self.dashboards_sein_stage not in DSH_SEARCH_INDEXER_STATES:
            dsh_sein_filter_issues.append(f"DSH-sein-05: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_filter_issues) == 0, dsh_sein_filter_issues


class DashboardsSearchIndexerFilterPresetProcessor:
    """Full-Text Search Indexer processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 150
    DSH_FILTER_PRESET_FACTOR = 1.12

    def __init__(self):
        self._dsh_sein_filter_registry: Dict[str, DashboardsSearchIndexerFilterPresetRecord] = {}
        self._dsh_sein_filter_audit: List[str] = []

    def upsert_filter_preset_sein(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsSearchIndexerFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in search_indexer."""
        dsh_sein_filter_rec = DashboardsSearchIndexerFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_sein_stage=stage,
            refresh_ms_sein=float(value),
        )
        self._dsh_sein_filter_registry[rec_id] = dsh_sein_filter_rec
        self._dsh_sein_filter_audit.append(f"DSH:sein:FilterPreset:{rec_id}={value:.2f}")
        return dsh_sein_filter_rec

    def entropy_filter_preset_buckets(self, dsh_sein_filter_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for FilterPreset."""
        if not dsh_sein_filter_points:
            return {"entity": "FilterPreset", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        dsh_sein_filter_lo, dsh_sein_filter_hi = min(dsh_sein_filter_points), max(dsh_sein_filter_points)
        dsh_sein_filter_span = (dsh_sein_filter_hi - dsh_sein_filter_lo) or 1.0
        dsh_sein_filter_hist = [0] * bins
        for dsh_sein_filter_p in dsh_sein_filter_points:
            dsh_sein_filter_bi = min(bins - 1, int(((dsh_sein_filter_p - dsh_sein_filter_lo) / dsh_sein_filter_span) * bins))
            dsh_sein_filter_hist[dsh_sein_filter_bi] += 1
        dsh_sein_filter_tot = float(len(dsh_sein_filter_points))
        dsh_sein_filter_ent = -sum((c / dsh_sein_filter_tot) * math.log2(c / dsh_sein_filter_tot) for c in dsh_sein_filter_hist if c > 0)
        return {
            "entity": "FilterPreset",
            "bins": dsh_sein_filter_hist,
            "entropy": round(dsh_sein_filter_ent, 4),
        }

    def filter_filter_preset_above_sein(self, min_refresh_ms: float = 18.0) -> List[DashboardsSearchIndexerFilterPresetRecord]:
        """Return FilterPreset records in search_indexer where refresh_ms_sein >= threshold."""
        return [r for r in self._dsh_sein_filter_registry.values() if r.refresh_ms_sein >= min_refresh_ms]

    def export_filter_preset_snapshot_sein(self) -> str:
        """Serialize FilterPreset search_indexer registry state as JSON snapshot."""
        dsh_sein_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_sein_stage,
                "refresh_ms": r.refresh_ms_sein,
                "score": r.compute_filter_preset_score_sein(),
            }
            for r in self._dsh_sein_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "search_indexer", "entity": "FilterPreset", "rows": dsh_sein_filter_rows}, indent=2)

@dataclass
class DashboardsSearchIndexerRefreshCursorRecord:
    """Full-Text Search Indexer record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_sein_stage: str = "STREAMING"
    series_points_sein: float = 16.6
    dsh_sein_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "refresh_cursor"])
    dsh_sein_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted series_points score for RefreshCursor."""
        dsh_sein_refres_raw = (self.series_points_sein * weight) + 1.6
        dsh_sein_refres_clamped = max(15.0, min(179.0, dsh_sein_refres_raw))
        return round(dsh_sein_refres_clamped, 4)

    def validate_refresh_cursor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor search_indexer invariants and series_points bounds [15.0, 179.0]."""
        dsh_sein_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_sein_refres_issues.append("DSH-sein-06: missing refresh_cursor_id")
        if self.series_points_sein < 15.0 or self.series_points_sein > 179.0:
            dsh_sein_refres_issues.append(f"DSH-sein-06: series_points={self.series_points_sein} outside [15.0, 179.0]")
        if self.dashboards_sein_stage not in DSH_SEARCH_INDEXER_STATES:
            dsh_sein_refres_issues.append(f"DSH-sein-06: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_refres_issues) == 0, dsh_sein_refres_issues


class DashboardsSearchIndexerRefreshCursorProcessor:
    """Full-Text Search Indexer processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 179
    DSH_REFRESH_CURSOR_FACTOR = 1.29

    def __init__(self):
        self._dsh_sein_refres_registry: Dict[str, DashboardsSearchIndexerRefreshCursorRecord] = {}
        self._dsh_sein_refres_audit: List[str] = []

    def upsert_refresh_cursor_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsSearchIndexerRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in search_indexer."""
        dsh_sein_refres_rec = DashboardsSearchIndexerRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_sein_stage=stage,
            series_points_sein=float(value),
        )
        self._dsh_sein_refres_registry[rec_id] = dsh_sein_refres_rec
        self._dsh_sein_refres_audit.append(f"DSH:sein:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_sein_refres_rec

    def evaluate_refresh_cursor_cohort(self, dsh_sein_refres_samples: List[float]) -> Dict[str, Any]:
        """Compute RefreshCursor cohort dispersion and z-score outlier count."""
        if not dsh_sein_refres_samples:
            return {"entity": "RefreshCursor", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_sein_refres_scaled = [round((v * self.DSH_REFRESH_CURSOR_FACTOR) + 1.6, 4) for v in dsh_sein_refres_samples]
        dsh_sein_refres_n = len(dsh_sein_refres_scaled)
        dsh_sein_refres_mean = sum(dsh_sein_refres_scaled) / float(dsh_sein_refres_n)
        dsh_sein_refres_var = sum((x - dsh_sein_refres_mean) ** 2 for x in dsh_sein_refres_scaled) / float(dsh_sein_refres_n)
        dsh_sein_refres_std = math.sqrt(dsh_sein_refres_var) or 1e-6
        dsh_sein_refres_outliers = sum(1 for x in dsh_sein_refres_scaled if abs(x - dsh_sein_refres_mean) > 2.0 * dsh_sein_refres_std)
        return {
            "entity": "RefreshCursor",
            "metric": "series_points",
            "count": dsh_sein_refres_n,
            "mean": round(dsh_sein_refres_mean, 4),
            "std_dev": round(dsh_sein_refres_std, 4),
            "outliers": dsh_sein_refres_outliers,
        }

    def filter_refresh_cursor_above_sein(self, min_series_points: float = 32.5) -> List[DashboardsSearchIndexerRefreshCursorRecord]:
        """Return RefreshCursor records in search_indexer where series_points_sein >= threshold."""
        return [r for r in self._dsh_sein_refres_registry.values() if r.series_points_sein >= min_series_points]

    def export_refresh_cursor_snapshot_sein(self) -> str:
        """Serialize RefreshCursor search_indexer registry state as JSON snapshot."""
        dsh_sein_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_sein_stage,
                "series_points": r.series_points_sein,
                "score": r.compute_refresh_cursor_score_sein(),
            }
            for r in self._dsh_sein_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "search_indexer", "entity": "RefreshCursor", "rows": dsh_sein_refres_rows}, indent=2)
