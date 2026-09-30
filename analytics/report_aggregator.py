"""Enterprise LMS Analytics: Analytical Report Aggregator.

Domain Code: ANL | Module: analytics.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for TelemetryEvent, CohortMetric, and RetentionScore.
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

ANL_REPORT_AGGREGATOR_VERSION = "2.6.3"
ANL_REPORT_AGGREGATOR_SEED = 143
ANL_REPORT_AGGREGATOR_STATES = ('COLLECTED', 'AGGREGATED', 'CALIBRATED', 'ARCHIVED')
ANL_REPORT_AGGREGATOR_METRICS = ('engagement_rate', 'retention_prob', 'active_minutes', 'mastery_delta')


@dataclass
class AnalyticsReportAggregatorDescriptor:
    """Typed descriptor for Analytics TelemetryEvent (ANL)."""
    analytics_uid: str = field(default_factory=lambda: f"ANL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TelemetryEvent"
    lifecycle_state: str = "COLLECTED"
    engagement_rate: float = 0.68
    retention_prob: float = 2.15
    active_minutes: float = 63.0
    mastery_delta: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["analytics", "anl", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_anl(self) -> str:
        """Generate deterministic SHA-256 signature for TelemetryEvent."""
        raw_str = f"{self.analytics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.engagement_rate:.4f}|anl_report_aggregator_143"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_anl_map(self) -> Dict[str, Any]:
        """Convert TelemetryEvent descriptor to canonical dictionary."""
        return {
            "analytics_uid": self.analytics_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "engagement_rate": self.engagement_rate,
            "retention_prob": self.retention_prob,
            "active_minutes": self.active_minutes,
            "mastery_delta": self.mastery_delta,
            "signature": self.signature_anl(),
        }

class AnalyticsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Analytics (ANL)."""

    def __init__(self, capacity: int = 243):
        self.capacity = capacity
        self._analytics_report_aggregator_items: Dict[str, AnalyticsReportAggregatorDescriptor] = {}
        self._analytics_report_aggregator_events: List[str] = []

    def register_telemetry_event_anl(self, item: AnalyticsReportAggregatorDescriptor) -> AnalyticsReportAggregatorDescriptor:
        """Register TelemetryEvent descriptor inside Analytics report_aggregator."""
        uid = item.analytics_uid
        self._analytics_report_aggregator_items[uid] = item
        self._analytics_report_aggregator_events.append(f"ANL:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_cohort_metric_anl(self) -> Dict[str, Any]:
        """Summarize engagement_rate and retention_prob across registered CohortMetric records."""
        items = list(self._analytics_report_aggregator_items.values())
        if not items:
            return {"domain": "analytics", "archetype": "report_aggregator", "count": 0, "engagement_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "engagement_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retention_prob", 0.0) for it in items) / len(items)
        return {
            "domain": "analytics",
            "archetype": "report_aggregator",
            "count": len(items),
            "engagement_rate_avg": round(avg_m0, 4),
            "retention_prob_avg": round(avg_m1, 4),
        }

@dataclass
class AnalyticsReportAggregatorTelemetryEventRecord:
    """Analytical Report Aggregator record for TelemetryEvent in Analytics (ANL)."""
    telemetry_event_id: str
    analytics_reag_stage: str = "COLLECTED"
    engagement_rate_reag: float = 19.6
    anl_reag_teleme_tags: List[str] = field(default_factory=lambda: ["ANL", "reag", "telemetry_event"])
    anl_reag_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_event_score_reag(self, weight: float = 1.58) -> float:
        """Evaluate reag weighted engagement_rate score for TelemetryEvent."""
        anl_reag_teleme_raw = (self.engagement_rate_reag * weight) + 0.6
        anl_reag_teleme_clamped = max(19.0, min(193.0, anl_reag_teleme_raw))
        return round(anl_reag_teleme_clamped, 4)

    def validate_telemetry_event_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryEvent report_aggregator invariants and engagement_rate bounds [19.0, 193.0]."""
        anl_reag_teleme_issues: List[str] = []
        if not self.telemetry_event_id:
            anl_reag_teleme_issues.append("ANL-reag-01: missing telemetry_event_id")
        if self.engagement_rate_reag < 19.0 or self.engagement_rate_reag > 193.0:
            anl_reag_teleme_issues.append(f"ANL-reag-01: engagement_rate={self.engagement_rate_reag} outside [19.0, 193.0]")
        if self.analytics_reag_stage not in ANL_REPORT_AGGREGATOR_STATES:
            anl_reag_teleme_issues.append(f"ANL-reag-01: invalid stage {self.analytics_reag_stage}")
        return len(anl_reag_teleme_issues) == 0, anl_reag_teleme_issues


class AnalyticsReportAggregatorTelemetryEventProcessor:
    """Analytical Report Aggregator processor for TelemetryEvent within Analytics (ANL)."""

    ANL_TELEMETRY_EVENT_LIMIT = 193
    ANL_TELEMETRY_EVENT_FACTOR = 1.58

    def __init__(self):
        self._anl_reag_teleme_registry: Dict[str, AnalyticsReportAggregatorTelemetryEventRecord] = {}
        self._anl_reag_teleme_audit: List[str] = []

    def upsert_telemetry_event_reag(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsReportAggregatorTelemetryEventRecord:
        """Create or update TelemetryEvent record with engagement_rate in report_aggregator."""
        anl_reag_teleme_rec = AnalyticsReportAggregatorTelemetryEventRecord(
            telemetry_event_id=rec_id,
            analytics_reag_stage=stage,
            engagement_rate_reag=float(value),
        )
        self._anl_reag_teleme_registry[rec_id] = anl_reag_teleme_rec
        self._anl_reag_teleme_audit.append(f"ANL:reag:TelemetryEvent:{rec_id}={value:.2f}")
        return anl_reag_teleme_rec

    def smooth_telemetry_event_series(self, anl_reag_teleme_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over TelemetryEvent engagement_rate time series."""
        if not anl_reag_teleme_series:
            return {"entity": "TelemetryEvent", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        anl_reag_teleme_ema = anl_reag_teleme_series[0] * self.ANL_TELEMETRY_EVENT_FACTOR
        anl_reag_teleme_prev = anl_reag_teleme_ema
        for anl_reag_teleme_pt in anl_reag_teleme_series[1:]:
            anl_reag_teleme_prev = anl_reag_teleme_ema
            anl_reag_teleme_adj = (anl_reag_teleme_pt * self.ANL_TELEMETRY_EVENT_FACTOR) + 0.6
            anl_reag_teleme_ema = (alpha * anl_reag_teleme_adj) + ((1.0 - alpha) * anl_reag_teleme_ema)
        return {
            "entity": "TelemetryEvent",
            "metric": "engagement_rate",
            "ema": round(anl_reag_teleme_ema, 4),
            "slope": round(anl_reag_teleme_ema - anl_reag_teleme_prev, 4),
        }

    def filter_telemetry_event_above_reag(self, min_engagement_rate: float = 19.0) -> List[AnalyticsReportAggregatorTelemetryEventRecord]:
        """Return TelemetryEvent records in report_aggregator where engagement_rate_reag >= threshold."""
        return [r for r in self._anl_reag_teleme_registry.values() if r.engagement_rate_reag >= min_engagement_rate]

    def export_telemetry_event_snapshot_reag(self) -> str:
        """Serialize TelemetryEvent report_aggregator registry state as JSON snapshot."""
        anl_reag_teleme_rows = [
            {
                "id": r.telemetry_event_id,
                "stage": r.analytics_reag_stage,
                "engagement_rate": r.engagement_rate_reag,
                "score": r.compute_telemetry_event_score_reag(),
            }
            for r in self._anl_reag_teleme_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "report_aggregator", "entity": "TelemetryEvent", "rows": anl_reag_teleme_rows}, indent=2)

@dataclass
class AnalyticsReportAggregatorCohortMetricRecord:
    """Analytical Report Aggregator record for CohortMetric in Analytics (ANL)."""
    cohort_metric_id: str
    analytics_reag_stage: str = "AGGREGATED"
    retention_prob_reag: float = 5.8
    anl_reag_cohort_tags: List[str] = field(default_factory=lambda: ["ANL", "reag", "cohort_metric"])
    anl_reag_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_metric_score_reag(self, weight: float = 1.75) -> float:
        """Evaluate reag weighted retention_prob score for CohortMetric."""
        anl_reag_cohort_raw = (self.retention_prob_reag * weight) + 0.8
        anl_reag_cohort_clamped = max(5.0, min(72.0, anl_reag_cohort_raw))
        return round(anl_reag_cohort_clamped, 4)

    def validate_cohort_metric_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CohortMetric report_aggregator invariants and retention_prob bounds [5.0, 72.0]."""
        anl_reag_cohort_issues: List[str] = []
        if not self.cohort_metric_id:
            anl_reag_cohort_issues.append("ANL-reag-02: missing cohort_metric_id")
        if self.retention_prob_reag < 5.0 or self.retention_prob_reag > 72.0:
            anl_reag_cohort_issues.append(f"ANL-reag-02: retention_prob={self.retention_prob_reag} outside [5.0, 72.0]")
        if self.analytics_reag_stage not in ANL_REPORT_AGGREGATOR_STATES:
            anl_reag_cohort_issues.append(f"ANL-reag-02: invalid stage {self.analytics_reag_stage}")
        return len(anl_reag_cohort_issues) == 0, anl_reag_cohort_issues


class AnalyticsReportAggregatorCohortMetricProcessor:
    """Analytical Report Aggregator processor for CohortMetric within Analytics (ANL)."""

    ANL_COHORT_METRIC_LIMIT = 72
    ANL_COHORT_METRIC_FACTOR = 1.75

    def __init__(self):
        self._anl_reag_cohort_registry: Dict[str, AnalyticsReportAggregatorCohortMetricRecord] = {}
        self._anl_reag_cohort_audit: List[str] = []

    def upsert_cohort_metric_reag(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsReportAggregatorCohortMetricRecord:
        """Create or update CohortMetric record with retention_prob in report_aggregator."""
        anl_reag_cohort_rec = AnalyticsReportAggregatorCohortMetricRecord(
            cohort_metric_id=rec_id,
            analytics_reag_stage=stage,
            retention_prob_reag=float(value),
        )
        self._anl_reag_cohort_registry[rec_id] = anl_reag_cohort_rec
        self._anl_reag_cohort_audit.append(f"ANL:reag:CohortMetric:{rec_id}={value:.2f}")
        return anl_reag_cohort_rec

    def quantiles_cohort_metric_band(self, anl_reag_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortMetric retention_prob."""
        if not anl_reag_cohort_values:
            return {"entity": "CohortMetric", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_reag_cohort_sorted = sorted(round(v * self.ANL_COHORT_METRIC_FACTOR + 0.8, 4) for v in anl_reag_cohort_values)
        anl_reag_cohort_k = len(anl_reag_cohort_sorted) - 1
        anl_reag_cohort_p25 = anl_reag_cohort_sorted[int(0.25 * anl_reag_cohort_k)]
        anl_reag_cohort_p50 = anl_reag_cohort_sorted[int(0.50 * anl_reag_cohort_k)]
        anl_reag_cohort_p90 = anl_reag_cohort_sorted[int(0.90 * anl_reag_cohort_k)]
        return {
            "entity": "CohortMetric",
            "metric": "retention_prob",
            "p25": anl_reag_cohort_p25,
            "p50": anl_reag_cohort_p50,
            "p90": anl_reag_cohort_p90,
        }

    def filter_cohort_metric_above_reag(self, min_retention_prob: float = 8.5) -> List[AnalyticsReportAggregatorCohortMetricRecord]:
        """Return CohortMetric records in report_aggregator where retention_prob_reag >= threshold."""
        return [r for r in self._anl_reag_cohort_registry.values() if r.retention_prob_reag >= min_retention_prob]

    def export_cohort_metric_snapshot_reag(self) -> str:
        """Serialize CohortMetric report_aggregator registry state as JSON snapshot."""
        anl_reag_cohort_rows = [
            {
                "id": r.cohort_metric_id,
                "stage": r.analytics_reag_stage,
                "retention_prob": r.retention_prob_reag,
                "score": r.compute_cohort_metric_score_reag(),
            }
            for r in self._anl_reag_cohort_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "report_aggregator", "entity": "CohortMetric", "rows": anl_reag_cohort_rows}, indent=2)

@dataclass
class AnalyticsReportAggregatorRetentionScoreRecord:
    """Analytical Report Aggregator record for RetentionScore in Analytics (ANL)."""
    retention_score_id: str
    analytics_reag_stage: str = "CALIBRATED"
    active_minutes_reag: float = 17.0
    anl_reag_retent_tags: List[str] = field(default_factory=lambda: ["ANL", "reag", "retention_score"])
    anl_reag_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_score_score_reag(self, weight: float = 1.07) -> float:
        """Evaluate reag weighted active_minutes score for RetentionScore."""
        anl_reag_retent_raw = (self.active_minutes_reag * weight) + 1.0
        anl_reag_retent_clamped = max(16.0, min(101.0, anl_reag_retent_raw))
        return round(anl_reag_retent_clamped, 4)

    def validate_retention_score_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RetentionScore report_aggregator invariants and active_minutes bounds [16.0, 101.0]."""
        anl_reag_retent_issues: List[str] = []
        if not self.retention_score_id:
            anl_reag_retent_issues.append("ANL-reag-03: missing retention_score_id")
        if self.active_minutes_reag < 16.0 or self.active_minutes_reag > 101.0:
            anl_reag_retent_issues.append(f"ANL-reag-03: active_minutes={self.active_minutes_reag} outside [16.0, 101.0]")
        if self.analytics_reag_stage not in ANL_REPORT_AGGREGATOR_STATES:
            anl_reag_retent_issues.append(f"ANL-reag-03: invalid stage {self.analytics_reag_stage}")
        return len(anl_reag_retent_issues) == 0, anl_reag_retent_issues


class AnalyticsReportAggregatorRetentionScoreProcessor:
    """Analytical Report Aggregator processor for RetentionScore within Analytics (ANL)."""

    ANL_RETENTION_SCORE_LIMIT = 101
    ANL_RETENTION_SCORE_FACTOR = 1.07

    def __init__(self):
        self._anl_reag_retent_registry: Dict[str, AnalyticsReportAggregatorRetentionScoreRecord] = {}
        self._anl_reag_retent_audit: List[str] = []

    def upsert_retention_score_reag(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> AnalyticsReportAggregatorRetentionScoreRecord:
        """Create or update RetentionScore record with active_minutes in report_aggregator."""
        anl_reag_retent_rec = AnalyticsReportAggregatorRetentionScoreRecord(
            retention_score_id=rec_id,
            analytics_reag_stage=stage,
            active_minutes_reag=float(value),
        )
        self._anl_reag_retent_registry[rec_id] = anl_reag_retent_rec
        self._anl_reag_retent_audit.append(f"ANL:reag:RetentionScore:{rec_id}={value:.2f}")
        return anl_reag_retent_rec

    def audit_retention_score_drift(self, anl_reag_retent_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RetentionScore threshold drift and integrity digest."""
        anl_reag_retent_breaches = [x for x in anl_reag_retent_obs if x < 16.0 or x > 101.0]
        anl_reag_retent_digest_src = f"ANL:reag:RetentionScore:{len(anl_reag_retent_obs)}:{len(anl_reag_retent_breaches)}"
        anl_reag_retent_digest = hashlib.sha256(anl_reag_retent_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_reag_retent_ratio = round(len(anl_reag_retent_breaches) / float(len(anl_reag_retent_obs)), 4) if anl_reag_retent_obs else 0.0
        return {
            "entity": "RetentionScore",
            "total": len(anl_reag_retent_obs),
            "breaches": len(anl_reag_retent_breaches),
            "breach_ratio": anl_reag_retent_ratio,
            "digest": anl_reag_retent_digest,
        }

    def filter_retention_score_above_reag(self, min_active_minutes: float = 23.0) -> List[AnalyticsReportAggregatorRetentionScoreRecord]:
        """Return RetentionScore records in report_aggregator where active_minutes_reag >= threshold."""
        return [r for r in self._anl_reag_retent_registry.values() if r.active_minutes_reag >= min_active_minutes]

    def export_retention_score_snapshot_reag(self) -> str:
        """Serialize RetentionScore report_aggregator registry state as JSON snapshot."""
        anl_reag_retent_rows = [
            {
                "id": r.retention_score_id,
                "stage": r.analytics_reag_stage,
                "active_minutes": r.active_minutes_reag,
                "score": r.compute_retention_score_score_reag(),
            }
            for r in self._anl_reag_retent_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "report_aggregator", "entity": "RetentionScore", "rows": anl_reag_retent_rows}, indent=2)

@dataclass
class AnalyticsReportAggregatorEngagementIndexRecord:
    """Analytical Report Aggregator record for EngagementIndex in Analytics (ANL)."""
    engagement_index_id: str
    analytics_reag_stage: str = "ARCHIVED"
    mastery_delta_reag: float = 3.2
    anl_reag_engage_tags: List[str] = field(default_factory=lambda: ["ANL", "reag", "engagement_index"])
    anl_reag_engage_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_engagement_index_score_reag(self, weight: float = 1.24) -> float:
        """Evaluate reag weighted mastery_delta score for EngagementIndex."""
        anl_reag_engage_raw = (self.mastery_delta_reag * weight) + 1.2
        anl_reag_engage_clamped = max(2.0, min(130.0, anl_reag_engage_raw))
        return round(anl_reag_engage_clamped, 4)

    def validate_engagement_index_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify EngagementIndex report_aggregator invariants and mastery_delta bounds [2.0, 130.0]."""
        anl_reag_engage_issues: List[str] = []
        if not self.engagement_index_id:
            anl_reag_engage_issues.append("ANL-reag-04: missing engagement_index_id")
        if self.mastery_delta_reag < 2.0 or self.mastery_delta_reag > 130.0:
            anl_reag_engage_issues.append(f"ANL-reag-04: mastery_delta={self.mastery_delta_reag} outside [2.0, 130.0]")
        if self.analytics_reag_stage not in ANL_REPORT_AGGREGATOR_STATES:
            anl_reag_engage_issues.append(f"ANL-reag-04: invalid stage {self.analytics_reag_stage}")
        return len(anl_reag_engage_issues) == 0, anl_reag_engage_issues


class AnalyticsReportAggregatorEngagementIndexProcessor:
    """Analytical Report Aggregator processor for EngagementIndex within Analytics (ANL)."""

    ANL_ENGAGEMENT_INDEX_LIMIT = 130
    ANL_ENGAGEMENT_INDEX_FACTOR = 1.24

    def __init__(self):
        self._anl_reag_engage_registry: Dict[str, AnalyticsReportAggregatorEngagementIndexRecord] = {}
        self._anl_reag_engage_audit: List[str] = []

    def upsert_engagement_index_reag(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> AnalyticsReportAggregatorEngagementIndexRecord:
        """Create or update EngagementIndex record with mastery_delta in report_aggregator."""
        anl_reag_engage_rec = AnalyticsReportAggregatorEngagementIndexRecord(
            engagement_index_id=rec_id,
            analytics_reag_stage=stage,
            mastery_delta_reag=float(value),
        )
        self._anl_reag_engage_registry[rec_id] = anl_reag_engage_rec
        self._anl_reag_engage_audit.append(f"ANL:reag:EngagementIndex:{rec_id}={value:.2f}")
        return anl_reag_engage_rec

    def entropy_engagement_index_buckets(self, anl_reag_engage_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for EngagementIndex."""
        if not anl_reag_engage_points:
            return {"entity": "EngagementIndex", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        anl_reag_engage_lo, anl_reag_engage_hi = min(anl_reag_engage_points), max(anl_reag_engage_points)
        anl_reag_engage_span = (anl_reag_engage_hi - anl_reag_engage_lo) or 1.0
        anl_reag_engage_hist = [0] * bins
        for anl_reag_engage_p in anl_reag_engage_points:
            anl_reag_engage_bi = min(bins - 1, int(((anl_reag_engage_p - anl_reag_engage_lo) / anl_reag_engage_span) * bins))
            anl_reag_engage_hist[anl_reag_engage_bi] += 1
        anl_reag_engage_tot = float(len(anl_reag_engage_points))
        anl_reag_engage_ent = -sum((c / anl_reag_engage_tot) * math.log2(c / anl_reag_engage_tot) for c in anl_reag_engage_hist if c > 0)
        return {
            "entity": "EngagementIndex",
            "bins": anl_reag_engage_hist,
            "entropy": round(anl_reag_engage_ent, 4),
        }

    def filter_engagement_index_above_reag(self, min_mastery_delta: float = 12.5) -> List[AnalyticsReportAggregatorEngagementIndexRecord]:
        """Return EngagementIndex records in report_aggregator where mastery_delta_reag >= threshold."""
        return [r for r in self._anl_reag_engage_registry.values() if r.mastery_delta_reag >= min_mastery_delta]

    def export_engagement_index_snapshot_reag(self) -> str:
        """Serialize EngagementIndex report_aggregator registry state as JSON snapshot."""
        anl_reag_engage_rows = [
            {
                "id": r.engagement_index_id,
                "stage": r.analytics_reag_stage,
                "mastery_delta": r.mastery_delta_reag,
                "score": r.compute_engagement_index_score_reag(),
            }
            for r in self._anl_reag_engage_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "report_aggregator", "entity": "EngagementIndex", "rows": anl_reag_engage_rows}, indent=2)

@dataclass
class AnalyticsReportAggregatorDropoutRiskRecord:
    """Analytical Report Aggregator record for DropoutRisk in Analytics (ANL)."""
    dropout_risk_id: str
    analytics_reag_stage: str = "COLLECTED"
    engagement_rate_reag: float = 14.4
    anl_reag_dropou_tags: List[str] = field(default_factory=lambda: ["ANL", "reag", "dropout_risk"])
    anl_reag_dropou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dropout_risk_score_reag(self, weight: float = 1.41) -> float:
        """Evaluate reag weighted engagement_rate score for DropoutRisk."""
        anl_reag_dropou_raw = (self.engagement_rate_reag * weight) + 1.4
        anl_reag_dropou_clamped = max(13.0, min(159.0, anl_reag_dropou_raw))
        return round(anl_reag_dropou_clamped, 4)

    def validate_dropout_risk_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DropoutRisk report_aggregator invariants and engagement_rate bounds [13.0, 159.0]."""
        anl_reag_dropou_issues: List[str] = []
        if not self.dropout_risk_id:
            anl_reag_dropou_issues.append("ANL-reag-05: missing dropout_risk_id")
        if self.engagement_rate_reag < 13.0 or self.engagement_rate_reag > 159.0:
            anl_reag_dropou_issues.append(f"ANL-reag-05: engagement_rate={self.engagement_rate_reag} outside [13.0, 159.0]")
        if self.analytics_reag_stage not in ANL_REPORT_AGGREGATOR_STATES:
            anl_reag_dropou_issues.append(f"ANL-reag-05: invalid stage {self.analytics_reag_stage}")
        return len(anl_reag_dropou_issues) == 0, anl_reag_dropou_issues


class AnalyticsReportAggregatorDropoutRiskProcessor:
    """Analytical Report Aggregator processor for DropoutRisk within Analytics (ANL)."""

    ANL_DROPOUT_RISK_LIMIT = 159
    ANL_DROPOUT_RISK_FACTOR = 1.41

    def __init__(self):
        self._anl_reag_dropou_registry: Dict[str, AnalyticsReportAggregatorDropoutRiskRecord] = {}
        self._anl_reag_dropou_audit: List[str] = []

    def upsert_dropout_risk_reag(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsReportAggregatorDropoutRiskRecord:
        """Create or update DropoutRisk record with engagement_rate in report_aggregator."""
        anl_reag_dropou_rec = AnalyticsReportAggregatorDropoutRiskRecord(
            dropout_risk_id=rec_id,
            analytics_reag_stage=stage,
            engagement_rate_reag=float(value),
        )
        self._anl_reag_dropou_registry[rec_id] = anl_reag_dropou_rec
        self._anl_reag_dropou_audit.append(f"ANL:reag:DropoutRisk:{rec_id}={value:.2f}")
        return anl_reag_dropou_rec

    def evaluate_dropout_risk_cohort(self, anl_reag_dropou_samples: List[float]) -> Dict[str, Any]:
        """Compute DropoutRisk cohort dispersion and z-score outlier count."""
        if not anl_reag_dropou_samples:
            return {"entity": "DropoutRisk", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        anl_reag_dropou_scaled = [round((v * self.ANL_DROPOUT_RISK_FACTOR) + 1.4, 4) for v in anl_reag_dropou_samples]
        anl_reag_dropou_n = len(anl_reag_dropou_scaled)
        anl_reag_dropou_mean = sum(anl_reag_dropou_scaled) / float(anl_reag_dropou_n)
        anl_reag_dropou_var = sum((x - anl_reag_dropou_mean) ** 2 for x in anl_reag_dropou_scaled) / float(anl_reag_dropou_n)
        anl_reag_dropou_std = math.sqrt(anl_reag_dropou_var) or 1e-6
        anl_reag_dropou_outliers = sum(1 for x in anl_reag_dropou_scaled if abs(x - anl_reag_dropou_mean) > 2.0 * anl_reag_dropou_std)
        return {
            "entity": "DropoutRisk",
            "metric": "engagement_rate",
            "count": anl_reag_dropou_n,
            "mean": round(anl_reag_dropou_mean, 4),
            "std_dev": round(anl_reag_dropou_std, 4),
            "outliers": anl_reag_dropou_outliers,
        }

    def filter_dropout_risk_above_reag(self, min_engagement_rate: float = 27.0) -> List[AnalyticsReportAggregatorDropoutRiskRecord]:
        """Return DropoutRisk records in report_aggregator where engagement_rate_reag >= threshold."""
        return [r for r in self._anl_reag_dropou_registry.values() if r.engagement_rate_reag >= min_engagement_rate]

    def export_dropout_risk_snapshot_reag(self) -> str:
        """Serialize DropoutRisk report_aggregator registry state as JSON snapshot."""
        anl_reag_dropou_rows = [
            {
                "id": r.dropout_risk_id,
                "stage": r.analytics_reag_stage,
                "engagement_rate": r.engagement_rate_reag,
                "score": r.compute_dropout_risk_score_reag(),
            }
            for r in self._anl_reag_dropou_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "report_aggregator", "entity": "DropoutRisk", "rows": anl_reag_dropou_rows}, indent=2)

@dataclass
class AnalyticsReportAggregatorMasteryTrendRecord:
    """Analytical Report Aggregator record for MasteryTrend in Analytics (ANL)."""
    mastery_trend_id: str
    analytics_reag_stage: str = "AGGREGATED"
    retention_prob_reag: float = 25.6
    anl_reag_master_tags: List[str] = field(default_factory=lambda: ["ANL", "reag", "mastery_trend"])
    anl_reag_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_trend_score_reag(self, weight: float = 1.58) -> float:
        """Evaluate reag weighted retention_prob score for MasteryTrend."""
        anl_reag_master_raw = (self.retention_prob_reag * weight) + 1.6
        anl_reag_master_clamped = max(24.0, min(188.0, anl_reag_master_raw))
        return round(anl_reag_master_clamped, 4)

    def validate_mastery_trend_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MasteryTrend report_aggregator invariants and retention_prob bounds [24.0, 188.0]."""
        anl_reag_master_issues: List[str] = []
        if not self.mastery_trend_id:
            anl_reag_master_issues.append("ANL-reag-06: missing mastery_trend_id")
        if self.retention_prob_reag < 24.0 or self.retention_prob_reag > 188.0:
            anl_reag_master_issues.append(f"ANL-reag-06: retention_prob={self.retention_prob_reag} outside [24.0, 188.0]")
        if self.analytics_reag_stage not in ANL_REPORT_AGGREGATOR_STATES:
            anl_reag_master_issues.append(f"ANL-reag-06: invalid stage {self.analytics_reag_stage}")
        return len(anl_reag_master_issues) == 0, anl_reag_master_issues


class AnalyticsReportAggregatorMasteryTrendProcessor:
    """Analytical Report Aggregator processor for MasteryTrend within Analytics (ANL)."""

    ANL_MASTERY_TREND_LIMIT = 188
    ANL_MASTERY_TREND_FACTOR = 1.58

    def __init__(self):
        self._anl_reag_master_registry: Dict[str, AnalyticsReportAggregatorMasteryTrendRecord] = {}
        self._anl_reag_master_audit: List[str] = []

    def upsert_mastery_trend_reag(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsReportAggregatorMasteryTrendRecord:
        """Create or update MasteryTrend record with retention_prob in report_aggregator."""
        anl_reag_master_rec = AnalyticsReportAggregatorMasteryTrendRecord(
            mastery_trend_id=rec_id,
            analytics_reag_stage=stage,
            retention_prob_reag=float(value),
        )
        self._anl_reag_master_registry[rec_id] = anl_reag_master_rec
        self._anl_reag_master_audit.append(f"ANL:reag:MasteryTrend:{rec_id}={value:.2f}")
        return anl_reag_master_rec

    def smooth_mastery_trend_series(self, anl_reag_master_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over MasteryTrend retention_prob time series."""
        if not anl_reag_master_series:
            return {"entity": "MasteryTrend", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        anl_reag_master_ema = anl_reag_master_series[0] * self.ANL_MASTERY_TREND_FACTOR
        anl_reag_master_prev = anl_reag_master_ema
        for anl_reag_master_pt in anl_reag_master_series[1:]:
            anl_reag_master_prev = anl_reag_master_ema
            anl_reag_master_adj = (anl_reag_master_pt * self.ANL_MASTERY_TREND_FACTOR) + 1.6
            anl_reag_master_ema = (alpha * anl_reag_master_adj) + ((1.0 - alpha) * anl_reag_master_ema)
        return {
            "entity": "MasteryTrend",
            "metric": "retention_prob",
            "ema": round(anl_reag_master_ema, 4),
            "slope": round(anl_reag_master_ema - anl_reag_master_prev, 4),
        }

    def filter_mastery_trend_above_reag(self, min_retention_prob: float = 41.5) -> List[AnalyticsReportAggregatorMasteryTrendRecord]:
        """Return MasteryTrend records in report_aggregator where retention_prob_reag >= threshold."""
        return [r for r in self._anl_reag_master_registry.values() if r.retention_prob_reag >= min_retention_prob]

    def export_mastery_trend_snapshot_reag(self) -> str:
        """Serialize MasteryTrend report_aggregator registry state as JSON snapshot."""
        anl_reag_master_rows = [
            {
                "id": r.mastery_trend_id,
                "stage": r.analytics_reag_stage,
                "retention_prob": r.retention_prob_reag,
                "score": r.compute_mastery_trend_score_reag(),
            }
            for r in self._anl_reag_master_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "report_aggregator", "entity": "MasteryTrend", "rows": anl_reag_master_rows}, indent=2)
