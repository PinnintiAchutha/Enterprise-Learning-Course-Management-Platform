"""Enterprise LMS Analytics: REST API Endpoint Controller.

Domain Code: ANL | Module: analytics.rest_controller
Implements request validation, route dispatch, and structured response envelopes for TelemetryEvent, CohortMetric, and RetentionScore.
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

ANL_REST_CONTROLLER_VERSION = "2.6.4"
ANL_REST_CONTROLLER_SEED = 164
ANL_REST_CONTROLLER_STATES = ('COLLECTED', 'AGGREGATED', 'CALIBRATED', 'ARCHIVED')
ANL_REST_CONTROLLER_METRICS = ('engagement_rate', 'retention_prob', 'active_minutes', 'mastery_delta')


@dataclass
class AnalyticsRestControllerDescriptor:
    """Typed descriptor for Analytics TelemetryEvent (ANL)."""
    analytics_uid: str = field(default_factory=lambda: f"ANL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TelemetryEvent"
    lifecycle_state: str = "COLLECTED"
    engagement_rate: float = 0.39
    retention_prob: float = 1.7
    active_minutes: float = 84.0
    mastery_delta: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["analytics", "anl", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_anl(self) -> str:
        """Generate deterministic SHA-256 signature for TelemetryEvent."""
        raw_str = f"{self.analytics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.engagement_rate:.4f}|anl_rest_controller_164"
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

class AnalyticsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Analytics (ANL)."""

    def __init__(self, capacity: int = 264):
        self.capacity = capacity
        self._analytics_rest_controller_items: Dict[str, AnalyticsRestControllerDescriptor] = {}
        self._analytics_rest_controller_events: List[str] = []

    def register_telemetry_event_anl(self, item: AnalyticsRestControllerDescriptor) -> AnalyticsRestControllerDescriptor:
        """Register TelemetryEvent descriptor inside Analytics rest_controller."""
        uid = item.analytics_uid
        self._analytics_rest_controller_items[uid] = item
        self._analytics_rest_controller_events.append(f"ANL:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_cohort_metric_anl(self) -> Dict[str, Any]:
        """Summarize engagement_rate and retention_prob across registered CohortMetric records."""
        items = list(self._analytics_rest_controller_items.values())
        if not items:
            return {"domain": "analytics", "archetype": "rest_controller", "count": 0, "engagement_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "engagement_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retention_prob", 0.0) for it in items) / len(items)
        return {
            "domain": "analytics",
            "archetype": "rest_controller",
            "count": len(items),
            "engagement_rate_avg": round(avg_m0, 4),
            "retention_prob_avg": round(avg_m1, 4),
        }

@dataclass
class AnalyticsRestControllerTelemetryEventRecord:
    """REST API Endpoint Controller record for TelemetryEvent in Analytics (ANL)."""
    telemetry_event_id: str
    analytics_reco_stage: str = "COLLECTED"
    engagement_rate_reco: float = 17.2
    anl_reco_teleme_tags: List[str] = field(default_factory=lambda: ["ANL", "reco", "telemetry_event"])
    anl_reco_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_event_score_reco(self, weight: float = 1.79) -> float:
        """Evaluate reco weighted engagement_rate score for TelemetryEvent."""
        anl_reco_teleme_raw = (self.engagement_rate_reco * weight) + 2.2
        anl_reco_teleme_clamped = max(15.0, min(64.0, anl_reco_teleme_raw))
        return round(anl_reco_teleme_clamped, 4)

    def validate_telemetry_event_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryEvent rest_controller invariants and engagement_rate bounds [15.0, 64.0]."""
        anl_reco_teleme_issues: List[str] = []
        if not self.telemetry_event_id:
            anl_reco_teleme_issues.append("ANL-reco-01: missing telemetry_event_id")
        if self.engagement_rate_reco < 15.0 or self.engagement_rate_reco > 64.0:
            anl_reco_teleme_issues.append(f"ANL-reco-01: engagement_rate={self.engagement_rate_reco} outside [15.0, 64.0]")
        if self.analytics_reco_stage not in ANL_REST_CONTROLLER_STATES:
            anl_reco_teleme_issues.append(f"ANL-reco-01: invalid stage {self.analytics_reco_stage}")
        return len(anl_reco_teleme_issues) == 0, anl_reco_teleme_issues


class AnalyticsRestControllerTelemetryEventProcessor:
    """REST API Endpoint Controller processor for TelemetryEvent within Analytics (ANL)."""

    ANL_TELEMETRY_EVENT_LIMIT = 64
    ANL_TELEMETRY_EVENT_FACTOR = 1.79

    def __init__(self):
        self._anl_reco_teleme_registry: Dict[str, AnalyticsRestControllerTelemetryEventRecord] = {}
        self._anl_reco_teleme_audit: List[str] = []

    def upsert_telemetry_event_reco(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsRestControllerTelemetryEventRecord:
        """Create or update TelemetryEvent record with engagement_rate in rest_controller."""
        anl_reco_teleme_rec = AnalyticsRestControllerTelemetryEventRecord(
            telemetry_event_id=rec_id,
            analytics_reco_stage=stage,
            engagement_rate_reco=float(value),
        )
        self._anl_reco_teleme_registry[rec_id] = anl_reco_teleme_rec
        self._anl_reco_teleme_audit.append(f"ANL:reco:TelemetryEvent:{rec_id}={value:.2f}")
        return anl_reco_teleme_rec

    def entropy_telemetry_event_buckets(self, anl_reco_teleme_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TelemetryEvent."""
        if not anl_reco_teleme_points:
            return {"entity": "TelemetryEvent", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        anl_reco_teleme_lo, anl_reco_teleme_hi = min(anl_reco_teleme_points), max(anl_reco_teleme_points)
        anl_reco_teleme_span = (anl_reco_teleme_hi - anl_reco_teleme_lo) or 1.0
        anl_reco_teleme_hist = [0] * bins
        for anl_reco_teleme_p in anl_reco_teleme_points:
            anl_reco_teleme_bi = min(bins - 1, int(((anl_reco_teleme_p - anl_reco_teleme_lo) / anl_reco_teleme_span) * bins))
            anl_reco_teleme_hist[anl_reco_teleme_bi] += 1
        anl_reco_teleme_tot = float(len(anl_reco_teleme_points))
        anl_reco_teleme_ent = -sum((c / anl_reco_teleme_tot) * math.log2(c / anl_reco_teleme_tot) for c in anl_reco_teleme_hist if c > 0)
        return {
            "entity": "TelemetryEvent",
            "bins": anl_reco_teleme_hist,
            "entropy": round(anl_reco_teleme_ent, 4),
        }

    def filter_telemetry_event_above_reco(self, min_engagement_rate: float = 15.0) -> List[AnalyticsRestControllerTelemetryEventRecord]:
        """Return TelemetryEvent records in rest_controller where engagement_rate_reco >= threshold."""
        return [r for r in self._anl_reco_teleme_registry.values() if r.engagement_rate_reco >= min_engagement_rate]

    def export_telemetry_event_snapshot_reco(self) -> str:
        """Serialize TelemetryEvent rest_controller registry state as JSON snapshot."""
        anl_reco_teleme_rows = [
            {
                "id": r.telemetry_event_id,
                "stage": r.analytics_reco_stage,
                "engagement_rate": r.engagement_rate_reco,
                "score": r.compute_telemetry_event_score_reco(),
            }
            for r in self._anl_reco_teleme_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "rest_controller", "entity": "TelemetryEvent", "rows": anl_reco_teleme_rows}, indent=2)

@dataclass
class AnalyticsRestControllerCohortMetricRecord:
    """REST API Endpoint Controller record for CohortMetric in Analytics (ANL)."""
    cohort_metric_id: str
    analytics_reco_stage: str = "AGGREGATED"
    retention_prob_reco: float = 5.5
    anl_reco_cohort_tags: List[str] = field(default_factory=lambda: ["ANL", "reco", "cohort_metric"])
    anl_reco_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_metric_score_reco(self, weight: float = 1.11) -> float:
        """Evaluate reco weighted retention_prob score for CohortMetric."""
        anl_reco_cohort_raw = (self.retention_prob_reco * weight) + 4.5
        anl_reco_cohort_clamped = max(1.0, min(93.0, anl_reco_cohort_raw))
        return round(anl_reco_cohort_clamped, 4)

    def validate_cohort_metric_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CohortMetric rest_controller invariants and retention_prob bounds [1.0, 93.0]."""
        anl_reco_cohort_issues: List[str] = []
        if not self.cohort_metric_id:
            anl_reco_cohort_issues.append("ANL-reco-02: missing cohort_metric_id")
        if self.retention_prob_reco < 1.0 or self.retention_prob_reco > 93.0:
            anl_reco_cohort_issues.append(f"ANL-reco-02: retention_prob={self.retention_prob_reco} outside [1.0, 93.0]")
        if self.analytics_reco_stage not in ANL_REST_CONTROLLER_STATES:
            anl_reco_cohort_issues.append(f"ANL-reco-02: invalid stage {self.analytics_reco_stage}")
        return len(anl_reco_cohort_issues) == 0, anl_reco_cohort_issues


class AnalyticsRestControllerCohortMetricProcessor:
    """REST API Endpoint Controller processor for CohortMetric within Analytics (ANL)."""

    ANL_COHORT_METRIC_LIMIT = 93
    ANL_COHORT_METRIC_FACTOR = 1.11

    def __init__(self):
        self._anl_reco_cohort_registry: Dict[str, AnalyticsRestControllerCohortMetricRecord] = {}
        self._anl_reco_cohort_audit: List[str] = []

    def upsert_cohort_metric_reco(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsRestControllerCohortMetricRecord:
        """Create or update CohortMetric record with retention_prob in rest_controller."""
        anl_reco_cohort_rec = AnalyticsRestControllerCohortMetricRecord(
            cohort_metric_id=rec_id,
            analytics_reco_stage=stage,
            retention_prob_reco=float(value),
        )
        self._anl_reco_cohort_registry[rec_id] = anl_reco_cohort_rec
        self._anl_reco_cohort_audit.append(f"ANL:reco:CohortMetric:{rec_id}={value:.2f}")
        return anl_reco_cohort_rec

    def evaluate_cohort_metric_cohort(self, anl_reco_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortMetric cohort dispersion and z-score outlier count."""
        if not anl_reco_cohort_samples:
            return {"entity": "CohortMetric", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        anl_reco_cohort_scaled = [round((v * self.ANL_COHORT_METRIC_FACTOR) + 4.5, 4) for v in anl_reco_cohort_samples]
        anl_reco_cohort_n = len(anl_reco_cohort_scaled)
        anl_reco_cohort_mean = sum(anl_reco_cohort_scaled) / float(anl_reco_cohort_n)
        anl_reco_cohort_var = sum((x - anl_reco_cohort_mean) ** 2 for x in anl_reco_cohort_scaled) / float(anl_reco_cohort_n)
        anl_reco_cohort_std = math.sqrt(anl_reco_cohort_var) or 1e-6
        anl_reco_cohort_outliers = sum(1 for x in anl_reco_cohort_scaled if abs(x - anl_reco_cohort_mean) > 2.0 * anl_reco_cohort_std)
        return {
            "entity": "CohortMetric",
            "metric": "retention_prob",
            "count": anl_reco_cohort_n,
            "mean": round(anl_reco_cohort_mean, 4),
            "std_dev": round(anl_reco_cohort_std, 4),
            "outliers": anl_reco_cohort_outliers,
        }

    def filter_cohort_metric_above_reco(self, min_retention_prob: float = 4.5) -> List[AnalyticsRestControllerCohortMetricRecord]:
        """Return CohortMetric records in rest_controller where retention_prob_reco >= threshold."""
        return [r for r in self._anl_reco_cohort_registry.values() if r.retention_prob_reco >= min_retention_prob]

    def export_cohort_metric_snapshot_reco(self) -> str:
        """Serialize CohortMetric rest_controller registry state as JSON snapshot."""
        anl_reco_cohort_rows = [
            {
                "id": r.cohort_metric_id,
                "stage": r.analytics_reco_stage,
                "retention_prob": r.retention_prob_reco,
                "score": r.compute_cohort_metric_score_reco(),
            }
            for r in self._anl_reco_cohort_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "rest_controller", "entity": "CohortMetric", "rows": anl_reco_cohort_rows}, indent=2)

@dataclass
class AnalyticsRestControllerRetentionScoreRecord:
    """REST API Endpoint Controller record for RetentionScore in Analytics (ANL)."""
    retention_score_id: str
    analytics_reco_stage: str = "CALIBRATED"
    active_minutes_reco: float = 14.1
    anl_reco_retent_tags: List[str] = field(default_factory=lambda: ["ANL", "reco", "retention_score"])
    anl_reco_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_score_score_reco(self, weight: float = 1.28) -> float:
        """Evaluate reco weighted active_minutes score for RetentionScore."""
        anl_reco_retent_raw = (self.active_minutes_reco * weight) + 2.1
        anl_reco_retent_clamped = max(12.0, min(122.0, anl_reco_retent_raw))
        return round(anl_reco_retent_clamped, 4)

    def validate_retention_score_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RetentionScore rest_controller invariants and active_minutes bounds [12.0, 122.0]."""
        anl_reco_retent_issues: List[str] = []
        if not self.retention_score_id:
            anl_reco_retent_issues.append("ANL-reco-03: missing retention_score_id")
        if self.active_minutes_reco < 12.0 or self.active_minutes_reco > 122.0:
            anl_reco_retent_issues.append(f"ANL-reco-03: active_minutes={self.active_minutes_reco} outside [12.0, 122.0]")
        if self.analytics_reco_stage not in ANL_REST_CONTROLLER_STATES:
            anl_reco_retent_issues.append(f"ANL-reco-03: invalid stage {self.analytics_reco_stage}")
        return len(anl_reco_retent_issues) == 0, anl_reco_retent_issues


class AnalyticsRestControllerRetentionScoreProcessor:
    """REST API Endpoint Controller processor for RetentionScore within Analytics (ANL)."""

    ANL_RETENTION_SCORE_LIMIT = 122
    ANL_RETENTION_SCORE_FACTOR = 1.28

    def __init__(self):
        self._anl_reco_retent_registry: Dict[str, AnalyticsRestControllerRetentionScoreRecord] = {}
        self._anl_reco_retent_audit: List[str] = []

    def upsert_retention_score_reco(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> AnalyticsRestControllerRetentionScoreRecord:
        """Create or update RetentionScore record with active_minutes in rest_controller."""
        anl_reco_retent_rec = AnalyticsRestControllerRetentionScoreRecord(
            retention_score_id=rec_id,
            analytics_reco_stage=stage,
            active_minutes_reco=float(value),
        )
        self._anl_reco_retent_registry[rec_id] = anl_reco_retent_rec
        self._anl_reco_retent_audit.append(f"ANL:reco:RetentionScore:{rec_id}={value:.2f}")
        return anl_reco_retent_rec

    def smooth_retention_score_series(self, anl_reco_retent_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over RetentionScore active_minutes time series."""
        if not anl_reco_retent_series:
            return {"entity": "RetentionScore", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        anl_reco_retent_ema = anl_reco_retent_series[0] * self.ANL_RETENTION_SCORE_FACTOR
        anl_reco_retent_prev = anl_reco_retent_ema
        for anl_reco_retent_pt in anl_reco_retent_series[1:]:
            anl_reco_retent_prev = anl_reco_retent_ema
            anl_reco_retent_adj = (anl_reco_retent_pt * self.ANL_RETENTION_SCORE_FACTOR) + 2.1
            anl_reco_retent_ema = (alpha * anl_reco_retent_adj) + ((1.0 - alpha) * anl_reco_retent_ema)
        return {
            "entity": "RetentionScore",
            "metric": "active_minutes",
            "ema": round(anl_reco_retent_ema, 4),
            "slope": round(anl_reco_retent_ema - anl_reco_retent_prev, 4),
        }

    def filter_retention_score_above_reco(self, min_active_minutes: float = 19.0) -> List[AnalyticsRestControllerRetentionScoreRecord]:
        """Return RetentionScore records in rest_controller where active_minutes_reco >= threshold."""
        return [r for r in self._anl_reco_retent_registry.values() if r.active_minutes_reco >= min_active_minutes]

    def export_retention_score_snapshot_reco(self) -> str:
        """Serialize RetentionScore rest_controller registry state as JSON snapshot."""
        anl_reco_retent_rows = [
            {
                "id": r.retention_score_id,
                "stage": r.analytics_reco_stage,
                "active_minutes": r.active_minutes_reco,
                "score": r.compute_retention_score_score_reco(),
            }
            for r in self._anl_reco_retent_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "rest_controller", "entity": "RetentionScore", "rows": anl_reco_retent_rows}, indent=2)

@dataclass
class AnalyticsRestControllerEngagementIndexRecord:
    """REST API Endpoint Controller record for EngagementIndex in Analytics (ANL)."""
    engagement_index_id: str
    analytics_reco_stage: str = "ARCHIVED"
    mastery_delta_reco: float = 27.4
    anl_reco_engage_tags: List[str] = field(default_factory=lambda: ["ANL", "reco", "engagement_index"])
    anl_reco_engage_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_engagement_index_score_reco(self, weight: float = 1.45) -> float:
        """Evaluate reco weighted mastery_delta score for EngagementIndex."""
        anl_reco_engage_raw = (self.mastery_delta_reco * weight) + 4.4
        anl_reco_engage_clamped = max(23.0, min(151.0, anl_reco_engage_raw))
        return round(anl_reco_engage_clamped, 4)

    def validate_engagement_index_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify EngagementIndex rest_controller invariants and mastery_delta bounds [23.0, 151.0]."""
        anl_reco_engage_issues: List[str] = []
        if not self.engagement_index_id:
            anl_reco_engage_issues.append("ANL-reco-04: missing engagement_index_id")
        if self.mastery_delta_reco < 23.0 or self.mastery_delta_reco > 151.0:
            anl_reco_engage_issues.append(f"ANL-reco-04: mastery_delta={self.mastery_delta_reco} outside [23.0, 151.0]")
        if self.analytics_reco_stage not in ANL_REST_CONTROLLER_STATES:
            anl_reco_engage_issues.append(f"ANL-reco-04: invalid stage {self.analytics_reco_stage}")
        return len(anl_reco_engage_issues) == 0, anl_reco_engage_issues


class AnalyticsRestControllerEngagementIndexProcessor:
    """REST API Endpoint Controller processor for EngagementIndex within Analytics (ANL)."""

    ANL_ENGAGEMENT_INDEX_LIMIT = 151
    ANL_ENGAGEMENT_INDEX_FACTOR = 1.45

    def __init__(self):
        self._anl_reco_engage_registry: Dict[str, AnalyticsRestControllerEngagementIndexRecord] = {}
        self._anl_reco_engage_audit: List[str] = []

    def upsert_engagement_index_reco(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> AnalyticsRestControllerEngagementIndexRecord:
        """Create or update EngagementIndex record with mastery_delta in rest_controller."""
        anl_reco_engage_rec = AnalyticsRestControllerEngagementIndexRecord(
            engagement_index_id=rec_id,
            analytics_reco_stage=stage,
            mastery_delta_reco=float(value),
        )
        self._anl_reco_engage_registry[rec_id] = anl_reco_engage_rec
        self._anl_reco_engage_audit.append(f"ANL:reco:EngagementIndex:{rec_id}={value:.2f}")
        return anl_reco_engage_rec

    def quantiles_engagement_index_band(self, anl_reco_engage_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EngagementIndex mastery_delta."""
        if not anl_reco_engage_values:
            return {"entity": "EngagementIndex", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_reco_engage_sorted = sorted(round(v * self.ANL_ENGAGEMENT_INDEX_FACTOR + 4.4, 4) for v in anl_reco_engage_values)
        anl_reco_engage_k = len(anl_reco_engage_sorted) - 1
        anl_reco_engage_p25 = anl_reco_engage_sorted[int(0.25 * anl_reco_engage_k)]
        anl_reco_engage_p50 = anl_reco_engage_sorted[int(0.50 * anl_reco_engage_k)]
        anl_reco_engage_p90 = anl_reco_engage_sorted[int(0.90 * anl_reco_engage_k)]
        return {
            "entity": "EngagementIndex",
            "metric": "mastery_delta",
            "p25": anl_reco_engage_p25,
            "p50": anl_reco_engage_p50,
            "p90": anl_reco_engage_p90,
        }

    def filter_engagement_index_above_reco(self, min_mastery_delta: float = 33.5) -> List[AnalyticsRestControllerEngagementIndexRecord]:
        """Return EngagementIndex records in rest_controller where mastery_delta_reco >= threshold."""
        return [r for r in self._anl_reco_engage_registry.values() if r.mastery_delta_reco >= min_mastery_delta]

    def export_engagement_index_snapshot_reco(self) -> str:
        """Serialize EngagementIndex rest_controller registry state as JSON snapshot."""
        anl_reco_engage_rows = [
            {
                "id": r.engagement_index_id,
                "stage": r.analytics_reco_stage,
                "mastery_delta": r.mastery_delta_reco,
                "score": r.compute_engagement_index_score_reco(),
            }
            for r in self._anl_reco_engage_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "rest_controller", "entity": "EngagementIndex", "rows": anl_reco_engage_rows}, indent=2)

@dataclass
class AnalyticsRestControllerDropoutRiskRecord:
    """REST API Endpoint Controller record for DropoutRisk in Analytics (ANL)."""
    dropout_risk_id: str
    analytics_reco_stage: str = "COLLECTED"
    engagement_rate_reco: float = 11.0
    anl_reco_dropou_tags: List[str] = field(default_factory=lambda: ["ANL", "reco", "dropout_risk"])
    anl_reco_dropou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dropout_risk_score_reco(self, weight: float = 1.62) -> float:
        """Evaluate reco weighted engagement_rate score for DropoutRisk."""
        anl_reco_dropou_raw = (self.engagement_rate_reco * weight) + 2.0
        anl_reco_dropou_clamped = max(9.0, min(180.0, anl_reco_dropou_raw))
        return round(anl_reco_dropou_clamped, 4)

    def validate_dropout_risk_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DropoutRisk rest_controller invariants and engagement_rate bounds [9.0, 180.0]."""
        anl_reco_dropou_issues: List[str] = []
        if not self.dropout_risk_id:
            anl_reco_dropou_issues.append("ANL-reco-05: missing dropout_risk_id")
        if self.engagement_rate_reco < 9.0 or self.engagement_rate_reco > 180.0:
            anl_reco_dropou_issues.append(f"ANL-reco-05: engagement_rate={self.engagement_rate_reco} outside [9.0, 180.0]")
        if self.analytics_reco_stage not in ANL_REST_CONTROLLER_STATES:
            anl_reco_dropou_issues.append(f"ANL-reco-05: invalid stage {self.analytics_reco_stage}")
        return len(anl_reco_dropou_issues) == 0, anl_reco_dropou_issues


class AnalyticsRestControllerDropoutRiskProcessor:
    """REST API Endpoint Controller processor for DropoutRisk within Analytics (ANL)."""

    ANL_DROPOUT_RISK_LIMIT = 180
    ANL_DROPOUT_RISK_FACTOR = 1.62

    def __init__(self):
        self._anl_reco_dropou_registry: Dict[str, AnalyticsRestControllerDropoutRiskRecord] = {}
        self._anl_reco_dropou_audit: List[str] = []

    def upsert_dropout_risk_reco(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsRestControllerDropoutRiskRecord:
        """Create or update DropoutRisk record with engagement_rate in rest_controller."""
        anl_reco_dropou_rec = AnalyticsRestControllerDropoutRiskRecord(
            dropout_risk_id=rec_id,
            analytics_reco_stage=stage,
            engagement_rate_reco=float(value),
        )
        self._anl_reco_dropou_registry[rec_id] = anl_reco_dropou_rec
        self._anl_reco_dropou_audit.append(f"ANL:reco:DropoutRisk:{rec_id}={value:.2f}")
        return anl_reco_dropou_rec

    def audit_dropout_risk_drift(self, anl_reco_dropou_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DropoutRisk threshold drift and integrity digest."""
        anl_reco_dropou_breaches = [x for x in anl_reco_dropou_obs if x < 9.0 or x > 180.0]
        anl_reco_dropou_digest_src = f"ANL:reco:DropoutRisk:{len(anl_reco_dropou_obs)}:{len(anl_reco_dropou_breaches)}"
        anl_reco_dropou_digest = hashlib.sha256(anl_reco_dropou_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_reco_dropou_ratio = round(len(anl_reco_dropou_breaches) / float(len(anl_reco_dropou_obs)), 4) if anl_reco_dropou_obs else 0.0
        return {
            "entity": "DropoutRisk",
            "total": len(anl_reco_dropou_obs),
            "breaches": len(anl_reco_dropou_breaches),
            "breach_ratio": anl_reco_dropou_ratio,
            "digest": anl_reco_dropou_digest,
        }

    def filter_dropout_risk_above_reco(self, min_engagement_rate: float = 23.0) -> List[AnalyticsRestControllerDropoutRiskRecord]:
        """Return DropoutRisk records in rest_controller where engagement_rate_reco >= threshold."""
        return [r for r in self._anl_reco_dropou_registry.values() if r.engagement_rate_reco >= min_engagement_rate]

    def export_dropout_risk_snapshot_reco(self) -> str:
        """Serialize DropoutRisk rest_controller registry state as JSON snapshot."""
        anl_reco_dropou_rows = [
            {
                "id": r.dropout_risk_id,
                "stage": r.analytics_reco_stage,
                "engagement_rate": r.engagement_rate_reco,
                "score": r.compute_dropout_risk_score_reco(),
            }
            for r in self._anl_reco_dropou_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "rest_controller", "entity": "DropoutRisk", "rows": anl_reco_dropou_rows}, indent=2)

@dataclass
class AnalyticsRestControllerMasteryTrendRecord:
    """REST API Endpoint Controller record for MasteryTrend in Analytics (ANL)."""
    mastery_trend_id: str
    analytics_reco_stage: str = "AGGREGATED"
    retention_prob_reco: float = 24.3
    anl_reco_master_tags: List[str] = field(default_factory=lambda: ["ANL", "reco", "mastery_trend"])
    anl_reco_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_trend_score_reco(self, weight: float = 1.79) -> float:
        """Evaluate reco weighted retention_prob score for MasteryTrend."""
        anl_reco_master_raw = (self.retention_prob_reco * weight) + 4.3
        anl_reco_master_clamped = max(20.0, min(59.0, anl_reco_master_raw))
        return round(anl_reco_master_clamped, 4)

    def validate_mastery_trend_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify MasteryTrend rest_controller invariants and retention_prob bounds [20.0, 59.0]."""
        anl_reco_master_issues: List[str] = []
        if not self.mastery_trend_id:
            anl_reco_master_issues.append("ANL-reco-06: missing mastery_trend_id")
        if self.retention_prob_reco < 20.0 or self.retention_prob_reco > 59.0:
            anl_reco_master_issues.append(f"ANL-reco-06: retention_prob={self.retention_prob_reco} outside [20.0, 59.0]")
        if self.analytics_reco_stage not in ANL_REST_CONTROLLER_STATES:
            anl_reco_master_issues.append(f"ANL-reco-06: invalid stage {self.analytics_reco_stage}")
        return len(anl_reco_master_issues) == 0, anl_reco_master_issues


class AnalyticsRestControllerMasteryTrendProcessor:
    """REST API Endpoint Controller processor for MasteryTrend within Analytics (ANL)."""

    ANL_MASTERY_TREND_LIMIT = 59
    ANL_MASTERY_TREND_FACTOR = 1.79

    def __init__(self):
        self._anl_reco_master_registry: Dict[str, AnalyticsRestControllerMasteryTrendRecord] = {}
        self._anl_reco_master_audit: List[str] = []

    def upsert_mastery_trend_reco(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsRestControllerMasteryTrendRecord:
        """Create or update MasteryTrend record with retention_prob in rest_controller."""
        anl_reco_master_rec = AnalyticsRestControllerMasteryTrendRecord(
            mastery_trend_id=rec_id,
            analytics_reco_stage=stage,
            retention_prob_reco=float(value),
        )
        self._anl_reco_master_registry[rec_id] = anl_reco_master_rec
        self._anl_reco_master_audit.append(f"ANL:reco:MasteryTrend:{rec_id}={value:.2f}")
        return anl_reco_master_rec

    def entropy_mastery_trend_buckets(self, anl_reco_master_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MasteryTrend."""
        if not anl_reco_master_points:
            return {"entity": "MasteryTrend", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        anl_reco_master_lo, anl_reco_master_hi = min(anl_reco_master_points), max(anl_reco_master_points)
        anl_reco_master_span = (anl_reco_master_hi - anl_reco_master_lo) or 1.0
        anl_reco_master_hist = [0] * bins
        for anl_reco_master_p in anl_reco_master_points:
            anl_reco_master_bi = min(bins - 1, int(((anl_reco_master_p - anl_reco_master_lo) / anl_reco_master_span) * bins))
            anl_reco_master_hist[anl_reco_master_bi] += 1
        anl_reco_master_tot = float(len(anl_reco_master_points))
        anl_reco_master_ent = -sum((c / anl_reco_master_tot) * math.log2(c / anl_reco_master_tot) for c in anl_reco_master_hist if c > 0)
        return {
            "entity": "MasteryTrend",
            "bins": anl_reco_master_hist,
            "entropy": round(anl_reco_master_ent, 4),
        }

    def filter_mastery_trend_above_reco(self, min_retention_prob: float = 37.5) -> List[AnalyticsRestControllerMasteryTrendRecord]:
        """Return MasteryTrend records in rest_controller where retention_prob_reco >= threshold."""
        return [r for r in self._anl_reco_master_registry.values() if r.retention_prob_reco >= min_retention_prob]

    def export_mastery_trend_snapshot_reco(self) -> str:
        """Serialize MasteryTrend rest_controller registry state as JSON snapshot."""
        anl_reco_master_rows = [
            {
                "id": r.mastery_trend_id,
                "stage": r.analytics_reco_stage,
                "retention_prob": r.retention_prob_reco,
                "score": r.compute_mastery_trend_score_reco(),
            }
            for r in self._anl_reco_master_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "rest_controller", "entity": "MasteryTrend", "rows": anl_reco_master_rows}, indent=2)
