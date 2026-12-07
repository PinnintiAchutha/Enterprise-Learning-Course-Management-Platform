"""Enterprise LMS Analytics: Domain Event Bus Subscriber.

Domain Code: ANL | Module: analytics.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for TelemetryEvent, CohortMetric, and RetentionScore.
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

ANL_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
ANL_EVENT_BUS_SUBSCRIBER_SEED = 122
ANL_EVENT_BUS_SUBSCRIBER_STATES = ('COLLECTED', 'AGGREGATED', 'CALIBRATED', 'ARCHIVED')
ANL_EVENT_BUS_SUBSCRIBER_METRICS = ('engagement_rate', 'retention_prob', 'active_minutes', 'mastery_delta')


@dataclass
class AnalyticsEventBusSubscriberDescriptor:
    """Typed descriptor for Analytics TelemetryEvent (ANL)."""
    analytics_uid: str = field(default_factory=lambda: f"ANL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TelemetryEvent"
    lifecycle_state: str = "COLLECTED"
    engagement_rate: float = 0.47
    retention_prob: float = 1.1
    active_minutes: float = 42.0
    mastery_delta: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["analytics", "anl", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_anl(self) -> str:
        """Generate deterministic SHA-256 signature for TelemetryEvent."""
        raw_str = f"{self.analytics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.engagement_rate:.4f}|anl_event_bus_subscriber_122"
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

class AnalyticsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Analytics (ANL)."""

    def __init__(self, capacity: int = 222):
        self.capacity = capacity
        self._analytics_event_bus_subscriber_items: Dict[str, AnalyticsEventBusSubscriberDescriptor] = {}
        self._analytics_event_bus_subscriber_events: List[str] = []

    def register_telemetry_event_anl(self, item: AnalyticsEventBusSubscriberDescriptor) -> AnalyticsEventBusSubscriberDescriptor:
        """Register TelemetryEvent descriptor inside Analytics event_bus_subscriber."""
        uid = item.analytics_uid
        self._analytics_event_bus_subscriber_items[uid] = item
        self._analytics_event_bus_subscriber_events.append(f"ANL:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_cohort_metric_anl(self) -> Dict[str, Any]:
        """Summarize engagement_rate and retention_prob across registered CohortMetric records."""
        items = list(self._analytics_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "analytics", "archetype": "event_bus_subscriber", "count": 0, "engagement_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "engagement_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retention_prob", 0.0) for it in items) / len(items)
        return {
            "domain": "analytics",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "engagement_rate_avg": round(avg_m0, 4),
            "retention_prob_avg": round(avg_m1, 4),
        }

@dataclass
class AnalyticsEventBusSubscriberTelemetryEventRecord:
    """Domain Event Bus Subscriber record for TelemetryEvent in Analytics (ANL)."""
    telemetry_event_id: str
    analytics_evbusu_stage: str = "COLLECTED"
    engagement_rate_evbusu: float = 26.7
    anl_evbusu_teleme_tags: List[str] = field(default_factory=lambda: ["ANL", "evbusu", "telemetry_event"])
    anl_evbusu_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_event_score_evbusu(self, weight: float = 1.37) -> float:
        """Evaluate evbusu weighted engagement_rate score for TelemetryEvent."""
        anl_evbusu_teleme_raw = (self.engagement_rate_evbusu * weight) + 3.7
        anl_evbusu_teleme_clamped = max(23.0, min(172.0, anl_evbusu_teleme_raw))
        return round(anl_evbusu_teleme_clamped, 4)

    def validate_telemetry_event_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryEvent event_bus_subscriber invariants and engagement_rate bounds [23.0, 172.0]."""
        anl_evbusu_teleme_issues: List[str] = []
        if not self.telemetry_event_id:
            anl_evbusu_teleme_issues.append("ANL-evbusu-01: missing telemetry_event_id")
        if self.engagement_rate_evbusu < 23.0 or self.engagement_rate_evbusu > 172.0:
            anl_evbusu_teleme_issues.append(f"ANL-evbusu-01: engagement_rate={self.engagement_rate_evbusu} outside [23.0, 172.0]")
        if self.analytics_evbusu_stage not in ANL_EVENT_BUS_SUBSCRIBER_STATES:
            anl_evbusu_teleme_issues.append(f"ANL-evbusu-01: invalid stage {self.analytics_evbusu_stage}")
        return len(anl_evbusu_teleme_issues) == 0, anl_evbusu_teleme_issues


class AnalyticsEventBusSubscriberTelemetryEventProcessor:
    """Domain Event Bus Subscriber processor for TelemetryEvent within Analytics (ANL)."""

    ANL_TELEMETRY_EVENT_LIMIT = 172
    ANL_TELEMETRY_EVENT_FACTOR = 1.37

    def __init__(self):
        self._anl_evbusu_teleme_registry: Dict[str, AnalyticsEventBusSubscriberTelemetryEventRecord] = {}
        self._anl_evbusu_teleme_audit: List[str] = []

    def upsert_telemetry_event_evbusu(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsEventBusSubscriberTelemetryEventRecord:
        """Create or update TelemetryEvent record with engagement_rate in event_bus_subscriber."""
        anl_evbusu_teleme_rec = AnalyticsEventBusSubscriberTelemetryEventRecord(
            telemetry_event_id=rec_id,
            analytics_evbusu_stage=stage,
            engagement_rate_evbusu=float(value),
        )
        self._anl_evbusu_teleme_registry[rec_id] = anl_evbusu_teleme_rec
        self._anl_evbusu_teleme_audit.append(f"ANL:evbusu:TelemetryEvent:{rec_id}={value:.2f}")
        return anl_evbusu_teleme_rec

    def audit_telemetry_event_drift(self, anl_evbusu_teleme_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TelemetryEvent threshold drift and integrity digest."""
        anl_evbusu_teleme_breaches = [x for x in anl_evbusu_teleme_obs if x < 23.0 or x > 172.0]
        anl_evbusu_teleme_digest_src = f"ANL:evbusu:TelemetryEvent:{len(anl_evbusu_teleme_obs)}:{len(anl_evbusu_teleme_breaches)}"
        anl_evbusu_teleme_digest = hashlib.sha256(anl_evbusu_teleme_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_evbusu_teleme_ratio = round(len(anl_evbusu_teleme_breaches) / float(len(anl_evbusu_teleme_obs)), 4) if anl_evbusu_teleme_obs else 0.0
        return {
            "entity": "TelemetryEvent",
            "total": len(anl_evbusu_teleme_obs),
            "breaches": len(anl_evbusu_teleme_breaches),
            "breach_ratio": anl_evbusu_teleme_ratio,
            "digest": anl_evbusu_teleme_digest,
        }

    def filter_telemetry_event_above_evbusu(self, min_engagement_rate: float = 23.0) -> List[AnalyticsEventBusSubscriberTelemetryEventRecord]:
        """Return TelemetryEvent records in event_bus_subscriber where engagement_rate_evbusu >= threshold."""
        return [r for r in self._anl_evbusu_teleme_registry.values() if r.engagement_rate_evbusu >= min_engagement_rate]

    def export_telemetry_event_snapshot_evbusu(self) -> str:
        """Serialize TelemetryEvent event_bus_subscriber registry state as JSON snapshot."""
        anl_evbusu_teleme_rows = [
            {
                "id": r.telemetry_event_id,
                "stage": r.analytics_evbusu_stage,
                "engagement_rate": r.engagement_rate_evbusu,
                "score": r.compute_telemetry_event_score_evbusu(),
            }
            for r in self._anl_evbusu_teleme_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "event_bus_subscriber", "entity": "TelemetryEvent", "rows": anl_evbusu_teleme_rows}, indent=2)

@dataclass
class AnalyticsEventBusSubscriberCohortMetricRecord:
    """Domain Event Bus Subscriber record for CohortMetric in Analytics (ANL)."""
    cohort_metric_id: str
    analytics_evbusu_stage: str = "AGGREGATED"
    retention_prob_evbusu: float = 10.8
    anl_evbusu_cohort_tags: List[str] = field(default_factory=lambda: ["ANL", "evbusu", "cohort_metric"])
    anl_evbusu_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_metric_score_evbusu(self, weight: float = 1.54) -> float:
        """Evaluate evbusu weighted retention_prob score for CohortMetric."""
        anl_evbusu_cohort_raw = (self.retention_prob_evbusu * weight) + 1.8
        anl_evbusu_cohort_clamped = max(9.0, min(51.0, anl_evbusu_cohort_raw))
        return round(anl_evbusu_cohort_clamped, 4)

    def validate_cohort_metric_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CohortMetric event_bus_subscriber invariants and retention_prob bounds [9.0, 51.0]."""
        anl_evbusu_cohort_issues: List[str] = []
        if not self.cohort_metric_id:
            anl_evbusu_cohort_issues.append("ANL-evbusu-02: missing cohort_metric_id")
        if self.retention_prob_evbusu < 9.0 or self.retention_prob_evbusu > 51.0:
            anl_evbusu_cohort_issues.append(f"ANL-evbusu-02: retention_prob={self.retention_prob_evbusu} outside [9.0, 51.0]")
        if self.analytics_evbusu_stage not in ANL_EVENT_BUS_SUBSCRIBER_STATES:
            anl_evbusu_cohort_issues.append(f"ANL-evbusu-02: invalid stage {self.analytics_evbusu_stage}")
        return len(anl_evbusu_cohort_issues) == 0, anl_evbusu_cohort_issues


class AnalyticsEventBusSubscriberCohortMetricProcessor:
    """Domain Event Bus Subscriber processor for CohortMetric within Analytics (ANL)."""

    ANL_COHORT_METRIC_LIMIT = 51
    ANL_COHORT_METRIC_FACTOR = 1.54

    def __init__(self):
        self._anl_evbusu_cohort_registry: Dict[str, AnalyticsEventBusSubscriberCohortMetricRecord] = {}
        self._anl_evbusu_cohort_audit: List[str] = []

    def upsert_cohort_metric_evbusu(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsEventBusSubscriberCohortMetricRecord:
        """Create or update CohortMetric record with retention_prob in event_bus_subscriber."""
        anl_evbusu_cohort_rec = AnalyticsEventBusSubscriberCohortMetricRecord(
            cohort_metric_id=rec_id,
            analytics_evbusu_stage=stage,
            retention_prob_evbusu=float(value),
        )
        self._anl_evbusu_cohort_registry[rec_id] = anl_evbusu_cohort_rec
        self._anl_evbusu_cohort_audit.append(f"ANL:evbusu:CohortMetric:{rec_id}={value:.2f}")
        return anl_evbusu_cohort_rec

    def entropy_cohort_metric_buckets(self, anl_evbusu_cohort_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CohortMetric."""
        if not anl_evbusu_cohort_points:
            return {"entity": "CohortMetric", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        anl_evbusu_cohort_lo, anl_evbusu_cohort_hi = min(anl_evbusu_cohort_points), max(anl_evbusu_cohort_points)
        anl_evbusu_cohort_span = (anl_evbusu_cohort_hi - anl_evbusu_cohort_lo) or 1.0
        anl_evbusu_cohort_hist = [0] * bins
        for anl_evbusu_cohort_p in anl_evbusu_cohort_points:
            anl_evbusu_cohort_bi = min(bins - 1, int(((anl_evbusu_cohort_p - anl_evbusu_cohort_lo) / anl_evbusu_cohort_span) * bins))
            anl_evbusu_cohort_hist[anl_evbusu_cohort_bi] += 1
        anl_evbusu_cohort_tot = float(len(anl_evbusu_cohort_points))
        anl_evbusu_cohort_ent = -sum((c / anl_evbusu_cohort_tot) * math.log2(c / anl_evbusu_cohort_tot) for c in anl_evbusu_cohort_hist if c > 0)
        return {
            "entity": "CohortMetric",
            "bins": anl_evbusu_cohort_hist,
            "entropy": round(anl_evbusu_cohort_ent, 4),
        }

    def filter_cohort_metric_above_evbusu(self, min_retention_prob: float = 12.5) -> List[AnalyticsEventBusSubscriberCohortMetricRecord]:
        """Return CohortMetric records in event_bus_subscriber where retention_prob_evbusu >= threshold."""
        return [r for r in self._anl_evbusu_cohort_registry.values() if r.retention_prob_evbusu >= min_retention_prob]

    def export_cohort_metric_snapshot_evbusu(self) -> str:
        """Serialize CohortMetric event_bus_subscriber registry state as JSON snapshot."""
        anl_evbusu_cohort_rows = [
            {
                "id": r.cohort_metric_id,
                "stage": r.analytics_evbusu_stage,
                "retention_prob": r.retention_prob_evbusu,
                "score": r.compute_cohort_metric_score_evbusu(),
            }
            for r in self._anl_evbusu_cohort_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "event_bus_subscriber", "entity": "CohortMetric", "rows": anl_evbusu_cohort_rows}, indent=2)

@dataclass
class AnalyticsEventBusSubscriberRetentionScoreRecord:
    """Domain Event Bus Subscriber record for RetentionScore in Analytics (ANL)."""
    retention_score_id: str
    analytics_evbusu_stage: str = "CALIBRATED"
    active_minutes_evbusu: float = 24.6
    anl_evbusu_retent_tags: List[str] = field(default_factory=lambda: ["ANL", "evbusu", "retention_score"])
    anl_evbusu_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_score_score_evbusu(self, weight: float = 1.71) -> float:
        """Evaluate evbusu weighted active_minutes score for RetentionScore."""
        anl_evbusu_retent_raw = (self.active_minutes_evbusu * weight) + 4.6
        anl_evbusu_retent_clamped = max(20.0, min(80.0, anl_evbusu_retent_raw))
        return round(anl_evbusu_retent_clamped, 4)

    def validate_retention_score_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RetentionScore event_bus_subscriber invariants and active_minutes bounds [20.0, 80.0]."""
        anl_evbusu_retent_issues: List[str] = []
        if not self.retention_score_id:
            anl_evbusu_retent_issues.append("ANL-evbusu-03: missing retention_score_id")
        if self.active_minutes_evbusu < 20.0 or self.active_minutes_evbusu > 80.0:
            anl_evbusu_retent_issues.append(f"ANL-evbusu-03: active_minutes={self.active_minutes_evbusu} outside [20.0, 80.0]")
        if self.analytics_evbusu_stage not in ANL_EVENT_BUS_SUBSCRIBER_STATES:
            anl_evbusu_retent_issues.append(f"ANL-evbusu-03: invalid stage {self.analytics_evbusu_stage}")
        return len(anl_evbusu_retent_issues) == 0, anl_evbusu_retent_issues


class AnalyticsEventBusSubscriberRetentionScoreProcessor:
    """Domain Event Bus Subscriber processor for RetentionScore within Analytics (ANL)."""

    ANL_RETENTION_SCORE_LIMIT = 80
    ANL_RETENTION_SCORE_FACTOR = 1.71

    def __init__(self):
        self._anl_evbusu_retent_registry: Dict[str, AnalyticsEventBusSubscriberRetentionScoreRecord] = {}
        self._anl_evbusu_retent_audit: List[str] = []

    def upsert_retention_score_evbusu(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> AnalyticsEventBusSubscriberRetentionScoreRecord:
        """Create or update RetentionScore record with active_minutes in event_bus_subscriber."""
        anl_evbusu_retent_rec = AnalyticsEventBusSubscriberRetentionScoreRecord(
            retention_score_id=rec_id,
            analytics_evbusu_stage=stage,
            active_minutes_evbusu=float(value),
        )
        self._anl_evbusu_retent_registry[rec_id] = anl_evbusu_retent_rec
        self._anl_evbusu_retent_audit.append(f"ANL:evbusu:RetentionScore:{rec_id}={value:.2f}")
        return anl_evbusu_retent_rec

    def evaluate_retention_score_cohort(self, anl_evbusu_retent_samples: List[float]) -> Dict[str, Any]:
        """Compute RetentionScore cohort dispersion and z-score outlier count."""
        if not anl_evbusu_retent_samples:
            return {"entity": "RetentionScore", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        anl_evbusu_retent_scaled = [round((v * self.ANL_RETENTION_SCORE_FACTOR) + 4.6, 4) for v in anl_evbusu_retent_samples]
        anl_evbusu_retent_n = len(anl_evbusu_retent_scaled)
        anl_evbusu_retent_mean = sum(anl_evbusu_retent_scaled) / float(anl_evbusu_retent_n)
        anl_evbusu_retent_var = sum((x - anl_evbusu_retent_mean) ** 2 for x in anl_evbusu_retent_scaled) / float(anl_evbusu_retent_n)
        anl_evbusu_retent_std = math.sqrt(anl_evbusu_retent_var) or 1e-6
        anl_evbusu_retent_outliers = sum(1 for x in anl_evbusu_retent_scaled if abs(x - anl_evbusu_retent_mean) > 2.0 * anl_evbusu_retent_std)
        return {
            "entity": "RetentionScore",
            "metric": "active_minutes",
            "count": anl_evbusu_retent_n,
            "mean": round(anl_evbusu_retent_mean, 4),
            "std_dev": round(anl_evbusu_retent_std, 4),
            "outliers": anl_evbusu_retent_outliers,
        }

    def filter_retention_score_above_evbusu(self, min_active_minutes: float = 27.0) -> List[AnalyticsEventBusSubscriberRetentionScoreRecord]:
        """Return RetentionScore records in event_bus_subscriber where active_minutes_evbusu >= threshold."""
        return [r for r in self._anl_evbusu_retent_registry.values() if r.active_minutes_evbusu >= min_active_minutes]

    def export_retention_score_snapshot_evbusu(self) -> str:
        """Serialize RetentionScore event_bus_subscriber registry state as JSON snapshot."""
        anl_evbusu_retent_rows = [
            {
                "id": r.retention_score_id,
                "stage": r.analytics_evbusu_stage,
                "active_minutes": r.active_minutes_evbusu,
                "score": r.compute_retention_score_score_evbusu(),
            }
            for r in self._anl_evbusu_retent_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "event_bus_subscriber", "entity": "RetentionScore", "rows": anl_evbusu_retent_rows}, indent=2)

@dataclass
class AnalyticsEventBusSubscriberEngagementIndexRecord:
    """Domain Event Bus Subscriber record for EngagementIndex in Analytics (ANL)."""
    engagement_index_id: str
    analytics_evbusu_stage: str = "ARCHIVED"
    mastery_delta_evbusu: float = 8.7
    anl_evbusu_engage_tags: List[str] = field(default_factory=lambda: ["ANL", "evbusu", "engagement_index"])
    anl_evbusu_engage_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_engagement_index_score_evbusu(self, weight: float = 1.03) -> float:
        """Evaluate evbusu weighted mastery_delta score for EngagementIndex."""
        anl_evbusu_engage_raw = (self.mastery_delta_evbusu * weight) + 2.7
        anl_evbusu_engage_clamped = max(6.0, min(109.0, anl_evbusu_engage_raw))
        return round(anl_evbusu_engage_clamped, 4)

    def validate_engagement_index_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify EngagementIndex event_bus_subscriber invariants and mastery_delta bounds [6.0, 109.0]."""
        anl_evbusu_engage_issues: List[str] = []
        if not self.engagement_index_id:
            anl_evbusu_engage_issues.append("ANL-evbusu-04: missing engagement_index_id")
        if self.mastery_delta_evbusu < 6.0 or self.mastery_delta_evbusu > 109.0:
            anl_evbusu_engage_issues.append(f"ANL-evbusu-04: mastery_delta={self.mastery_delta_evbusu} outside [6.0, 109.0]")
        if self.analytics_evbusu_stage not in ANL_EVENT_BUS_SUBSCRIBER_STATES:
            anl_evbusu_engage_issues.append(f"ANL-evbusu-04: invalid stage {self.analytics_evbusu_stage}")
        return len(anl_evbusu_engage_issues) == 0, anl_evbusu_engage_issues


class AnalyticsEventBusSubscriberEngagementIndexProcessor:
    """Domain Event Bus Subscriber processor for EngagementIndex within Analytics (ANL)."""

    ANL_ENGAGEMENT_INDEX_LIMIT = 109
    ANL_ENGAGEMENT_INDEX_FACTOR = 1.03

    def __init__(self):
        self._anl_evbusu_engage_registry: Dict[str, AnalyticsEventBusSubscriberEngagementIndexRecord] = {}
        self._anl_evbusu_engage_audit: List[str] = []

    def upsert_engagement_index_evbusu(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> AnalyticsEventBusSubscriberEngagementIndexRecord:
        """Create or update EngagementIndex record with mastery_delta in event_bus_subscriber."""
        anl_evbusu_engage_rec = AnalyticsEventBusSubscriberEngagementIndexRecord(
            engagement_index_id=rec_id,
            analytics_evbusu_stage=stage,
            mastery_delta_evbusu=float(value),
        )
        self._anl_evbusu_engage_registry[rec_id] = anl_evbusu_engage_rec
        self._anl_evbusu_engage_audit.append(f"ANL:evbusu:EngagementIndex:{rec_id}={value:.2f}")
        return anl_evbusu_engage_rec

    def smooth_engagement_index_series(self, anl_evbusu_engage_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over EngagementIndex mastery_delta time series."""
        if not anl_evbusu_engage_series:
            return {"entity": "EngagementIndex", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        anl_evbusu_engage_ema = anl_evbusu_engage_series[0] * self.ANL_ENGAGEMENT_INDEX_FACTOR
        anl_evbusu_engage_prev = anl_evbusu_engage_ema
        for anl_evbusu_engage_pt in anl_evbusu_engage_series[1:]:
            anl_evbusu_engage_prev = anl_evbusu_engage_ema
            anl_evbusu_engage_adj = (anl_evbusu_engage_pt * self.ANL_ENGAGEMENT_INDEX_FACTOR) + 2.7
            anl_evbusu_engage_ema = (alpha * anl_evbusu_engage_adj) + ((1.0 - alpha) * anl_evbusu_engage_ema)
        return {
            "entity": "EngagementIndex",
            "metric": "mastery_delta",
            "ema": round(anl_evbusu_engage_ema, 4),
            "slope": round(anl_evbusu_engage_ema - anl_evbusu_engage_prev, 4),
        }

    def filter_engagement_index_above_evbusu(self, min_mastery_delta: float = 16.5) -> List[AnalyticsEventBusSubscriberEngagementIndexRecord]:
        """Return EngagementIndex records in event_bus_subscriber where mastery_delta_evbusu >= threshold."""
        return [r for r in self._anl_evbusu_engage_registry.values() if r.mastery_delta_evbusu >= min_mastery_delta]

    def export_engagement_index_snapshot_evbusu(self) -> str:
        """Serialize EngagementIndex event_bus_subscriber registry state as JSON snapshot."""
        anl_evbusu_engage_rows = [
            {
                "id": r.engagement_index_id,
                "stage": r.analytics_evbusu_stage,
                "mastery_delta": r.mastery_delta_evbusu,
                "score": r.compute_engagement_index_score_evbusu(),
            }
            for r in self._anl_evbusu_engage_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "event_bus_subscriber", "entity": "EngagementIndex", "rows": anl_evbusu_engage_rows}, indent=2)

@dataclass
class AnalyticsEventBusSubscriberDropoutRiskRecord:
    """Domain Event Bus Subscriber record for DropoutRisk in Analytics (ANL)."""
    dropout_risk_id: str
    analytics_evbusu_stage: str = "COLLECTED"
    engagement_rate_evbusu: float = 17.8
    anl_evbusu_dropou_tags: List[str] = field(default_factory=lambda: ["ANL", "evbusu", "dropout_risk"])
    anl_evbusu_dropou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dropout_risk_score_evbusu(self, weight: float = 1.2) -> float:
        """Evaluate evbusu weighted engagement_rate score for DropoutRisk."""
        anl_evbusu_dropou_raw = (self.engagement_rate_evbusu * weight) + 0.8
        anl_evbusu_dropou_clamped = max(17.0, min(138.0, anl_evbusu_dropou_raw))
        return round(anl_evbusu_dropou_clamped, 4)

    def validate_dropout_risk_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DropoutRisk event_bus_subscriber invariants and engagement_rate bounds [17.0, 138.0]."""
        anl_evbusu_dropou_issues: List[str] = []
        if not self.dropout_risk_id:
            anl_evbusu_dropou_issues.append("ANL-evbusu-05: missing dropout_risk_id")
        if self.engagement_rate_evbusu < 17.0 or self.engagement_rate_evbusu > 138.0:
            anl_evbusu_dropou_issues.append(f"ANL-evbusu-05: engagement_rate={self.engagement_rate_evbusu} outside [17.0, 138.0]")
        if self.analytics_evbusu_stage not in ANL_EVENT_BUS_SUBSCRIBER_STATES:
            anl_evbusu_dropou_issues.append(f"ANL-evbusu-05: invalid stage {self.analytics_evbusu_stage}")
        return len(anl_evbusu_dropou_issues) == 0, anl_evbusu_dropou_issues


class AnalyticsEventBusSubscriberDropoutRiskProcessor:
    """Domain Event Bus Subscriber processor for DropoutRisk within Analytics (ANL)."""

    ANL_DROPOUT_RISK_LIMIT = 138
    ANL_DROPOUT_RISK_FACTOR = 1.2

    def __init__(self):
        self._anl_evbusu_dropou_registry: Dict[str, AnalyticsEventBusSubscriberDropoutRiskRecord] = {}
        self._anl_evbusu_dropou_audit: List[str] = []

    def upsert_dropout_risk_evbusu(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsEventBusSubscriberDropoutRiskRecord:
        """Create or update DropoutRisk record with engagement_rate in event_bus_subscriber."""
        anl_evbusu_dropou_rec = AnalyticsEventBusSubscriberDropoutRiskRecord(
            dropout_risk_id=rec_id,
            analytics_evbusu_stage=stage,
            engagement_rate_evbusu=float(value),
        )
        self._anl_evbusu_dropou_registry[rec_id] = anl_evbusu_dropou_rec
        self._anl_evbusu_dropou_audit.append(f"ANL:evbusu:DropoutRisk:{rec_id}={value:.2f}")
        return anl_evbusu_dropou_rec

    def quantiles_dropout_risk_band(self, anl_evbusu_dropou_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DropoutRisk engagement_rate."""
        if not anl_evbusu_dropou_values:
            return {"entity": "DropoutRisk", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_evbusu_dropou_sorted = sorted(round(v * self.ANL_DROPOUT_RISK_FACTOR + 0.8, 4) for v in anl_evbusu_dropou_values)
        anl_evbusu_dropou_k = len(anl_evbusu_dropou_sorted) - 1
        anl_evbusu_dropou_p25 = anl_evbusu_dropou_sorted[int(0.25 * anl_evbusu_dropou_k)]
        anl_evbusu_dropou_p50 = anl_evbusu_dropou_sorted[int(0.50 * anl_evbusu_dropou_k)]
        anl_evbusu_dropou_p90 = anl_evbusu_dropou_sorted[int(0.90 * anl_evbusu_dropou_k)]
        return {
            "entity": "DropoutRisk",
            "metric": "engagement_rate",
            "p25": anl_evbusu_dropou_p25,
            "p50": anl_evbusu_dropou_p50,
            "p90": anl_evbusu_dropou_p90,
        }

    def filter_dropout_risk_above_evbusu(self, min_engagement_rate: float = 31.0) -> List[AnalyticsEventBusSubscriberDropoutRiskRecord]:
        """Return DropoutRisk records in event_bus_subscriber where engagement_rate_evbusu >= threshold."""
        return [r for r in self._anl_evbusu_dropou_registry.values() if r.engagement_rate_evbusu >= min_engagement_rate]

    def export_dropout_risk_snapshot_evbusu(self) -> str:
        """Serialize DropoutRisk event_bus_subscriber registry state as JSON snapshot."""
        anl_evbusu_dropou_rows = [
            {
                "id": r.dropout_risk_id,
                "stage": r.analytics_evbusu_stage,
                "engagement_rate": r.engagement_rate_evbusu,
                "score": r.compute_dropout_risk_score_evbusu(),
            }
            for r in self._anl_evbusu_dropou_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "event_bus_subscriber", "entity": "DropoutRisk", "rows": anl_evbusu_dropou_rows}, indent=2)

@dataclass
class AnalyticsEventBusSubscriberMasteryTrendRecord:
    """Domain Event Bus Subscriber record for MasteryTrend in Analytics (ANL)."""
    mastery_trend_id: str
    analytics_evbusu_stage: str = "AGGREGATED"
    retention_prob_evbusu: float = 6.6
    anl_evbusu_master_tags: List[str] = field(default_factory=lambda: ["ANL", "evbusu", "mastery_trend"])
    anl_evbusu_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_trend_score_evbusu(self, weight: float = 1.37) -> float:
        """Evaluate evbusu weighted retention_prob score for MasteryTrend."""
        anl_evbusu_master_raw = (self.retention_prob_evbusu * weight) + 3.6
        anl_evbusu_master_clamped = max(3.0, min(167.0, anl_evbusu_master_raw))
        return round(anl_evbusu_master_clamped, 4)

    def validate_mastery_trend_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MasteryTrend event_bus_subscriber invariants and retention_prob bounds [3.0, 167.0]."""
        anl_evbusu_master_issues: List[str] = []
        if not self.mastery_trend_id:
            anl_evbusu_master_issues.append("ANL-evbusu-06: missing mastery_trend_id")
        if self.retention_prob_evbusu < 3.0 or self.retention_prob_evbusu > 167.0:
            anl_evbusu_master_issues.append(f"ANL-evbusu-06: retention_prob={self.retention_prob_evbusu} outside [3.0, 167.0]")
        if self.analytics_evbusu_stage not in ANL_EVENT_BUS_SUBSCRIBER_STATES:
            anl_evbusu_master_issues.append(f"ANL-evbusu-06: invalid stage {self.analytics_evbusu_stage}")
        return len(anl_evbusu_master_issues) == 0, anl_evbusu_master_issues


class AnalyticsEventBusSubscriberMasteryTrendProcessor:
    """Domain Event Bus Subscriber processor for MasteryTrend within Analytics (ANL)."""

    ANL_MASTERY_TREND_LIMIT = 167
    ANL_MASTERY_TREND_FACTOR = 1.37

    def __init__(self):
        self._anl_evbusu_master_registry: Dict[str, AnalyticsEventBusSubscriberMasteryTrendRecord] = {}
        self._anl_evbusu_master_audit: List[str] = []

    def upsert_mastery_trend_evbusu(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsEventBusSubscriberMasteryTrendRecord:
        """Create or update MasteryTrend record with retention_prob in event_bus_subscriber."""
        anl_evbusu_master_rec = AnalyticsEventBusSubscriberMasteryTrendRecord(
            mastery_trend_id=rec_id,
            analytics_evbusu_stage=stage,
            retention_prob_evbusu=float(value),
        )
        self._anl_evbusu_master_registry[rec_id] = anl_evbusu_master_rec
        self._anl_evbusu_master_audit.append(f"ANL:evbusu:MasteryTrend:{rec_id}={value:.2f}")
        return anl_evbusu_master_rec

    def audit_mastery_trend_drift(self, anl_evbusu_master_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MasteryTrend threshold drift and integrity digest."""
        anl_evbusu_master_breaches = [x for x in anl_evbusu_master_obs if x < 3.0 or x > 167.0]
        anl_evbusu_master_digest_src = f"ANL:evbusu:MasteryTrend:{len(anl_evbusu_master_obs)}:{len(anl_evbusu_master_breaches)}"
        anl_evbusu_master_digest = hashlib.sha256(anl_evbusu_master_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_evbusu_master_ratio = round(len(anl_evbusu_master_breaches) / float(len(anl_evbusu_master_obs)), 4) if anl_evbusu_master_obs else 0.0
        return {
            "entity": "MasteryTrend",
            "total": len(anl_evbusu_master_obs),
            "breaches": len(anl_evbusu_master_breaches),
            "breach_ratio": anl_evbusu_master_ratio,
            "digest": anl_evbusu_master_digest,
        }

    def filter_mastery_trend_above_evbusu(self, min_retention_prob: float = 20.5) -> List[AnalyticsEventBusSubscriberMasteryTrendRecord]:
        """Return MasteryTrend records in event_bus_subscriber where retention_prob_evbusu >= threshold."""
        return [r for r in self._anl_evbusu_master_registry.values() if r.retention_prob_evbusu >= min_retention_prob]

    def export_mastery_trend_snapshot_evbusu(self) -> str:
        """Serialize MasteryTrend event_bus_subscriber registry state as JSON snapshot."""
        anl_evbusu_master_rows = [
            {
                "id": r.mastery_trend_id,
                "stage": r.analytics_evbusu_stage,
                "retention_prob": r.retention_prob_evbusu,
                "score": r.compute_mastery_trend_score_evbusu(),
            }
            for r in self._anl_evbusu_master_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "event_bus_subscriber", "entity": "MasteryTrend", "rows": anl_evbusu_master_rows}, indent=2)
