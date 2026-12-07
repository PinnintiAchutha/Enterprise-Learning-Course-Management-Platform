"""Enterprise LMS Analytics: Alert & Notification Dispatcher.

Domain Code: ANL | Module: analytics.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for TelemetryEvent, CohortMetric, and RetentionScore.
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

ANL_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
ANL_NOTIFICATION_DISPATCHER_SEED = 220
ANL_NOTIFICATION_DISPATCHER_STATES = ('COLLECTED', 'AGGREGATED', 'CALIBRATED', 'ARCHIVED')
ANL_NOTIFICATION_DISPATCHER_METRICS = ('engagement_rate', 'retention_prob', 'active_minutes', 'mastery_delta')


@dataclass
class AnalyticsNotificationDispatcherDescriptor:
    """Typed descriptor for Analytics TelemetryEvent (ANL)."""
    analytics_uid: str = field(default_factory=lambda: f"ANL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TelemetryEvent"
    lifecycle_state: str = "COLLECTED"
    engagement_rate: float = 0.45
    retention_prob: float = 1.5
    active_minutes: float = 50.0
    mastery_delta: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["analytics", "anl", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_anl(self) -> str:
        """Generate deterministic SHA-256 signature for TelemetryEvent."""
        raw_str = f"{self.analytics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.engagement_rate:.4f}|anl_notification_dispatcher_220"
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

class AnalyticsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Analytics (ANL)."""

    def __init__(self, capacity: int = 320):
        self.capacity = capacity
        self._analytics_notification_dispatcher_items: Dict[str, AnalyticsNotificationDispatcherDescriptor] = {}
        self._analytics_notification_dispatcher_events: List[str] = []

    def register_telemetry_event_anl(self, item: AnalyticsNotificationDispatcherDescriptor) -> AnalyticsNotificationDispatcherDescriptor:
        """Register TelemetryEvent descriptor inside Analytics notification_dispatcher."""
        uid = item.analytics_uid
        self._analytics_notification_dispatcher_items[uid] = item
        self._analytics_notification_dispatcher_events.append(f"ANL:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_cohort_metric_anl(self) -> Dict[str, Any]:
        """Summarize engagement_rate and retention_prob across registered CohortMetric records."""
        items = list(self._analytics_notification_dispatcher_items.values())
        if not items:
            return {"domain": "analytics", "archetype": "notification_dispatcher", "count": 0, "engagement_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "engagement_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retention_prob", 0.0) for it in items) / len(items)
        return {
            "domain": "analytics",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "engagement_rate_avg": round(avg_m0, 4),
            "retention_prob_avg": round(avg_m1, 4),
        }

@dataclass
class AnalyticsNotificationDispatcherTelemetryEventRecord:
    """Alert & Notification Dispatcher record for TelemetryEvent in Analytics (ANL)."""
    telemetry_event_id: str
    analytics_nodi_stage: str = "COLLECTED"
    engagement_rate_nodi: float = 21.2
    anl_nodi_teleme_tags: List[str] = field(default_factory=lambda: ["ANL", "nodi", "telemetry_event"])
    anl_nodi_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_event_score_nodi(self, weight: float = 1.5) -> float:
        """Evaluate nodi weighted engagement_rate score for TelemetryEvent."""
        anl_nodi_teleme_raw = (self.engagement_rate_nodi * weight) + 0.2
        anl_nodi_teleme_clamped = max(21.0, min(120.0, anl_nodi_teleme_raw))
        return round(anl_nodi_teleme_clamped, 4)

    def validate_telemetry_event_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryEvent notification_dispatcher invariants and engagement_rate bounds [21.0, 120.0]."""
        anl_nodi_teleme_issues: List[str] = []
        if not self.telemetry_event_id:
            anl_nodi_teleme_issues.append("ANL-nodi-01: missing telemetry_event_id")
        if self.engagement_rate_nodi < 21.0 or self.engagement_rate_nodi > 120.0:
            anl_nodi_teleme_issues.append(f"ANL-nodi-01: engagement_rate={self.engagement_rate_nodi} outside [21.0, 120.0]")
        if self.analytics_nodi_stage not in ANL_NOTIFICATION_DISPATCHER_STATES:
            anl_nodi_teleme_issues.append(f"ANL-nodi-01: invalid stage {self.analytics_nodi_stage}")
        return len(anl_nodi_teleme_issues) == 0, anl_nodi_teleme_issues


class AnalyticsNotificationDispatcherTelemetryEventProcessor:
    """Alert & Notification Dispatcher processor for TelemetryEvent within Analytics (ANL)."""

    ANL_TELEMETRY_EVENT_LIMIT = 120
    ANL_TELEMETRY_EVENT_FACTOR = 1.5

    def __init__(self):
        self._anl_nodi_teleme_registry: Dict[str, AnalyticsNotificationDispatcherTelemetryEventRecord] = {}
        self._anl_nodi_teleme_audit: List[str] = []

    def upsert_telemetry_event_nodi(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsNotificationDispatcherTelemetryEventRecord:
        """Create or update TelemetryEvent record with engagement_rate in notification_dispatcher."""
        anl_nodi_teleme_rec = AnalyticsNotificationDispatcherTelemetryEventRecord(
            telemetry_event_id=rec_id,
            analytics_nodi_stage=stage,
            engagement_rate_nodi=float(value),
        )
        self._anl_nodi_teleme_registry[rec_id] = anl_nodi_teleme_rec
        self._anl_nodi_teleme_audit.append(f"ANL:nodi:TelemetryEvent:{rec_id}={value:.2f}")
        return anl_nodi_teleme_rec

    def quantiles_telemetry_event_band(self, anl_nodi_teleme_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TelemetryEvent engagement_rate."""
        if not anl_nodi_teleme_values:
            return {"entity": "TelemetryEvent", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_nodi_teleme_sorted = sorted(round(v * self.ANL_TELEMETRY_EVENT_FACTOR + 0.2, 4) for v in anl_nodi_teleme_values)
        anl_nodi_teleme_k = len(anl_nodi_teleme_sorted) - 1
        anl_nodi_teleme_p25 = anl_nodi_teleme_sorted[int(0.25 * anl_nodi_teleme_k)]
        anl_nodi_teleme_p50 = anl_nodi_teleme_sorted[int(0.50 * anl_nodi_teleme_k)]
        anl_nodi_teleme_p90 = anl_nodi_teleme_sorted[int(0.90 * anl_nodi_teleme_k)]
        return {
            "entity": "TelemetryEvent",
            "metric": "engagement_rate",
            "p25": anl_nodi_teleme_p25,
            "p50": anl_nodi_teleme_p50,
            "p90": anl_nodi_teleme_p90,
        }

    def filter_telemetry_event_above_nodi(self, min_engagement_rate: float = 21.0) -> List[AnalyticsNotificationDispatcherTelemetryEventRecord]:
        """Return TelemetryEvent records in notification_dispatcher where engagement_rate_nodi >= threshold."""
        return [r for r in self._anl_nodi_teleme_registry.values() if r.engagement_rate_nodi >= min_engagement_rate]

    def export_telemetry_event_snapshot_nodi(self) -> str:
        """Serialize TelemetryEvent notification_dispatcher registry state as JSON snapshot."""
        anl_nodi_teleme_rows = [
            {
                "id": r.telemetry_event_id,
                "stage": r.analytics_nodi_stage,
                "engagement_rate": r.engagement_rate_nodi,
                "score": r.compute_telemetry_event_score_nodi(),
            }
            for r in self._anl_nodi_teleme_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "notification_dispatcher", "entity": "TelemetryEvent", "rows": anl_nodi_teleme_rows}, indent=2)

@dataclass
class AnalyticsNotificationDispatcherCohortMetricRecord:
    """Alert & Notification Dispatcher record for CohortMetric in Analytics (ANL)."""
    cohort_metric_id: str
    analytics_nodi_stage: str = "AGGREGATED"
    retention_prob_nodi: float = 10.4
    anl_nodi_cohort_tags: List[str] = field(default_factory=lambda: ["ANL", "nodi", "cohort_metric"])
    anl_nodi_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_metric_score_nodi(self, weight: float = 1.67) -> float:
        """Evaluate nodi weighted retention_prob score for CohortMetric."""
        anl_nodi_cohort_raw = (self.retention_prob_nodi * weight) + 3.4
        anl_nodi_cohort_clamped = max(7.0, min(149.0, anl_nodi_cohort_raw))
        return round(anl_nodi_cohort_clamped, 4)

    def validate_cohort_metric_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CohortMetric notification_dispatcher invariants and retention_prob bounds [7.0, 149.0]."""
        anl_nodi_cohort_issues: List[str] = []
        if not self.cohort_metric_id:
            anl_nodi_cohort_issues.append("ANL-nodi-02: missing cohort_metric_id")
        if self.retention_prob_nodi < 7.0 or self.retention_prob_nodi > 149.0:
            anl_nodi_cohort_issues.append(f"ANL-nodi-02: retention_prob={self.retention_prob_nodi} outside [7.0, 149.0]")
        if self.analytics_nodi_stage not in ANL_NOTIFICATION_DISPATCHER_STATES:
            anl_nodi_cohort_issues.append(f"ANL-nodi-02: invalid stage {self.analytics_nodi_stage}")
        return len(anl_nodi_cohort_issues) == 0, anl_nodi_cohort_issues


class AnalyticsNotificationDispatcherCohortMetricProcessor:
    """Alert & Notification Dispatcher processor for CohortMetric within Analytics (ANL)."""

    ANL_COHORT_METRIC_LIMIT = 149
    ANL_COHORT_METRIC_FACTOR = 1.67

    def __init__(self):
        self._anl_nodi_cohort_registry: Dict[str, AnalyticsNotificationDispatcherCohortMetricRecord] = {}
        self._anl_nodi_cohort_audit: List[str] = []

    def upsert_cohort_metric_nodi(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsNotificationDispatcherCohortMetricRecord:
        """Create or update CohortMetric record with retention_prob in notification_dispatcher."""
        anl_nodi_cohort_rec = AnalyticsNotificationDispatcherCohortMetricRecord(
            cohort_metric_id=rec_id,
            analytics_nodi_stage=stage,
            retention_prob_nodi=float(value),
        )
        self._anl_nodi_cohort_registry[rec_id] = anl_nodi_cohort_rec
        self._anl_nodi_cohort_audit.append(f"ANL:nodi:CohortMetric:{rec_id}={value:.2f}")
        return anl_nodi_cohort_rec

    def audit_cohort_metric_drift(self, anl_nodi_cohort_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CohortMetric threshold drift and integrity digest."""
        anl_nodi_cohort_breaches = [x for x in anl_nodi_cohort_obs if x < 7.0 or x > 149.0]
        anl_nodi_cohort_digest_src = f"ANL:nodi:CohortMetric:{len(anl_nodi_cohort_obs)}:{len(anl_nodi_cohort_breaches)}"
        anl_nodi_cohort_digest = hashlib.sha256(anl_nodi_cohort_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_nodi_cohort_ratio = round(len(anl_nodi_cohort_breaches) / float(len(anl_nodi_cohort_obs)), 4) if anl_nodi_cohort_obs else 0.0
        return {
            "entity": "CohortMetric",
            "total": len(anl_nodi_cohort_obs),
            "breaches": len(anl_nodi_cohort_breaches),
            "breach_ratio": anl_nodi_cohort_ratio,
            "digest": anl_nodi_cohort_digest,
        }

    def filter_cohort_metric_above_nodi(self, min_retention_prob: float = 10.5) -> List[AnalyticsNotificationDispatcherCohortMetricRecord]:
        """Return CohortMetric records in notification_dispatcher where retention_prob_nodi >= threshold."""
        return [r for r in self._anl_nodi_cohort_registry.values() if r.retention_prob_nodi >= min_retention_prob]

    def export_cohort_metric_snapshot_nodi(self) -> str:
        """Serialize CohortMetric notification_dispatcher registry state as JSON snapshot."""
        anl_nodi_cohort_rows = [
            {
                "id": r.cohort_metric_id,
                "stage": r.analytics_nodi_stage,
                "retention_prob": r.retention_prob_nodi,
                "score": r.compute_cohort_metric_score_nodi(),
            }
            for r in self._anl_nodi_cohort_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "notification_dispatcher", "entity": "CohortMetric", "rows": anl_nodi_cohort_rows}, indent=2)

@dataclass
class AnalyticsNotificationDispatcherRetentionScoreRecord:
    """Alert & Notification Dispatcher record for RetentionScore in Analytics (ANL)."""
    retention_score_id: str
    analytics_nodi_stage: str = "CALIBRATED"
    active_minutes_nodi: float = 19.9
    anl_nodi_retent_tags: List[str] = field(default_factory=lambda: ["ANL", "nodi", "retention_score"])
    anl_nodi_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_score_score_nodi(self, weight: float = 1.84) -> float:
        """Evaluate nodi weighted active_minutes score for RetentionScore."""
        anl_nodi_retent_raw = (self.active_minutes_nodi * weight) + 1.9
        anl_nodi_retent_clamped = max(18.0, min(178.0, anl_nodi_retent_raw))
        return round(anl_nodi_retent_clamped, 4)

    def validate_retention_score_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RetentionScore notification_dispatcher invariants and active_minutes bounds [18.0, 178.0]."""
        anl_nodi_retent_issues: List[str] = []
        if not self.retention_score_id:
            anl_nodi_retent_issues.append("ANL-nodi-03: missing retention_score_id")
        if self.active_minutes_nodi < 18.0 or self.active_minutes_nodi > 178.0:
            anl_nodi_retent_issues.append(f"ANL-nodi-03: active_minutes={self.active_minutes_nodi} outside [18.0, 178.0]")
        if self.analytics_nodi_stage not in ANL_NOTIFICATION_DISPATCHER_STATES:
            anl_nodi_retent_issues.append(f"ANL-nodi-03: invalid stage {self.analytics_nodi_stage}")
        return len(anl_nodi_retent_issues) == 0, anl_nodi_retent_issues


class AnalyticsNotificationDispatcherRetentionScoreProcessor:
    """Alert & Notification Dispatcher processor for RetentionScore within Analytics (ANL)."""

    ANL_RETENTION_SCORE_LIMIT = 178
    ANL_RETENTION_SCORE_FACTOR = 1.84

    def __init__(self):
        self._anl_nodi_retent_registry: Dict[str, AnalyticsNotificationDispatcherRetentionScoreRecord] = {}
        self._anl_nodi_retent_audit: List[str] = []

    def upsert_retention_score_nodi(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> AnalyticsNotificationDispatcherRetentionScoreRecord:
        """Create or update RetentionScore record with active_minutes in notification_dispatcher."""
        anl_nodi_retent_rec = AnalyticsNotificationDispatcherRetentionScoreRecord(
            retention_score_id=rec_id,
            analytics_nodi_stage=stage,
            active_minutes_nodi=float(value),
        )
        self._anl_nodi_retent_registry[rec_id] = anl_nodi_retent_rec
        self._anl_nodi_retent_audit.append(f"ANL:nodi:RetentionScore:{rec_id}={value:.2f}")
        return anl_nodi_retent_rec

    def entropy_retention_score_buckets(self, anl_nodi_retent_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for RetentionScore."""
        if not anl_nodi_retent_points:
            return {"entity": "RetentionScore", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        anl_nodi_retent_lo, anl_nodi_retent_hi = min(anl_nodi_retent_points), max(anl_nodi_retent_points)
        anl_nodi_retent_span = (anl_nodi_retent_hi - anl_nodi_retent_lo) or 1.0
        anl_nodi_retent_hist = [0] * bins
        for anl_nodi_retent_p in anl_nodi_retent_points:
            anl_nodi_retent_bi = min(bins - 1, int(((anl_nodi_retent_p - anl_nodi_retent_lo) / anl_nodi_retent_span) * bins))
            anl_nodi_retent_hist[anl_nodi_retent_bi] += 1
        anl_nodi_retent_tot = float(len(anl_nodi_retent_points))
        anl_nodi_retent_ent = -sum((c / anl_nodi_retent_tot) * math.log2(c / anl_nodi_retent_tot) for c in anl_nodi_retent_hist if c > 0)
        return {
            "entity": "RetentionScore",
            "bins": anl_nodi_retent_hist,
            "entropy": round(anl_nodi_retent_ent, 4),
        }

    def filter_retention_score_above_nodi(self, min_active_minutes: float = 25.0) -> List[AnalyticsNotificationDispatcherRetentionScoreRecord]:
        """Return RetentionScore records in notification_dispatcher where active_minutes_nodi >= threshold."""
        return [r for r in self._anl_nodi_retent_registry.values() if r.active_minutes_nodi >= min_active_minutes]

    def export_retention_score_snapshot_nodi(self) -> str:
        """Serialize RetentionScore notification_dispatcher registry state as JSON snapshot."""
        anl_nodi_retent_rows = [
            {
                "id": r.retention_score_id,
                "stage": r.analytics_nodi_stage,
                "active_minutes": r.active_minutes_nodi,
                "score": r.compute_retention_score_score_nodi(),
            }
            for r in self._anl_nodi_retent_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "notification_dispatcher", "entity": "RetentionScore", "rows": anl_nodi_retent_rows}, indent=2)

@dataclass
class AnalyticsNotificationDispatcherEngagementIndexRecord:
    """Alert & Notification Dispatcher record for EngagementIndex in Analytics (ANL)."""
    engagement_index_id: str
    analytics_nodi_stage: str = "ARCHIVED"
    mastery_delta_nodi: float = 4.4
    anl_nodi_engage_tags: List[str] = field(default_factory=lambda: ["ANL", "nodi", "engagement_index"])
    anl_nodi_engage_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_engagement_index_score_nodi(self, weight: float = 1.16) -> float:
        """Evaluate nodi weighted mastery_delta score for EngagementIndex."""
        anl_nodi_engage_raw = (self.mastery_delta_nodi * weight) + 0.4
        anl_nodi_engage_clamped = max(4.0, min(57.0, anl_nodi_engage_raw))
        return round(anl_nodi_engage_clamped, 4)

    def validate_engagement_index_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify EngagementIndex notification_dispatcher invariants and mastery_delta bounds [4.0, 57.0]."""
        anl_nodi_engage_issues: List[str] = []
        if not self.engagement_index_id:
            anl_nodi_engage_issues.append("ANL-nodi-04: missing engagement_index_id")
        if self.mastery_delta_nodi < 4.0 or self.mastery_delta_nodi > 57.0:
            anl_nodi_engage_issues.append(f"ANL-nodi-04: mastery_delta={self.mastery_delta_nodi} outside [4.0, 57.0]")
        if self.analytics_nodi_stage not in ANL_NOTIFICATION_DISPATCHER_STATES:
            anl_nodi_engage_issues.append(f"ANL-nodi-04: invalid stage {self.analytics_nodi_stage}")
        return len(anl_nodi_engage_issues) == 0, anl_nodi_engage_issues


class AnalyticsNotificationDispatcherEngagementIndexProcessor:
    """Alert & Notification Dispatcher processor for EngagementIndex within Analytics (ANL)."""

    ANL_ENGAGEMENT_INDEX_LIMIT = 57
    ANL_ENGAGEMENT_INDEX_FACTOR = 1.16

    def __init__(self):
        self._anl_nodi_engage_registry: Dict[str, AnalyticsNotificationDispatcherEngagementIndexRecord] = {}
        self._anl_nodi_engage_audit: List[str] = []

    def upsert_engagement_index_nodi(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> AnalyticsNotificationDispatcherEngagementIndexRecord:
        """Create or update EngagementIndex record with mastery_delta in notification_dispatcher."""
        anl_nodi_engage_rec = AnalyticsNotificationDispatcherEngagementIndexRecord(
            engagement_index_id=rec_id,
            analytics_nodi_stage=stage,
            mastery_delta_nodi=float(value),
        )
        self._anl_nodi_engage_registry[rec_id] = anl_nodi_engage_rec
        self._anl_nodi_engage_audit.append(f"ANL:nodi:EngagementIndex:{rec_id}={value:.2f}")
        return anl_nodi_engage_rec

    def evaluate_engagement_index_cohort(self, anl_nodi_engage_samples: List[float]) -> Dict[str, Any]:
        """Compute EngagementIndex cohort dispersion and z-score outlier count."""
        if not anl_nodi_engage_samples:
            return {"entity": "EngagementIndex", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        anl_nodi_engage_scaled = [round((v * self.ANL_ENGAGEMENT_INDEX_FACTOR) + 0.4, 4) for v in anl_nodi_engage_samples]
        anl_nodi_engage_n = len(anl_nodi_engage_scaled)
        anl_nodi_engage_mean = sum(anl_nodi_engage_scaled) / float(anl_nodi_engage_n)
        anl_nodi_engage_var = sum((x - anl_nodi_engage_mean) ** 2 for x in anl_nodi_engage_scaled) / float(anl_nodi_engage_n)
        anl_nodi_engage_std = math.sqrt(anl_nodi_engage_var) or 1e-6
        anl_nodi_engage_outliers = sum(1 for x in anl_nodi_engage_scaled if abs(x - anl_nodi_engage_mean) > 2.0 * anl_nodi_engage_std)
        return {
            "entity": "EngagementIndex",
            "metric": "mastery_delta",
            "count": anl_nodi_engage_n,
            "mean": round(anl_nodi_engage_mean, 4),
            "std_dev": round(anl_nodi_engage_std, 4),
            "outliers": anl_nodi_engage_outliers,
        }

    def filter_engagement_index_above_nodi(self, min_mastery_delta: float = 14.5) -> List[AnalyticsNotificationDispatcherEngagementIndexRecord]:
        """Return EngagementIndex records in notification_dispatcher where mastery_delta_nodi >= threshold."""
        return [r for r in self._anl_nodi_engage_registry.values() if r.mastery_delta_nodi >= min_mastery_delta]

    def export_engagement_index_snapshot_nodi(self) -> str:
        """Serialize EngagementIndex notification_dispatcher registry state as JSON snapshot."""
        anl_nodi_engage_rows = [
            {
                "id": r.engagement_index_id,
                "stage": r.analytics_nodi_stage,
                "mastery_delta": r.mastery_delta_nodi,
                "score": r.compute_engagement_index_score_nodi(),
            }
            for r in self._anl_nodi_engage_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "notification_dispatcher", "entity": "EngagementIndex", "rows": anl_nodi_engage_rows}, indent=2)

@dataclass
class AnalyticsNotificationDispatcherDropoutRiskRecord:
    """Alert & Notification Dispatcher record for DropoutRisk in Analytics (ANL)."""
    dropout_risk_id: str
    analytics_nodi_stage: str = "COLLECTED"
    engagement_rate_nodi: float = 18.6
    anl_nodi_dropou_tags: List[str] = field(default_factory=lambda: ["ANL", "nodi", "dropout_risk"])
    anl_nodi_dropou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dropout_risk_score_nodi(self, weight: float = 1.33) -> float:
        """Evaluate nodi weighted engagement_rate score for DropoutRisk."""
        anl_nodi_dropou_raw = (self.engagement_rate_nodi * weight) + 3.6
        anl_nodi_dropou_clamped = max(15.0, min(86.0, anl_nodi_dropou_raw))
        return round(anl_nodi_dropou_clamped, 4)

    def validate_dropout_risk_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DropoutRisk notification_dispatcher invariants and engagement_rate bounds [15.0, 86.0]."""
        anl_nodi_dropou_issues: List[str] = []
        if not self.dropout_risk_id:
            anl_nodi_dropou_issues.append("ANL-nodi-05: missing dropout_risk_id")
        if self.engagement_rate_nodi < 15.0 or self.engagement_rate_nodi > 86.0:
            anl_nodi_dropou_issues.append(f"ANL-nodi-05: engagement_rate={self.engagement_rate_nodi} outside [15.0, 86.0]")
        if self.analytics_nodi_stage not in ANL_NOTIFICATION_DISPATCHER_STATES:
            anl_nodi_dropou_issues.append(f"ANL-nodi-05: invalid stage {self.analytics_nodi_stage}")
        return len(anl_nodi_dropou_issues) == 0, anl_nodi_dropou_issues


class AnalyticsNotificationDispatcherDropoutRiskProcessor:
    """Alert & Notification Dispatcher processor for DropoutRisk within Analytics (ANL)."""

    ANL_DROPOUT_RISK_LIMIT = 86
    ANL_DROPOUT_RISK_FACTOR = 1.33

    def __init__(self):
        self._anl_nodi_dropou_registry: Dict[str, AnalyticsNotificationDispatcherDropoutRiskRecord] = {}
        self._anl_nodi_dropou_audit: List[str] = []

    def upsert_dropout_risk_nodi(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsNotificationDispatcherDropoutRiskRecord:
        """Create or update DropoutRisk record with engagement_rate in notification_dispatcher."""
        anl_nodi_dropou_rec = AnalyticsNotificationDispatcherDropoutRiskRecord(
            dropout_risk_id=rec_id,
            analytics_nodi_stage=stage,
            engagement_rate_nodi=float(value),
        )
        self._anl_nodi_dropou_registry[rec_id] = anl_nodi_dropou_rec
        self._anl_nodi_dropou_audit.append(f"ANL:nodi:DropoutRisk:{rec_id}={value:.2f}")
        return anl_nodi_dropou_rec

    def smooth_dropout_risk_series(self, anl_nodi_dropou_series: List[float], alpha: float = 0.59) -> Dict[str, Any]:
        """Apply exponential smoothing over DropoutRisk engagement_rate time series."""
        if not anl_nodi_dropou_series:
            return {"entity": "DropoutRisk", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        anl_nodi_dropou_ema = anl_nodi_dropou_series[0] * self.ANL_DROPOUT_RISK_FACTOR
        anl_nodi_dropou_prev = anl_nodi_dropou_ema
        for anl_nodi_dropou_pt in anl_nodi_dropou_series[1:]:
            anl_nodi_dropou_prev = anl_nodi_dropou_ema
            anl_nodi_dropou_adj = (anl_nodi_dropou_pt * self.ANL_DROPOUT_RISK_FACTOR) + 3.6
            anl_nodi_dropou_ema = (alpha * anl_nodi_dropou_adj) + ((1.0 - alpha) * anl_nodi_dropou_ema)
        return {
            "entity": "DropoutRisk",
            "metric": "engagement_rate",
            "ema": round(anl_nodi_dropou_ema, 4),
            "slope": round(anl_nodi_dropou_ema - anl_nodi_dropou_prev, 4),
        }

    def filter_dropout_risk_above_nodi(self, min_engagement_rate: float = 29.0) -> List[AnalyticsNotificationDispatcherDropoutRiskRecord]:
        """Return DropoutRisk records in notification_dispatcher where engagement_rate_nodi >= threshold."""
        return [r for r in self._anl_nodi_dropou_registry.values() if r.engagement_rate_nodi >= min_engagement_rate]

    def export_dropout_risk_snapshot_nodi(self) -> str:
        """Serialize DropoutRisk notification_dispatcher registry state as JSON snapshot."""
        anl_nodi_dropou_rows = [
            {
                "id": r.dropout_risk_id,
                "stage": r.analytics_nodi_stage,
                "engagement_rate": r.engagement_rate_nodi,
                "score": r.compute_dropout_risk_score_nodi(),
            }
            for r in self._anl_nodi_dropou_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "notification_dispatcher", "entity": "DropoutRisk", "rows": anl_nodi_dropou_rows}, indent=2)

@dataclass
class AnalyticsNotificationDispatcherMasteryTrendRecord:
    """Alert & Notification Dispatcher record for MasteryTrend in Analytics (ANL)."""
    mastery_trend_id: str
    analytics_nodi_stage: str = "AGGREGATED"
    retention_prob_nodi: float = 3.1
    anl_nodi_master_tags: List[str] = field(default_factory=lambda: ["ANL", "nodi", "mastery_trend"])
    anl_nodi_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_trend_score_nodi(self, weight: float = 1.5) -> float:
        """Evaluate nodi weighted retention_prob score for MasteryTrend."""
        anl_nodi_master_raw = (self.retention_prob_nodi * weight) + 2.1
        anl_nodi_master_clamped = max(1.0, min(115.0, anl_nodi_master_raw))
        return round(anl_nodi_master_clamped, 4)

    def validate_mastery_trend_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MasteryTrend notification_dispatcher invariants and retention_prob bounds [1.0, 115.0]."""
        anl_nodi_master_issues: List[str] = []
        if not self.mastery_trend_id:
            anl_nodi_master_issues.append("ANL-nodi-06: missing mastery_trend_id")
        if self.retention_prob_nodi < 1.0 or self.retention_prob_nodi > 115.0:
            anl_nodi_master_issues.append(f"ANL-nodi-06: retention_prob={self.retention_prob_nodi} outside [1.0, 115.0]")
        if self.analytics_nodi_stage not in ANL_NOTIFICATION_DISPATCHER_STATES:
            anl_nodi_master_issues.append(f"ANL-nodi-06: invalid stage {self.analytics_nodi_stage}")
        return len(anl_nodi_master_issues) == 0, anl_nodi_master_issues


class AnalyticsNotificationDispatcherMasteryTrendProcessor:
    """Alert & Notification Dispatcher processor for MasteryTrend within Analytics (ANL)."""

    ANL_MASTERY_TREND_LIMIT = 115
    ANL_MASTERY_TREND_FACTOR = 1.5

    def __init__(self):
        self._anl_nodi_master_registry: Dict[str, AnalyticsNotificationDispatcherMasteryTrendRecord] = {}
        self._anl_nodi_master_audit: List[str] = []

    def upsert_mastery_trend_nodi(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsNotificationDispatcherMasteryTrendRecord:
        """Create or update MasteryTrend record with retention_prob in notification_dispatcher."""
        anl_nodi_master_rec = AnalyticsNotificationDispatcherMasteryTrendRecord(
            mastery_trend_id=rec_id,
            analytics_nodi_stage=stage,
            retention_prob_nodi=float(value),
        )
        self._anl_nodi_master_registry[rec_id] = anl_nodi_master_rec
        self._anl_nodi_master_audit.append(f"ANL:nodi:MasteryTrend:{rec_id}={value:.2f}")
        return anl_nodi_master_rec

    def quantiles_mastery_trend_band(self, anl_nodi_master_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MasteryTrend retention_prob."""
        if not anl_nodi_master_values:
            return {"entity": "MasteryTrend", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_nodi_master_sorted = sorted(round(v * self.ANL_MASTERY_TREND_FACTOR + 2.1, 4) for v in anl_nodi_master_values)
        anl_nodi_master_k = len(anl_nodi_master_sorted) - 1
        anl_nodi_master_p25 = anl_nodi_master_sorted[int(0.25 * anl_nodi_master_k)]
        anl_nodi_master_p50 = anl_nodi_master_sorted[int(0.50 * anl_nodi_master_k)]
        anl_nodi_master_p90 = anl_nodi_master_sorted[int(0.90 * anl_nodi_master_k)]
        return {
            "entity": "MasteryTrend",
            "metric": "retention_prob",
            "p25": anl_nodi_master_p25,
            "p50": anl_nodi_master_p50,
            "p90": anl_nodi_master_p90,
        }

    def filter_mastery_trend_above_nodi(self, min_retention_prob: float = 18.5) -> List[AnalyticsNotificationDispatcherMasteryTrendRecord]:
        """Return MasteryTrend records in notification_dispatcher where retention_prob_nodi >= threshold."""
        return [r for r in self._anl_nodi_master_registry.values() if r.retention_prob_nodi >= min_retention_prob]

    def export_mastery_trend_snapshot_nodi(self) -> str:
        """Serialize MasteryTrend notification_dispatcher registry state as JSON snapshot."""
        anl_nodi_master_rows = [
            {
                "id": r.mastery_trend_id,
                "stage": r.analytics_nodi_stage,
                "retention_prob": r.retention_prob_nodi,
                "score": r.compute_mastery_trend_score_nodi(),
            }
            for r in self._anl_nodi_master_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "notification_dispatcher", "entity": "MasteryTrend", "rows": anl_nodi_master_rows}, indent=2)
