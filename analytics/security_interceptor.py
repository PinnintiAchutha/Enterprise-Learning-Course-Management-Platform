"""Enterprise LMS Analytics: Security Boundary Interceptor.

Domain Code: ANL | Module: analytics.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for TelemetryEvent, CohortMetric, and RetentionScore.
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

ANL_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
ANL_SECURITY_INTERCEPTOR_SEED = 199
ANL_SECURITY_INTERCEPTOR_STATES = ('COLLECTED', 'AGGREGATED', 'CALIBRATED', 'ARCHIVED')
ANL_SECURITY_INTERCEPTOR_METRICS = ('engagement_rate', 'retention_prob', 'active_minutes', 'mastery_delta')


@dataclass
class AnalyticsSecurityInterceptorDescriptor:
    """Typed descriptor for Analytics TelemetryEvent (ANL)."""
    analytics_uid: str = field(default_factory=lambda: f"ANL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TelemetryEvent"
    lifecycle_state: str = "COLLECTED"
    engagement_rate: float = 0.74
    retention_prob: float = 1.95
    active_minutes: float = 29.0
    mastery_delta: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["analytics", "anl", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_anl(self) -> str:
        """Generate deterministic SHA-256 signature for TelemetryEvent."""
        raw_str = f"{self.analytics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.engagement_rate:.4f}|anl_security_interceptor_199"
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

class AnalyticsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Analytics (ANL)."""

    def __init__(self, capacity: float = 59.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._analytics_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_telemetry_event_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for TelemetryEvent actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._analytics_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._analytics_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._analytics_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_cohort_metric_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from CohortMetric input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class AnalyticsSecurityInterceptorTelemetryEventRecord:
    """Security Boundary Interceptor record for TelemetryEvent in Analytics (ANL)."""
    telemetry_event_id: str
    analytics_sein_stage: str = "COLLECTED"
    engagement_rate_sein: float = 28.3
    anl_sein_teleme_tags: List[str] = field(default_factory=lambda: ["ANL", "sein", "telemetry_event"])
    anl_sein_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_event_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted engagement_rate score for TelemetryEvent."""
        anl_sein_teleme_raw = (self.engagement_rate_sein * weight) + 3.3
        anl_sein_teleme_clamped = max(25.0, min(99.0, anl_sein_teleme_raw))
        return round(anl_sein_teleme_clamped, 4)

    def validate_telemetry_event_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryEvent security_interceptor invariants and engagement_rate bounds [25.0, 99.0]."""
        anl_sein_teleme_issues: List[str] = []
        if not self.telemetry_event_id:
            anl_sein_teleme_issues.append("ANL-sein-01: missing telemetry_event_id")
        if self.engagement_rate_sein < 25.0 or self.engagement_rate_sein > 99.0:
            anl_sein_teleme_issues.append(f"ANL-sein-01: engagement_rate={self.engagement_rate_sein} outside [25.0, 99.0]")
        if self.analytics_sein_stage not in ANL_SECURITY_INTERCEPTOR_STATES:
            anl_sein_teleme_issues.append(f"ANL-sein-01: invalid stage {self.analytics_sein_stage}")
        return len(anl_sein_teleme_issues) == 0, anl_sein_teleme_issues


class AnalyticsSecurityInterceptorTelemetryEventProcessor:
    """Security Boundary Interceptor processor for TelemetryEvent within Analytics (ANL)."""

    ANL_TELEMETRY_EVENT_LIMIT = 99
    ANL_TELEMETRY_EVENT_FACTOR = 1.29

    def __init__(self):
        self._anl_sein_teleme_registry: Dict[str, AnalyticsSecurityInterceptorTelemetryEventRecord] = {}
        self._anl_sein_teleme_audit: List[str] = []

    def upsert_telemetry_event_sein(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsSecurityInterceptorTelemetryEventRecord:
        """Create or update TelemetryEvent record with engagement_rate in security_interceptor."""
        anl_sein_teleme_rec = AnalyticsSecurityInterceptorTelemetryEventRecord(
            telemetry_event_id=rec_id,
            analytics_sein_stage=stage,
            engagement_rate_sein=float(value),
        )
        self._anl_sein_teleme_registry[rec_id] = anl_sein_teleme_rec
        self._anl_sein_teleme_audit.append(f"ANL:sein:TelemetryEvent:{rec_id}={value:.2f}")
        return anl_sein_teleme_rec

    def entropy_telemetry_event_buckets(self, anl_sein_teleme_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TelemetryEvent."""
        if not anl_sein_teleme_points:
            return {"entity": "TelemetryEvent", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        anl_sein_teleme_lo, anl_sein_teleme_hi = min(anl_sein_teleme_points), max(anl_sein_teleme_points)
        anl_sein_teleme_span = (anl_sein_teleme_hi - anl_sein_teleme_lo) or 1.0
        anl_sein_teleme_hist = [0] * bins
        for anl_sein_teleme_p in anl_sein_teleme_points:
            anl_sein_teleme_bi = min(bins - 1, int(((anl_sein_teleme_p - anl_sein_teleme_lo) / anl_sein_teleme_span) * bins))
            anl_sein_teleme_hist[anl_sein_teleme_bi] += 1
        anl_sein_teleme_tot = float(len(anl_sein_teleme_points))
        anl_sein_teleme_ent = -sum((c / anl_sein_teleme_tot) * math.log2(c / anl_sein_teleme_tot) for c in anl_sein_teleme_hist if c > 0)
        return {
            "entity": "TelemetryEvent",
            "bins": anl_sein_teleme_hist,
            "entropy": round(anl_sein_teleme_ent, 4),
        }

    def filter_telemetry_event_above_sein(self, min_engagement_rate: float = 25.0) -> List[AnalyticsSecurityInterceptorTelemetryEventRecord]:
        """Return TelemetryEvent records in security_interceptor where engagement_rate_sein >= threshold."""
        return [r for r in self._anl_sein_teleme_registry.values() if r.engagement_rate_sein >= min_engagement_rate]

    def export_telemetry_event_snapshot_sein(self) -> str:
        """Serialize TelemetryEvent security_interceptor registry state as JSON snapshot."""
        anl_sein_teleme_rows = [
            {
                "id": r.telemetry_event_id,
                "stage": r.analytics_sein_stage,
                "engagement_rate": r.engagement_rate_sein,
                "score": r.compute_telemetry_event_score_sein(),
            }
            for r in self._anl_sein_teleme_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "security_interceptor", "entity": "TelemetryEvent", "rows": anl_sein_teleme_rows}, indent=2)

@dataclass
class AnalyticsSecurityInterceptorCohortMetricRecord:
    """Security Boundary Interceptor record for CohortMetric in Analytics (ANL)."""
    cohort_metric_id: str
    analytics_sein_stage: str = "AGGREGATED"
    retention_prob_sein: float = 15.4
    anl_sein_cohort_tags: List[str] = field(default_factory=lambda: ["ANL", "sein", "cohort_metric"])
    anl_sein_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_metric_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted retention_prob score for CohortMetric."""
        anl_sein_cohort_raw = (self.retention_prob_sein * weight) + 4.4
        anl_sein_cohort_clamped = max(11.0, min(128.0, anl_sein_cohort_raw))
        return round(anl_sein_cohort_clamped, 4)

    def validate_cohort_metric_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CohortMetric security_interceptor invariants and retention_prob bounds [11.0, 128.0]."""
        anl_sein_cohort_issues: List[str] = []
        if not self.cohort_metric_id:
            anl_sein_cohort_issues.append("ANL-sein-02: missing cohort_metric_id")
        if self.retention_prob_sein < 11.0 or self.retention_prob_sein > 128.0:
            anl_sein_cohort_issues.append(f"ANL-sein-02: retention_prob={self.retention_prob_sein} outside [11.0, 128.0]")
        if self.analytics_sein_stage not in ANL_SECURITY_INTERCEPTOR_STATES:
            anl_sein_cohort_issues.append(f"ANL-sein-02: invalid stage {self.analytics_sein_stage}")
        return len(anl_sein_cohort_issues) == 0, anl_sein_cohort_issues


class AnalyticsSecurityInterceptorCohortMetricProcessor:
    """Security Boundary Interceptor processor for CohortMetric within Analytics (ANL)."""

    ANL_COHORT_METRIC_LIMIT = 128
    ANL_COHORT_METRIC_FACTOR = 1.46

    def __init__(self):
        self._anl_sein_cohort_registry: Dict[str, AnalyticsSecurityInterceptorCohortMetricRecord] = {}
        self._anl_sein_cohort_audit: List[str] = []

    def upsert_cohort_metric_sein(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsSecurityInterceptorCohortMetricRecord:
        """Create or update CohortMetric record with retention_prob in security_interceptor."""
        anl_sein_cohort_rec = AnalyticsSecurityInterceptorCohortMetricRecord(
            cohort_metric_id=rec_id,
            analytics_sein_stage=stage,
            retention_prob_sein=float(value),
        )
        self._anl_sein_cohort_registry[rec_id] = anl_sein_cohort_rec
        self._anl_sein_cohort_audit.append(f"ANL:sein:CohortMetric:{rec_id}={value:.2f}")
        return anl_sein_cohort_rec

    def evaluate_cohort_metric_cohort(self, anl_sein_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortMetric cohort dispersion and z-score outlier count."""
        if not anl_sein_cohort_samples:
            return {"entity": "CohortMetric", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        anl_sein_cohort_scaled = [round((v * self.ANL_COHORT_METRIC_FACTOR) + 4.4, 4) for v in anl_sein_cohort_samples]
        anl_sein_cohort_n = len(anl_sein_cohort_scaled)
        anl_sein_cohort_mean = sum(anl_sein_cohort_scaled) / float(anl_sein_cohort_n)
        anl_sein_cohort_var = sum((x - anl_sein_cohort_mean) ** 2 for x in anl_sein_cohort_scaled) / float(anl_sein_cohort_n)
        anl_sein_cohort_std = math.sqrt(anl_sein_cohort_var) or 1e-6
        anl_sein_cohort_outliers = sum(1 for x in anl_sein_cohort_scaled if abs(x - anl_sein_cohort_mean) > 2.0 * anl_sein_cohort_std)
        return {
            "entity": "CohortMetric",
            "metric": "retention_prob",
            "count": anl_sein_cohort_n,
            "mean": round(anl_sein_cohort_mean, 4),
            "std_dev": round(anl_sein_cohort_std, 4),
            "outliers": anl_sein_cohort_outliers,
        }

    def filter_cohort_metric_above_sein(self, min_retention_prob: float = 14.5) -> List[AnalyticsSecurityInterceptorCohortMetricRecord]:
        """Return CohortMetric records in security_interceptor where retention_prob_sein >= threshold."""
        return [r for r in self._anl_sein_cohort_registry.values() if r.retention_prob_sein >= min_retention_prob]

    def export_cohort_metric_snapshot_sein(self) -> str:
        """Serialize CohortMetric security_interceptor registry state as JSON snapshot."""
        anl_sein_cohort_rows = [
            {
                "id": r.cohort_metric_id,
                "stage": r.analytics_sein_stage,
                "retention_prob": r.retention_prob_sein,
                "score": r.compute_cohort_metric_score_sein(),
            }
            for r in self._anl_sein_cohort_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "security_interceptor", "entity": "CohortMetric", "rows": anl_sein_cohort_rows}, indent=2)

@dataclass
class AnalyticsSecurityInterceptorRetentionScoreRecord:
    """Security Boundary Interceptor record for RetentionScore in Analytics (ANL)."""
    retention_score_id: str
    analytics_sein_stage: str = "CALIBRATED"
    active_minutes_sein: float = 22.8
    anl_sein_retent_tags: List[str] = field(default_factory=lambda: ["ANL", "sein", "retention_score"])
    anl_sein_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_score_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted active_minutes score for RetentionScore."""
        anl_sein_retent_raw = (self.active_minutes_sein * weight) + 0.8
        anl_sein_retent_clamped = max(22.0, min(157.0, anl_sein_retent_raw))
        return round(anl_sein_retent_clamped, 4)

    def validate_retention_score_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RetentionScore security_interceptor invariants and active_minutes bounds [22.0, 157.0]."""
        anl_sein_retent_issues: List[str] = []
        if not self.retention_score_id:
            anl_sein_retent_issues.append("ANL-sein-03: missing retention_score_id")
        if self.active_minutes_sein < 22.0 or self.active_minutes_sein > 157.0:
            anl_sein_retent_issues.append(f"ANL-sein-03: active_minutes={self.active_minutes_sein} outside [22.0, 157.0]")
        if self.analytics_sein_stage not in ANL_SECURITY_INTERCEPTOR_STATES:
            anl_sein_retent_issues.append(f"ANL-sein-03: invalid stage {self.analytics_sein_stage}")
        return len(anl_sein_retent_issues) == 0, anl_sein_retent_issues


class AnalyticsSecurityInterceptorRetentionScoreProcessor:
    """Security Boundary Interceptor processor for RetentionScore within Analytics (ANL)."""

    ANL_RETENTION_SCORE_LIMIT = 157
    ANL_RETENTION_SCORE_FACTOR = 1.63

    def __init__(self):
        self._anl_sein_retent_registry: Dict[str, AnalyticsSecurityInterceptorRetentionScoreRecord] = {}
        self._anl_sein_retent_audit: List[str] = []

    def upsert_retention_score_sein(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> AnalyticsSecurityInterceptorRetentionScoreRecord:
        """Create or update RetentionScore record with active_minutes in security_interceptor."""
        anl_sein_retent_rec = AnalyticsSecurityInterceptorRetentionScoreRecord(
            retention_score_id=rec_id,
            analytics_sein_stage=stage,
            active_minutes_sein=float(value),
        )
        self._anl_sein_retent_registry[rec_id] = anl_sein_retent_rec
        self._anl_sein_retent_audit.append(f"ANL:sein:RetentionScore:{rec_id}={value:.2f}")
        return anl_sein_retent_rec

    def smooth_retention_score_series(self, anl_sein_retent_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over RetentionScore active_minutes time series."""
        if not anl_sein_retent_series:
            return {"entity": "RetentionScore", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        anl_sein_retent_ema = anl_sein_retent_series[0] * self.ANL_RETENTION_SCORE_FACTOR
        anl_sein_retent_prev = anl_sein_retent_ema
        for anl_sein_retent_pt in anl_sein_retent_series[1:]:
            anl_sein_retent_prev = anl_sein_retent_ema
            anl_sein_retent_adj = (anl_sein_retent_pt * self.ANL_RETENTION_SCORE_FACTOR) + 0.8
            anl_sein_retent_ema = (alpha * anl_sein_retent_adj) + ((1.0 - alpha) * anl_sein_retent_ema)
        return {
            "entity": "RetentionScore",
            "metric": "active_minutes",
            "ema": round(anl_sein_retent_ema, 4),
            "slope": round(anl_sein_retent_ema - anl_sein_retent_prev, 4),
        }

    def filter_retention_score_above_sein(self, min_active_minutes: float = 29.0) -> List[AnalyticsSecurityInterceptorRetentionScoreRecord]:
        """Return RetentionScore records in security_interceptor where active_minutes_sein >= threshold."""
        return [r for r in self._anl_sein_retent_registry.values() if r.active_minutes_sein >= min_active_minutes]

    def export_retention_score_snapshot_sein(self) -> str:
        """Serialize RetentionScore security_interceptor registry state as JSON snapshot."""
        anl_sein_retent_rows = [
            {
                "id": r.retention_score_id,
                "stage": r.analytics_sein_stage,
                "active_minutes": r.active_minutes_sein,
                "score": r.compute_retention_score_score_sein(),
            }
            for r in self._anl_sein_retent_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "security_interceptor", "entity": "RetentionScore", "rows": anl_sein_retent_rows}, indent=2)

@dataclass
class AnalyticsSecurityInterceptorEngagementIndexRecord:
    """Security Boundary Interceptor record for EngagementIndex in Analytics (ANL)."""
    engagement_index_id: str
    analytics_sein_stage: str = "ARCHIVED"
    mastery_delta_sein: float = 9.9
    anl_sein_engage_tags: List[str] = field(default_factory=lambda: ["ANL", "sein", "engagement_index"])
    anl_sein_engage_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_engagement_index_score_sein(self, weight: float = 1.8) -> float:
        """Evaluate sein weighted mastery_delta score for EngagementIndex."""
        anl_sein_engage_raw = (self.mastery_delta_sein * weight) + 1.9
        anl_sein_engage_clamped = max(8.0, min(186.0, anl_sein_engage_raw))
        return round(anl_sein_engage_clamped, 4)

    def validate_engagement_index_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EngagementIndex security_interceptor invariants and mastery_delta bounds [8.0, 186.0]."""
        anl_sein_engage_issues: List[str] = []
        if not self.engagement_index_id:
            anl_sein_engage_issues.append("ANL-sein-04: missing engagement_index_id")
        if self.mastery_delta_sein < 8.0 or self.mastery_delta_sein > 186.0:
            anl_sein_engage_issues.append(f"ANL-sein-04: mastery_delta={self.mastery_delta_sein} outside [8.0, 186.0]")
        if self.analytics_sein_stage not in ANL_SECURITY_INTERCEPTOR_STATES:
            anl_sein_engage_issues.append(f"ANL-sein-04: invalid stage {self.analytics_sein_stage}")
        return len(anl_sein_engage_issues) == 0, anl_sein_engage_issues


class AnalyticsSecurityInterceptorEngagementIndexProcessor:
    """Security Boundary Interceptor processor for EngagementIndex within Analytics (ANL)."""

    ANL_ENGAGEMENT_INDEX_LIMIT = 186
    ANL_ENGAGEMENT_INDEX_FACTOR = 1.8

    def __init__(self):
        self._anl_sein_engage_registry: Dict[str, AnalyticsSecurityInterceptorEngagementIndexRecord] = {}
        self._anl_sein_engage_audit: List[str] = []

    def upsert_engagement_index_sein(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> AnalyticsSecurityInterceptorEngagementIndexRecord:
        """Create or update EngagementIndex record with mastery_delta in security_interceptor."""
        anl_sein_engage_rec = AnalyticsSecurityInterceptorEngagementIndexRecord(
            engagement_index_id=rec_id,
            analytics_sein_stage=stage,
            mastery_delta_sein=float(value),
        )
        self._anl_sein_engage_registry[rec_id] = anl_sein_engage_rec
        self._anl_sein_engage_audit.append(f"ANL:sein:EngagementIndex:{rec_id}={value:.2f}")
        return anl_sein_engage_rec

    def quantiles_engagement_index_band(self, anl_sein_engage_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EngagementIndex mastery_delta."""
        if not anl_sein_engage_values:
            return {"entity": "EngagementIndex", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_sein_engage_sorted = sorted(round(v * self.ANL_ENGAGEMENT_INDEX_FACTOR + 1.9, 4) for v in anl_sein_engage_values)
        anl_sein_engage_k = len(anl_sein_engage_sorted) - 1
        anl_sein_engage_p25 = anl_sein_engage_sorted[int(0.25 * anl_sein_engage_k)]
        anl_sein_engage_p50 = anl_sein_engage_sorted[int(0.50 * anl_sein_engage_k)]
        anl_sein_engage_p90 = anl_sein_engage_sorted[int(0.90 * anl_sein_engage_k)]
        return {
            "entity": "EngagementIndex",
            "metric": "mastery_delta",
            "p25": anl_sein_engage_p25,
            "p50": anl_sein_engage_p50,
            "p90": anl_sein_engage_p90,
        }

    def filter_engagement_index_above_sein(self, min_mastery_delta: float = 18.5) -> List[AnalyticsSecurityInterceptorEngagementIndexRecord]:
        """Return EngagementIndex records in security_interceptor where mastery_delta_sein >= threshold."""
        return [r for r in self._anl_sein_engage_registry.values() if r.mastery_delta_sein >= min_mastery_delta]

    def export_engagement_index_snapshot_sein(self) -> str:
        """Serialize EngagementIndex security_interceptor registry state as JSON snapshot."""
        anl_sein_engage_rows = [
            {
                "id": r.engagement_index_id,
                "stage": r.analytics_sein_stage,
                "mastery_delta": r.mastery_delta_sein,
                "score": r.compute_engagement_index_score_sein(),
            }
            for r in self._anl_sein_engage_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "security_interceptor", "entity": "EngagementIndex", "rows": anl_sein_engage_rows}, indent=2)

@dataclass
class AnalyticsSecurityInterceptorDropoutRiskRecord:
    """Security Boundary Interceptor record for DropoutRisk in Analytics (ANL)."""
    dropout_risk_id: str
    analytics_sein_stage: str = "COLLECTED"
    engagement_rate_sein: float = 22.0
    anl_sein_dropou_tags: List[str] = field(default_factory=lambda: ["ANL", "sein", "dropout_risk"])
    anl_sein_dropou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dropout_risk_score_sein(self, weight: float = 1.12) -> float:
        """Evaluate sein weighted engagement_rate score for DropoutRisk."""
        anl_sein_dropou_raw = (self.engagement_rate_sein * weight) + 3.0
        anl_sein_dropou_clamped = max(19.0, min(65.0, anl_sein_dropou_raw))
        return round(anl_sein_dropou_clamped, 4)

    def validate_dropout_risk_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DropoutRisk security_interceptor invariants and engagement_rate bounds [19.0, 65.0]."""
        anl_sein_dropou_issues: List[str] = []
        if not self.dropout_risk_id:
            anl_sein_dropou_issues.append("ANL-sein-05: missing dropout_risk_id")
        if self.engagement_rate_sein < 19.0 or self.engagement_rate_sein > 65.0:
            anl_sein_dropou_issues.append(f"ANL-sein-05: engagement_rate={self.engagement_rate_sein} outside [19.0, 65.0]")
        if self.analytics_sein_stage not in ANL_SECURITY_INTERCEPTOR_STATES:
            anl_sein_dropou_issues.append(f"ANL-sein-05: invalid stage {self.analytics_sein_stage}")
        return len(anl_sein_dropou_issues) == 0, anl_sein_dropou_issues


class AnalyticsSecurityInterceptorDropoutRiskProcessor:
    """Security Boundary Interceptor processor for DropoutRisk within Analytics (ANL)."""

    ANL_DROPOUT_RISK_LIMIT = 65
    ANL_DROPOUT_RISK_FACTOR = 1.12

    def __init__(self):
        self._anl_sein_dropou_registry: Dict[str, AnalyticsSecurityInterceptorDropoutRiskRecord] = {}
        self._anl_sein_dropou_audit: List[str] = []

    def upsert_dropout_risk_sein(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsSecurityInterceptorDropoutRiskRecord:
        """Create or update DropoutRisk record with engagement_rate in security_interceptor."""
        anl_sein_dropou_rec = AnalyticsSecurityInterceptorDropoutRiskRecord(
            dropout_risk_id=rec_id,
            analytics_sein_stage=stage,
            engagement_rate_sein=float(value),
        )
        self._anl_sein_dropou_registry[rec_id] = anl_sein_dropou_rec
        self._anl_sein_dropou_audit.append(f"ANL:sein:DropoutRisk:{rec_id}={value:.2f}")
        return anl_sein_dropou_rec

    def audit_dropout_risk_drift(self, anl_sein_dropou_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DropoutRisk threshold drift and integrity digest."""
        anl_sein_dropou_breaches = [x for x in anl_sein_dropou_obs if x < 19.0 or x > 65.0]
        anl_sein_dropou_digest_src = f"ANL:sein:DropoutRisk:{len(anl_sein_dropou_obs)}:{len(anl_sein_dropou_breaches)}"
        anl_sein_dropou_digest = hashlib.sha256(anl_sein_dropou_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_sein_dropou_ratio = round(len(anl_sein_dropou_breaches) / float(len(anl_sein_dropou_obs)), 4) if anl_sein_dropou_obs else 0.0
        return {
            "entity": "DropoutRisk",
            "total": len(anl_sein_dropou_obs),
            "breaches": len(anl_sein_dropou_breaches),
            "breach_ratio": anl_sein_dropou_ratio,
            "digest": anl_sein_dropou_digest,
        }

    def filter_dropout_risk_above_sein(self, min_engagement_rate: float = 33.0) -> List[AnalyticsSecurityInterceptorDropoutRiskRecord]:
        """Return DropoutRisk records in security_interceptor where engagement_rate_sein >= threshold."""
        return [r for r in self._anl_sein_dropou_registry.values() if r.engagement_rate_sein >= min_engagement_rate]

    def export_dropout_risk_snapshot_sein(self) -> str:
        """Serialize DropoutRisk security_interceptor registry state as JSON snapshot."""
        anl_sein_dropou_rows = [
            {
                "id": r.dropout_risk_id,
                "stage": r.analytics_sein_stage,
                "engagement_rate": r.engagement_rate_sein,
                "score": r.compute_dropout_risk_score_sein(),
            }
            for r in self._anl_sein_dropou_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "security_interceptor", "entity": "DropoutRisk", "rows": anl_sein_dropou_rows}, indent=2)

@dataclass
class AnalyticsSecurityInterceptorMasteryTrendRecord:
    """Security Boundary Interceptor record for MasteryTrend in Analytics (ANL)."""
    mastery_trend_id: str
    analytics_sein_stage: str = "AGGREGATED"
    retention_prob_sein: float = 9.1
    anl_sein_master_tags: List[str] = field(default_factory=lambda: ["ANL", "sein", "mastery_trend"])
    anl_sein_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_trend_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted retention_prob score for MasteryTrend."""
        anl_sein_master_raw = (self.retention_prob_sein * weight) + 4.1
        anl_sein_master_clamped = max(5.0, min(94.0, anl_sein_master_raw))
        return round(anl_sein_master_clamped, 4)

    def validate_mastery_trend_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MasteryTrend security_interceptor invariants and retention_prob bounds [5.0, 94.0]."""
        anl_sein_master_issues: List[str] = []
        if not self.mastery_trend_id:
            anl_sein_master_issues.append("ANL-sein-06: missing mastery_trend_id")
        if self.retention_prob_sein < 5.0 or self.retention_prob_sein > 94.0:
            anl_sein_master_issues.append(f"ANL-sein-06: retention_prob={self.retention_prob_sein} outside [5.0, 94.0]")
        if self.analytics_sein_stage not in ANL_SECURITY_INTERCEPTOR_STATES:
            anl_sein_master_issues.append(f"ANL-sein-06: invalid stage {self.analytics_sein_stage}")
        return len(anl_sein_master_issues) == 0, anl_sein_master_issues


class AnalyticsSecurityInterceptorMasteryTrendProcessor:
    """Security Boundary Interceptor processor for MasteryTrend within Analytics (ANL)."""

    ANL_MASTERY_TREND_LIMIT = 94
    ANL_MASTERY_TREND_FACTOR = 1.29

    def __init__(self):
        self._anl_sein_master_registry: Dict[str, AnalyticsSecurityInterceptorMasteryTrendRecord] = {}
        self._anl_sein_master_audit: List[str] = []

    def upsert_mastery_trend_sein(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsSecurityInterceptorMasteryTrendRecord:
        """Create or update MasteryTrend record with retention_prob in security_interceptor."""
        anl_sein_master_rec = AnalyticsSecurityInterceptorMasteryTrendRecord(
            mastery_trend_id=rec_id,
            analytics_sein_stage=stage,
            retention_prob_sein=float(value),
        )
        self._anl_sein_master_registry[rec_id] = anl_sein_master_rec
        self._anl_sein_master_audit.append(f"ANL:sein:MasteryTrend:{rec_id}={value:.2f}")
        return anl_sein_master_rec

    def entropy_mastery_trend_buckets(self, anl_sein_master_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MasteryTrend."""
        if not anl_sein_master_points:
            return {"entity": "MasteryTrend", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        anl_sein_master_lo, anl_sein_master_hi = min(anl_sein_master_points), max(anl_sein_master_points)
        anl_sein_master_span = (anl_sein_master_hi - anl_sein_master_lo) or 1.0
        anl_sein_master_hist = [0] * bins
        for anl_sein_master_p in anl_sein_master_points:
            anl_sein_master_bi = min(bins - 1, int(((anl_sein_master_p - anl_sein_master_lo) / anl_sein_master_span) * bins))
            anl_sein_master_hist[anl_sein_master_bi] += 1
        anl_sein_master_tot = float(len(anl_sein_master_points))
        anl_sein_master_ent = -sum((c / anl_sein_master_tot) * math.log2(c / anl_sein_master_tot) for c in anl_sein_master_hist if c > 0)
        return {
            "entity": "MasteryTrend",
            "bins": anl_sein_master_hist,
            "entropy": round(anl_sein_master_ent, 4),
        }

    def filter_mastery_trend_above_sein(self, min_retention_prob: float = 22.5) -> List[AnalyticsSecurityInterceptorMasteryTrendRecord]:
        """Return MasteryTrend records in security_interceptor where retention_prob_sein >= threshold."""
        return [r for r in self._anl_sein_master_registry.values() if r.retention_prob_sein >= min_retention_prob]

    def export_mastery_trend_snapshot_sein(self) -> str:
        """Serialize MasteryTrend security_interceptor registry state as JSON snapshot."""
        anl_sein_master_rows = [
            {
                "id": r.mastery_trend_id,
                "stage": r.analytics_sein_stage,
                "retention_prob": r.retention_prob_sein,
                "score": r.compute_mastery_trend_score_sein(),
            }
            for r in self._anl_sein_master_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "security_interceptor", "entity": "MasteryTrend", "rows": anl_sein_master_rows}, indent=2)
