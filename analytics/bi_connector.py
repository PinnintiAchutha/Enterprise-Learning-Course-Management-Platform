"""Enterprise LMS Analytics: Business Intelligence Data Connector.

Domain Code: ANL | Module: analytics.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for TelemetryEvent, CohortMetric, and RetentionScore.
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

ANL_BI_CONNECTOR_VERSION = "2.6.7"
ANL_BI_CONNECTOR_SEED = 227
ANL_BI_CONNECTOR_STATES = ('COLLECTED', 'AGGREGATED', 'CALIBRATED', 'ARCHIVED')
ANL_BI_CONNECTOR_METRICS = ('engagement_rate', 'retention_prob', 'active_minutes', 'mastery_delta')


@dataclass
class AnalyticsBiConnectorDescriptor:
    """Typed descriptor for Analytics TelemetryEvent (ANL)."""
    analytics_uid: str = field(default_factory=lambda: f"ANL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TelemetryEvent"
    lifecycle_state: str = "COLLECTED"
    engagement_rate: float = 0.52
    retention_prob: float = 1.85
    active_minutes: float = 57.0
    mastery_delta: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["analytics", "anl", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_anl(self) -> str:
        """Generate deterministic SHA-256 signature for TelemetryEvent."""
        raw_str = f"{self.analytics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.engagement_rate:.4f}|anl_bi_connector_227"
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

class AnalyticsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Analytics (ANL)."""

    def __init__(self, capacity: int = 327):
        self.capacity = capacity
        self._analytics_bi_connector_items: Dict[str, AnalyticsBiConnectorDescriptor] = {}
        self._analytics_bi_connector_events: List[str] = []

    def register_telemetry_event_anl(self, item: AnalyticsBiConnectorDescriptor) -> AnalyticsBiConnectorDescriptor:
        """Register TelemetryEvent descriptor inside Analytics bi_connector."""
        uid = item.analytics_uid
        self._analytics_bi_connector_items[uid] = item
        self._analytics_bi_connector_events.append(f"ANL:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_cohort_metric_anl(self) -> Dict[str, Any]:
        """Summarize engagement_rate and retention_prob across registered CohortMetric records."""
        items = list(self._analytics_bi_connector_items.values())
        if not items:
            return {"domain": "analytics", "archetype": "bi_connector", "count": 0, "engagement_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "engagement_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retention_prob", 0.0) for it in items) / len(items)
        return {
            "domain": "analytics",
            "archetype": "bi_connector",
            "count": len(items),
            "engagement_rate_avg": round(avg_m0, 4),
            "retention_prob_avg": round(avg_m1, 4),
        }

@dataclass
class AnalyticsBiConnectorTelemetryEventRecord:
    """Business Intelligence Data Connector record for TelemetryEvent in Analytics (ANL)."""
    telemetry_event_id: str
    analytics_bico_stage: str = "COLLECTED"
    engagement_rate_bico: float = 5.3
    anl_bico_teleme_tags: List[str] = field(default_factory=lambda: ["ANL", "bico", "telemetry_event"])
    anl_bico_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_event_score_bico(self, weight: float = 1.57) -> float:
        """Evaluate bico weighted engagement_rate score for TelemetryEvent."""
        anl_bico_teleme_raw = (self.engagement_rate_bico * weight) + 2.3
        anl_bico_teleme_clamped = max(3.0, min(127.0, anl_bico_teleme_raw))
        return round(anl_bico_teleme_clamped, 4)

    def validate_telemetry_event_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryEvent bi_connector invariants and engagement_rate bounds [3.0, 127.0]."""
        anl_bico_teleme_issues: List[str] = []
        if not self.telemetry_event_id:
            anl_bico_teleme_issues.append("ANL-bico-01: missing telemetry_event_id")
        if self.engagement_rate_bico < 3.0 or self.engagement_rate_bico > 127.0:
            anl_bico_teleme_issues.append(f"ANL-bico-01: engagement_rate={self.engagement_rate_bico} outside [3.0, 127.0]")
        if self.analytics_bico_stage not in ANL_BI_CONNECTOR_STATES:
            anl_bico_teleme_issues.append(f"ANL-bico-01: invalid stage {self.analytics_bico_stage}")
        return len(anl_bico_teleme_issues) == 0, anl_bico_teleme_issues


class AnalyticsBiConnectorTelemetryEventProcessor:
    """Business Intelligence Data Connector processor for TelemetryEvent within Analytics (ANL)."""

    ANL_TELEMETRY_EVENT_LIMIT = 127
    ANL_TELEMETRY_EVENT_FACTOR = 1.57

    def __init__(self):
        self._anl_bico_teleme_registry: Dict[str, AnalyticsBiConnectorTelemetryEventRecord] = {}
        self._anl_bico_teleme_audit: List[str] = []

    def upsert_telemetry_event_bico(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsBiConnectorTelemetryEventRecord:
        """Create or update TelemetryEvent record with engagement_rate in bi_connector."""
        anl_bico_teleme_rec = AnalyticsBiConnectorTelemetryEventRecord(
            telemetry_event_id=rec_id,
            analytics_bico_stage=stage,
            engagement_rate_bico=float(value),
        )
        self._anl_bico_teleme_registry[rec_id] = anl_bico_teleme_rec
        self._anl_bico_teleme_audit.append(f"ANL:bico:TelemetryEvent:{rec_id}={value:.2f}")
        return anl_bico_teleme_rec

    def audit_telemetry_event_drift(self, anl_bico_teleme_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TelemetryEvent threshold drift and integrity digest."""
        anl_bico_teleme_breaches = [x for x in anl_bico_teleme_obs if x < 3.0 or x > 127.0]
        anl_bico_teleme_digest_src = f"ANL:bico:TelemetryEvent:{len(anl_bico_teleme_obs)}:{len(anl_bico_teleme_breaches)}"
        anl_bico_teleme_digest = hashlib.sha256(anl_bico_teleme_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_bico_teleme_ratio = round(len(anl_bico_teleme_breaches) / float(len(anl_bico_teleme_obs)), 4) if anl_bico_teleme_obs else 0.0
        return {
            "entity": "TelemetryEvent",
            "total": len(anl_bico_teleme_obs),
            "breaches": len(anl_bico_teleme_breaches),
            "breach_ratio": anl_bico_teleme_ratio,
            "digest": anl_bico_teleme_digest,
        }

    def filter_telemetry_event_above_bico(self, min_engagement_rate: float = 3.0) -> List[AnalyticsBiConnectorTelemetryEventRecord]:
        """Return TelemetryEvent records in bi_connector where engagement_rate_bico >= threshold."""
        return [r for r in self._anl_bico_teleme_registry.values() if r.engagement_rate_bico >= min_engagement_rate]

    def export_telemetry_event_snapshot_bico(self) -> str:
        """Serialize TelemetryEvent bi_connector registry state as JSON snapshot."""
        anl_bico_teleme_rows = [
            {
                "id": r.telemetry_event_id,
                "stage": r.analytics_bico_stage,
                "engagement_rate": r.engagement_rate_bico,
                "score": r.compute_telemetry_event_score_bico(),
            }
            for r in self._anl_bico_teleme_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "bi_connector", "entity": "TelemetryEvent", "rows": anl_bico_teleme_rows}, indent=2)

@dataclass
class AnalyticsBiConnectorCohortMetricRecord:
    """Business Intelligence Data Connector record for CohortMetric in Analytics (ANL)."""
    cohort_metric_id: str
    analytics_bico_stage: str = "AGGREGATED"
    retention_prob_bico: float = 15.5
    anl_bico_cohort_tags: List[str] = field(default_factory=lambda: ["ANL", "bico", "cohort_metric"])
    anl_bico_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_metric_score_bico(self, weight: float = 1.74) -> float:
        """Evaluate bico weighted retention_prob score for CohortMetric."""
        anl_bico_cohort_raw = (self.retention_prob_bico * weight) + 1.5
        anl_bico_cohort_clamped = max(14.0, min(156.0, anl_bico_cohort_raw))
        return round(anl_bico_cohort_clamped, 4)

    def validate_cohort_metric_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CohortMetric bi_connector invariants and retention_prob bounds [14.0, 156.0]."""
        anl_bico_cohort_issues: List[str] = []
        if not self.cohort_metric_id:
            anl_bico_cohort_issues.append("ANL-bico-02: missing cohort_metric_id")
        if self.retention_prob_bico < 14.0 or self.retention_prob_bico > 156.0:
            anl_bico_cohort_issues.append(f"ANL-bico-02: retention_prob={self.retention_prob_bico} outside [14.0, 156.0]")
        if self.analytics_bico_stage not in ANL_BI_CONNECTOR_STATES:
            anl_bico_cohort_issues.append(f"ANL-bico-02: invalid stage {self.analytics_bico_stage}")
        return len(anl_bico_cohort_issues) == 0, anl_bico_cohort_issues


class AnalyticsBiConnectorCohortMetricProcessor:
    """Business Intelligence Data Connector processor for CohortMetric within Analytics (ANL)."""

    ANL_COHORT_METRIC_LIMIT = 156
    ANL_COHORT_METRIC_FACTOR = 1.74

    def __init__(self):
        self._anl_bico_cohort_registry: Dict[str, AnalyticsBiConnectorCohortMetricRecord] = {}
        self._anl_bico_cohort_audit: List[str] = []

    def upsert_cohort_metric_bico(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsBiConnectorCohortMetricRecord:
        """Create or update CohortMetric record with retention_prob in bi_connector."""
        anl_bico_cohort_rec = AnalyticsBiConnectorCohortMetricRecord(
            cohort_metric_id=rec_id,
            analytics_bico_stage=stage,
            retention_prob_bico=float(value),
        )
        self._anl_bico_cohort_registry[rec_id] = anl_bico_cohort_rec
        self._anl_bico_cohort_audit.append(f"ANL:bico:CohortMetric:{rec_id}={value:.2f}")
        return anl_bico_cohort_rec

    def entropy_cohort_metric_buckets(self, anl_bico_cohort_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CohortMetric."""
        if not anl_bico_cohort_points:
            return {"entity": "CohortMetric", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        anl_bico_cohort_lo, anl_bico_cohort_hi = min(anl_bico_cohort_points), max(anl_bico_cohort_points)
        anl_bico_cohort_span = (anl_bico_cohort_hi - anl_bico_cohort_lo) or 1.0
        anl_bico_cohort_hist = [0] * bins
        for anl_bico_cohort_p in anl_bico_cohort_points:
            anl_bico_cohort_bi = min(bins - 1, int(((anl_bico_cohort_p - anl_bico_cohort_lo) / anl_bico_cohort_span) * bins))
            anl_bico_cohort_hist[anl_bico_cohort_bi] += 1
        anl_bico_cohort_tot = float(len(anl_bico_cohort_points))
        anl_bico_cohort_ent = -sum((c / anl_bico_cohort_tot) * math.log2(c / anl_bico_cohort_tot) for c in anl_bico_cohort_hist if c > 0)
        return {
            "entity": "CohortMetric",
            "bins": anl_bico_cohort_hist,
            "entropy": round(anl_bico_cohort_ent, 4),
        }

    def filter_cohort_metric_above_bico(self, min_retention_prob: float = 17.5) -> List[AnalyticsBiConnectorCohortMetricRecord]:
        """Return CohortMetric records in bi_connector where retention_prob_bico >= threshold."""
        return [r for r in self._anl_bico_cohort_registry.values() if r.retention_prob_bico >= min_retention_prob]

    def export_cohort_metric_snapshot_bico(self) -> str:
        """Serialize CohortMetric bi_connector registry state as JSON snapshot."""
        anl_bico_cohort_rows = [
            {
                "id": r.cohort_metric_id,
                "stage": r.analytics_bico_stage,
                "retention_prob": r.retention_prob_bico,
                "score": r.compute_cohort_metric_score_bico(),
            }
            for r in self._anl_bico_cohort_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "bi_connector", "entity": "CohortMetric", "rows": anl_bico_cohort_rows}, indent=2)

@dataclass
class AnalyticsBiConnectorRetentionScoreRecord:
    """Business Intelligence Data Connector record for RetentionScore in Analytics (ANL)."""
    retention_score_id: str
    analytics_bico_stage: str = "CALIBRATED"
    active_minutes_bico: float = 25.7
    anl_bico_retent_tags: List[str] = field(default_factory=lambda: ["ANL", "bico", "retention_score"])
    anl_bico_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_score_score_bico(self, weight: float = 1.06) -> float:
        """Evaluate bico weighted active_minutes score for RetentionScore."""
        anl_bico_retent_raw = (self.active_minutes_bico * weight) + 0.7
        anl_bico_retent_clamped = max(25.0, min(185.0, anl_bico_retent_raw))
        return round(anl_bico_retent_clamped, 4)

    def validate_retention_score_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RetentionScore bi_connector invariants and active_minutes bounds [25.0, 185.0]."""
        anl_bico_retent_issues: List[str] = []
        if not self.retention_score_id:
            anl_bico_retent_issues.append("ANL-bico-03: missing retention_score_id")
        if self.active_minutes_bico < 25.0 or self.active_minutes_bico > 185.0:
            anl_bico_retent_issues.append(f"ANL-bico-03: active_minutes={self.active_minutes_bico} outside [25.0, 185.0]")
        if self.analytics_bico_stage not in ANL_BI_CONNECTOR_STATES:
            anl_bico_retent_issues.append(f"ANL-bico-03: invalid stage {self.analytics_bico_stage}")
        return len(anl_bico_retent_issues) == 0, anl_bico_retent_issues


class AnalyticsBiConnectorRetentionScoreProcessor:
    """Business Intelligence Data Connector processor for RetentionScore within Analytics (ANL)."""

    ANL_RETENTION_SCORE_LIMIT = 185
    ANL_RETENTION_SCORE_FACTOR = 1.06

    def __init__(self):
        self._anl_bico_retent_registry: Dict[str, AnalyticsBiConnectorRetentionScoreRecord] = {}
        self._anl_bico_retent_audit: List[str] = []

    def upsert_retention_score_bico(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> AnalyticsBiConnectorRetentionScoreRecord:
        """Create or update RetentionScore record with active_minutes in bi_connector."""
        anl_bico_retent_rec = AnalyticsBiConnectorRetentionScoreRecord(
            retention_score_id=rec_id,
            analytics_bico_stage=stage,
            active_minutes_bico=float(value),
        )
        self._anl_bico_retent_registry[rec_id] = anl_bico_retent_rec
        self._anl_bico_retent_audit.append(f"ANL:bico:RetentionScore:{rec_id}={value:.2f}")
        return anl_bico_retent_rec

    def evaluate_retention_score_cohort(self, anl_bico_retent_samples: List[float]) -> Dict[str, Any]:
        """Compute RetentionScore cohort dispersion and z-score outlier count."""
        if not anl_bico_retent_samples:
            return {"entity": "RetentionScore", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        anl_bico_retent_scaled = [round((v * self.ANL_RETENTION_SCORE_FACTOR) + 0.7, 4) for v in anl_bico_retent_samples]
        anl_bico_retent_n = len(anl_bico_retent_scaled)
        anl_bico_retent_mean = sum(anl_bico_retent_scaled) / float(anl_bico_retent_n)
        anl_bico_retent_var = sum((x - anl_bico_retent_mean) ** 2 for x in anl_bico_retent_scaled) / float(anl_bico_retent_n)
        anl_bico_retent_std = math.sqrt(anl_bico_retent_var) or 1e-6
        anl_bico_retent_outliers = sum(1 for x in anl_bico_retent_scaled if abs(x - anl_bico_retent_mean) > 2.0 * anl_bico_retent_std)
        return {
            "entity": "RetentionScore",
            "metric": "active_minutes",
            "count": anl_bico_retent_n,
            "mean": round(anl_bico_retent_mean, 4),
            "std_dev": round(anl_bico_retent_std, 4),
            "outliers": anl_bico_retent_outliers,
        }

    def filter_retention_score_above_bico(self, min_active_minutes: float = 32.0) -> List[AnalyticsBiConnectorRetentionScoreRecord]:
        """Return RetentionScore records in bi_connector where active_minutes_bico >= threshold."""
        return [r for r in self._anl_bico_retent_registry.values() if r.active_minutes_bico >= min_active_minutes]

    def export_retention_score_snapshot_bico(self) -> str:
        """Serialize RetentionScore bi_connector registry state as JSON snapshot."""
        anl_bico_retent_rows = [
            {
                "id": r.retention_score_id,
                "stage": r.analytics_bico_stage,
                "active_minutes": r.active_minutes_bico,
                "score": r.compute_retention_score_score_bico(),
            }
            for r in self._anl_bico_retent_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "bi_connector", "entity": "RetentionScore", "rows": anl_bico_retent_rows}, indent=2)

@dataclass
class AnalyticsBiConnectorEngagementIndexRecord:
    """Business Intelligence Data Connector record for EngagementIndex in Analytics (ANL)."""
    engagement_index_id: str
    analytics_bico_stage: str = "ARCHIVED"
    mastery_delta_bico: float = 15.6
    anl_bico_engage_tags: List[str] = field(default_factory=lambda: ["ANL", "bico", "engagement_index"])
    anl_bico_engage_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_engagement_index_score_bico(self, weight: float = 1.23) -> float:
        """Evaluate bico weighted mastery_delta score for EngagementIndex."""
        anl_bico_engage_raw = (self.mastery_delta_bico * weight) + 4.6
        anl_bico_engage_clamped = max(11.0, min(64.0, anl_bico_engage_raw))
        return round(anl_bico_engage_clamped, 4)

    def validate_engagement_index_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify EngagementIndex bi_connector invariants and mastery_delta bounds [11.0, 64.0]."""
        anl_bico_engage_issues: List[str] = []
        if not self.engagement_index_id:
            anl_bico_engage_issues.append("ANL-bico-04: missing engagement_index_id")
        if self.mastery_delta_bico < 11.0 or self.mastery_delta_bico > 64.0:
            anl_bico_engage_issues.append(f"ANL-bico-04: mastery_delta={self.mastery_delta_bico} outside [11.0, 64.0]")
        if self.analytics_bico_stage not in ANL_BI_CONNECTOR_STATES:
            anl_bico_engage_issues.append(f"ANL-bico-04: invalid stage {self.analytics_bico_stage}")
        return len(anl_bico_engage_issues) == 0, anl_bico_engage_issues


class AnalyticsBiConnectorEngagementIndexProcessor:
    """Business Intelligence Data Connector processor for EngagementIndex within Analytics (ANL)."""

    ANL_ENGAGEMENT_INDEX_LIMIT = 64
    ANL_ENGAGEMENT_INDEX_FACTOR = 1.23

    def __init__(self):
        self._anl_bico_engage_registry: Dict[str, AnalyticsBiConnectorEngagementIndexRecord] = {}
        self._anl_bico_engage_audit: List[str] = []

    def upsert_engagement_index_bico(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> AnalyticsBiConnectorEngagementIndexRecord:
        """Create or update EngagementIndex record with mastery_delta in bi_connector."""
        anl_bico_engage_rec = AnalyticsBiConnectorEngagementIndexRecord(
            engagement_index_id=rec_id,
            analytics_bico_stage=stage,
            mastery_delta_bico=float(value),
        )
        self._anl_bico_engage_registry[rec_id] = anl_bico_engage_rec
        self._anl_bico_engage_audit.append(f"ANL:bico:EngagementIndex:{rec_id}={value:.2f}")
        return anl_bico_engage_rec

    def smooth_engagement_index_series(self, anl_bico_engage_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over EngagementIndex mastery_delta time series."""
        if not anl_bico_engage_series:
            return {"entity": "EngagementIndex", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        anl_bico_engage_ema = anl_bico_engage_series[0] * self.ANL_ENGAGEMENT_INDEX_FACTOR
        anl_bico_engage_prev = anl_bico_engage_ema
        for anl_bico_engage_pt in anl_bico_engage_series[1:]:
            anl_bico_engage_prev = anl_bico_engage_ema
            anl_bico_engage_adj = (anl_bico_engage_pt * self.ANL_ENGAGEMENT_INDEX_FACTOR) + 4.6
            anl_bico_engage_ema = (alpha * anl_bico_engage_adj) + ((1.0 - alpha) * anl_bico_engage_ema)
        return {
            "entity": "EngagementIndex",
            "metric": "mastery_delta",
            "ema": round(anl_bico_engage_ema, 4),
            "slope": round(anl_bico_engage_ema - anl_bico_engage_prev, 4),
        }

    def filter_engagement_index_above_bico(self, min_mastery_delta: float = 21.5) -> List[AnalyticsBiConnectorEngagementIndexRecord]:
        """Return EngagementIndex records in bi_connector where mastery_delta_bico >= threshold."""
        return [r for r in self._anl_bico_engage_registry.values() if r.mastery_delta_bico >= min_mastery_delta]

    def export_engagement_index_snapshot_bico(self) -> str:
        """Serialize EngagementIndex bi_connector registry state as JSON snapshot."""
        anl_bico_engage_rows = [
            {
                "id": r.engagement_index_id,
                "stage": r.analytics_bico_stage,
                "mastery_delta": r.mastery_delta_bico,
                "score": r.compute_engagement_index_score_bico(),
            }
            for r in self._anl_bico_engage_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "bi_connector", "entity": "EngagementIndex", "rows": anl_bico_engage_rows}, indent=2)

@dataclass
class AnalyticsBiConnectorDropoutRiskRecord:
    """Business Intelligence Data Connector record for DropoutRisk in Analytics (ANL)."""
    dropout_risk_id: str
    analytics_bico_stage: str = "COLLECTED"
    engagement_rate_bico: float = 25.8
    anl_bico_dropou_tags: List[str] = field(default_factory=lambda: ["ANL", "bico", "dropout_risk"])
    anl_bico_dropou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dropout_risk_score_bico(self, weight: float = 1.4) -> float:
        """Evaluate bico weighted engagement_rate score for DropoutRisk."""
        anl_bico_dropou_raw = (self.engagement_rate_bico * weight) + 3.8
        anl_bico_dropou_clamped = max(22.0, min(93.0, anl_bico_dropou_raw))
        return round(anl_bico_dropou_clamped, 4)

    def validate_dropout_risk_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DropoutRisk bi_connector invariants and engagement_rate bounds [22.0, 93.0]."""
        anl_bico_dropou_issues: List[str] = []
        if not self.dropout_risk_id:
            anl_bico_dropou_issues.append("ANL-bico-05: missing dropout_risk_id")
        if self.engagement_rate_bico < 22.0 or self.engagement_rate_bico > 93.0:
            anl_bico_dropou_issues.append(f"ANL-bico-05: engagement_rate={self.engagement_rate_bico} outside [22.0, 93.0]")
        if self.analytics_bico_stage not in ANL_BI_CONNECTOR_STATES:
            anl_bico_dropou_issues.append(f"ANL-bico-05: invalid stage {self.analytics_bico_stage}")
        return len(anl_bico_dropou_issues) == 0, anl_bico_dropou_issues


class AnalyticsBiConnectorDropoutRiskProcessor:
    """Business Intelligence Data Connector processor for DropoutRisk within Analytics (ANL)."""

    ANL_DROPOUT_RISK_LIMIT = 93
    ANL_DROPOUT_RISK_FACTOR = 1.4

    def __init__(self):
        self._anl_bico_dropou_registry: Dict[str, AnalyticsBiConnectorDropoutRiskRecord] = {}
        self._anl_bico_dropou_audit: List[str] = []

    def upsert_dropout_risk_bico(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsBiConnectorDropoutRiskRecord:
        """Create or update DropoutRisk record with engagement_rate in bi_connector."""
        anl_bico_dropou_rec = AnalyticsBiConnectorDropoutRiskRecord(
            dropout_risk_id=rec_id,
            analytics_bico_stage=stage,
            engagement_rate_bico=float(value),
        )
        self._anl_bico_dropou_registry[rec_id] = anl_bico_dropou_rec
        self._anl_bico_dropou_audit.append(f"ANL:bico:DropoutRisk:{rec_id}={value:.2f}")
        return anl_bico_dropou_rec

    def quantiles_dropout_risk_band(self, anl_bico_dropou_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DropoutRisk engagement_rate."""
        if not anl_bico_dropou_values:
            return {"entity": "DropoutRisk", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_bico_dropou_sorted = sorted(round(v * self.ANL_DROPOUT_RISK_FACTOR + 3.8, 4) for v in anl_bico_dropou_values)
        anl_bico_dropou_k = len(anl_bico_dropou_sorted) - 1
        anl_bico_dropou_p25 = anl_bico_dropou_sorted[int(0.25 * anl_bico_dropou_k)]
        anl_bico_dropou_p50 = anl_bico_dropou_sorted[int(0.50 * anl_bico_dropou_k)]
        anl_bico_dropou_p90 = anl_bico_dropou_sorted[int(0.90 * anl_bico_dropou_k)]
        return {
            "entity": "DropoutRisk",
            "metric": "engagement_rate",
            "p25": anl_bico_dropou_p25,
            "p50": anl_bico_dropou_p50,
            "p90": anl_bico_dropou_p90,
        }

    def filter_dropout_risk_above_bico(self, min_engagement_rate: float = 36.0) -> List[AnalyticsBiConnectorDropoutRiskRecord]:
        """Return DropoutRisk records in bi_connector where engagement_rate_bico >= threshold."""
        return [r for r in self._anl_bico_dropou_registry.values() if r.engagement_rate_bico >= min_engagement_rate]

    def export_dropout_risk_snapshot_bico(self) -> str:
        """Serialize DropoutRisk bi_connector registry state as JSON snapshot."""
        anl_bico_dropou_rows = [
            {
                "id": r.dropout_risk_id,
                "stage": r.analytics_bico_stage,
                "engagement_rate": r.engagement_rate_bico,
                "score": r.compute_dropout_risk_score_bico(),
            }
            for r in self._anl_bico_dropou_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "bi_connector", "entity": "DropoutRisk", "rows": anl_bico_dropou_rows}, indent=2)

@dataclass
class AnalyticsBiConnectorMasteryTrendRecord:
    """Business Intelligence Data Connector record for MasteryTrend in Analytics (ANL)."""
    mastery_trend_id: str
    analytics_bico_stage: str = "AGGREGATED"
    retention_prob_bico: float = 11.0
    anl_bico_master_tags: List[str] = field(default_factory=lambda: ["ANL", "bico", "mastery_trend"])
    anl_bico_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_trend_score_bico(self, weight: float = 1.57) -> float:
        """Evaluate bico weighted retention_prob score for MasteryTrend."""
        anl_bico_master_raw = (self.retention_prob_bico * weight) + 3.0
        anl_bico_master_clamped = max(8.0, min(122.0, anl_bico_master_raw))
        return round(anl_bico_master_clamped, 4)

    def validate_mastery_trend_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MasteryTrend bi_connector invariants and retention_prob bounds [8.0, 122.0]."""
        anl_bico_master_issues: List[str] = []
        if not self.mastery_trend_id:
            anl_bico_master_issues.append("ANL-bico-06: missing mastery_trend_id")
        if self.retention_prob_bico < 8.0 or self.retention_prob_bico > 122.0:
            anl_bico_master_issues.append(f"ANL-bico-06: retention_prob={self.retention_prob_bico} outside [8.0, 122.0]")
        if self.analytics_bico_stage not in ANL_BI_CONNECTOR_STATES:
            anl_bico_master_issues.append(f"ANL-bico-06: invalid stage {self.analytics_bico_stage}")
        return len(anl_bico_master_issues) == 0, anl_bico_master_issues


class AnalyticsBiConnectorMasteryTrendProcessor:
    """Business Intelligence Data Connector processor for MasteryTrend within Analytics (ANL)."""

    ANL_MASTERY_TREND_LIMIT = 122
    ANL_MASTERY_TREND_FACTOR = 1.57

    def __init__(self):
        self._anl_bico_master_registry: Dict[str, AnalyticsBiConnectorMasteryTrendRecord] = {}
        self._anl_bico_master_audit: List[str] = []

    def upsert_mastery_trend_bico(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsBiConnectorMasteryTrendRecord:
        """Create or update MasteryTrend record with retention_prob in bi_connector."""
        anl_bico_master_rec = AnalyticsBiConnectorMasteryTrendRecord(
            mastery_trend_id=rec_id,
            analytics_bico_stage=stage,
            retention_prob_bico=float(value),
        )
        self._anl_bico_master_registry[rec_id] = anl_bico_master_rec
        self._anl_bico_master_audit.append(f"ANL:bico:MasteryTrend:{rec_id}={value:.2f}")
        return anl_bico_master_rec

    def audit_mastery_trend_drift(self, anl_bico_master_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MasteryTrend threshold drift and integrity digest."""
        anl_bico_master_breaches = [x for x in anl_bico_master_obs if x < 8.0 or x > 122.0]
        anl_bico_master_digest_src = f"ANL:bico:MasteryTrend:{len(anl_bico_master_obs)}:{len(anl_bico_master_breaches)}"
        anl_bico_master_digest = hashlib.sha256(anl_bico_master_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_bico_master_ratio = round(len(anl_bico_master_breaches) / float(len(anl_bico_master_obs)), 4) if anl_bico_master_obs else 0.0
        return {
            "entity": "MasteryTrend",
            "total": len(anl_bico_master_obs),
            "breaches": len(anl_bico_master_breaches),
            "breach_ratio": anl_bico_master_ratio,
            "digest": anl_bico_master_digest,
        }

    def filter_mastery_trend_above_bico(self, min_retention_prob: float = 25.5) -> List[AnalyticsBiConnectorMasteryTrendRecord]:
        """Return MasteryTrend records in bi_connector where retention_prob_bico >= threshold."""
        return [r for r in self._anl_bico_master_registry.values() if r.retention_prob_bico >= min_retention_prob]

    def export_mastery_trend_snapshot_bico(self) -> str:
        """Serialize MasteryTrend bi_connector registry state as JSON snapshot."""
        anl_bico_master_rows = [
            {
                "id": r.mastery_trend_id,
                "stage": r.analytics_bico_stage,
                "retention_prob": r.retention_prob_bico,
                "score": r.compute_mastery_trend_score_bico(),
            }
            for r in self._anl_bico_master_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "bi_connector", "entity": "MasteryTrend", "rows": anl_bico_master_rows}, indent=2)
