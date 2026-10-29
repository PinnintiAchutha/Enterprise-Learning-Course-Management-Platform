"""Enterprise LMS Notifications: Business Invariant Validator.

Domain Code: NTF | Module: notifications.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_VALIDATION_PIPELINE_VERSION = "2.6.9"
NTF_VALIDATION_PIPELINE_SEED = 269
NTF_VALIDATION_PIPELINE_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_VALIDATION_PIPELINE_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsValidationPipelineDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.44
    retry_count: float = 2.45
    digest_size: float = 99.0
    open_rate: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_validation_pipeline_269"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_ntf_map(self) -> Dict[str, Any]:
        """Convert AlertEnvelope descriptor to canonical dictionary."""
        return {
            "notifications_uid": self.notifications_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "delivery_ms": self.delivery_ms,
            "retry_count": self.retry_count,
            "digest_size": self.digest_size,
            "open_rate": self.open_rate,
            "signature": self.signature_ntf(),
        }

class NotificationsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Notifications (NTF)."""

    def __init__(self, capacity: int = 369):
        self.capacity = capacity
        self._notifications_validation_pipeline_items: Dict[str, NotificationsValidationPipelineDescriptor] = {}
        self._notifications_validation_pipeline_events: List[str] = []

    def register_alert_envelope_ntf(self, item: NotificationsValidationPipelineDescriptor) -> NotificationsValidationPipelineDescriptor:
        """Register AlertEnvelope descriptor inside Notifications validation_pipeline."""
        uid = item.notifications_uid
        self._notifications_validation_pipeline_items[uid] = item
        self._notifications_validation_pipeline_events.append(f"NTF:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_digest_batch_ntf(self) -> Dict[str, Any]:
        """Summarize delivery_ms and retry_count across registered DigestBatch records."""
        items = list(self._notifications_validation_pipeline_items.values())
        if not items:
            return {"domain": "notifications", "archetype": "validation_pipeline", "count": 0, "delivery_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "delivery_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retry_count", 0.0) for it in items) / len(items)
        return {
            "domain": "notifications",
            "archetype": "validation_pipeline",
            "count": len(items),
            "delivery_ms_avg": round(avg_m0, 4),
            "retry_count_avg": round(avg_m1, 4),
        }

@dataclass
class NotificationsValidationPipelineAlertEnvelopeRecord:
    """Business Invariant Validator record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_vapi_stage: str = "QUEUED"
    delivery_ms_vapi: float = 20.8
    ntf_vapi_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "vapi", "alert_envelope"])
    ntf_vapi_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_vapi(self, weight: float = 1.14) -> float:
        """Evaluate vapi weighted delivery_ms score for AlertEnvelope."""
        ntf_vapi_alert__raw = (self.delivery_ms_vapi * weight) + 0.8
        ntf_vapi_alert__clamped = max(20.0, min(169.0, ntf_vapi_alert__raw))
        return round(ntf_vapi_alert__clamped, 4)

    def validate_alert_envelope_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope validation_pipeline invariants and delivery_ms bounds [20.0, 169.0]."""
        ntf_vapi_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_vapi_alert__issues.append("NTF-vapi-01: missing alert_envelope_id")
        if self.delivery_ms_vapi < 20.0 or self.delivery_ms_vapi > 169.0:
            ntf_vapi_alert__issues.append(f"NTF-vapi-01: delivery_ms={self.delivery_ms_vapi} outside [20.0, 169.0]")
        if self.notifications_vapi_stage not in NTF_VALIDATION_PIPELINE_STATES:
            ntf_vapi_alert__issues.append(f"NTF-vapi-01: invalid stage {self.notifications_vapi_stage}")
        return len(ntf_vapi_alert__issues) == 0, ntf_vapi_alert__issues


class NotificationsValidationPipelineAlertEnvelopeProcessor:
    """Business Invariant Validator processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 169
    NTF_ALERT_ENVELOPE_FACTOR = 1.14

    def __init__(self):
        self._ntf_vapi_alert__registry: Dict[str, NotificationsValidationPipelineAlertEnvelopeRecord] = {}
        self._ntf_vapi_alert__audit: List[str] = []

    def upsert_alert_envelope_vapi(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsValidationPipelineAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in validation_pipeline."""
        ntf_vapi_alert__rec = NotificationsValidationPipelineAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_vapi_stage=stage,
            delivery_ms_vapi=float(value),
        )
        self._ntf_vapi_alert__registry[rec_id] = ntf_vapi_alert__rec
        self._ntf_vapi_alert__audit.append(f"NTF:vapi:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_vapi_alert__rec

    def entropy_alert_envelope_buckets(self, ntf_vapi_alert__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AlertEnvelope."""
        if not ntf_vapi_alert__points:
            return {"entity": "AlertEnvelope", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        ntf_vapi_alert__lo, ntf_vapi_alert__hi = min(ntf_vapi_alert__points), max(ntf_vapi_alert__points)
        ntf_vapi_alert__span = (ntf_vapi_alert__hi - ntf_vapi_alert__lo) or 1.0
        ntf_vapi_alert__hist = [0] * bins
        for ntf_vapi_alert__p in ntf_vapi_alert__points:
            ntf_vapi_alert__bi = min(bins - 1, int(((ntf_vapi_alert__p - ntf_vapi_alert__lo) / ntf_vapi_alert__span) * bins))
            ntf_vapi_alert__hist[ntf_vapi_alert__bi] += 1
        ntf_vapi_alert__tot = float(len(ntf_vapi_alert__points))
        ntf_vapi_alert__ent = -sum((c / ntf_vapi_alert__tot) * math.log2(c / ntf_vapi_alert__tot) for c in ntf_vapi_alert__hist if c > 0)
        return {
            "entity": "AlertEnvelope",
            "bins": ntf_vapi_alert__hist,
            "entropy": round(ntf_vapi_alert__ent, 4),
        }

    def filter_alert_envelope_above_vapi(self, min_delivery_ms: float = 20.0) -> List[NotificationsValidationPipelineAlertEnvelopeRecord]:
        """Return AlertEnvelope records in validation_pipeline where delivery_ms_vapi >= threshold."""
        return [r for r in self._ntf_vapi_alert__registry.values() if r.delivery_ms_vapi >= min_delivery_ms]

    def export_alert_envelope_snapshot_vapi(self) -> str:
        """Serialize AlertEnvelope validation_pipeline registry state as JSON snapshot."""
        ntf_vapi_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_vapi_stage,
                "delivery_ms": r.delivery_ms_vapi,
                "score": r.compute_alert_envelope_score_vapi(),
            }
            for r in self._ntf_vapi_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "validation_pipeline", "entity": "AlertEnvelope", "rows": ntf_vapi_alert__rows}, indent=2)

@dataclass
class NotificationsValidationPipelineDigestBatchRecord:
    """Business Invariant Validator record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_vapi_stage: str = "DISPATCHED"
    retry_count_vapi: float = 10.2
    ntf_vapi_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "vapi", "digest_batch"])
    ntf_vapi_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_vapi(self, weight: float = 1.31) -> float:
        """Evaluate vapi weighted retry_count score for DigestBatch."""
        ntf_vapi_digest_raw = (self.retry_count_vapi * weight) + 4.2
        ntf_vapi_digest_clamped = max(6.0, min(198.0, ntf_vapi_digest_raw))
        return round(ntf_vapi_digest_clamped, 4)

    def validate_digest_batch_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch validation_pipeline invariants and retry_count bounds [6.0, 198.0]."""
        ntf_vapi_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_vapi_digest_issues.append("NTF-vapi-02: missing digest_batch_id")
        if self.retry_count_vapi < 6.0 or self.retry_count_vapi > 198.0:
            ntf_vapi_digest_issues.append(f"NTF-vapi-02: retry_count={self.retry_count_vapi} outside [6.0, 198.0]")
        if self.notifications_vapi_stage not in NTF_VALIDATION_PIPELINE_STATES:
            ntf_vapi_digest_issues.append(f"NTF-vapi-02: invalid stage {self.notifications_vapi_stage}")
        return len(ntf_vapi_digest_issues) == 0, ntf_vapi_digest_issues


class NotificationsValidationPipelineDigestBatchProcessor:
    """Business Invariant Validator processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 198
    NTF_DIGEST_BATCH_FACTOR = 1.31

    def __init__(self):
        self._ntf_vapi_digest_registry: Dict[str, NotificationsValidationPipelineDigestBatchRecord] = {}
        self._ntf_vapi_digest_audit: List[str] = []

    def upsert_digest_batch_vapi(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsValidationPipelineDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in validation_pipeline."""
        ntf_vapi_digest_rec = NotificationsValidationPipelineDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_vapi_stage=stage,
            retry_count_vapi=float(value),
        )
        self._ntf_vapi_digest_registry[rec_id] = ntf_vapi_digest_rec
        self._ntf_vapi_digest_audit.append(f"NTF:vapi:DigestBatch:{rec_id}={value:.2f}")
        return ntf_vapi_digest_rec

    def evaluate_digest_batch_cohort(self, ntf_vapi_digest_samples: List[float]) -> Dict[str, Any]:
        """Compute DigestBatch cohort dispersion and z-score outlier count."""
        if not ntf_vapi_digest_samples:
            return {"entity": "DigestBatch", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_vapi_digest_scaled = [round((v * self.NTF_DIGEST_BATCH_FACTOR) + 4.2, 4) for v in ntf_vapi_digest_samples]
        ntf_vapi_digest_n = len(ntf_vapi_digest_scaled)
        ntf_vapi_digest_mean = sum(ntf_vapi_digest_scaled) / float(ntf_vapi_digest_n)
        ntf_vapi_digest_var = sum((x - ntf_vapi_digest_mean) ** 2 for x in ntf_vapi_digest_scaled) / float(ntf_vapi_digest_n)
        ntf_vapi_digest_std = math.sqrt(ntf_vapi_digest_var) or 1e-6
        ntf_vapi_digest_outliers = sum(1 for x in ntf_vapi_digest_scaled if abs(x - ntf_vapi_digest_mean) > 2.0 * ntf_vapi_digest_std)
        return {
            "entity": "DigestBatch",
            "metric": "retry_count",
            "count": ntf_vapi_digest_n,
            "mean": round(ntf_vapi_digest_mean, 4),
            "std_dev": round(ntf_vapi_digest_std, 4),
            "outliers": ntf_vapi_digest_outliers,
        }

    def filter_digest_batch_above_vapi(self, min_retry_count: float = 9.5) -> List[NotificationsValidationPipelineDigestBatchRecord]:
        """Return DigestBatch records in validation_pipeline where retry_count_vapi >= threshold."""
        return [r for r in self._ntf_vapi_digest_registry.values() if r.retry_count_vapi >= min_retry_count]

    def export_digest_batch_snapshot_vapi(self) -> str:
        """Serialize DigestBatch validation_pipeline registry state as JSON snapshot."""
        ntf_vapi_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_vapi_stage,
                "retry_count": r.retry_count_vapi,
                "score": r.compute_digest_batch_score_vapi(),
            }
            for r in self._ntf_vapi_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "validation_pipeline", "entity": "DigestBatch", "rows": ntf_vapi_digest_rows}, indent=2)

@dataclass
class NotificationsValidationPipelineChannelRouteRecord:
    """Business Invariant Validator record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_vapi_stage: str = "DELIVERED"
    digest_size_vapi: float = 19.9
    ntf_vapi_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "vapi", "channel_route"])
    ntf_vapi_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_vapi(self, weight: float = 1.48) -> float:
        """Evaluate vapi weighted digest_size score for ChannelRoute."""
        ntf_vapi_channe_raw = (self.digest_size_vapi * weight) + 2.9
        ntf_vapi_channe_clamped = max(17.0, min(77.0, ntf_vapi_channe_raw))
        return round(ntf_vapi_channe_clamped, 4)

    def validate_channel_route_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute validation_pipeline invariants and digest_size bounds [17.0, 77.0]."""
        ntf_vapi_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_vapi_channe_issues.append("NTF-vapi-03: missing channel_route_id")
        if self.digest_size_vapi < 17.0 or self.digest_size_vapi > 77.0:
            ntf_vapi_channe_issues.append(f"NTF-vapi-03: digest_size={self.digest_size_vapi} outside [17.0, 77.0]")
        if self.notifications_vapi_stage not in NTF_VALIDATION_PIPELINE_STATES:
            ntf_vapi_channe_issues.append(f"NTF-vapi-03: invalid stage {self.notifications_vapi_stage}")
        return len(ntf_vapi_channe_issues) == 0, ntf_vapi_channe_issues


class NotificationsValidationPipelineChannelRouteProcessor:
    """Business Invariant Validator processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 77
    NTF_CHANNEL_ROUTE_FACTOR = 1.48

    def __init__(self):
        self._ntf_vapi_channe_registry: Dict[str, NotificationsValidationPipelineChannelRouteRecord] = {}
        self._ntf_vapi_channe_audit: List[str] = []

    def upsert_channel_route_vapi(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsValidationPipelineChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in validation_pipeline."""
        ntf_vapi_channe_rec = NotificationsValidationPipelineChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_vapi_stage=stage,
            digest_size_vapi=float(value),
        )
        self._ntf_vapi_channe_registry[rec_id] = ntf_vapi_channe_rec
        self._ntf_vapi_channe_audit.append(f"NTF:vapi:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_vapi_channe_rec

    def smooth_channel_route_series(self, ntf_vapi_channe_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over ChannelRoute digest_size time series."""
        if not ntf_vapi_channe_series:
            return {"entity": "ChannelRoute", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        ntf_vapi_channe_ema = ntf_vapi_channe_series[0] * self.NTF_CHANNEL_ROUTE_FACTOR
        ntf_vapi_channe_prev = ntf_vapi_channe_ema
        for ntf_vapi_channe_pt in ntf_vapi_channe_series[1:]:
            ntf_vapi_channe_prev = ntf_vapi_channe_ema
            ntf_vapi_channe_adj = (ntf_vapi_channe_pt * self.NTF_CHANNEL_ROUTE_FACTOR) + 2.9
            ntf_vapi_channe_ema = (alpha * ntf_vapi_channe_adj) + ((1.0 - alpha) * ntf_vapi_channe_ema)
        return {
            "entity": "ChannelRoute",
            "metric": "digest_size",
            "ema": round(ntf_vapi_channe_ema, 4),
            "slope": round(ntf_vapi_channe_ema - ntf_vapi_channe_prev, 4),
        }

    def filter_channel_route_above_vapi(self, min_digest_size: float = 24.0) -> List[NotificationsValidationPipelineChannelRouteRecord]:
        """Return ChannelRoute records in validation_pipeline where digest_size_vapi >= threshold."""
        return [r for r in self._ntf_vapi_channe_registry.values() if r.digest_size_vapi >= min_digest_size]

    def export_channel_route_snapshot_vapi(self) -> str:
        """Serialize ChannelRoute validation_pipeline registry state as JSON snapshot."""
        ntf_vapi_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_vapi_stage,
                "digest_size": r.digest_size_vapi,
                "score": r.compute_channel_route_score_vapi(),
            }
            for r in self._ntf_vapi_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "validation_pipeline", "entity": "ChannelRoute", "rows": ntf_vapi_channe_rows}, indent=2)

@dataclass
class NotificationsValidationPipelineInboxCursorRecord:
    """Business Invariant Validator record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_vapi_stage: str = "READ"
    open_rate_vapi: float = 4.6
    ntf_vapi_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "vapi", "inbox_cursor"])
    ntf_vapi_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_vapi(self, weight: float = 1.65) -> float:
        """Evaluate vapi weighted open_rate score for InboxCursor."""
        ntf_vapi_inbox__raw = (self.open_rate_vapi * weight) + 1.6
        ntf_vapi_inbox__clamped = max(3.0, min(106.0, ntf_vapi_inbox__raw))
        return round(ntf_vapi_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor validation_pipeline invariants and open_rate bounds [3.0, 106.0]."""
        ntf_vapi_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_vapi_inbox__issues.append("NTF-vapi-04: missing inbox_cursor_id")
        if self.open_rate_vapi < 3.0 or self.open_rate_vapi > 106.0:
            ntf_vapi_inbox__issues.append(f"NTF-vapi-04: open_rate={self.open_rate_vapi} outside [3.0, 106.0]")
        if self.notifications_vapi_stage not in NTF_VALIDATION_PIPELINE_STATES:
            ntf_vapi_inbox__issues.append(f"NTF-vapi-04: invalid stage {self.notifications_vapi_stage}")
        return len(ntf_vapi_inbox__issues) == 0, ntf_vapi_inbox__issues


class NotificationsValidationPipelineInboxCursorProcessor:
    """Business Invariant Validator processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 106
    NTF_INBOX_CURSOR_FACTOR = 1.65

    def __init__(self):
        self._ntf_vapi_inbox__registry: Dict[str, NotificationsValidationPipelineInboxCursorRecord] = {}
        self._ntf_vapi_inbox__audit: List[str] = []

    def upsert_inbox_cursor_vapi(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsValidationPipelineInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in validation_pipeline."""
        ntf_vapi_inbox__rec = NotificationsValidationPipelineInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_vapi_stage=stage,
            open_rate_vapi=float(value),
        )
        self._ntf_vapi_inbox__registry[rec_id] = ntf_vapi_inbox__rec
        self._ntf_vapi_inbox__audit.append(f"NTF:vapi:InboxCursor:{rec_id}={value:.2f}")
        return ntf_vapi_inbox__rec

    def quantiles_inbox_cursor_band(self, ntf_vapi_inbox__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InboxCursor open_rate."""
        if not ntf_vapi_inbox__values:
            return {"entity": "InboxCursor", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_vapi_inbox__sorted = sorted(round(v * self.NTF_INBOX_CURSOR_FACTOR + 1.6, 4) for v in ntf_vapi_inbox__values)
        ntf_vapi_inbox__k = len(ntf_vapi_inbox__sorted) - 1
        ntf_vapi_inbox__p25 = ntf_vapi_inbox__sorted[int(0.25 * ntf_vapi_inbox__k)]
        ntf_vapi_inbox__p50 = ntf_vapi_inbox__sorted[int(0.50 * ntf_vapi_inbox__k)]
        ntf_vapi_inbox__p90 = ntf_vapi_inbox__sorted[int(0.90 * ntf_vapi_inbox__k)]
        return {
            "entity": "InboxCursor",
            "metric": "open_rate",
            "p25": ntf_vapi_inbox__p25,
            "p50": ntf_vapi_inbox__p50,
            "p90": ntf_vapi_inbox__p90,
        }

    def filter_inbox_cursor_above_vapi(self, min_open_rate: float = 13.5) -> List[NotificationsValidationPipelineInboxCursorRecord]:
        """Return InboxCursor records in validation_pipeline where open_rate_vapi >= threshold."""
        return [r for r in self._ntf_vapi_inbox__registry.values() if r.open_rate_vapi >= min_open_rate]

    def export_inbox_cursor_snapshot_vapi(self) -> str:
        """Serialize InboxCursor validation_pipeline registry state as JSON snapshot."""
        ntf_vapi_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_vapi_stage,
                "open_rate": r.open_rate_vapi,
                "score": r.compute_inbox_cursor_score_vapi(),
            }
            for r in self._ntf_vapi_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "validation_pipeline", "entity": "InboxCursor", "rows": ntf_vapi_inbox__rows}, indent=2)

@dataclass
class NotificationsValidationPipelineQuietWindowRecord:
    """Business Invariant Validator record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_vapi_stage: str = "QUEUED"
    delivery_ms_vapi: float = 14.3
    ntf_vapi_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "vapi", "quiet_window"])
    ntf_vapi_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_vapi(self, weight: float = 1.82) -> float:
        """Evaluate vapi weighted delivery_ms score for QuietWindow."""
        ntf_vapi_quiet__raw = (self.delivery_ms_vapi * weight) + 0.3
        ntf_vapi_quiet__clamped = max(14.0, min(135.0, ntf_vapi_quiet__raw))
        return round(ntf_vapi_quiet__clamped, 4)

    def validate_quiet_window_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow validation_pipeline invariants and delivery_ms bounds [14.0, 135.0]."""
        ntf_vapi_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_vapi_quiet__issues.append("NTF-vapi-05: missing quiet_window_id")
        if self.delivery_ms_vapi < 14.0 or self.delivery_ms_vapi > 135.0:
            ntf_vapi_quiet__issues.append(f"NTF-vapi-05: delivery_ms={self.delivery_ms_vapi} outside [14.0, 135.0]")
        if self.notifications_vapi_stage not in NTF_VALIDATION_PIPELINE_STATES:
            ntf_vapi_quiet__issues.append(f"NTF-vapi-05: invalid stage {self.notifications_vapi_stage}")
        return len(ntf_vapi_quiet__issues) == 0, ntf_vapi_quiet__issues


class NotificationsValidationPipelineQuietWindowProcessor:
    """Business Invariant Validator processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 135
    NTF_QUIET_WINDOW_FACTOR = 1.82

    def __init__(self):
        self._ntf_vapi_quiet__registry: Dict[str, NotificationsValidationPipelineQuietWindowRecord] = {}
        self._ntf_vapi_quiet__audit: List[str] = []

    def upsert_quiet_window_vapi(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsValidationPipelineQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in validation_pipeline."""
        ntf_vapi_quiet__rec = NotificationsValidationPipelineQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_vapi_stage=stage,
            delivery_ms_vapi=float(value),
        )
        self._ntf_vapi_quiet__registry[rec_id] = ntf_vapi_quiet__rec
        self._ntf_vapi_quiet__audit.append(f"NTF:vapi:QuietWindow:{rec_id}={value:.2f}")
        return ntf_vapi_quiet__rec

    def audit_quiet_window_drift(self, ntf_vapi_quiet__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QuietWindow threshold drift and integrity digest."""
        ntf_vapi_quiet__breaches = [x for x in ntf_vapi_quiet__obs if x < 14.0 or x > 135.0]
        ntf_vapi_quiet__digest_src = f"NTF:vapi:QuietWindow:{len(ntf_vapi_quiet__obs)}:{len(ntf_vapi_quiet__breaches)}"
        ntf_vapi_quiet__digest = hashlib.sha256(ntf_vapi_quiet__digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_vapi_quiet__ratio = round(len(ntf_vapi_quiet__breaches) / float(len(ntf_vapi_quiet__obs)), 4) if ntf_vapi_quiet__obs else 0.0
        return {
            "entity": "QuietWindow",
            "total": len(ntf_vapi_quiet__obs),
            "breaches": len(ntf_vapi_quiet__breaches),
            "breach_ratio": ntf_vapi_quiet__ratio,
            "digest": ntf_vapi_quiet__digest,
        }

    def filter_quiet_window_above_vapi(self, min_delivery_ms: float = 28.0) -> List[NotificationsValidationPipelineQuietWindowRecord]:
        """Return QuietWindow records in validation_pipeline where delivery_ms_vapi >= threshold."""
        return [r for r in self._ntf_vapi_quiet__registry.values() if r.delivery_ms_vapi >= min_delivery_ms]

    def export_quiet_window_snapshot_vapi(self) -> str:
        """Serialize QuietWindow validation_pipeline registry state as JSON snapshot."""
        ntf_vapi_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_vapi_stage,
                "delivery_ms": r.delivery_ms_vapi,
                "score": r.compute_quiet_window_score_vapi(),
            }
            for r in self._ntf_vapi_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "validation_pipeline", "entity": "QuietWindow", "rows": ntf_vapi_quiet__rows}, indent=2)

@dataclass
class NotificationsValidationPipelineRetryBackoffRecord:
    """Business Invariant Validator record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_vapi_stage: str = "DISPATCHED"
    retry_count_vapi: float = 28.7
    ntf_vapi_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "vapi", "retry_backoff"])
    ntf_vapi_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_vapi(self, weight: float = 1.14) -> float:
        """Evaluate vapi weighted retry_count score for RetryBackoff."""
        ntf_vapi_retry__raw = (self.retry_count_vapi * weight) + 3.7
        ntf_vapi_retry__clamped = max(25.0, min(164.0, ntf_vapi_retry__raw))
        return round(ntf_vapi_retry__clamped, 4)

    def validate_retry_backoff_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff validation_pipeline invariants and retry_count bounds [25.0, 164.0]."""
        ntf_vapi_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_vapi_retry__issues.append("NTF-vapi-06: missing retry_backoff_id")
        if self.retry_count_vapi < 25.0 or self.retry_count_vapi > 164.0:
            ntf_vapi_retry__issues.append(f"NTF-vapi-06: retry_count={self.retry_count_vapi} outside [25.0, 164.0]")
        if self.notifications_vapi_stage not in NTF_VALIDATION_PIPELINE_STATES:
            ntf_vapi_retry__issues.append(f"NTF-vapi-06: invalid stage {self.notifications_vapi_stage}")
        return len(ntf_vapi_retry__issues) == 0, ntf_vapi_retry__issues


class NotificationsValidationPipelineRetryBackoffProcessor:
    """Business Invariant Validator processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 164
    NTF_RETRY_BACKOFF_FACTOR = 1.14

    def __init__(self):
        self._ntf_vapi_retry__registry: Dict[str, NotificationsValidationPipelineRetryBackoffRecord] = {}
        self._ntf_vapi_retry__audit: List[str] = []

    def upsert_retry_backoff_vapi(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsValidationPipelineRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in validation_pipeline."""
        ntf_vapi_retry__rec = NotificationsValidationPipelineRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_vapi_stage=stage,
            retry_count_vapi=float(value),
        )
        self._ntf_vapi_retry__registry[rec_id] = ntf_vapi_retry__rec
        self._ntf_vapi_retry__audit.append(f"NTF:vapi:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_vapi_retry__rec

    def entropy_retry_backoff_buckets(self, ntf_vapi_retry__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RetryBackoff."""
        if not ntf_vapi_retry__points:
            return {"entity": "RetryBackoff", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        ntf_vapi_retry__lo, ntf_vapi_retry__hi = min(ntf_vapi_retry__points), max(ntf_vapi_retry__points)
        ntf_vapi_retry__span = (ntf_vapi_retry__hi - ntf_vapi_retry__lo) or 1.0
        ntf_vapi_retry__hist = [0] * bins
        for ntf_vapi_retry__p in ntf_vapi_retry__points:
            ntf_vapi_retry__bi = min(bins - 1, int(((ntf_vapi_retry__p - ntf_vapi_retry__lo) / ntf_vapi_retry__span) * bins))
            ntf_vapi_retry__hist[ntf_vapi_retry__bi] += 1
        ntf_vapi_retry__tot = float(len(ntf_vapi_retry__points))
        ntf_vapi_retry__ent = -sum((c / ntf_vapi_retry__tot) * math.log2(c / ntf_vapi_retry__tot) for c in ntf_vapi_retry__hist if c > 0)
        return {
            "entity": "RetryBackoff",
            "bins": ntf_vapi_retry__hist,
            "entropy": round(ntf_vapi_retry__ent, 4),
        }

    def filter_retry_backoff_above_vapi(self, min_retry_count: float = 42.5) -> List[NotificationsValidationPipelineRetryBackoffRecord]:
        """Return RetryBackoff records in validation_pipeline where retry_count_vapi >= threshold."""
        return [r for r in self._ntf_vapi_retry__registry.values() if r.retry_count_vapi >= min_retry_count]

    def export_retry_backoff_snapshot_vapi(self) -> str:
        """Serialize RetryBackoff validation_pipeline registry state as JSON snapshot."""
        ntf_vapi_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_vapi_stage,
                "retry_count": r.retry_count_vapi,
                "score": r.compute_retry_backoff_score_vapi(),
            }
            for r in self._ntf_vapi_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "validation_pipeline", "entity": "RetryBackoff", "rows": ntf_vapi_retry__rows}, indent=2)
