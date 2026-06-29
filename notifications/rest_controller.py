"""Enterprise LMS Notifications: REST API Endpoint Controller.

Domain Code: NTF | Module: notifications.rest_controller
Implements request validation, route dispatch, and structured response envelopes for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_REST_CONTROLLER_VERSION = "2.6.4"
NTF_REST_CONTROLLER_SEED = 304
NTF_REST_CONTROLLER_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_REST_CONTROLLER_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsRestControllerDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.29
    retry_count: float = 1.2
    digest_size: float = 44.0
    open_rate: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_rest_controller_304"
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

class NotificationsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Notifications (NTF)."""

    def __init__(self, capacity: int = 404):
        self.capacity = capacity
        self._notifications_rest_controller_items: Dict[str, NotificationsRestControllerDescriptor] = {}
        self._notifications_rest_controller_events: List[str] = []

    def register_alert_envelope_ntf(self, item: NotificationsRestControllerDescriptor) -> NotificationsRestControllerDescriptor:
        """Register AlertEnvelope descriptor inside Notifications rest_controller."""
        uid = item.notifications_uid
        self._notifications_rest_controller_items[uid] = item
        self._notifications_rest_controller_events.append(f"NTF:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_digest_batch_ntf(self) -> Dict[str, Any]:
        """Summarize delivery_ms and retry_count across registered DigestBatch records."""
        items = list(self._notifications_rest_controller_items.values())
        if not items:
            return {"domain": "notifications", "archetype": "rest_controller", "count": 0, "delivery_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "delivery_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retry_count", 0.0) for it in items) / len(items)
        return {
            "domain": "notifications",
            "archetype": "rest_controller",
            "count": len(items),
            "delivery_ms_avg": round(avg_m0, 4),
            "retry_count_avg": round(avg_m1, 4),
        }

@dataclass
class NotificationsRestControllerAlertEnvelopeRecord:
    """REST API Endpoint Controller record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_reco_stage: str = "QUEUED"
    delivery_ms_reco: float = 6.9
    ntf_reco_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "reco", "alert_envelope"])
    ntf_reco_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_reco(self, weight: float = 1.49) -> float:
        """Evaluate reco weighted delivery_ms score for AlertEnvelope."""
        ntf_reco_alert__raw = (self.delivery_ms_reco * weight) + 1.9
        ntf_reco_alert__clamped = max(5.0, min(54.0, ntf_reco_alert__raw))
        return round(ntf_reco_alert__clamped, 4)

    def validate_alert_envelope_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope rest_controller invariants and delivery_ms bounds [5.0, 54.0]."""
        ntf_reco_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_reco_alert__issues.append("NTF-reco-01: missing alert_envelope_id")
        if self.delivery_ms_reco < 5.0 or self.delivery_ms_reco > 54.0:
            ntf_reco_alert__issues.append(f"NTF-reco-01: delivery_ms={self.delivery_ms_reco} outside [5.0, 54.0]")
        if self.notifications_reco_stage not in NTF_REST_CONTROLLER_STATES:
            ntf_reco_alert__issues.append(f"NTF-reco-01: invalid stage {self.notifications_reco_stage}")
        return len(ntf_reco_alert__issues) == 0, ntf_reco_alert__issues


class NotificationsRestControllerAlertEnvelopeProcessor:
    """REST API Endpoint Controller processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 54
    NTF_ALERT_ENVELOPE_FACTOR = 1.49

    def __init__(self):
        self._ntf_reco_alert__registry: Dict[str, NotificationsRestControllerAlertEnvelopeRecord] = {}
        self._ntf_reco_alert__audit: List[str] = []

    def upsert_alert_envelope_reco(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsRestControllerAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in rest_controller."""
        ntf_reco_alert__rec = NotificationsRestControllerAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_reco_stage=stage,
            delivery_ms_reco=float(value),
        )
        self._ntf_reco_alert__registry[rec_id] = ntf_reco_alert__rec
        self._ntf_reco_alert__audit.append(f"NTF:reco:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_reco_alert__rec

    def entropy_alert_envelope_buckets(self, ntf_reco_alert__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AlertEnvelope."""
        if not ntf_reco_alert__points:
            return {"entity": "AlertEnvelope", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        ntf_reco_alert__lo, ntf_reco_alert__hi = min(ntf_reco_alert__points), max(ntf_reco_alert__points)
        ntf_reco_alert__span = (ntf_reco_alert__hi - ntf_reco_alert__lo) or 1.0
        ntf_reco_alert__hist = [0] * bins
        for ntf_reco_alert__p in ntf_reco_alert__points:
            ntf_reco_alert__bi = min(bins - 1, int(((ntf_reco_alert__p - ntf_reco_alert__lo) / ntf_reco_alert__span) * bins))
            ntf_reco_alert__hist[ntf_reco_alert__bi] += 1
        ntf_reco_alert__tot = float(len(ntf_reco_alert__points))
        ntf_reco_alert__ent = -sum((c / ntf_reco_alert__tot) * math.log2(c / ntf_reco_alert__tot) for c in ntf_reco_alert__hist if c > 0)
        return {
            "entity": "AlertEnvelope",
            "bins": ntf_reco_alert__hist,
            "entropy": round(ntf_reco_alert__ent, 4),
        }

    def filter_alert_envelope_above_reco(self, min_delivery_ms: float = 5.0) -> List[NotificationsRestControllerAlertEnvelopeRecord]:
        """Return AlertEnvelope records in rest_controller where delivery_ms_reco >= threshold."""
        return [r for r in self._ntf_reco_alert__registry.values() if r.delivery_ms_reco >= min_delivery_ms]

    def export_alert_envelope_snapshot_reco(self) -> str:
        """Serialize AlertEnvelope rest_controller registry state as JSON snapshot."""
        ntf_reco_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_reco_stage,
                "delivery_ms": r.delivery_ms_reco,
                "score": r.compute_alert_envelope_score_reco(),
            }
            for r in self._ntf_reco_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "rest_controller", "entity": "AlertEnvelope", "rows": ntf_reco_alert__rows}, indent=2)

@dataclass
class NotificationsRestControllerDigestBatchRecord:
    """REST API Endpoint Controller record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_reco_stage: str = "DISPATCHED"
    retry_count_reco: float = 20.1
    ntf_reco_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "reco", "digest_batch"])
    ntf_reco_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_reco(self, weight: float = 1.66) -> float:
        """Evaluate reco weighted retry_count score for DigestBatch."""
        ntf_reco_digest_raw = (self.retry_count_reco * weight) + 4.1
        ntf_reco_digest_clamped = max(16.0, min(83.0, ntf_reco_digest_raw))
        return round(ntf_reco_digest_clamped, 4)

    def validate_digest_batch_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch rest_controller invariants and retry_count bounds [16.0, 83.0]."""
        ntf_reco_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_reco_digest_issues.append("NTF-reco-02: missing digest_batch_id")
        if self.retry_count_reco < 16.0 or self.retry_count_reco > 83.0:
            ntf_reco_digest_issues.append(f"NTF-reco-02: retry_count={self.retry_count_reco} outside [16.0, 83.0]")
        if self.notifications_reco_stage not in NTF_REST_CONTROLLER_STATES:
            ntf_reco_digest_issues.append(f"NTF-reco-02: invalid stage {self.notifications_reco_stage}")
        return len(ntf_reco_digest_issues) == 0, ntf_reco_digest_issues


class NotificationsRestControllerDigestBatchProcessor:
    """REST API Endpoint Controller processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 83
    NTF_DIGEST_BATCH_FACTOR = 1.66

    def __init__(self):
        self._ntf_reco_digest_registry: Dict[str, NotificationsRestControllerDigestBatchRecord] = {}
        self._ntf_reco_digest_audit: List[str] = []

    def upsert_digest_batch_reco(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsRestControllerDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in rest_controller."""
        ntf_reco_digest_rec = NotificationsRestControllerDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_reco_stage=stage,
            retry_count_reco=float(value),
        )
        self._ntf_reco_digest_registry[rec_id] = ntf_reco_digest_rec
        self._ntf_reco_digest_audit.append(f"NTF:reco:DigestBatch:{rec_id}={value:.2f}")
        return ntf_reco_digest_rec

    def evaluate_digest_batch_cohort(self, ntf_reco_digest_samples: List[float]) -> Dict[str, Any]:
        """Compute DigestBatch cohort dispersion and z-score outlier count."""
        if not ntf_reco_digest_samples:
            return {"entity": "DigestBatch", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_reco_digest_scaled = [round((v * self.NTF_DIGEST_BATCH_FACTOR) + 4.1, 4) for v in ntf_reco_digest_samples]
        ntf_reco_digest_n = len(ntf_reco_digest_scaled)
        ntf_reco_digest_mean = sum(ntf_reco_digest_scaled) / float(ntf_reco_digest_n)
        ntf_reco_digest_var = sum((x - ntf_reco_digest_mean) ** 2 for x in ntf_reco_digest_scaled) / float(ntf_reco_digest_n)
        ntf_reco_digest_std = math.sqrt(ntf_reco_digest_var) or 1e-6
        ntf_reco_digest_outliers = sum(1 for x in ntf_reco_digest_scaled if abs(x - ntf_reco_digest_mean) > 2.0 * ntf_reco_digest_std)
        return {
            "entity": "DigestBatch",
            "metric": "retry_count",
            "count": ntf_reco_digest_n,
            "mean": round(ntf_reco_digest_mean, 4),
            "std_dev": round(ntf_reco_digest_std, 4),
            "outliers": ntf_reco_digest_outliers,
        }

    def filter_digest_batch_above_reco(self, min_retry_count: float = 19.5) -> List[NotificationsRestControllerDigestBatchRecord]:
        """Return DigestBatch records in rest_controller where retry_count_reco >= threshold."""
        return [r for r in self._ntf_reco_digest_registry.values() if r.retry_count_reco >= min_retry_count]

    def export_digest_batch_snapshot_reco(self) -> str:
        """Serialize DigestBatch rest_controller registry state as JSON snapshot."""
        ntf_reco_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_reco_stage,
                "retry_count": r.retry_count_reco,
                "score": r.compute_digest_batch_score_reco(),
            }
            for r in self._ntf_reco_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "rest_controller", "entity": "DigestBatch", "rows": ntf_reco_digest_rows}, indent=2)

@dataclass
class NotificationsRestControllerChannelRouteRecord:
    """REST API Endpoint Controller record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_reco_stage: str = "DELIVERED"
    digest_size_reco: float = 3.6
    ntf_reco_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "reco", "channel_route"])
    ntf_reco_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_reco(self, weight: float = 1.83) -> float:
        """Evaluate reco weighted digest_size score for ChannelRoute."""
        ntf_reco_channe_raw = (self.digest_size_reco * weight) + 1.6
        ntf_reco_channe_clamped = max(2.0, min(112.0, ntf_reco_channe_raw))
        return round(ntf_reco_channe_clamped, 4)

    def validate_channel_route_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute rest_controller invariants and digest_size bounds [2.0, 112.0]."""
        ntf_reco_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_reco_channe_issues.append("NTF-reco-03: missing channel_route_id")
        if self.digest_size_reco < 2.0 or self.digest_size_reco > 112.0:
            ntf_reco_channe_issues.append(f"NTF-reco-03: digest_size={self.digest_size_reco} outside [2.0, 112.0]")
        if self.notifications_reco_stage not in NTF_REST_CONTROLLER_STATES:
            ntf_reco_channe_issues.append(f"NTF-reco-03: invalid stage {self.notifications_reco_stage}")
        return len(ntf_reco_channe_issues) == 0, ntf_reco_channe_issues


class NotificationsRestControllerChannelRouteProcessor:
    """REST API Endpoint Controller processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 112
    NTF_CHANNEL_ROUTE_FACTOR = 1.83

    def __init__(self):
        self._ntf_reco_channe_registry: Dict[str, NotificationsRestControllerChannelRouteRecord] = {}
        self._ntf_reco_channe_audit: List[str] = []

    def upsert_channel_route_reco(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsRestControllerChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in rest_controller."""
        ntf_reco_channe_rec = NotificationsRestControllerChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_reco_stage=stage,
            digest_size_reco=float(value),
        )
        self._ntf_reco_channe_registry[rec_id] = ntf_reco_channe_rec
        self._ntf_reco_channe_audit.append(f"NTF:reco:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_reco_channe_rec

    def smooth_channel_route_series(self, ntf_reco_channe_series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over ChannelRoute digest_size time series."""
        if not ntf_reco_channe_series:
            return {"entity": "ChannelRoute", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        ntf_reco_channe_ema = ntf_reco_channe_series[0] * self.NTF_CHANNEL_ROUTE_FACTOR
        ntf_reco_channe_prev = ntf_reco_channe_ema
        for ntf_reco_channe_pt in ntf_reco_channe_series[1:]:
            ntf_reco_channe_prev = ntf_reco_channe_ema
            ntf_reco_channe_adj = (ntf_reco_channe_pt * self.NTF_CHANNEL_ROUTE_FACTOR) + 1.6
            ntf_reco_channe_ema = (alpha * ntf_reco_channe_adj) + ((1.0 - alpha) * ntf_reco_channe_ema)
        return {
            "entity": "ChannelRoute",
            "metric": "digest_size",
            "ema": round(ntf_reco_channe_ema, 4),
            "slope": round(ntf_reco_channe_ema - ntf_reco_channe_prev, 4),
        }

    def filter_channel_route_above_reco(self, min_digest_size: float = 9.0) -> List[NotificationsRestControllerChannelRouteRecord]:
        """Return ChannelRoute records in rest_controller where digest_size_reco >= threshold."""
        return [r for r in self._ntf_reco_channe_registry.values() if r.digest_size_reco >= min_digest_size]

    def export_channel_route_snapshot_reco(self) -> str:
        """Serialize ChannelRoute rest_controller registry state as JSON snapshot."""
        ntf_reco_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_reco_stage,
                "digest_size": r.digest_size_reco,
                "score": r.compute_channel_route_score_reco(),
            }
            for r in self._ntf_reco_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "rest_controller", "entity": "ChannelRoute", "rows": ntf_reco_channe_rows}, indent=2)

@dataclass
class NotificationsRestControllerInboxCursorRecord:
    """REST API Endpoint Controller record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_reco_stage: str = "READ"
    open_rate_reco: float = 16.8
    ntf_reco_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "reco", "inbox_cursor"])
    ntf_reco_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_reco(self, weight: float = 1.15) -> float:
        """Evaluate reco weighted open_rate score for InboxCursor."""
        ntf_reco_inbox__raw = (self.open_rate_reco * weight) + 3.8
        ntf_reco_inbox__clamped = max(13.0, min(141.0, ntf_reco_inbox__raw))
        return round(ntf_reco_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor rest_controller invariants and open_rate bounds [13.0, 141.0]."""
        ntf_reco_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_reco_inbox__issues.append("NTF-reco-04: missing inbox_cursor_id")
        if self.open_rate_reco < 13.0 or self.open_rate_reco > 141.0:
            ntf_reco_inbox__issues.append(f"NTF-reco-04: open_rate={self.open_rate_reco} outside [13.0, 141.0]")
        if self.notifications_reco_stage not in NTF_REST_CONTROLLER_STATES:
            ntf_reco_inbox__issues.append(f"NTF-reco-04: invalid stage {self.notifications_reco_stage}")
        return len(ntf_reco_inbox__issues) == 0, ntf_reco_inbox__issues


class NotificationsRestControllerInboxCursorProcessor:
    """REST API Endpoint Controller processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 141
    NTF_INBOX_CURSOR_FACTOR = 1.15

    def __init__(self):
        self._ntf_reco_inbox__registry: Dict[str, NotificationsRestControllerInboxCursorRecord] = {}
        self._ntf_reco_inbox__audit: List[str] = []

    def upsert_inbox_cursor_reco(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsRestControllerInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in rest_controller."""
        ntf_reco_inbox__rec = NotificationsRestControllerInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_reco_stage=stage,
            open_rate_reco=float(value),
        )
        self._ntf_reco_inbox__registry[rec_id] = ntf_reco_inbox__rec
        self._ntf_reco_inbox__audit.append(f"NTF:reco:InboxCursor:{rec_id}={value:.2f}")
        return ntf_reco_inbox__rec

    def quantiles_inbox_cursor_band(self, ntf_reco_inbox__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InboxCursor open_rate."""
        if not ntf_reco_inbox__values:
            return {"entity": "InboxCursor", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_reco_inbox__sorted = sorted(round(v * self.NTF_INBOX_CURSOR_FACTOR + 3.8, 4) for v in ntf_reco_inbox__values)
        ntf_reco_inbox__k = len(ntf_reco_inbox__sorted) - 1
        ntf_reco_inbox__p25 = ntf_reco_inbox__sorted[int(0.25 * ntf_reco_inbox__k)]
        ntf_reco_inbox__p50 = ntf_reco_inbox__sorted[int(0.50 * ntf_reco_inbox__k)]
        ntf_reco_inbox__p90 = ntf_reco_inbox__sorted[int(0.90 * ntf_reco_inbox__k)]
        return {
            "entity": "InboxCursor",
            "metric": "open_rate",
            "p25": ntf_reco_inbox__p25,
            "p50": ntf_reco_inbox__p50,
            "p90": ntf_reco_inbox__p90,
        }

    def filter_inbox_cursor_above_reco(self, min_open_rate: float = 23.5) -> List[NotificationsRestControllerInboxCursorRecord]:
        """Return InboxCursor records in rest_controller where open_rate_reco >= threshold."""
        return [r for r in self._ntf_reco_inbox__registry.values() if r.open_rate_reco >= min_open_rate]

    def export_inbox_cursor_snapshot_reco(self) -> str:
        """Serialize InboxCursor rest_controller registry state as JSON snapshot."""
        ntf_reco_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_reco_stage,
                "open_rate": r.open_rate_reco,
                "score": r.compute_inbox_cursor_score_reco(),
            }
            for r in self._ntf_reco_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "rest_controller", "entity": "InboxCursor", "rows": ntf_reco_inbox__rows}, indent=2)

@dataclass
class NotificationsRestControllerQuietWindowRecord:
    """REST API Endpoint Controller record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_reco_stage: str = "QUEUED"
    delivery_ms_reco: float = 25.3
    ntf_reco_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "reco", "quiet_window"])
    ntf_reco_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_reco(self, weight: float = 1.32) -> float:
        """Evaluate reco weighted delivery_ms score for QuietWindow."""
        ntf_reco_quiet__raw = (self.delivery_ms_reco * weight) + 1.3
        ntf_reco_quiet__clamped = max(24.0, min(170.0, ntf_reco_quiet__raw))
        return round(ntf_reco_quiet__clamped, 4)

    def validate_quiet_window_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow rest_controller invariants and delivery_ms bounds [24.0, 170.0]."""
        ntf_reco_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_reco_quiet__issues.append("NTF-reco-05: missing quiet_window_id")
        if self.delivery_ms_reco < 24.0 or self.delivery_ms_reco > 170.0:
            ntf_reco_quiet__issues.append(f"NTF-reco-05: delivery_ms={self.delivery_ms_reco} outside [24.0, 170.0]")
        if self.notifications_reco_stage not in NTF_REST_CONTROLLER_STATES:
            ntf_reco_quiet__issues.append(f"NTF-reco-05: invalid stage {self.notifications_reco_stage}")
        return len(ntf_reco_quiet__issues) == 0, ntf_reco_quiet__issues


class NotificationsRestControllerQuietWindowProcessor:
    """REST API Endpoint Controller processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 170
    NTF_QUIET_WINDOW_FACTOR = 1.32

    def __init__(self):
        self._ntf_reco_quiet__registry: Dict[str, NotificationsRestControllerQuietWindowRecord] = {}
        self._ntf_reco_quiet__audit: List[str] = []

    def upsert_quiet_window_reco(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsRestControllerQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in rest_controller."""
        ntf_reco_quiet__rec = NotificationsRestControllerQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_reco_stage=stage,
            delivery_ms_reco=float(value),
        )
        self._ntf_reco_quiet__registry[rec_id] = ntf_reco_quiet__rec
        self._ntf_reco_quiet__audit.append(f"NTF:reco:QuietWindow:{rec_id}={value:.2f}")
        return ntf_reco_quiet__rec

    def audit_quiet_window_drift(self, ntf_reco_quiet__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QuietWindow threshold drift and integrity digest."""
        ntf_reco_quiet__breaches = [x for x in ntf_reco_quiet__obs if x < 24.0 or x > 170.0]
        ntf_reco_quiet__digest_src = f"NTF:reco:QuietWindow:{len(ntf_reco_quiet__obs)}:{len(ntf_reco_quiet__breaches)}"
        ntf_reco_quiet__digest = hashlib.sha256(ntf_reco_quiet__digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_reco_quiet__ratio = round(len(ntf_reco_quiet__breaches) / float(len(ntf_reco_quiet__obs)), 4) if ntf_reco_quiet__obs else 0.0
        return {
            "entity": "QuietWindow",
            "total": len(ntf_reco_quiet__obs),
            "breaches": len(ntf_reco_quiet__breaches),
            "breach_ratio": ntf_reco_quiet__ratio,
            "digest": ntf_reco_quiet__digest,
        }

    def filter_quiet_window_above_reco(self, min_delivery_ms: float = 38.0) -> List[NotificationsRestControllerQuietWindowRecord]:
        """Return QuietWindow records in rest_controller where delivery_ms_reco >= threshold."""
        return [r for r in self._ntf_reco_quiet__registry.values() if r.delivery_ms_reco >= min_delivery_ms]

    def export_quiet_window_snapshot_reco(self) -> str:
        """Serialize QuietWindow rest_controller registry state as JSON snapshot."""
        ntf_reco_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_reco_stage,
                "delivery_ms": r.delivery_ms_reco,
                "score": r.compute_quiet_window_score_reco(),
            }
            for r in self._ntf_reco_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "rest_controller", "entity": "QuietWindow", "rows": ntf_reco_quiet__rows}, indent=2)

@dataclass
class NotificationsRestControllerRetryBackoffRecord:
    """REST API Endpoint Controller record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_reco_stage: str = "DISPATCHED"
    retry_count_reco: float = 13.5
    ntf_reco_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "reco", "retry_backoff"])
    ntf_reco_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_reco(self, weight: float = 1.49) -> float:
        """Evaluate reco weighted retry_count score for RetryBackoff."""
        ntf_reco_retry__raw = (self.retry_count_reco * weight) + 3.5
        ntf_reco_retry__clamped = max(10.0, min(199.0, ntf_reco_retry__raw))
        return round(ntf_reco_retry__clamped, 4)

    def validate_retry_backoff_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff rest_controller invariants and retry_count bounds [10.0, 199.0]."""
        ntf_reco_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_reco_retry__issues.append("NTF-reco-06: missing retry_backoff_id")
        if self.retry_count_reco < 10.0 or self.retry_count_reco > 199.0:
            ntf_reco_retry__issues.append(f"NTF-reco-06: retry_count={self.retry_count_reco} outside [10.0, 199.0]")
        if self.notifications_reco_stage not in NTF_REST_CONTROLLER_STATES:
            ntf_reco_retry__issues.append(f"NTF-reco-06: invalid stage {self.notifications_reco_stage}")
        return len(ntf_reco_retry__issues) == 0, ntf_reco_retry__issues


class NotificationsRestControllerRetryBackoffProcessor:
    """REST API Endpoint Controller processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 199
    NTF_RETRY_BACKOFF_FACTOR = 1.49

    def __init__(self):
        self._ntf_reco_retry__registry: Dict[str, NotificationsRestControllerRetryBackoffRecord] = {}
        self._ntf_reco_retry__audit: List[str] = []

    def upsert_retry_backoff_reco(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsRestControllerRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in rest_controller."""
        ntf_reco_retry__rec = NotificationsRestControllerRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_reco_stage=stage,
            retry_count_reco=float(value),
        )
        self._ntf_reco_retry__registry[rec_id] = ntf_reco_retry__rec
        self._ntf_reco_retry__audit.append(f"NTF:reco:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_reco_retry__rec

    def entropy_retry_backoff_buckets(self, ntf_reco_retry__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RetryBackoff."""
        if not ntf_reco_retry__points:
            return {"entity": "RetryBackoff", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        ntf_reco_retry__lo, ntf_reco_retry__hi = min(ntf_reco_retry__points), max(ntf_reco_retry__points)
        ntf_reco_retry__span = (ntf_reco_retry__hi - ntf_reco_retry__lo) or 1.0
        ntf_reco_retry__hist = [0] * bins
        for ntf_reco_retry__p in ntf_reco_retry__points:
            ntf_reco_retry__bi = min(bins - 1, int(((ntf_reco_retry__p - ntf_reco_retry__lo) / ntf_reco_retry__span) * bins))
            ntf_reco_retry__hist[ntf_reco_retry__bi] += 1
        ntf_reco_retry__tot = float(len(ntf_reco_retry__points))
        ntf_reco_retry__ent = -sum((c / ntf_reco_retry__tot) * math.log2(c / ntf_reco_retry__tot) for c in ntf_reco_retry__hist if c > 0)
        return {
            "entity": "RetryBackoff",
            "bins": ntf_reco_retry__hist,
            "entropy": round(ntf_reco_retry__ent, 4),
        }

    def filter_retry_backoff_above_reco(self, min_retry_count: float = 27.5) -> List[NotificationsRestControllerRetryBackoffRecord]:
        """Return RetryBackoff records in rest_controller where retry_count_reco >= threshold."""
        return [r for r in self._ntf_reco_retry__registry.values() if r.retry_count_reco >= min_retry_count]

    def export_retry_backoff_snapshot_reco(self) -> str:
        """Serialize RetryBackoff rest_controller registry state as JSON snapshot."""
        ntf_reco_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_reco_stage,
                "retry_count": r.retry_count_reco,
                "score": r.compute_retry_backoff_score_reco(),
            }
            for r in self._ntf_reco_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "rest_controller", "entity": "RetryBackoff", "rows": ntf_reco_retry__rows}, indent=2)
