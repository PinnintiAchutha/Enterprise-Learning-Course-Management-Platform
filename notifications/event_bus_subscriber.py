"""Enterprise LMS Notifications: Domain Event Bus Subscriber.

Domain Code: NTF | Module: notifications.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
NTF_EVENT_BUS_SUBSCRIBER_SEED = 262
NTF_EVENT_BUS_SUBSCRIBER_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_EVENT_BUS_SUBSCRIBER_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsEventBusSubscriberDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.37
    retry_count: float = 2.1
    digest_size: float = 92.0
    open_rate: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_event_bus_subscriber_262"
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

class NotificationsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Notifications (NTF)."""

    def __init__(self, capacity: int = 362):
        self.capacity = capacity
        self._notifications_event_bus_subscriber_items: Dict[str, NotificationsEventBusSubscriberDescriptor] = {}
        self._notifications_event_bus_subscriber_events: List[str] = []

    def register_alert_envelope_ntf(self, item: NotificationsEventBusSubscriberDescriptor) -> NotificationsEventBusSubscriberDescriptor:
        """Register AlertEnvelope descriptor inside Notifications event_bus_subscriber."""
        uid = item.notifications_uid
        self._notifications_event_bus_subscriber_items[uid] = item
        self._notifications_event_bus_subscriber_events.append(f"NTF:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_digest_batch_ntf(self) -> Dict[str, Any]:
        """Summarize delivery_ms and retry_count across registered DigestBatch records."""
        items = list(self._notifications_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "notifications", "archetype": "event_bus_subscriber", "count": 0, "delivery_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "delivery_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retry_count", 0.0) for it in items) / len(items)
        return {
            "domain": "notifications",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "delivery_ms_avg": round(avg_m0, 4),
            "retry_count_avg": round(avg_m1, 4),
        }

@dataclass
class NotificationsEventBusSubscriberAlertEnvelopeRecord:
    """Domain Event Bus Subscriber record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_evbusu_stage: str = "QUEUED"
    delivery_ms_evbusu: float = 16.4
    ntf_evbusu_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "evbusu", "alert_envelope"])
    ntf_evbusu_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_evbusu(self, weight: float = 1.07) -> float:
        """Evaluate evbusu weighted delivery_ms score for AlertEnvelope."""
        ntf_evbusu_alert__raw = (self.delivery_ms_evbusu * weight) + 3.4
        ntf_evbusu_alert__clamped = max(13.0, min(162.0, ntf_evbusu_alert__raw))
        return round(ntf_evbusu_alert__clamped, 4)

    def validate_alert_envelope_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope event_bus_subscriber invariants and delivery_ms bounds [13.0, 162.0]."""
        ntf_evbusu_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_evbusu_alert__issues.append("NTF-evbusu-01: missing alert_envelope_id")
        if self.delivery_ms_evbusu < 13.0 or self.delivery_ms_evbusu > 162.0:
            ntf_evbusu_alert__issues.append(f"NTF-evbusu-01: delivery_ms={self.delivery_ms_evbusu} outside [13.0, 162.0]")
        if self.notifications_evbusu_stage not in NTF_EVENT_BUS_SUBSCRIBER_STATES:
            ntf_evbusu_alert__issues.append(f"NTF-evbusu-01: invalid stage {self.notifications_evbusu_stage}")
        return len(ntf_evbusu_alert__issues) == 0, ntf_evbusu_alert__issues


class NotificationsEventBusSubscriberAlertEnvelopeProcessor:
    """Domain Event Bus Subscriber processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 162
    NTF_ALERT_ENVELOPE_FACTOR = 1.07

    def __init__(self):
        self._ntf_evbusu_alert__registry: Dict[str, NotificationsEventBusSubscriberAlertEnvelopeRecord] = {}
        self._ntf_evbusu_alert__audit: List[str] = []

    def upsert_alert_envelope_evbusu(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsEventBusSubscriberAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in event_bus_subscriber."""
        ntf_evbusu_alert__rec = NotificationsEventBusSubscriberAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_evbusu_stage=stage,
            delivery_ms_evbusu=float(value),
        )
        self._ntf_evbusu_alert__registry[rec_id] = ntf_evbusu_alert__rec
        self._ntf_evbusu_alert__audit.append(f"NTF:evbusu:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_evbusu_alert__rec

    def audit_alert_envelope_drift(self, ntf_evbusu_alert__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AlertEnvelope threshold drift and integrity digest."""
        ntf_evbusu_alert__breaches = [x for x in ntf_evbusu_alert__obs if x < 13.0 or x > 162.0]
        ntf_evbusu_alert__digest_src = f"NTF:evbusu:AlertEnvelope:{len(ntf_evbusu_alert__obs)}:{len(ntf_evbusu_alert__breaches)}"
        ntf_evbusu_alert__digest = hashlib.sha256(ntf_evbusu_alert__digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_evbusu_alert__ratio = round(len(ntf_evbusu_alert__breaches) / float(len(ntf_evbusu_alert__obs)), 4) if ntf_evbusu_alert__obs else 0.0
        return {
            "entity": "AlertEnvelope",
            "total": len(ntf_evbusu_alert__obs),
            "breaches": len(ntf_evbusu_alert__breaches),
            "breach_ratio": ntf_evbusu_alert__ratio,
            "digest": ntf_evbusu_alert__digest,
        }

    def filter_alert_envelope_above_evbusu(self, min_delivery_ms: float = 13.0) -> List[NotificationsEventBusSubscriberAlertEnvelopeRecord]:
        """Return AlertEnvelope records in event_bus_subscriber where delivery_ms_evbusu >= threshold."""
        return [r for r in self._ntf_evbusu_alert__registry.values() if r.delivery_ms_evbusu >= min_delivery_ms]

    def export_alert_envelope_snapshot_evbusu(self) -> str:
        """Serialize AlertEnvelope event_bus_subscriber registry state as JSON snapshot."""
        ntf_evbusu_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_evbusu_stage,
                "delivery_ms": r.delivery_ms_evbusu,
                "score": r.compute_alert_envelope_score_evbusu(),
            }
            for r in self._ntf_evbusu_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "event_bus_subscriber", "entity": "AlertEnvelope", "rows": ntf_evbusu_alert__rows}, indent=2)

@dataclass
class NotificationsEventBusSubscriberDigestBatchRecord:
    """Domain Event Bus Subscriber record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_evbusu_stage: str = "DISPATCHED"
    retry_count_evbusu: float = 25.4
    ntf_evbusu_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "evbusu", "digest_batch"])
    ntf_evbusu_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_evbusu(self, weight: float = 1.24) -> float:
        """Evaluate evbusu weighted retry_count score for DigestBatch."""
        ntf_evbusu_digest_raw = (self.retry_count_evbusu * weight) + 1.4
        ntf_evbusu_digest_clamped = max(24.0, min(191.0, ntf_evbusu_digest_raw))
        return round(ntf_evbusu_digest_clamped, 4)

    def validate_digest_batch_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch event_bus_subscriber invariants and retry_count bounds [24.0, 191.0]."""
        ntf_evbusu_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_evbusu_digest_issues.append("NTF-evbusu-02: missing digest_batch_id")
        if self.retry_count_evbusu < 24.0 or self.retry_count_evbusu > 191.0:
            ntf_evbusu_digest_issues.append(f"NTF-evbusu-02: retry_count={self.retry_count_evbusu} outside [24.0, 191.0]")
        if self.notifications_evbusu_stage not in NTF_EVENT_BUS_SUBSCRIBER_STATES:
            ntf_evbusu_digest_issues.append(f"NTF-evbusu-02: invalid stage {self.notifications_evbusu_stage}")
        return len(ntf_evbusu_digest_issues) == 0, ntf_evbusu_digest_issues


class NotificationsEventBusSubscriberDigestBatchProcessor:
    """Domain Event Bus Subscriber processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 191
    NTF_DIGEST_BATCH_FACTOR = 1.24

    def __init__(self):
        self._ntf_evbusu_digest_registry: Dict[str, NotificationsEventBusSubscriberDigestBatchRecord] = {}
        self._ntf_evbusu_digest_audit: List[str] = []

    def upsert_digest_batch_evbusu(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsEventBusSubscriberDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in event_bus_subscriber."""
        ntf_evbusu_digest_rec = NotificationsEventBusSubscriberDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_evbusu_stage=stage,
            retry_count_evbusu=float(value),
        )
        self._ntf_evbusu_digest_registry[rec_id] = ntf_evbusu_digest_rec
        self._ntf_evbusu_digest_audit.append(f"NTF:evbusu:DigestBatch:{rec_id}={value:.2f}")
        return ntf_evbusu_digest_rec

    def entropy_digest_batch_buckets(self, ntf_evbusu_digest_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DigestBatch."""
        if not ntf_evbusu_digest_points:
            return {"entity": "DigestBatch", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        ntf_evbusu_digest_lo, ntf_evbusu_digest_hi = min(ntf_evbusu_digest_points), max(ntf_evbusu_digest_points)
        ntf_evbusu_digest_span = (ntf_evbusu_digest_hi - ntf_evbusu_digest_lo) or 1.0
        ntf_evbusu_digest_hist = [0] * bins
        for ntf_evbusu_digest_p in ntf_evbusu_digest_points:
            ntf_evbusu_digest_bi = min(bins - 1, int(((ntf_evbusu_digest_p - ntf_evbusu_digest_lo) / ntf_evbusu_digest_span) * bins))
            ntf_evbusu_digest_hist[ntf_evbusu_digest_bi] += 1
        ntf_evbusu_digest_tot = float(len(ntf_evbusu_digest_points))
        ntf_evbusu_digest_ent = -sum((c / ntf_evbusu_digest_tot) * math.log2(c / ntf_evbusu_digest_tot) for c in ntf_evbusu_digest_hist if c > 0)
        return {
            "entity": "DigestBatch",
            "bins": ntf_evbusu_digest_hist,
            "entropy": round(ntf_evbusu_digest_ent, 4),
        }

    def filter_digest_batch_above_evbusu(self, min_retry_count: float = 27.5) -> List[NotificationsEventBusSubscriberDigestBatchRecord]:
        """Return DigestBatch records in event_bus_subscriber where retry_count_evbusu >= threshold."""
        return [r for r in self._ntf_evbusu_digest_registry.values() if r.retry_count_evbusu >= min_retry_count]

    def export_digest_batch_snapshot_evbusu(self) -> str:
        """Serialize DigestBatch event_bus_subscriber registry state as JSON snapshot."""
        ntf_evbusu_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_evbusu_stage,
                "retry_count": r.retry_count_evbusu,
                "score": r.compute_digest_batch_score_evbusu(),
            }
            for r in self._ntf_evbusu_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "event_bus_subscriber", "entity": "DigestBatch", "rows": ntf_evbusu_digest_rows}, indent=2)

@dataclass
class NotificationsEventBusSubscriberChannelRouteRecord:
    """Domain Event Bus Subscriber record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_evbusu_stage: str = "DELIVERED"
    digest_size_evbusu: float = 14.1
    ntf_evbusu_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "evbusu", "channel_route"])
    ntf_evbusu_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_evbusu(self, weight: float = 1.41) -> float:
        """Evaluate evbusu weighted digest_size score for ChannelRoute."""
        ntf_evbusu_channe_raw = (self.digest_size_evbusu * weight) + 4.1
        ntf_evbusu_channe_clamped = max(10.0, min(70.0, ntf_evbusu_channe_raw))
        return round(ntf_evbusu_channe_clamped, 4)

    def validate_channel_route_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute event_bus_subscriber invariants and digest_size bounds [10.0, 70.0]."""
        ntf_evbusu_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_evbusu_channe_issues.append("NTF-evbusu-03: missing channel_route_id")
        if self.digest_size_evbusu < 10.0 or self.digest_size_evbusu > 70.0:
            ntf_evbusu_channe_issues.append(f"NTF-evbusu-03: digest_size={self.digest_size_evbusu} outside [10.0, 70.0]")
        if self.notifications_evbusu_stage not in NTF_EVENT_BUS_SUBSCRIBER_STATES:
            ntf_evbusu_channe_issues.append(f"NTF-evbusu-03: invalid stage {self.notifications_evbusu_stage}")
        return len(ntf_evbusu_channe_issues) == 0, ntf_evbusu_channe_issues


class NotificationsEventBusSubscriberChannelRouteProcessor:
    """Domain Event Bus Subscriber processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 70
    NTF_CHANNEL_ROUTE_FACTOR = 1.41

    def __init__(self):
        self._ntf_evbusu_channe_registry: Dict[str, NotificationsEventBusSubscriberChannelRouteRecord] = {}
        self._ntf_evbusu_channe_audit: List[str] = []

    def upsert_channel_route_evbusu(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsEventBusSubscriberChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in event_bus_subscriber."""
        ntf_evbusu_channe_rec = NotificationsEventBusSubscriberChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_evbusu_stage=stage,
            digest_size_evbusu=float(value),
        )
        self._ntf_evbusu_channe_registry[rec_id] = ntf_evbusu_channe_rec
        self._ntf_evbusu_channe_audit.append(f"NTF:evbusu:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_evbusu_channe_rec

    def evaluate_channel_route_cohort(self, ntf_evbusu_channe_samples: List[float]) -> Dict[str, Any]:
        """Compute ChannelRoute cohort dispersion and z-score outlier count."""
        if not ntf_evbusu_channe_samples:
            return {"entity": "ChannelRoute", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_evbusu_channe_scaled = [round((v * self.NTF_CHANNEL_ROUTE_FACTOR) + 4.1, 4) for v in ntf_evbusu_channe_samples]
        ntf_evbusu_channe_n = len(ntf_evbusu_channe_scaled)
        ntf_evbusu_channe_mean = sum(ntf_evbusu_channe_scaled) / float(ntf_evbusu_channe_n)
        ntf_evbusu_channe_var = sum((x - ntf_evbusu_channe_mean) ** 2 for x in ntf_evbusu_channe_scaled) / float(ntf_evbusu_channe_n)
        ntf_evbusu_channe_std = math.sqrt(ntf_evbusu_channe_var) or 1e-6
        ntf_evbusu_channe_outliers = sum(1 for x in ntf_evbusu_channe_scaled if abs(x - ntf_evbusu_channe_mean) > 2.0 * ntf_evbusu_channe_std)
        return {
            "entity": "ChannelRoute",
            "metric": "digest_size",
            "count": ntf_evbusu_channe_n,
            "mean": round(ntf_evbusu_channe_mean, 4),
            "std_dev": round(ntf_evbusu_channe_std, 4),
            "outliers": ntf_evbusu_channe_outliers,
        }

    def filter_channel_route_above_evbusu(self, min_digest_size: float = 17.0) -> List[NotificationsEventBusSubscriberChannelRouteRecord]:
        """Return ChannelRoute records in event_bus_subscriber where digest_size_evbusu >= threshold."""
        return [r for r in self._ntf_evbusu_channe_registry.values() if r.digest_size_evbusu >= min_digest_size]

    def export_channel_route_snapshot_evbusu(self) -> str:
        """Serialize ChannelRoute event_bus_subscriber registry state as JSON snapshot."""
        ntf_evbusu_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_evbusu_stage,
                "digest_size": r.digest_size_evbusu,
                "score": r.compute_channel_route_score_evbusu(),
            }
            for r in self._ntf_evbusu_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "event_bus_subscriber", "entity": "ChannelRoute", "rows": ntf_evbusu_channe_rows}, indent=2)

@dataclass
class NotificationsEventBusSubscriberInboxCursorRecord:
    """Domain Event Bus Subscriber record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_evbusu_stage: str = "READ"
    open_rate_evbusu: float = 23.1
    ntf_evbusu_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "evbusu", "inbox_cursor"])
    ntf_evbusu_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_evbusu(self, weight: float = 1.58) -> float:
        """Evaluate evbusu weighted open_rate score for InboxCursor."""
        ntf_evbusu_inbox__raw = (self.open_rate_evbusu * weight) + 2.1
        ntf_evbusu_inbox__clamped = max(21.0, min(99.0, ntf_evbusu_inbox__raw))
        return round(ntf_evbusu_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor event_bus_subscriber invariants and open_rate bounds [21.0, 99.0]."""
        ntf_evbusu_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_evbusu_inbox__issues.append("NTF-evbusu-04: missing inbox_cursor_id")
        if self.open_rate_evbusu < 21.0 or self.open_rate_evbusu > 99.0:
            ntf_evbusu_inbox__issues.append(f"NTF-evbusu-04: open_rate={self.open_rate_evbusu} outside [21.0, 99.0]")
        if self.notifications_evbusu_stage not in NTF_EVENT_BUS_SUBSCRIBER_STATES:
            ntf_evbusu_inbox__issues.append(f"NTF-evbusu-04: invalid stage {self.notifications_evbusu_stage}")
        return len(ntf_evbusu_inbox__issues) == 0, ntf_evbusu_inbox__issues


class NotificationsEventBusSubscriberInboxCursorProcessor:
    """Domain Event Bus Subscriber processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 99
    NTF_INBOX_CURSOR_FACTOR = 1.58

    def __init__(self):
        self._ntf_evbusu_inbox__registry: Dict[str, NotificationsEventBusSubscriberInboxCursorRecord] = {}
        self._ntf_evbusu_inbox__audit: List[str] = []

    def upsert_inbox_cursor_evbusu(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsEventBusSubscriberInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in event_bus_subscriber."""
        ntf_evbusu_inbox__rec = NotificationsEventBusSubscriberInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_evbusu_stage=stage,
            open_rate_evbusu=float(value),
        )
        self._ntf_evbusu_inbox__registry[rec_id] = ntf_evbusu_inbox__rec
        self._ntf_evbusu_inbox__audit.append(f"NTF:evbusu:InboxCursor:{rec_id}={value:.2f}")
        return ntf_evbusu_inbox__rec

    def smooth_inbox_cursor_series(self, ntf_evbusu_inbox__series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over InboxCursor open_rate time series."""
        if not ntf_evbusu_inbox__series:
            return {"entity": "InboxCursor", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        ntf_evbusu_inbox__ema = ntf_evbusu_inbox__series[0] * self.NTF_INBOX_CURSOR_FACTOR
        ntf_evbusu_inbox__prev = ntf_evbusu_inbox__ema
        for ntf_evbusu_inbox__pt in ntf_evbusu_inbox__series[1:]:
            ntf_evbusu_inbox__prev = ntf_evbusu_inbox__ema
            ntf_evbusu_inbox__adj = (ntf_evbusu_inbox__pt * self.NTF_INBOX_CURSOR_FACTOR) + 2.1
            ntf_evbusu_inbox__ema = (alpha * ntf_evbusu_inbox__adj) + ((1.0 - alpha) * ntf_evbusu_inbox__ema)
        return {
            "entity": "InboxCursor",
            "metric": "open_rate",
            "ema": round(ntf_evbusu_inbox__ema, 4),
            "slope": round(ntf_evbusu_inbox__ema - ntf_evbusu_inbox__prev, 4),
        }

    def filter_inbox_cursor_above_evbusu(self, min_open_rate: float = 31.5) -> List[NotificationsEventBusSubscriberInboxCursorRecord]:
        """Return InboxCursor records in event_bus_subscriber where open_rate_evbusu >= threshold."""
        return [r for r in self._ntf_evbusu_inbox__registry.values() if r.open_rate_evbusu >= min_open_rate]

    def export_inbox_cursor_snapshot_evbusu(self) -> str:
        """Serialize InboxCursor event_bus_subscriber registry state as JSON snapshot."""
        ntf_evbusu_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_evbusu_stage,
                "open_rate": r.open_rate_evbusu,
                "score": r.compute_inbox_cursor_score_evbusu(),
            }
            for r in self._ntf_evbusu_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "event_bus_subscriber", "entity": "InboxCursor", "rows": ntf_evbusu_inbox__rows}, indent=2)

@dataclass
class NotificationsEventBusSubscriberQuietWindowRecord:
    """Domain Event Bus Subscriber record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_evbusu_stage: str = "QUEUED"
    delivery_ms_evbusu: float = 7.1
    ntf_evbusu_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "evbusu", "quiet_window"])
    ntf_evbusu_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_evbusu(self, weight: float = 1.75) -> float:
        """Evaluate evbusu weighted delivery_ms score for QuietWindow."""
        ntf_evbusu_quiet__raw = (self.delivery_ms_evbusu * weight) + 0.1
        ntf_evbusu_quiet__clamped = max(7.0, min(128.0, ntf_evbusu_quiet__raw))
        return round(ntf_evbusu_quiet__clamped, 4)

    def validate_quiet_window_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow event_bus_subscriber invariants and delivery_ms bounds [7.0, 128.0]."""
        ntf_evbusu_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_evbusu_quiet__issues.append("NTF-evbusu-05: missing quiet_window_id")
        if self.delivery_ms_evbusu < 7.0 or self.delivery_ms_evbusu > 128.0:
            ntf_evbusu_quiet__issues.append(f"NTF-evbusu-05: delivery_ms={self.delivery_ms_evbusu} outside [7.0, 128.0]")
        if self.notifications_evbusu_stage not in NTF_EVENT_BUS_SUBSCRIBER_STATES:
            ntf_evbusu_quiet__issues.append(f"NTF-evbusu-05: invalid stage {self.notifications_evbusu_stage}")
        return len(ntf_evbusu_quiet__issues) == 0, ntf_evbusu_quiet__issues


class NotificationsEventBusSubscriberQuietWindowProcessor:
    """Domain Event Bus Subscriber processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 128
    NTF_QUIET_WINDOW_FACTOR = 1.75

    def __init__(self):
        self._ntf_evbusu_quiet__registry: Dict[str, NotificationsEventBusSubscriberQuietWindowRecord] = {}
        self._ntf_evbusu_quiet__audit: List[str] = []

    def upsert_quiet_window_evbusu(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsEventBusSubscriberQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in event_bus_subscriber."""
        ntf_evbusu_quiet__rec = NotificationsEventBusSubscriberQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_evbusu_stage=stage,
            delivery_ms_evbusu=float(value),
        )
        self._ntf_evbusu_quiet__registry[rec_id] = ntf_evbusu_quiet__rec
        self._ntf_evbusu_quiet__audit.append(f"NTF:evbusu:QuietWindow:{rec_id}={value:.2f}")
        return ntf_evbusu_quiet__rec

    def quantiles_quiet_window_band(self, ntf_evbusu_quiet__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QuietWindow delivery_ms."""
        if not ntf_evbusu_quiet__values:
            return {"entity": "QuietWindow", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_evbusu_quiet__sorted = sorted(round(v * self.NTF_QUIET_WINDOW_FACTOR + 0.1, 4) for v in ntf_evbusu_quiet__values)
        ntf_evbusu_quiet__k = len(ntf_evbusu_quiet__sorted) - 1
        ntf_evbusu_quiet__p25 = ntf_evbusu_quiet__sorted[int(0.25 * ntf_evbusu_quiet__k)]
        ntf_evbusu_quiet__p50 = ntf_evbusu_quiet__sorted[int(0.50 * ntf_evbusu_quiet__k)]
        ntf_evbusu_quiet__p90 = ntf_evbusu_quiet__sorted[int(0.90 * ntf_evbusu_quiet__k)]
        return {
            "entity": "QuietWindow",
            "metric": "delivery_ms",
            "p25": ntf_evbusu_quiet__p25,
            "p50": ntf_evbusu_quiet__p50,
            "p90": ntf_evbusu_quiet__p90,
        }

    def filter_quiet_window_above_evbusu(self, min_delivery_ms: float = 21.0) -> List[NotificationsEventBusSubscriberQuietWindowRecord]:
        """Return QuietWindow records in event_bus_subscriber where delivery_ms_evbusu >= threshold."""
        return [r for r in self._ntf_evbusu_quiet__registry.values() if r.delivery_ms_evbusu >= min_delivery_ms]

    def export_quiet_window_snapshot_evbusu(self) -> str:
        """Serialize QuietWindow event_bus_subscriber registry state as JSON snapshot."""
        ntf_evbusu_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_evbusu_stage,
                "delivery_ms": r.delivery_ms_evbusu,
                "score": r.compute_quiet_window_score_evbusu(),
            }
            for r in self._ntf_evbusu_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "event_bus_subscriber", "entity": "QuietWindow", "rows": ntf_evbusu_quiet__rows}, indent=2)

@dataclass
class NotificationsEventBusSubscriberRetryBackoffRecord:
    """Domain Event Bus Subscriber record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_evbusu_stage: str = "DISPATCHED"
    retry_count_evbusu: float = 20.8
    ntf_evbusu_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "evbusu", "retry_backoff"])
    ntf_evbusu_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_evbusu(self, weight: float = 1.07) -> float:
        """Evaluate evbusu weighted retry_count score for RetryBackoff."""
        ntf_evbusu_retry__raw = (self.retry_count_evbusu * weight) + 2.8
        ntf_evbusu_retry__clamped = max(18.0, min(157.0, ntf_evbusu_retry__raw))
        return round(ntf_evbusu_retry__clamped, 4)

    def validate_retry_backoff_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff event_bus_subscriber invariants and retry_count bounds [18.0, 157.0]."""
        ntf_evbusu_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_evbusu_retry__issues.append("NTF-evbusu-06: missing retry_backoff_id")
        if self.retry_count_evbusu < 18.0 or self.retry_count_evbusu > 157.0:
            ntf_evbusu_retry__issues.append(f"NTF-evbusu-06: retry_count={self.retry_count_evbusu} outside [18.0, 157.0]")
        if self.notifications_evbusu_stage not in NTF_EVENT_BUS_SUBSCRIBER_STATES:
            ntf_evbusu_retry__issues.append(f"NTF-evbusu-06: invalid stage {self.notifications_evbusu_stage}")
        return len(ntf_evbusu_retry__issues) == 0, ntf_evbusu_retry__issues


class NotificationsEventBusSubscriberRetryBackoffProcessor:
    """Domain Event Bus Subscriber processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 157
    NTF_RETRY_BACKOFF_FACTOR = 1.07

    def __init__(self):
        self._ntf_evbusu_retry__registry: Dict[str, NotificationsEventBusSubscriberRetryBackoffRecord] = {}
        self._ntf_evbusu_retry__audit: List[str] = []

    def upsert_retry_backoff_evbusu(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsEventBusSubscriberRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in event_bus_subscriber."""
        ntf_evbusu_retry__rec = NotificationsEventBusSubscriberRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_evbusu_stage=stage,
            retry_count_evbusu=float(value),
        )
        self._ntf_evbusu_retry__registry[rec_id] = ntf_evbusu_retry__rec
        self._ntf_evbusu_retry__audit.append(f"NTF:evbusu:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_evbusu_retry__rec

    def audit_retry_backoff_drift(self, ntf_evbusu_retry__obs: List[float]) -> Dict[str, Any]:
        """Evaluate RetryBackoff threshold drift and integrity digest."""
        ntf_evbusu_retry__breaches = [x for x in ntf_evbusu_retry__obs if x < 18.0 or x > 157.0]
        ntf_evbusu_retry__digest_src = f"NTF:evbusu:RetryBackoff:{len(ntf_evbusu_retry__obs)}:{len(ntf_evbusu_retry__breaches)}"
        ntf_evbusu_retry__digest = hashlib.sha256(ntf_evbusu_retry__digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_evbusu_retry__ratio = round(len(ntf_evbusu_retry__breaches) / float(len(ntf_evbusu_retry__obs)), 4) if ntf_evbusu_retry__obs else 0.0
        return {
            "entity": "RetryBackoff",
            "total": len(ntf_evbusu_retry__obs),
            "breaches": len(ntf_evbusu_retry__breaches),
            "breach_ratio": ntf_evbusu_retry__ratio,
            "digest": ntf_evbusu_retry__digest,
        }

    def filter_retry_backoff_above_evbusu(self, min_retry_count: float = 35.5) -> List[NotificationsEventBusSubscriberRetryBackoffRecord]:
        """Return RetryBackoff records in event_bus_subscriber where retry_count_evbusu >= threshold."""
        return [r for r in self._ntf_evbusu_retry__registry.values() if r.retry_count_evbusu >= min_retry_count]

    def export_retry_backoff_snapshot_evbusu(self) -> str:
        """Serialize RetryBackoff event_bus_subscriber registry state as JSON snapshot."""
        ntf_evbusu_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_evbusu_stage,
                "retry_count": r.retry_count_evbusu,
                "score": r.compute_retry_backoff_score_evbusu(),
            }
            for r in self._ntf_evbusu_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "event_bus_subscriber", "entity": "RetryBackoff", "rows": ntf_evbusu_retry__rows}, indent=2)
