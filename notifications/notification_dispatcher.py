"""Enterprise LMS Notifications: Alert & Notification Dispatcher.

Domain Code: NTF | Module: notifications.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
NTF_NOTIFICATION_DISPATCHER_SEED = 360
NTF_NOTIFICATION_DISPATCHER_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_NOTIFICATION_DISPATCHER_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsNotificationDispatcherDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.35
    retry_count: float = 1.0
    digest_size: float = 10.0
    open_rate: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_notification_dispatcher_360"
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

class NotificationsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Notifications (NTF)."""

    def __init__(self, capacity: int = 460):
        self.capacity = capacity
        self._notifications_notification_dispatcher_items: Dict[str, NotificationsNotificationDispatcherDescriptor] = {}
        self._notifications_notification_dispatcher_events: List[str] = []

    def register_alert_envelope_ntf(self, item: NotificationsNotificationDispatcherDescriptor) -> NotificationsNotificationDispatcherDescriptor:
        """Register AlertEnvelope descriptor inside Notifications notification_dispatcher."""
        uid = item.notifications_uid
        self._notifications_notification_dispatcher_items[uid] = item
        self._notifications_notification_dispatcher_events.append(f"NTF:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_digest_batch_ntf(self) -> Dict[str, Any]:
        """Summarize delivery_ms and retry_count across registered DigestBatch records."""
        items = list(self._notifications_notification_dispatcher_items.values())
        if not items:
            return {"domain": "notifications", "archetype": "notification_dispatcher", "count": 0, "delivery_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "delivery_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retry_count", 0.0) for it in items) / len(items)
        return {
            "domain": "notifications",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "delivery_ms_avg": round(avg_m0, 4),
            "retry_count_avg": round(avg_m1, 4),
        }

@dataclass
class NotificationsNotificationDispatcherAlertEnvelopeRecord:
    """Alert & Notification Dispatcher record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_nodi_stage: str = "QUEUED"
    delivery_ms_nodi: float = 15.6
    ntf_nodi_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "nodi", "alert_envelope"])
    ntf_nodi_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_nodi(self, weight: float = 1.2) -> float:
        """Evaluate nodi weighted delivery_ms score for AlertEnvelope."""
        ntf_nodi_alert__raw = (self.delivery_ms_nodi * weight) + 4.6
        ntf_nodi_alert__clamped = max(11.0, min(110.0, ntf_nodi_alert__raw))
        return round(ntf_nodi_alert__clamped, 4)

    def validate_alert_envelope_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope notification_dispatcher invariants and delivery_ms bounds [11.0, 110.0]."""
        ntf_nodi_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_nodi_alert__issues.append("NTF-nodi-01: missing alert_envelope_id")
        if self.delivery_ms_nodi < 11.0 or self.delivery_ms_nodi > 110.0:
            ntf_nodi_alert__issues.append(f"NTF-nodi-01: delivery_ms={self.delivery_ms_nodi} outside [11.0, 110.0]")
        if self.notifications_nodi_stage not in NTF_NOTIFICATION_DISPATCHER_STATES:
            ntf_nodi_alert__issues.append(f"NTF-nodi-01: invalid stage {self.notifications_nodi_stage}")
        return len(ntf_nodi_alert__issues) == 0, ntf_nodi_alert__issues


class NotificationsNotificationDispatcherAlertEnvelopeProcessor:
    """Alert & Notification Dispatcher processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 110
    NTF_ALERT_ENVELOPE_FACTOR = 1.2

    def __init__(self):
        self._ntf_nodi_alert__registry: Dict[str, NotificationsNotificationDispatcherAlertEnvelopeRecord] = {}
        self._ntf_nodi_alert__audit: List[str] = []

    def upsert_alert_envelope_nodi(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsNotificationDispatcherAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in notification_dispatcher."""
        ntf_nodi_alert__rec = NotificationsNotificationDispatcherAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_nodi_stage=stage,
            delivery_ms_nodi=float(value),
        )
        self._ntf_nodi_alert__registry[rec_id] = ntf_nodi_alert__rec
        self._ntf_nodi_alert__audit.append(f"NTF:nodi:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_nodi_alert__rec

    def quantiles_alert_envelope_band(self, ntf_nodi_alert__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AlertEnvelope delivery_ms."""
        if not ntf_nodi_alert__values:
            return {"entity": "AlertEnvelope", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_nodi_alert__sorted = sorted(round(v * self.NTF_ALERT_ENVELOPE_FACTOR + 4.6, 4) for v in ntf_nodi_alert__values)
        ntf_nodi_alert__k = len(ntf_nodi_alert__sorted) - 1
        ntf_nodi_alert__p25 = ntf_nodi_alert__sorted[int(0.25 * ntf_nodi_alert__k)]
        ntf_nodi_alert__p50 = ntf_nodi_alert__sorted[int(0.50 * ntf_nodi_alert__k)]
        ntf_nodi_alert__p90 = ntf_nodi_alert__sorted[int(0.90 * ntf_nodi_alert__k)]
        return {
            "entity": "AlertEnvelope",
            "metric": "delivery_ms",
            "p25": ntf_nodi_alert__p25,
            "p50": ntf_nodi_alert__p50,
            "p90": ntf_nodi_alert__p90,
        }

    def filter_alert_envelope_above_nodi(self, min_delivery_ms: float = 11.0) -> List[NotificationsNotificationDispatcherAlertEnvelopeRecord]:
        """Return AlertEnvelope records in notification_dispatcher where delivery_ms_nodi >= threshold."""
        return [r for r in self._ntf_nodi_alert__registry.values() if r.delivery_ms_nodi >= min_delivery_ms]

    def export_alert_envelope_snapshot_nodi(self) -> str:
        """Serialize AlertEnvelope notification_dispatcher registry state as JSON snapshot."""
        ntf_nodi_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_nodi_stage,
                "delivery_ms": r.delivery_ms_nodi,
                "score": r.compute_alert_envelope_score_nodi(),
            }
            for r in self._ntf_nodi_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "notification_dispatcher", "entity": "AlertEnvelope", "rows": ntf_nodi_alert__rows}, indent=2)

@dataclass
class NotificationsNotificationDispatcherDigestBatchRecord:
    """Alert & Notification Dispatcher record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_nodi_stage: str = "DISPATCHED"
    retry_count_nodi: float = 25.0
    ntf_nodi_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "nodi", "digest_batch"])
    ntf_nodi_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_nodi(self, weight: float = 1.37) -> float:
        """Evaluate nodi weighted retry_count score for DigestBatch."""
        ntf_nodi_digest_raw = (self.retry_count_nodi * weight) + 3.0
        ntf_nodi_digest_clamped = max(22.0, min(139.0, ntf_nodi_digest_raw))
        return round(ntf_nodi_digest_clamped, 4)

    def validate_digest_batch_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch notification_dispatcher invariants and retry_count bounds [22.0, 139.0]."""
        ntf_nodi_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_nodi_digest_issues.append("NTF-nodi-02: missing digest_batch_id")
        if self.retry_count_nodi < 22.0 or self.retry_count_nodi > 139.0:
            ntf_nodi_digest_issues.append(f"NTF-nodi-02: retry_count={self.retry_count_nodi} outside [22.0, 139.0]")
        if self.notifications_nodi_stage not in NTF_NOTIFICATION_DISPATCHER_STATES:
            ntf_nodi_digest_issues.append(f"NTF-nodi-02: invalid stage {self.notifications_nodi_stage}")
        return len(ntf_nodi_digest_issues) == 0, ntf_nodi_digest_issues


class NotificationsNotificationDispatcherDigestBatchProcessor:
    """Alert & Notification Dispatcher processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 139
    NTF_DIGEST_BATCH_FACTOR = 1.37

    def __init__(self):
        self._ntf_nodi_digest_registry: Dict[str, NotificationsNotificationDispatcherDigestBatchRecord] = {}
        self._ntf_nodi_digest_audit: List[str] = []

    def upsert_digest_batch_nodi(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsNotificationDispatcherDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in notification_dispatcher."""
        ntf_nodi_digest_rec = NotificationsNotificationDispatcherDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_nodi_stage=stage,
            retry_count_nodi=float(value),
        )
        self._ntf_nodi_digest_registry[rec_id] = ntf_nodi_digest_rec
        self._ntf_nodi_digest_audit.append(f"NTF:nodi:DigestBatch:{rec_id}={value:.2f}")
        return ntf_nodi_digest_rec

    def audit_digest_batch_drift(self, ntf_nodi_digest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DigestBatch threshold drift and integrity digest."""
        ntf_nodi_digest_breaches = [x for x in ntf_nodi_digest_obs if x < 22.0 or x > 139.0]
        ntf_nodi_digest_digest_src = f"NTF:nodi:DigestBatch:{len(ntf_nodi_digest_obs)}:{len(ntf_nodi_digest_breaches)}"
        ntf_nodi_digest_digest = hashlib.sha256(ntf_nodi_digest_digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_nodi_digest_ratio = round(len(ntf_nodi_digest_breaches) / float(len(ntf_nodi_digest_obs)), 4) if ntf_nodi_digest_obs else 0.0
        return {
            "entity": "DigestBatch",
            "total": len(ntf_nodi_digest_obs),
            "breaches": len(ntf_nodi_digest_breaches),
            "breach_ratio": ntf_nodi_digest_ratio,
            "digest": ntf_nodi_digest_digest,
        }

    def filter_digest_batch_above_nodi(self, min_retry_count: float = 25.5) -> List[NotificationsNotificationDispatcherDigestBatchRecord]:
        """Return DigestBatch records in notification_dispatcher where retry_count_nodi >= threshold."""
        return [r for r in self._ntf_nodi_digest_registry.values() if r.retry_count_nodi >= min_retry_count]

    def export_digest_batch_snapshot_nodi(self) -> str:
        """Serialize DigestBatch notification_dispatcher registry state as JSON snapshot."""
        ntf_nodi_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_nodi_stage,
                "retry_count": r.retry_count_nodi,
                "score": r.compute_digest_batch_score_nodi(),
            }
            for r in self._ntf_nodi_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "notification_dispatcher", "entity": "DigestBatch", "rows": ntf_nodi_digest_rows}, indent=2)

@dataclass
class NotificationsNotificationDispatcherChannelRouteRecord:
    """Alert & Notification Dispatcher record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_nodi_stage: str = "DELIVERED"
    digest_size_nodi: float = 9.4
    ntf_nodi_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "nodi", "channel_route"])
    ntf_nodi_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_nodi(self, weight: float = 1.54) -> float:
        """Evaluate nodi weighted digest_size score for ChannelRoute."""
        ntf_nodi_channe_raw = (self.digest_size_nodi * weight) + 1.4
        ntf_nodi_channe_clamped = max(8.0, min(168.0, ntf_nodi_channe_raw))
        return round(ntf_nodi_channe_clamped, 4)

    def validate_channel_route_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute notification_dispatcher invariants and digest_size bounds [8.0, 168.0]."""
        ntf_nodi_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_nodi_channe_issues.append("NTF-nodi-03: missing channel_route_id")
        if self.digest_size_nodi < 8.0 or self.digest_size_nodi > 168.0:
            ntf_nodi_channe_issues.append(f"NTF-nodi-03: digest_size={self.digest_size_nodi} outside [8.0, 168.0]")
        if self.notifications_nodi_stage not in NTF_NOTIFICATION_DISPATCHER_STATES:
            ntf_nodi_channe_issues.append(f"NTF-nodi-03: invalid stage {self.notifications_nodi_stage}")
        return len(ntf_nodi_channe_issues) == 0, ntf_nodi_channe_issues


class NotificationsNotificationDispatcherChannelRouteProcessor:
    """Alert & Notification Dispatcher processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 168
    NTF_CHANNEL_ROUTE_FACTOR = 1.54

    def __init__(self):
        self._ntf_nodi_channe_registry: Dict[str, NotificationsNotificationDispatcherChannelRouteRecord] = {}
        self._ntf_nodi_channe_audit: List[str] = []

    def upsert_channel_route_nodi(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsNotificationDispatcherChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in notification_dispatcher."""
        ntf_nodi_channe_rec = NotificationsNotificationDispatcherChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_nodi_stage=stage,
            digest_size_nodi=float(value),
        )
        self._ntf_nodi_channe_registry[rec_id] = ntf_nodi_channe_rec
        self._ntf_nodi_channe_audit.append(f"NTF:nodi:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_nodi_channe_rec

    def entropy_channel_route_buckets(self, ntf_nodi_channe_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ChannelRoute."""
        if not ntf_nodi_channe_points:
            return {"entity": "ChannelRoute", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        ntf_nodi_channe_lo, ntf_nodi_channe_hi = min(ntf_nodi_channe_points), max(ntf_nodi_channe_points)
        ntf_nodi_channe_span = (ntf_nodi_channe_hi - ntf_nodi_channe_lo) or 1.0
        ntf_nodi_channe_hist = [0] * bins
        for ntf_nodi_channe_p in ntf_nodi_channe_points:
            ntf_nodi_channe_bi = min(bins - 1, int(((ntf_nodi_channe_p - ntf_nodi_channe_lo) / ntf_nodi_channe_span) * bins))
            ntf_nodi_channe_hist[ntf_nodi_channe_bi] += 1
        ntf_nodi_channe_tot = float(len(ntf_nodi_channe_points))
        ntf_nodi_channe_ent = -sum((c / ntf_nodi_channe_tot) * math.log2(c / ntf_nodi_channe_tot) for c in ntf_nodi_channe_hist if c > 0)
        return {
            "entity": "ChannelRoute",
            "bins": ntf_nodi_channe_hist,
            "entropy": round(ntf_nodi_channe_ent, 4),
        }

    def filter_channel_route_above_nodi(self, min_digest_size: float = 15.0) -> List[NotificationsNotificationDispatcherChannelRouteRecord]:
        """Return ChannelRoute records in notification_dispatcher where digest_size_nodi >= threshold."""
        return [r for r in self._ntf_nodi_channe_registry.values() if r.digest_size_nodi >= min_digest_size]

    def export_channel_route_snapshot_nodi(self) -> str:
        """Serialize ChannelRoute notification_dispatcher registry state as JSON snapshot."""
        ntf_nodi_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_nodi_stage,
                "digest_size": r.digest_size_nodi,
                "score": r.compute_channel_route_score_nodi(),
            }
            for r in self._ntf_nodi_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "notification_dispatcher", "entity": "ChannelRoute", "rows": ntf_nodi_channe_rows}, indent=2)

@dataclass
class NotificationsNotificationDispatcherInboxCursorRecord:
    """Alert & Notification Dispatcher record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_nodi_stage: str = "READ"
    open_rate_nodi: float = 23.5
    ntf_nodi_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "nodi", "inbox_cursor"])
    ntf_nodi_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_nodi(self, weight: float = 1.71) -> float:
        """Evaluate nodi weighted open_rate score for InboxCursor."""
        ntf_nodi_inbox__raw = (self.open_rate_nodi * weight) + 4.5
        ntf_nodi_inbox__clamped = max(19.0, min(197.0, ntf_nodi_inbox__raw))
        return round(ntf_nodi_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor notification_dispatcher invariants and open_rate bounds [19.0, 197.0]."""
        ntf_nodi_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_nodi_inbox__issues.append("NTF-nodi-04: missing inbox_cursor_id")
        if self.open_rate_nodi < 19.0 or self.open_rate_nodi > 197.0:
            ntf_nodi_inbox__issues.append(f"NTF-nodi-04: open_rate={self.open_rate_nodi} outside [19.0, 197.0]")
        if self.notifications_nodi_stage not in NTF_NOTIFICATION_DISPATCHER_STATES:
            ntf_nodi_inbox__issues.append(f"NTF-nodi-04: invalid stage {self.notifications_nodi_stage}")
        return len(ntf_nodi_inbox__issues) == 0, ntf_nodi_inbox__issues


class NotificationsNotificationDispatcherInboxCursorProcessor:
    """Alert & Notification Dispatcher processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 197
    NTF_INBOX_CURSOR_FACTOR = 1.71

    def __init__(self):
        self._ntf_nodi_inbox__registry: Dict[str, NotificationsNotificationDispatcherInboxCursorRecord] = {}
        self._ntf_nodi_inbox__audit: List[str] = []

    def upsert_inbox_cursor_nodi(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsNotificationDispatcherInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in notification_dispatcher."""
        ntf_nodi_inbox__rec = NotificationsNotificationDispatcherInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_nodi_stage=stage,
            open_rate_nodi=float(value),
        )
        self._ntf_nodi_inbox__registry[rec_id] = ntf_nodi_inbox__rec
        self._ntf_nodi_inbox__audit.append(f"NTF:nodi:InboxCursor:{rec_id}={value:.2f}")
        return ntf_nodi_inbox__rec

    def evaluate_inbox_cursor_cohort(self, ntf_nodi_inbox__samples: List[float]) -> Dict[str, Any]:
        """Compute InboxCursor cohort dispersion and z-score outlier count."""
        if not ntf_nodi_inbox__samples:
            return {"entity": "InboxCursor", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_nodi_inbox__scaled = [round((v * self.NTF_INBOX_CURSOR_FACTOR) + 4.5, 4) for v in ntf_nodi_inbox__samples]
        ntf_nodi_inbox__n = len(ntf_nodi_inbox__scaled)
        ntf_nodi_inbox__mean = sum(ntf_nodi_inbox__scaled) / float(ntf_nodi_inbox__n)
        ntf_nodi_inbox__var = sum((x - ntf_nodi_inbox__mean) ** 2 for x in ntf_nodi_inbox__scaled) / float(ntf_nodi_inbox__n)
        ntf_nodi_inbox__std = math.sqrt(ntf_nodi_inbox__var) or 1e-6
        ntf_nodi_inbox__outliers = sum(1 for x in ntf_nodi_inbox__scaled if abs(x - ntf_nodi_inbox__mean) > 2.0 * ntf_nodi_inbox__std)
        return {
            "entity": "InboxCursor",
            "metric": "open_rate",
            "count": ntf_nodi_inbox__n,
            "mean": round(ntf_nodi_inbox__mean, 4),
            "std_dev": round(ntf_nodi_inbox__std, 4),
            "outliers": ntf_nodi_inbox__outliers,
        }

    def filter_inbox_cursor_above_nodi(self, min_open_rate: float = 29.5) -> List[NotificationsNotificationDispatcherInboxCursorRecord]:
        """Return InboxCursor records in notification_dispatcher where open_rate_nodi >= threshold."""
        return [r for r in self._ntf_nodi_inbox__registry.values() if r.open_rate_nodi >= min_open_rate]

    def export_inbox_cursor_snapshot_nodi(self) -> str:
        """Serialize InboxCursor notification_dispatcher registry state as JSON snapshot."""
        ntf_nodi_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_nodi_stage,
                "open_rate": r.open_rate_nodi,
                "score": r.compute_inbox_cursor_score_nodi(),
            }
            for r in self._ntf_nodi_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "notification_dispatcher", "entity": "InboxCursor", "rows": ntf_nodi_inbox__rows}, indent=2)

@dataclass
class NotificationsNotificationDispatcherQuietWindowRecord:
    """Alert & Notification Dispatcher record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_nodi_stage: str = "QUEUED"
    delivery_ms_nodi: float = 7.9
    ntf_nodi_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "nodi", "quiet_window"])
    ntf_nodi_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_nodi(self, weight: float = 1.03) -> float:
        """Evaluate nodi weighted delivery_ms score for QuietWindow."""
        ntf_nodi_quiet__raw = (self.delivery_ms_nodi * weight) + 2.9
        ntf_nodi_quiet__clamped = max(5.0, min(76.0, ntf_nodi_quiet__raw))
        return round(ntf_nodi_quiet__clamped, 4)

    def validate_quiet_window_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow notification_dispatcher invariants and delivery_ms bounds [5.0, 76.0]."""
        ntf_nodi_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_nodi_quiet__issues.append("NTF-nodi-05: missing quiet_window_id")
        if self.delivery_ms_nodi < 5.0 or self.delivery_ms_nodi > 76.0:
            ntf_nodi_quiet__issues.append(f"NTF-nodi-05: delivery_ms={self.delivery_ms_nodi} outside [5.0, 76.0]")
        if self.notifications_nodi_stage not in NTF_NOTIFICATION_DISPATCHER_STATES:
            ntf_nodi_quiet__issues.append(f"NTF-nodi-05: invalid stage {self.notifications_nodi_stage}")
        return len(ntf_nodi_quiet__issues) == 0, ntf_nodi_quiet__issues


class NotificationsNotificationDispatcherQuietWindowProcessor:
    """Alert & Notification Dispatcher processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 76
    NTF_QUIET_WINDOW_FACTOR = 1.03

    def __init__(self):
        self._ntf_nodi_quiet__registry: Dict[str, NotificationsNotificationDispatcherQuietWindowRecord] = {}
        self._ntf_nodi_quiet__audit: List[str] = []

    def upsert_quiet_window_nodi(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsNotificationDispatcherQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in notification_dispatcher."""
        ntf_nodi_quiet__rec = NotificationsNotificationDispatcherQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_nodi_stage=stage,
            delivery_ms_nodi=float(value),
        )
        self._ntf_nodi_quiet__registry[rec_id] = ntf_nodi_quiet__rec
        self._ntf_nodi_quiet__audit.append(f"NTF:nodi:QuietWindow:{rec_id}={value:.2f}")
        return ntf_nodi_quiet__rec

    def smooth_quiet_window_series(self, ntf_nodi_quiet__series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over QuietWindow delivery_ms time series."""
        if not ntf_nodi_quiet__series:
            return {"entity": "QuietWindow", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        ntf_nodi_quiet__ema = ntf_nodi_quiet__series[0] * self.NTF_QUIET_WINDOW_FACTOR
        ntf_nodi_quiet__prev = ntf_nodi_quiet__ema
        for ntf_nodi_quiet__pt in ntf_nodi_quiet__series[1:]:
            ntf_nodi_quiet__prev = ntf_nodi_quiet__ema
            ntf_nodi_quiet__adj = (ntf_nodi_quiet__pt * self.NTF_QUIET_WINDOW_FACTOR) + 2.9
            ntf_nodi_quiet__ema = (alpha * ntf_nodi_quiet__adj) + ((1.0 - alpha) * ntf_nodi_quiet__ema)
        return {
            "entity": "QuietWindow",
            "metric": "delivery_ms",
            "ema": round(ntf_nodi_quiet__ema, 4),
            "slope": round(ntf_nodi_quiet__ema - ntf_nodi_quiet__prev, 4),
        }

    def filter_quiet_window_above_nodi(self, min_delivery_ms: float = 19.0) -> List[NotificationsNotificationDispatcherQuietWindowRecord]:
        """Return QuietWindow records in notification_dispatcher where delivery_ms_nodi >= threshold."""
        return [r for r in self._ntf_nodi_quiet__registry.values() if r.delivery_ms_nodi >= min_delivery_ms]

    def export_quiet_window_snapshot_nodi(self) -> str:
        """Serialize QuietWindow notification_dispatcher registry state as JSON snapshot."""
        ntf_nodi_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_nodi_stage,
                "delivery_ms": r.delivery_ms_nodi,
                "score": r.compute_quiet_window_score_nodi(),
            }
            for r in self._ntf_nodi_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "notification_dispatcher", "entity": "QuietWindow", "rows": ntf_nodi_quiet__rows}, indent=2)

@dataclass
class NotificationsNotificationDispatcherRetryBackoffRecord:
    """Alert & Notification Dispatcher record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_nodi_stage: str = "DISPATCHED"
    retry_count_nodi: float = 17.3
    ntf_nodi_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "nodi", "retry_backoff"])
    ntf_nodi_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_nodi(self, weight: float = 1.2) -> float:
        """Evaluate nodi weighted retry_count score for RetryBackoff."""
        ntf_nodi_retry__raw = (self.retry_count_nodi * weight) + 1.3
        ntf_nodi_retry__clamped = max(16.0, min(105.0, ntf_nodi_retry__raw))
        return round(ntf_nodi_retry__clamped, 4)

    def validate_retry_backoff_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff notification_dispatcher invariants and retry_count bounds [16.0, 105.0]."""
        ntf_nodi_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_nodi_retry__issues.append("NTF-nodi-06: missing retry_backoff_id")
        if self.retry_count_nodi < 16.0 or self.retry_count_nodi > 105.0:
            ntf_nodi_retry__issues.append(f"NTF-nodi-06: retry_count={self.retry_count_nodi} outside [16.0, 105.0]")
        if self.notifications_nodi_stage not in NTF_NOTIFICATION_DISPATCHER_STATES:
            ntf_nodi_retry__issues.append(f"NTF-nodi-06: invalid stage {self.notifications_nodi_stage}")
        return len(ntf_nodi_retry__issues) == 0, ntf_nodi_retry__issues


class NotificationsNotificationDispatcherRetryBackoffProcessor:
    """Alert & Notification Dispatcher processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 105
    NTF_RETRY_BACKOFF_FACTOR = 1.2

    def __init__(self):
        self._ntf_nodi_retry__registry: Dict[str, NotificationsNotificationDispatcherRetryBackoffRecord] = {}
        self._ntf_nodi_retry__audit: List[str] = []

    def upsert_retry_backoff_nodi(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsNotificationDispatcherRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in notification_dispatcher."""
        ntf_nodi_retry__rec = NotificationsNotificationDispatcherRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_nodi_stage=stage,
            retry_count_nodi=float(value),
        )
        self._ntf_nodi_retry__registry[rec_id] = ntf_nodi_retry__rec
        self._ntf_nodi_retry__audit.append(f"NTF:nodi:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_nodi_retry__rec

    def quantiles_retry_backoff_band(self, ntf_nodi_retry__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RetryBackoff retry_count."""
        if not ntf_nodi_retry__values:
            return {"entity": "RetryBackoff", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_nodi_retry__sorted = sorted(round(v * self.NTF_RETRY_BACKOFF_FACTOR + 1.3, 4) for v in ntf_nodi_retry__values)
        ntf_nodi_retry__k = len(ntf_nodi_retry__sorted) - 1
        ntf_nodi_retry__p25 = ntf_nodi_retry__sorted[int(0.25 * ntf_nodi_retry__k)]
        ntf_nodi_retry__p50 = ntf_nodi_retry__sorted[int(0.50 * ntf_nodi_retry__k)]
        ntf_nodi_retry__p90 = ntf_nodi_retry__sorted[int(0.90 * ntf_nodi_retry__k)]
        return {
            "entity": "RetryBackoff",
            "metric": "retry_count",
            "p25": ntf_nodi_retry__p25,
            "p50": ntf_nodi_retry__p50,
            "p90": ntf_nodi_retry__p90,
        }

    def filter_retry_backoff_above_nodi(self, min_retry_count: float = 33.5) -> List[NotificationsNotificationDispatcherRetryBackoffRecord]:
        """Return RetryBackoff records in notification_dispatcher where retry_count_nodi >= threshold."""
        return [r for r in self._ntf_nodi_retry__registry.values() if r.retry_count_nodi >= min_retry_count]

    def export_retry_backoff_snapshot_nodi(self) -> str:
        """Serialize RetryBackoff notification_dispatcher registry state as JSON snapshot."""
        ntf_nodi_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_nodi_stage,
                "retry_count": r.retry_count_nodi,
                "score": r.compute_retry_backoff_score_nodi(),
            }
            for r in self._ntf_nodi_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "notification_dispatcher", "entity": "RetryBackoff", "rows": ntf_nodi_retry__rows}, indent=2)
