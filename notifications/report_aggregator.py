"""Enterprise LMS Notifications: Analytical Report Aggregator.

Domain Code: NTF | Module: notifications.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_REPORT_AGGREGATOR_VERSION = "2.6.3"
NTF_REPORT_AGGREGATOR_SEED = 283
NTF_REPORT_AGGREGATOR_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_REPORT_AGGREGATOR_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsReportAggregatorDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.58
    retry_count: float = 1.65
    digest_size: float = 23.0
    open_rate: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_report_aggregator_283"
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

class NotificationsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Notifications (NTF)."""

    def __init__(self, capacity: int = 383):
        self.capacity = capacity
        self._notifications_report_aggregator_items: Dict[str, NotificationsReportAggregatorDescriptor] = {}
        self._notifications_report_aggregator_events: List[str] = []

    def register_alert_envelope_ntf(self, item: NotificationsReportAggregatorDescriptor) -> NotificationsReportAggregatorDescriptor:
        """Register AlertEnvelope descriptor inside Notifications report_aggregator."""
        uid = item.notifications_uid
        self._notifications_report_aggregator_items[uid] = item
        self._notifications_report_aggregator_events.append(f"NTF:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_digest_batch_ntf(self) -> Dict[str, Any]:
        """Summarize delivery_ms and retry_count across registered DigestBatch records."""
        items = list(self._notifications_report_aggregator_items.values())
        if not items:
            return {"domain": "notifications", "archetype": "report_aggregator", "count": 0, "delivery_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "delivery_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "retry_count", 0.0) for it in items) / len(items)
        return {
            "domain": "notifications",
            "archetype": "report_aggregator",
            "count": len(items),
            "delivery_ms_avg": round(avg_m0, 4),
            "retry_count_avg": round(avg_m1, 4),
        }

@dataclass
class NotificationsReportAggregatorAlertEnvelopeRecord:
    """Analytical Report Aggregator record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_reag_stage: str = "QUEUED"
    delivery_ms_reag: float = 9.3
    ntf_reag_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "reag", "alert_envelope"])
    ntf_reag_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_reag(self, weight: float = 1.28) -> float:
        """Evaluate reag weighted delivery_ms score for AlertEnvelope."""
        ntf_reag_alert__raw = (self.delivery_ms_reag * weight) + 0.3
        ntf_reag_alert__clamped = max(9.0, min(183.0, ntf_reag_alert__raw))
        return round(ntf_reag_alert__clamped, 4)

    def validate_alert_envelope_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope report_aggregator invariants and delivery_ms bounds [9.0, 183.0]."""
        ntf_reag_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_reag_alert__issues.append("NTF-reag-01: missing alert_envelope_id")
        if self.delivery_ms_reag < 9.0 or self.delivery_ms_reag > 183.0:
            ntf_reag_alert__issues.append(f"NTF-reag-01: delivery_ms={self.delivery_ms_reag} outside [9.0, 183.0]")
        if self.notifications_reag_stage not in NTF_REPORT_AGGREGATOR_STATES:
            ntf_reag_alert__issues.append(f"NTF-reag-01: invalid stage {self.notifications_reag_stage}")
        return len(ntf_reag_alert__issues) == 0, ntf_reag_alert__issues


class NotificationsReportAggregatorAlertEnvelopeProcessor:
    """Analytical Report Aggregator processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 183
    NTF_ALERT_ENVELOPE_FACTOR = 1.28

    def __init__(self):
        self._ntf_reag_alert__registry: Dict[str, NotificationsReportAggregatorAlertEnvelopeRecord] = {}
        self._ntf_reag_alert__audit: List[str] = []

    def upsert_alert_envelope_reag(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsReportAggregatorAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in report_aggregator."""
        ntf_reag_alert__rec = NotificationsReportAggregatorAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_reag_stage=stage,
            delivery_ms_reag=float(value),
        )
        self._ntf_reag_alert__registry[rec_id] = ntf_reag_alert__rec
        self._ntf_reag_alert__audit.append(f"NTF:reag:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_reag_alert__rec

    def smooth_alert_envelope_series(self, ntf_reag_alert__series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over AlertEnvelope delivery_ms time series."""
        if not ntf_reag_alert__series:
            return {"entity": "AlertEnvelope", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        ntf_reag_alert__ema = ntf_reag_alert__series[0] * self.NTF_ALERT_ENVELOPE_FACTOR
        ntf_reag_alert__prev = ntf_reag_alert__ema
        for ntf_reag_alert__pt in ntf_reag_alert__series[1:]:
            ntf_reag_alert__prev = ntf_reag_alert__ema
            ntf_reag_alert__adj = (ntf_reag_alert__pt * self.NTF_ALERT_ENVELOPE_FACTOR) + 0.3
            ntf_reag_alert__ema = (alpha * ntf_reag_alert__adj) + ((1.0 - alpha) * ntf_reag_alert__ema)
        return {
            "entity": "AlertEnvelope",
            "metric": "delivery_ms",
            "ema": round(ntf_reag_alert__ema, 4),
            "slope": round(ntf_reag_alert__ema - ntf_reag_alert__prev, 4),
        }

    def filter_alert_envelope_above_reag(self, min_delivery_ms: float = 9.0) -> List[NotificationsReportAggregatorAlertEnvelopeRecord]:
        """Return AlertEnvelope records in report_aggregator where delivery_ms_reag >= threshold."""
        return [r for r in self._ntf_reag_alert__registry.values() if r.delivery_ms_reag >= min_delivery_ms]

    def export_alert_envelope_snapshot_reag(self) -> str:
        """Serialize AlertEnvelope report_aggregator registry state as JSON snapshot."""
        ntf_reag_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_reag_stage,
                "delivery_ms": r.delivery_ms_reag,
                "score": r.compute_alert_envelope_score_reag(),
            }
            for r in self._ntf_reag_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "report_aggregator", "entity": "AlertEnvelope", "rows": ntf_reag_alert__rows}, indent=2)

@dataclass
class NotificationsReportAggregatorDigestBatchRecord:
    """Analytical Report Aggregator record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_reag_stage: str = "DISPATCHED"
    retry_count_reag: float = 20.4
    ntf_reag_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "reag", "digest_batch"])
    ntf_reag_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_reag(self, weight: float = 1.45) -> float:
        """Evaluate reag weighted retry_count score for DigestBatch."""
        ntf_reag_digest_raw = (self.retry_count_reag * weight) + 0.4
        ntf_reag_digest_clamped = max(20.0, min(62.0, ntf_reag_digest_raw))
        return round(ntf_reag_digest_clamped, 4)

    def validate_digest_batch_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch report_aggregator invariants and retry_count bounds [20.0, 62.0]."""
        ntf_reag_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_reag_digest_issues.append("NTF-reag-02: missing digest_batch_id")
        if self.retry_count_reag < 20.0 or self.retry_count_reag > 62.0:
            ntf_reag_digest_issues.append(f"NTF-reag-02: retry_count={self.retry_count_reag} outside [20.0, 62.0]")
        if self.notifications_reag_stage not in NTF_REPORT_AGGREGATOR_STATES:
            ntf_reag_digest_issues.append(f"NTF-reag-02: invalid stage {self.notifications_reag_stage}")
        return len(ntf_reag_digest_issues) == 0, ntf_reag_digest_issues


class NotificationsReportAggregatorDigestBatchProcessor:
    """Analytical Report Aggregator processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 62
    NTF_DIGEST_BATCH_FACTOR = 1.45

    def __init__(self):
        self._ntf_reag_digest_registry: Dict[str, NotificationsReportAggregatorDigestBatchRecord] = {}
        self._ntf_reag_digest_audit: List[str] = []

    def upsert_digest_batch_reag(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsReportAggregatorDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in report_aggregator."""
        ntf_reag_digest_rec = NotificationsReportAggregatorDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_reag_stage=stage,
            retry_count_reag=float(value),
        )
        self._ntf_reag_digest_registry[rec_id] = ntf_reag_digest_rec
        self._ntf_reag_digest_audit.append(f"NTF:reag:DigestBatch:{rec_id}={value:.2f}")
        return ntf_reag_digest_rec

    def quantiles_digest_batch_band(self, ntf_reag_digest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DigestBatch retry_count."""
        if not ntf_reag_digest_values:
            return {"entity": "DigestBatch", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_reag_digest_sorted = sorted(round(v * self.NTF_DIGEST_BATCH_FACTOR + 0.4, 4) for v in ntf_reag_digest_values)
        ntf_reag_digest_k = len(ntf_reag_digest_sorted) - 1
        ntf_reag_digest_p25 = ntf_reag_digest_sorted[int(0.25 * ntf_reag_digest_k)]
        ntf_reag_digest_p50 = ntf_reag_digest_sorted[int(0.50 * ntf_reag_digest_k)]
        ntf_reag_digest_p90 = ntf_reag_digest_sorted[int(0.90 * ntf_reag_digest_k)]
        return {
            "entity": "DigestBatch",
            "metric": "retry_count",
            "p25": ntf_reag_digest_p25,
            "p50": ntf_reag_digest_p50,
            "p90": ntf_reag_digest_p90,
        }

    def filter_digest_batch_above_reag(self, min_retry_count: float = 23.5) -> List[NotificationsReportAggregatorDigestBatchRecord]:
        """Return DigestBatch records in report_aggregator where retry_count_reag >= threshold."""
        return [r for r in self._ntf_reag_digest_registry.values() if r.retry_count_reag >= min_retry_count]

    def export_digest_batch_snapshot_reag(self) -> str:
        """Serialize DigestBatch report_aggregator registry state as JSON snapshot."""
        ntf_reag_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_reag_stage,
                "retry_count": r.retry_count_reag,
                "score": r.compute_digest_batch_score_reag(),
            }
            for r in self._ntf_reag_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "report_aggregator", "entity": "DigestBatch", "rows": ntf_reag_digest_rows}, indent=2)

@dataclass
class NotificationsReportAggregatorChannelRouteRecord:
    """Analytical Report Aggregator record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_reag_stage: str = "DELIVERED"
    digest_size_reag: float = 6.5
    ntf_reag_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "reag", "channel_route"])
    ntf_reag_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_reag(self, weight: float = 1.62) -> float:
        """Evaluate reag weighted digest_size score for ChannelRoute."""
        ntf_reag_channe_raw = (self.digest_size_reag * weight) + 0.5
        ntf_reag_channe_clamped = max(6.0, min(91.0, ntf_reag_channe_raw))
        return round(ntf_reag_channe_clamped, 4)

    def validate_channel_route_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute report_aggregator invariants and digest_size bounds [6.0, 91.0]."""
        ntf_reag_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_reag_channe_issues.append("NTF-reag-03: missing channel_route_id")
        if self.digest_size_reag < 6.0 or self.digest_size_reag > 91.0:
            ntf_reag_channe_issues.append(f"NTF-reag-03: digest_size={self.digest_size_reag} outside [6.0, 91.0]")
        if self.notifications_reag_stage not in NTF_REPORT_AGGREGATOR_STATES:
            ntf_reag_channe_issues.append(f"NTF-reag-03: invalid stage {self.notifications_reag_stage}")
        return len(ntf_reag_channe_issues) == 0, ntf_reag_channe_issues


class NotificationsReportAggregatorChannelRouteProcessor:
    """Analytical Report Aggregator processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 91
    NTF_CHANNEL_ROUTE_FACTOR = 1.62

    def __init__(self):
        self._ntf_reag_channe_registry: Dict[str, NotificationsReportAggregatorChannelRouteRecord] = {}
        self._ntf_reag_channe_audit: List[str] = []

    def upsert_channel_route_reag(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsReportAggregatorChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in report_aggregator."""
        ntf_reag_channe_rec = NotificationsReportAggregatorChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_reag_stage=stage,
            digest_size_reag=float(value),
        )
        self._ntf_reag_channe_registry[rec_id] = ntf_reag_channe_rec
        self._ntf_reag_channe_audit.append(f"NTF:reag:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_reag_channe_rec

    def audit_channel_route_drift(self, ntf_reag_channe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ChannelRoute threshold drift and integrity digest."""
        ntf_reag_channe_breaches = [x for x in ntf_reag_channe_obs if x < 6.0 or x > 91.0]
        ntf_reag_channe_digest_src = f"NTF:reag:ChannelRoute:{len(ntf_reag_channe_obs)}:{len(ntf_reag_channe_breaches)}"
        ntf_reag_channe_digest = hashlib.sha256(ntf_reag_channe_digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_reag_channe_ratio = round(len(ntf_reag_channe_breaches) / float(len(ntf_reag_channe_obs)), 4) if ntf_reag_channe_obs else 0.0
        return {
            "entity": "ChannelRoute",
            "total": len(ntf_reag_channe_obs),
            "breaches": len(ntf_reag_channe_breaches),
            "breach_ratio": ntf_reag_channe_ratio,
            "digest": ntf_reag_channe_digest,
        }

    def filter_channel_route_above_reag(self, min_digest_size: float = 13.0) -> List[NotificationsReportAggregatorChannelRouteRecord]:
        """Return ChannelRoute records in report_aggregator where digest_size_reag >= threshold."""
        return [r for r in self._ntf_reag_channe_registry.values() if r.digest_size_reag >= min_digest_size]

    def export_channel_route_snapshot_reag(self) -> str:
        """Serialize ChannelRoute report_aggregator registry state as JSON snapshot."""
        ntf_reag_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_reag_stage,
                "digest_size": r.digest_size_reag,
                "score": r.compute_channel_route_score_reag(),
            }
            for r in self._ntf_reag_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "report_aggregator", "entity": "ChannelRoute", "rows": ntf_reag_channe_rows}, indent=2)

@dataclass
class NotificationsReportAggregatorInboxCursorRecord:
    """Analytical Report Aggregator record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_reag_stage: str = "READ"
    open_rate_reag: float = 17.6
    ntf_reag_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "reag", "inbox_cursor"])
    ntf_reag_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_reag(self, weight: float = 1.79) -> float:
        """Evaluate reag weighted open_rate score for InboxCursor."""
        ntf_reag_inbox__raw = (self.open_rate_reag * weight) + 0.6
        ntf_reag_inbox__clamped = max(17.0, min(120.0, ntf_reag_inbox__raw))
        return round(ntf_reag_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor report_aggregator invariants and open_rate bounds [17.0, 120.0]."""
        ntf_reag_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_reag_inbox__issues.append("NTF-reag-04: missing inbox_cursor_id")
        if self.open_rate_reag < 17.0 or self.open_rate_reag > 120.0:
            ntf_reag_inbox__issues.append(f"NTF-reag-04: open_rate={self.open_rate_reag} outside [17.0, 120.0]")
        if self.notifications_reag_stage not in NTF_REPORT_AGGREGATOR_STATES:
            ntf_reag_inbox__issues.append(f"NTF-reag-04: invalid stage {self.notifications_reag_stage}")
        return len(ntf_reag_inbox__issues) == 0, ntf_reag_inbox__issues


class NotificationsReportAggregatorInboxCursorProcessor:
    """Analytical Report Aggregator processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 120
    NTF_INBOX_CURSOR_FACTOR = 1.79

    def __init__(self):
        self._ntf_reag_inbox__registry: Dict[str, NotificationsReportAggregatorInboxCursorRecord] = {}
        self._ntf_reag_inbox__audit: List[str] = []

    def upsert_inbox_cursor_reag(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsReportAggregatorInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in report_aggregator."""
        ntf_reag_inbox__rec = NotificationsReportAggregatorInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_reag_stage=stage,
            open_rate_reag=float(value),
        )
        self._ntf_reag_inbox__registry[rec_id] = ntf_reag_inbox__rec
        self._ntf_reag_inbox__audit.append(f"NTF:reag:InboxCursor:{rec_id}={value:.2f}")
        return ntf_reag_inbox__rec

    def entropy_inbox_cursor_buckets(self, ntf_reag_inbox__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for InboxCursor."""
        if not ntf_reag_inbox__points:
            return {"entity": "InboxCursor", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        ntf_reag_inbox__lo, ntf_reag_inbox__hi = min(ntf_reag_inbox__points), max(ntf_reag_inbox__points)
        ntf_reag_inbox__span = (ntf_reag_inbox__hi - ntf_reag_inbox__lo) or 1.0
        ntf_reag_inbox__hist = [0] * bins
        for ntf_reag_inbox__p in ntf_reag_inbox__points:
            ntf_reag_inbox__bi = min(bins - 1, int(((ntf_reag_inbox__p - ntf_reag_inbox__lo) / ntf_reag_inbox__span) * bins))
            ntf_reag_inbox__hist[ntf_reag_inbox__bi] += 1
        ntf_reag_inbox__tot = float(len(ntf_reag_inbox__points))
        ntf_reag_inbox__ent = -sum((c / ntf_reag_inbox__tot) * math.log2(c / ntf_reag_inbox__tot) for c in ntf_reag_inbox__hist if c > 0)
        return {
            "entity": "InboxCursor",
            "bins": ntf_reag_inbox__hist,
            "entropy": round(ntf_reag_inbox__ent, 4),
        }

    def filter_inbox_cursor_above_reag(self, min_open_rate: float = 27.5) -> List[NotificationsReportAggregatorInboxCursorRecord]:
        """Return InboxCursor records in report_aggregator where open_rate_reag >= threshold."""
        return [r for r in self._ntf_reag_inbox__registry.values() if r.open_rate_reag >= min_open_rate]

    def export_inbox_cursor_snapshot_reag(self) -> str:
        """Serialize InboxCursor report_aggregator registry state as JSON snapshot."""
        ntf_reag_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_reag_stage,
                "open_rate": r.open_rate_reag,
                "score": r.compute_inbox_cursor_score_reag(),
            }
            for r in self._ntf_reag_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "report_aggregator", "entity": "InboxCursor", "rows": ntf_reag_inbox__rows}, indent=2)

@dataclass
class NotificationsReportAggregatorQuietWindowRecord:
    """Analytical Report Aggregator record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_reag_stage: str = "QUEUED"
    delivery_ms_reag: float = 3.7
    ntf_reag_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "reag", "quiet_window"])
    ntf_reag_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_reag(self, weight: float = 1.11) -> float:
        """Evaluate reag weighted delivery_ms score for QuietWindow."""
        ntf_reag_quiet__raw = (self.delivery_ms_reag * weight) + 0.7
        ntf_reag_quiet__clamped = max(3.0, min(149.0, ntf_reag_quiet__raw))
        return round(ntf_reag_quiet__clamped, 4)

    def validate_quiet_window_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow report_aggregator invariants and delivery_ms bounds [3.0, 149.0]."""
        ntf_reag_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_reag_quiet__issues.append("NTF-reag-05: missing quiet_window_id")
        if self.delivery_ms_reag < 3.0 or self.delivery_ms_reag > 149.0:
            ntf_reag_quiet__issues.append(f"NTF-reag-05: delivery_ms={self.delivery_ms_reag} outside [3.0, 149.0]")
        if self.notifications_reag_stage not in NTF_REPORT_AGGREGATOR_STATES:
            ntf_reag_quiet__issues.append(f"NTF-reag-05: invalid stage {self.notifications_reag_stage}")
        return len(ntf_reag_quiet__issues) == 0, ntf_reag_quiet__issues


class NotificationsReportAggregatorQuietWindowProcessor:
    """Analytical Report Aggregator processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 149
    NTF_QUIET_WINDOW_FACTOR = 1.11

    def __init__(self):
        self._ntf_reag_quiet__registry: Dict[str, NotificationsReportAggregatorQuietWindowRecord] = {}
        self._ntf_reag_quiet__audit: List[str] = []

    def upsert_quiet_window_reag(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsReportAggregatorQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in report_aggregator."""
        ntf_reag_quiet__rec = NotificationsReportAggregatorQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_reag_stage=stage,
            delivery_ms_reag=float(value),
        )
        self._ntf_reag_quiet__registry[rec_id] = ntf_reag_quiet__rec
        self._ntf_reag_quiet__audit.append(f"NTF:reag:QuietWindow:{rec_id}={value:.2f}")
        return ntf_reag_quiet__rec

    def evaluate_quiet_window_cohort(self, ntf_reag_quiet__samples: List[float]) -> Dict[str, Any]:
        """Compute QuietWindow cohort dispersion and z-score outlier count."""
        if not ntf_reag_quiet__samples:
            return {"entity": "QuietWindow", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_reag_quiet__scaled = [round((v * self.NTF_QUIET_WINDOW_FACTOR) + 0.7, 4) for v in ntf_reag_quiet__samples]
        ntf_reag_quiet__n = len(ntf_reag_quiet__scaled)
        ntf_reag_quiet__mean = sum(ntf_reag_quiet__scaled) / float(ntf_reag_quiet__n)
        ntf_reag_quiet__var = sum((x - ntf_reag_quiet__mean) ** 2 for x in ntf_reag_quiet__scaled) / float(ntf_reag_quiet__n)
        ntf_reag_quiet__std = math.sqrt(ntf_reag_quiet__var) or 1e-6
        ntf_reag_quiet__outliers = sum(1 for x in ntf_reag_quiet__scaled if abs(x - ntf_reag_quiet__mean) > 2.0 * ntf_reag_quiet__std)
        return {
            "entity": "QuietWindow",
            "metric": "delivery_ms",
            "count": ntf_reag_quiet__n,
            "mean": round(ntf_reag_quiet__mean, 4),
            "std_dev": round(ntf_reag_quiet__std, 4),
            "outliers": ntf_reag_quiet__outliers,
        }

    def filter_quiet_window_above_reag(self, min_delivery_ms: float = 17.0) -> List[NotificationsReportAggregatorQuietWindowRecord]:
        """Return QuietWindow records in report_aggregator where delivery_ms_reag >= threshold."""
        return [r for r in self._ntf_reag_quiet__registry.values() if r.delivery_ms_reag >= min_delivery_ms]

    def export_quiet_window_snapshot_reag(self) -> str:
        """Serialize QuietWindow report_aggregator registry state as JSON snapshot."""
        ntf_reag_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_reag_stage,
                "delivery_ms": r.delivery_ms_reag,
                "score": r.compute_quiet_window_score_reag(),
            }
            for r in self._ntf_reag_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "report_aggregator", "entity": "QuietWindow", "rows": ntf_reag_quiet__rows}, indent=2)

@dataclass
class NotificationsReportAggregatorRetryBackoffRecord:
    """Analytical Report Aggregator record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_reag_stage: str = "DISPATCHED"
    retry_count_reag: float = 14.8
    ntf_reag_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "reag", "retry_backoff"])
    ntf_reag_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_reag(self, weight: float = 1.28) -> float:
        """Evaluate reag weighted retry_count score for RetryBackoff."""
        ntf_reag_retry__raw = (self.retry_count_reag * weight) + 0.8
        ntf_reag_retry__clamped = max(14.0, min(178.0, ntf_reag_retry__raw))
        return round(ntf_reag_retry__clamped, 4)

    def validate_retry_backoff_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff report_aggregator invariants and retry_count bounds [14.0, 178.0]."""
        ntf_reag_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_reag_retry__issues.append("NTF-reag-06: missing retry_backoff_id")
        if self.retry_count_reag < 14.0 or self.retry_count_reag > 178.0:
            ntf_reag_retry__issues.append(f"NTF-reag-06: retry_count={self.retry_count_reag} outside [14.0, 178.0]")
        if self.notifications_reag_stage not in NTF_REPORT_AGGREGATOR_STATES:
            ntf_reag_retry__issues.append(f"NTF-reag-06: invalid stage {self.notifications_reag_stage}")
        return len(ntf_reag_retry__issues) == 0, ntf_reag_retry__issues


class NotificationsReportAggregatorRetryBackoffProcessor:
    """Analytical Report Aggregator processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 178
    NTF_RETRY_BACKOFF_FACTOR = 1.28

    def __init__(self):
        self._ntf_reag_retry__registry: Dict[str, NotificationsReportAggregatorRetryBackoffRecord] = {}
        self._ntf_reag_retry__audit: List[str] = []

    def upsert_retry_backoff_reag(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsReportAggregatorRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in report_aggregator."""
        ntf_reag_retry__rec = NotificationsReportAggregatorRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_reag_stage=stage,
            retry_count_reag=float(value),
        )
        self._ntf_reag_retry__registry[rec_id] = ntf_reag_retry__rec
        self._ntf_reag_retry__audit.append(f"NTF:reag:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_reag_retry__rec

    def smooth_retry_backoff_series(self, ntf_reag_retry__series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over RetryBackoff retry_count time series."""
        if not ntf_reag_retry__series:
            return {"entity": "RetryBackoff", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        ntf_reag_retry__ema = ntf_reag_retry__series[0] * self.NTF_RETRY_BACKOFF_FACTOR
        ntf_reag_retry__prev = ntf_reag_retry__ema
        for ntf_reag_retry__pt in ntf_reag_retry__series[1:]:
            ntf_reag_retry__prev = ntf_reag_retry__ema
            ntf_reag_retry__adj = (ntf_reag_retry__pt * self.NTF_RETRY_BACKOFF_FACTOR) + 0.8
            ntf_reag_retry__ema = (alpha * ntf_reag_retry__adj) + ((1.0 - alpha) * ntf_reag_retry__ema)
        return {
            "entity": "RetryBackoff",
            "metric": "retry_count",
            "ema": round(ntf_reag_retry__ema, 4),
            "slope": round(ntf_reag_retry__ema - ntf_reag_retry__prev, 4),
        }

    def filter_retry_backoff_above_reag(self, min_retry_count: float = 31.5) -> List[NotificationsReportAggregatorRetryBackoffRecord]:
        """Return RetryBackoff records in report_aggregator where retry_count_reag >= threshold."""
        return [r for r in self._ntf_reag_retry__registry.values() if r.retry_count_reag >= min_retry_count]

    def export_retry_backoff_snapshot_reag(self) -> str:
        """Serialize RetryBackoff report_aggregator registry state as JSON snapshot."""
        ntf_reag_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_reag_stage,
                "retry_count": r.retry_count_reag,
                "score": r.compute_retry_backoff_score_reag(),
            }
            for r in self._ntf_reag_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "report_aggregator", "entity": "RetryBackoff", "rows": ntf_reag_retry__rows}, indent=2)
