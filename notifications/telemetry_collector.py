"""Enterprise LMS Notifications: Performance Telemetry Collector.

Domain Code: NTF | Module: notifications.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
NTF_TELEMETRY_COLLECTOR_SEED = 325
NTF_TELEMETRY_COLLECTOR_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_TELEMETRY_COLLECTOR_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsTelemetryCollectorDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.5
    retry_count: float = 2.25
    digest_size: float = 65.0
    open_rate: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_telemetry_collector_325"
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

class NotificationsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Notifications (NTF)."""

    def __init__(self, window_limit: int = 225):
        self.window_limit = window_limit
        self._notifications_samples: Dict[str, List[float]] = defaultdict(list)
        self._notifications_counters: Dict[str, int] = defaultdict(int)

    def record_alert_envelope_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._notifications_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._notifications_counters[operation] += 1

    def percentiles_digest_batch(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for DigestBatch."""
        vals = sorted(self._notifications_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class NotificationsTelemetryCollectorAlertEnvelopeRecord:
    """Performance Telemetry Collector record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_teco_stage: str = "QUEUED"
    delivery_ms_teco: float = 4.5
    ntf_teco_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "teco", "alert_envelope"])
    ntf_teco_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_teco(self, weight: float = 1.7) -> float:
        """Evaluate teco weighted delivery_ms score for AlertEnvelope."""
        ntf_teco_alert__raw = (self.delivery_ms_teco * weight) + 3.5
        ntf_teco_alert__clamped = max(1.0, min(75.0, ntf_teco_alert__raw))
        return round(ntf_teco_alert__clamped, 4)

    def validate_alert_envelope_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope telemetry_collector invariants and delivery_ms bounds [1.0, 75.0]."""
        ntf_teco_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_teco_alert__issues.append("NTF-teco-01: missing alert_envelope_id")
        if self.delivery_ms_teco < 1.0 or self.delivery_ms_teco > 75.0:
            ntf_teco_alert__issues.append(f"NTF-teco-01: delivery_ms={self.delivery_ms_teco} outside [1.0, 75.0]")
        if self.notifications_teco_stage not in NTF_TELEMETRY_COLLECTOR_STATES:
            ntf_teco_alert__issues.append(f"NTF-teco-01: invalid stage {self.notifications_teco_stage}")
        return len(ntf_teco_alert__issues) == 0, ntf_teco_alert__issues


class NotificationsTelemetryCollectorAlertEnvelopeProcessor:
    """Performance Telemetry Collector processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 75
    NTF_ALERT_ENVELOPE_FACTOR = 1.7

    def __init__(self):
        self._ntf_teco_alert__registry: Dict[str, NotificationsTelemetryCollectorAlertEnvelopeRecord] = {}
        self._ntf_teco_alert__audit: List[str] = []

    def upsert_alert_envelope_teco(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsTelemetryCollectorAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in telemetry_collector."""
        ntf_teco_alert__rec = NotificationsTelemetryCollectorAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_teco_stage=stage,
            delivery_ms_teco=float(value),
        )
        self._ntf_teco_alert__registry[rec_id] = ntf_teco_alert__rec
        self._ntf_teco_alert__audit.append(f"NTF:teco:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_teco_alert__rec

    def quantiles_alert_envelope_band(self, ntf_teco_alert__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AlertEnvelope delivery_ms."""
        if not ntf_teco_alert__values:
            return {"entity": "AlertEnvelope", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_teco_alert__sorted = sorted(round(v * self.NTF_ALERT_ENVELOPE_FACTOR + 3.5, 4) for v in ntf_teco_alert__values)
        ntf_teco_alert__k = len(ntf_teco_alert__sorted) - 1
        ntf_teco_alert__p25 = ntf_teco_alert__sorted[int(0.25 * ntf_teco_alert__k)]
        ntf_teco_alert__p50 = ntf_teco_alert__sorted[int(0.50 * ntf_teco_alert__k)]
        ntf_teco_alert__p90 = ntf_teco_alert__sorted[int(0.90 * ntf_teco_alert__k)]
        return {
            "entity": "AlertEnvelope",
            "metric": "delivery_ms",
            "p25": ntf_teco_alert__p25,
            "p50": ntf_teco_alert__p50,
            "p90": ntf_teco_alert__p90,
        }

    def filter_alert_envelope_above_teco(self, min_delivery_ms: float = 1.0) -> List[NotificationsTelemetryCollectorAlertEnvelopeRecord]:
        """Return AlertEnvelope records in telemetry_collector where delivery_ms_teco >= threshold."""
        return [r for r in self._ntf_teco_alert__registry.values() if r.delivery_ms_teco >= min_delivery_ms]

    def export_alert_envelope_snapshot_teco(self) -> str:
        """Serialize AlertEnvelope telemetry_collector registry state as JSON snapshot."""
        ntf_teco_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_teco_stage,
                "delivery_ms": r.delivery_ms_teco,
                "score": r.compute_alert_envelope_score_teco(),
            }
            for r in self._ntf_teco_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "telemetry_collector", "entity": "AlertEnvelope", "rows": ntf_teco_alert__rows}, indent=2)

@dataclass
class NotificationsTelemetryCollectorDigestBatchRecord:
    """Performance Telemetry Collector record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_teco_stage: str = "DISPATCHED"
    retry_count_teco: float = 15.1
    ntf_teco_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "teco", "digest_batch"])
    ntf_teco_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_teco(self, weight: float = 1.02) -> float:
        """Evaluate teco weighted retry_count score for DigestBatch."""
        ntf_teco_digest_raw = (self.retry_count_teco * weight) + 3.1
        ntf_teco_digest_clamped = max(12.0, min(104.0, ntf_teco_digest_raw))
        return round(ntf_teco_digest_clamped, 4)

    def validate_digest_batch_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch telemetry_collector invariants and retry_count bounds [12.0, 104.0]."""
        ntf_teco_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_teco_digest_issues.append("NTF-teco-02: missing digest_batch_id")
        if self.retry_count_teco < 12.0 or self.retry_count_teco > 104.0:
            ntf_teco_digest_issues.append(f"NTF-teco-02: retry_count={self.retry_count_teco} outside [12.0, 104.0]")
        if self.notifications_teco_stage not in NTF_TELEMETRY_COLLECTOR_STATES:
            ntf_teco_digest_issues.append(f"NTF-teco-02: invalid stage {self.notifications_teco_stage}")
        return len(ntf_teco_digest_issues) == 0, ntf_teco_digest_issues


class NotificationsTelemetryCollectorDigestBatchProcessor:
    """Performance Telemetry Collector processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 104
    NTF_DIGEST_BATCH_FACTOR = 1.02

    def __init__(self):
        self._ntf_teco_digest_registry: Dict[str, NotificationsTelemetryCollectorDigestBatchRecord] = {}
        self._ntf_teco_digest_audit: List[str] = []

    def upsert_digest_batch_teco(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsTelemetryCollectorDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in telemetry_collector."""
        ntf_teco_digest_rec = NotificationsTelemetryCollectorDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_teco_stage=stage,
            retry_count_teco=float(value),
        )
        self._ntf_teco_digest_registry[rec_id] = ntf_teco_digest_rec
        self._ntf_teco_digest_audit.append(f"NTF:teco:DigestBatch:{rec_id}={value:.2f}")
        return ntf_teco_digest_rec

    def audit_digest_batch_drift(self, ntf_teco_digest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DigestBatch threshold drift and integrity digest."""
        ntf_teco_digest_breaches = [x for x in ntf_teco_digest_obs if x < 12.0 or x > 104.0]
        ntf_teco_digest_digest_src = f"NTF:teco:DigestBatch:{len(ntf_teco_digest_obs)}:{len(ntf_teco_digest_breaches)}"
        ntf_teco_digest_digest = hashlib.sha256(ntf_teco_digest_digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_teco_digest_ratio = round(len(ntf_teco_digest_breaches) / float(len(ntf_teco_digest_obs)), 4) if ntf_teco_digest_obs else 0.0
        return {
            "entity": "DigestBatch",
            "total": len(ntf_teco_digest_obs),
            "breaches": len(ntf_teco_digest_breaches),
            "breach_ratio": ntf_teco_digest_ratio,
            "digest": ntf_teco_digest_digest,
        }

    def filter_digest_batch_above_teco(self, min_retry_count: float = 15.5) -> List[NotificationsTelemetryCollectorDigestBatchRecord]:
        """Return DigestBatch records in telemetry_collector where retry_count_teco >= threshold."""
        return [r for r in self._ntf_teco_digest_registry.values() if r.retry_count_teco >= min_retry_count]

    def export_digest_batch_snapshot_teco(self) -> str:
        """Serialize DigestBatch telemetry_collector registry state as JSON snapshot."""
        ntf_teco_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_teco_stage,
                "retry_count": r.retry_count_teco,
                "score": r.compute_digest_batch_score_teco(),
            }
            for r in self._ntf_teco_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "telemetry_collector", "entity": "DigestBatch", "rows": ntf_teco_digest_rows}, indent=2)

@dataclass
class NotificationsTelemetryCollectorChannelRouteRecord:
    """Performance Telemetry Collector record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_teco_stage: str = "DELIVERED"
    digest_size_teco: float = 25.7
    ntf_teco_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "teco", "channel_route"])
    ntf_teco_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_teco(self, weight: float = 1.19) -> float:
        """Evaluate teco weighted digest_size score for ChannelRoute."""
        ntf_teco_channe_raw = (self.digest_size_teco * weight) + 2.7
        ntf_teco_channe_clamped = max(23.0, min(133.0, ntf_teco_channe_raw))
        return round(ntf_teco_channe_clamped, 4)

    def validate_channel_route_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute telemetry_collector invariants and digest_size bounds [23.0, 133.0]."""
        ntf_teco_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_teco_channe_issues.append("NTF-teco-03: missing channel_route_id")
        if self.digest_size_teco < 23.0 or self.digest_size_teco > 133.0:
            ntf_teco_channe_issues.append(f"NTF-teco-03: digest_size={self.digest_size_teco} outside [23.0, 133.0]")
        if self.notifications_teco_stage not in NTF_TELEMETRY_COLLECTOR_STATES:
            ntf_teco_channe_issues.append(f"NTF-teco-03: invalid stage {self.notifications_teco_stage}")
        return len(ntf_teco_channe_issues) == 0, ntf_teco_channe_issues


class NotificationsTelemetryCollectorChannelRouteProcessor:
    """Performance Telemetry Collector processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 133
    NTF_CHANNEL_ROUTE_FACTOR = 1.19

    def __init__(self):
        self._ntf_teco_channe_registry: Dict[str, NotificationsTelemetryCollectorChannelRouteRecord] = {}
        self._ntf_teco_channe_audit: List[str] = []

    def upsert_channel_route_teco(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsTelemetryCollectorChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in telemetry_collector."""
        ntf_teco_channe_rec = NotificationsTelemetryCollectorChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_teco_stage=stage,
            digest_size_teco=float(value),
        )
        self._ntf_teco_channe_registry[rec_id] = ntf_teco_channe_rec
        self._ntf_teco_channe_audit.append(f"NTF:teco:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_teco_channe_rec

    def entropy_channel_route_buckets(self, ntf_teco_channe_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ChannelRoute."""
        if not ntf_teco_channe_points:
            return {"entity": "ChannelRoute", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        ntf_teco_channe_lo, ntf_teco_channe_hi = min(ntf_teco_channe_points), max(ntf_teco_channe_points)
        ntf_teco_channe_span = (ntf_teco_channe_hi - ntf_teco_channe_lo) or 1.0
        ntf_teco_channe_hist = [0] * bins
        for ntf_teco_channe_p in ntf_teco_channe_points:
            ntf_teco_channe_bi = min(bins - 1, int(((ntf_teco_channe_p - ntf_teco_channe_lo) / ntf_teco_channe_span) * bins))
            ntf_teco_channe_hist[ntf_teco_channe_bi] += 1
        ntf_teco_channe_tot = float(len(ntf_teco_channe_points))
        ntf_teco_channe_ent = -sum((c / ntf_teco_channe_tot) * math.log2(c / ntf_teco_channe_tot) for c in ntf_teco_channe_hist if c > 0)
        return {
            "entity": "ChannelRoute",
            "bins": ntf_teco_channe_hist,
            "entropy": round(ntf_teco_channe_ent, 4),
        }

    def filter_channel_route_above_teco(self, min_digest_size: float = 30.0) -> List[NotificationsTelemetryCollectorChannelRouteRecord]:
        """Return ChannelRoute records in telemetry_collector where digest_size_teco >= threshold."""
        return [r for r in self._ntf_teco_channe_registry.values() if r.digest_size_teco >= min_digest_size]

    def export_channel_route_snapshot_teco(self) -> str:
        """Serialize ChannelRoute telemetry_collector registry state as JSON snapshot."""
        ntf_teco_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_teco_stage,
                "digest_size": r.digest_size_teco,
                "score": r.compute_channel_route_score_teco(),
            }
            for r in self._ntf_teco_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "telemetry_collector", "entity": "ChannelRoute", "rows": ntf_teco_channe_rows}, indent=2)

@dataclass
class NotificationsTelemetryCollectorInboxCursorRecord:
    """Performance Telemetry Collector record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_teco_stage: str = "READ"
    open_rate_teco: float = 11.3
    ntf_teco_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "teco", "inbox_cursor"])
    ntf_teco_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_teco(self, weight: float = 1.36) -> float:
        """Evaluate teco weighted open_rate score for InboxCursor."""
        ntf_teco_inbox__raw = (self.open_rate_teco * weight) + 2.3
        ntf_teco_inbox__clamped = max(9.0, min(162.0, ntf_teco_inbox__raw))
        return round(ntf_teco_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor telemetry_collector invariants and open_rate bounds [9.0, 162.0]."""
        ntf_teco_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_teco_inbox__issues.append("NTF-teco-04: missing inbox_cursor_id")
        if self.open_rate_teco < 9.0 or self.open_rate_teco > 162.0:
            ntf_teco_inbox__issues.append(f"NTF-teco-04: open_rate={self.open_rate_teco} outside [9.0, 162.0]")
        if self.notifications_teco_stage not in NTF_TELEMETRY_COLLECTOR_STATES:
            ntf_teco_inbox__issues.append(f"NTF-teco-04: invalid stage {self.notifications_teco_stage}")
        return len(ntf_teco_inbox__issues) == 0, ntf_teco_inbox__issues


class NotificationsTelemetryCollectorInboxCursorProcessor:
    """Performance Telemetry Collector processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 162
    NTF_INBOX_CURSOR_FACTOR = 1.36

    def __init__(self):
        self._ntf_teco_inbox__registry: Dict[str, NotificationsTelemetryCollectorInboxCursorRecord] = {}
        self._ntf_teco_inbox__audit: List[str] = []

    def upsert_inbox_cursor_teco(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsTelemetryCollectorInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in telemetry_collector."""
        ntf_teco_inbox__rec = NotificationsTelemetryCollectorInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_teco_stage=stage,
            open_rate_teco=float(value),
        )
        self._ntf_teco_inbox__registry[rec_id] = ntf_teco_inbox__rec
        self._ntf_teco_inbox__audit.append(f"NTF:teco:InboxCursor:{rec_id}={value:.2f}")
        return ntf_teco_inbox__rec

    def evaluate_inbox_cursor_cohort(self, ntf_teco_inbox__samples: List[float]) -> Dict[str, Any]:
        """Compute InboxCursor cohort dispersion and z-score outlier count."""
        if not ntf_teco_inbox__samples:
            return {"entity": "InboxCursor", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_teco_inbox__scaled = [round((v * self.NTF_INBOX_CURSOR_FACTOR) + 2.3, 4) for v in ntf_teco_inbox__samples]
        ntf_teco_inbox__n = len(ntf_teco_inbox__scaled)
        ntf_teco_inbox__mean = sum(ntf_teco_inbox__scaled) / float(ntf_teco_inbox__n)
        ntf_teco_inbox__var = sum((x - ntf_teco_inbox__mean) ** 2 for x in ntf_teco_inbox__scaled) / float(ntf_teco_inbox__n)
        ntf_teco_inbox__std = math.sqrt(ntf_teco_inbox__var) or 1e-6
        ntf_teco_inbox__outliers = sum(1 for x in ntf_teco_inbox__scaled if abs(x - ntf_teco_inbox__mean) > 2.0 * ntf_teco_inbox__std)
        return {
            "entity": "InboxCursor",
            "metric": "open_rate",
            "count": ntf_teco_inbox__n,
            "mean": round(ntf_teco_inbox__mean, 4),
            "std_dev": round(ntf_teco_inbox__std, 4),
            "outliers": ntf_teco_inbox__outliers,
        }

    def filter_inbox_cursor_above_teco(self, min_open_rate: float = 19.5) -> List[NotificationsTelemetryCollectorInboxCursorRecord]:
        """Return InboxCursor records in telemetry_collector where open_rate_teco >= threshold."""
        return [r for r in self._ntf_teco_inbox__registry.values() if r.open_rate_teco >= min_open_rate]

    def export_inbox_cursor_snapshot_teco(self) -> str:
        """Serialize InboxCursor telemetry_collector registry state as JSON snapshot."""
        ntf_teco_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_teco_stage,
                "open_rate": r.open_rate_teco,
                "score": r.compute_inbox_cursor_score_teco(),
            }
            for r in self._ntf_teco_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "telemetry_collector", "entity": "InboxCursor", "rows": ntf_teco_inbox__rows}, indent=2)

@dataclass
class NotificationsTelemetryCollectorQuietWindowRecord:
    """Performance Telemetry Collector record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_teco_stage: str = "QUEUED"
    delivery_ms_teco: float = 21.9
    ntf_teco_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "teco", "quiet_window"])
    ntf_teco_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_teco(self, weight: float = 1.53) -> float:
        """Evaluate teco weighted delivery_ms score for QuietWindow."""
        ntf_teco_quiet__raw = (self.delivery_ms_teco * weight) + 1.9
        ntf_teco_quiet__clamped = max(20.0, min(191.0, ntf_teco_quiet__raw))
        return round(ntf_teco_quiet__clamped, 4)

    def validate_quiet_window_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow telemetry_collector invariants and delivery_ms bounds [20.0, 191.0]."""
        ntf_teco_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_teco_quiet__issues.append("NTF-teco-05: missing quiet_window_id")
        if self.delivery_ms_teco < 20.0 or self.delivery_ms_teco > 191.0:
            ntf_teco_quiet__issues.append(f"NTF-teco-05: delivery_ms={self.delivery_ms_teco} outside [20.0, 191.0]")
        if self.notifications_teco_stage not in NTF_TELEMETRY_COLLECTOR_STATES:
            ntf_teco_quiet__issues.append(f"NTF-teco-05: invalid stage {self.notifications_teco_stage}")
        return len(ntf_teco_quiet__issues) == 0, ntf_teco_quiet__issues


class NotificationsTelemetryCollectorQuietWindowProcessor:
    """Performance Telemetry Collector processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 191
    NTF_QUIET_WINDOW_FACTOR = 1.53

    def __init__(self):
        self._ntf_teco_quiet__registry: Dict[str, NotificationsTelemetryCollectorQuietWindowRecord] = {}
        self._ntf_teco_quiet__audit: List[str] = []

    def upsert_quiet_window_teco(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsTelemetryCollectorQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in telemetry_collector."""
        ntf_teco_quiet__rec = NotificationsTelemetryCollectorQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_teco_stage=stage,
            delivery_ms_teco=float(value),
        )
        self._ntf_teco_quiet__registry[rec_id] = ntf_teco_quiet__rec
        self._ntf_teco_quiet__audit.append(f"NTF:teco:QuietWindow:{rec_id}={value:.2f}")
        return ntf_teco_quiet__rec

    def smooth_quiet_window_series(self, ntf_teco_quiet__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over QuietWindow delivery_ms time series."""
        if not ntf_teco_quiet__series:
            return {"entity": "QuietWindow", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        ntf_teco_quiet__ema = ntf_teco_quiet__series[0] * self.NTF_QUIET_WINDOW_FACTOR
        ntf_teco_quiet__prev = ntf_teco_quiet__ema
        for ntf_teco_quiet__pt in ntf_teco_quiet__series[1:]:
            ntf_teco_quiet__prev = ntf_teco_quiet__ema
            ntf_teco_quiet__adj = (ntf_teco_quiet__pt * self.NTF_QUIET_WINDOW_FACTOR) + 1.9
            ntf_teco_quiet__ema = (alpha * ntf_teco_quiet__adj) + ((1.0 - alpha) * ntf_teco_quiet__ema)
        return {
            "entity": "QuietWindow",
            "metric": "delivery_ms",
            "ema": round(ntf_teco_quiet__ema, 4),
            "slope": round(ntf_teco_quiet__ema - ntf_teco_quiet__prev, 4),
        }

    def filter_quiet_window_above_teco(self, min_delivery_ms: float = 34.0) -> List[NotificationsTelemetryCollectorQuietWindowRecord]:
        """Return QuietWindow records in telemetry_collector where delivery_ms_teco >= threshold."""
        return [r for r in self._ntf_teco_quiet__registry.values() if r.delivery_ms_teco >= min_delivery_ms]

    def export_quiet_window_snapshot_teco(self) -> str:
        """Serialize QuietWindow telemetry_collector registry state as JSON snapshot."""
        ntf_teco_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_teco_stage,
                "delivery_ms": r.delivery_ms_teco,
                "score": r.compute_quiet_window_score_teco(),
            }
            for r in self._ntf_teco_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "telemetry_collector", "entity": "QuietWindow", "rows": ntf_teco_quiet__rows}, indent=2)

@dataclass
class NotificationsTelemetryCollectorRetryBackoffRecord:
    """Performance Telemetry Collector record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_teco_stage: str = "DISPATCHED"
    retry_count_teco: float = 7.5
    ntf_teco_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "teco", "retry_backoff"])
    ntf_teco_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_teco(self, weight: float = 1.7) -> float:
        """Evaluate teco weighted retry_count score for RetryBackoff."""
        ntf_teco_retry__raw = (self.retry_count_teco * weight) + 1.5
        ntf_teco_retry__clamped = max(6.0, min(70.0, ntf_teco_retry__raw))
        return round(ntf_teco_retry__clamped, 4)

    def validate_retry_backoff_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff telemetry_collector invariants and retry_count bounds [6.0, 70.0]."""
        ntf_teco_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_teco_retry__issues.append("NTF-teco-06: missing retry_backoff_id")
        if self.retry_count_teco < 6.0 or self.retry_count_teco > 70.0:
            ntf_teco_retry__issues.append(f"NTF-teco-06: retry_count={self.retry_count_teco} outside [6.0, 70.0]")
        if self.notifications_teco_stage not in NTF_TELEMETRY_COLLECTOR_STATES:
            ntf_teco_retry__issues.append(f"NTF-teco-06: invalid stage {self.notifications_teco_stage}")
        return len(ntf_teco_retry__issues) == 0, ntf_teco_retry__issues


class NotificationsTelemetryCollectorRetryBackoffProcessor:
    """Performance Telemetry Collector processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 70
    NTF_RETRY_BACKOFF_FACTOR = 1.7

    def __init__(self):
        self._ntf_teco_retry__registry: Dict[str, NotificationsTelemetryCollectorRetryBackoffRecord] = {}
        self._ntf_teco_retry__audit: List[str] = []

    def upsert_retry_backoff_teco(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsTelemetryCollectorRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in telemetry_collector."""
        ntf_teco_retry__rec = NotificationsTelemetryCollectorRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_teco_stage=stage,
            retry_count_teco=float(value),
        )
        self._ntf_teco_retry__registry[rec_id] = ntf_teco_retry__rec
        self._ntf_teco_retry__audit.append(f"NTF:teco:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_teco_retry__rec

    def quantiles_retry_backoff_band(self, ntf_teco_retry__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RetryBackoff retry_count."""
        if not ntf_teco_retry__values:
            return {"entity": "RetryBackoff", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_teco_retry__sorted = sorted(round(v * self.NTF_RETRY_BACKOFF_FACTOR + 1.5, 4) for v in ntf_teco_retry__values)
        ntf_teco_retry__k = len(ntf_teco_retry__sorted) - 1
        ntf_teco_retry__p25 = ntf_teco_retry__sorted[int(0.25 * ntf_teco_retry__k)]
        ntf_teco_retry__p50 = ntf_teco_retry__sorted[int(0.50 * ntf_teco_retry__k)]
        ntf_teco_retry__p90 = ntf_teco_retry__sorted[int(0.90 * ntf_teco_retry__k)]
        return {
            "entity": "RetryBackoff",
            "metric": "retry_count",
            "p25": ntf_teco_retry__p25,
            "p50": ntf_teco_retry__p50,
            "p90": ntf_teco_retry__p90,
        }

    def filter_retry_backoff_above_teco(self, min_retry_count: float = 23.5) -> List[NotificationsTelemetryCollectorRetryBackoffRecord]:
        """Return RetryBackoff records in telemetry_collector where retry_count_teco >= threshold."""
        return [r for r in self._ntf_teco_retry__registry.values() if r.retry_count_teco >= min_retry_count]

    def export_retry_backoff_snapshot_teco(self) -> str:
        """Serialize RetryBackoff telemetry_collector registry state as JSON snapshot."""
        ntf_teco_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_teco_stage,
                "retry_count": r.retry_count_teco,
                "score": r.compute_retry_backoff_score_teco(),
            }
            for r in self._ntf_teco_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "telemetry_collector", "entity": "RetryBackoff", "rows": ntf_teco_retry__rows}, indent=2)
