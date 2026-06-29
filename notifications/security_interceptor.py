"""Enterprise LMS Notifications: Security Boundary Interceptor.

Domain Code: NTF | Module: notifications.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
NTF_SECURITY_INTERCEPTOR_SEED = 339
NTF_SECURITY_INTERCEPTOR_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_SECURITY_INTERCEPTOR_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsSecurityInterceptorDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.64
    retry_count: float = 1.45
    digest_size: float = 79.0
    open_rate: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_security_interceptor_339"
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

class NotificationsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Notifications (NTF)."""

    def __init__(self, capacity: float = 39.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._notifications_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_alert_envelope_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for AlertEnvelope actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._notifications_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._notifications_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._notifications_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_digest_batch_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from DigestBatch input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class NotificationsSecurityInterceptorAlertEnvelopeRecord:
    """Security Boundary Interceptor record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_sein_stage: str = "QUEUED"
    delivery_ms_sein: float = 18.0
    ntf_sein_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "alert_envelope"])
    ntf_sein_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_sein(self, weight: float = 1.84) -> float:
        """Evaluate sein weighted delivery_ms score for AlertEnvelope."""
        ntf_sein_alert__raw = (self.delivery_ms_sein * weight) + 3.0
        ntf_sein_alert__clamped = max(15.0, min(89.0, ntf_sein_alert__raw))
        return round(ntf_sein_alert__clamped, 4)

    def validate_alert_envelope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope security_interceptor invariants and delivery_ms bounds [15.0, 89.0]."""
        ntf_sein_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_sein_alert__issues.append("NTF-sein-01: missing alert_envelope_id")
        if self.delivery_ms_sein < 15.0 or self.delivery_ms_sein > 89.0:
            ntf_sein_alert__issues.append(f"NTF-sein-01: delivery_ms={self.delivery_ms_sein} outside [15.0, 89.0]")
        if self.notifications_sein_stage not in NTF_SECURITY_INTERCEPTOR_STATES:
            ntf_sein_alert__issues.append(f"NTF-sein-01: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_alert__issues) == 0, ntf_sein_alert__issues


class NotificationsSecurityInterceptorAlertEnvelopeProcessor:
    """Security Boundary Interceptor processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 89
    NTF_ALERT_ENVELOPE_FACTOR = 1.84

    def __init__(self):
        self._ntf_sein_alert__registry: Dict[str, NotificationsSecurityInterceptorAlertEnvelopeRecord] = {}
        self._ntf_sein_alert__audit: List[str] = []

    def upsert_alert_envelope_sein(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsSecurityInterceptorAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in security_interceptor."""
        ntf_sein_alert__rec = NotificationsSecurityInterceptorAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_sein_stage=stage,
            delivery_ms_sein=float(value),
        )
        self._ntf_sein_alert__registry[rec_id] = ntf_sein_alert__rec
        self._ntf_sein_alert__audit.append(f"NTF:sein:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_sein_alert__rec

    def entropy_alert_envelope_buckets(self, ntf_sein_alert__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AlertEnvelope."""
        if not ntf_sein_alert__points:
            return {"entity": "AlertEnvelope", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ntf_sein_alert__lo, ntf_sein_alert__hi = min(ntf_sein_alert__points), max(ntf_sein_alert__points)
        ntf_sein_alert__span = (ntf_sein_alert__hi - ntf_sein_alert__lo) or 1.0
        ntf_sein_alert__hist = [0] * bins
        for ntf_sein_alert__p in ntf_sein_alert__points:
            ntf_sein_alert__bi = min(bins - 1, int(((ntf_sein_alert__p - ntf_sein_alert__lo) / ntf_sein_alert__span) * bins))
            ntf_sein_alert__hist[ntf_sein_alert__bi] += 1
        ntf_sein_alert__tot = float(len(ntf_sein_alert__points))
        ntf_sein_alert__ent = -sum((c / ntf_sein_alert__tot) * math.log2(c / ntf_sein_alert__tot) for c in ntf_sein_alert__hist if c > 0)
        return {
            "entity": "AlertEnvelope",
            "bins": ntf_sein_alert__hist,
            "entropy": round(ntf_sein_alert__ent, 4),
        }

    def filter_alert_envelope_above_sein(self, min_delivery_ms: float = 15.0) -> List[NotificationsSecurityInterceptorAlertEnvelopeRecord]:
        """Return AlertEnvelope records in security_interceptor where delivery_ms_sein >= threshold."""
        return [r for r in self._ntf_sein_alert__registry.values() if r.delivery_ms_sein >= min_delivery_ms]

    def export_alert_envelope_snapshot_sein(self) -> str:
        """Serialize AlertEnvelope security_interceptor registry state as JSON snapshot."""
        ntf_sein_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_sein_stage,
                "delivery_ms": r.delivery_ms_sein,
                "score": r.compute_alert_envelope_score_sein(),
            }
            for r in self._ntf_sein_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "security_interceptor", "entity": "AlertEnvelope", "rows": ntf_sein_alert__rows}, indent=2)

@dataclass
class NotificationsSecurityInterceptorDigestBatchRecord:
    """Security Boundary Interceptor record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_sein_stage: str = "DISPATCHED"
    retry_count_sein: float = 5.0
    ntf_sein_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "digest_batch"])
    ntf_sein_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_sein(self, weight: float = 1.16) -> float:
        """Evaluate sein weighted retry_count score for DigestBatch."""
        ntf_sein_digest_raw = (self.retry_count_sein * weight) + 4.0
        ntf_sein_digest_clamped = max(1.0, min(118.0, ntf_sein_digest_raw))
        return round(ntf_sein_digest_clamped, 4)

    def validate_digest_batch_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch security_interceptor invariants and retry_count bounds [1.0, 118.0]."""
        ntf_sein_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_sein_digest_issues.append("NTF-sein-02: missing digest_batch_id")
        if self.retry_count_sein < 1.0 or self.retry_count_sein > 118.0:
            ntf_sein_digest_issues.append(f"NTF-sein-02: retry_count={self.retry_count_sein} outside [1.0, 118.0]")
        if self.notifications_sein_stage not in NTF_SECURITY_INTERCEPTOR_STATES:
            ntf_sein_digest_issues.append(f"NTF-sein-02: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_digest_issues) == 0, ntf_sein_digest_issues


class NotificationsSecurityInterceptorDigestBatchProcessor:
    """Security Boundary Interceptor processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 118
    NTF_DIGEST_BATCH_FACTOR = 1.16

    def __init__(self):
        self._ntf_sein_digest_registry: Dict[str, NotificationsSecurityInterceptorDigestBatchRecord] = {}
        self._ntf_sein_digest_audit: List[str] = []

    def upsert_digest_batch_sein(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsSecurityInterceptorDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in security_interceptor."""
        ntf_sein_digest_rec = NotificationsSecurityInterceptorDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_sein_stage=stage,
            retry_count_sein=float(value),
        )
        self._ntf_sein_digest_registry[rec_id] = ntf_sein_digest_rec
        self._ntf_sein_digest_audit.append(f"NTF:sein:DigestBatch:{rec_id}={value:.2f}")
        return ntf_sein_digest_rec

    def evaluate_digest_batch_cohort(self, ntf_sein_digest_samples: List[float]) -> Dict[str, Any]:
        """Compute DigestBatch cohort dispersion and z-score outlier count."""
        if not ntf_sein_digest_samples:
            return {"entity": "DigestBatch", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_sein_digest_scaled = [round((v * self.NTF_DIGEST_BATCH_FACTOR) + 4.0, 4) for v in ntf_sein_digest_samples]
        ntf_sein_digest_n = len(ntf_sein_digest_scaled)
        ntf_sein_digest_mean = sum(ntf_sein_digest_scaled) / float(ntf_sein_digest_n)
        ntf_sein_digest_var = sum((x - ntf_sein_digest_mean) ** 2 for x in ntf_sein_digest_scaled) / float(ntf_sein_digest_n)
        ntf_sein_digest_std = math.sqrt(ntf_sein_digest_var) or 1e-6
        ntf_sein_digest_outliers = sum(1 for x in ntf_sein_digest_scaled if abs(x - ntf_sein_digest_mean) > 2.0 * ntf_sein_digest_std)
        return {
            "entity": "DigestBatch",
            "metric": "retry_count",
            "count": ntf_sein_digest_n,
            "mean": round(ntf_sein_digest_mean, 4),
            "std_dev": round(ntf_sein_digest_std, 4),
            "outliers": ntf_sein_digest_outliers,
        }

    def filter_digest_batch_above_sein(self, min_retry_count: float = 4.5) -> List[NotificationsSecurityInterceptorDigestBatchRecord]:
        """Return DigestBatch records in security_interceptor where retry_count_sein >= threshold."""
        return [r for r in self._ntf_sein_digest_registry.values() if r.retry_count_sein >= min_retry_count]

    def export_digest_batch_snapshot_sein(self) -> str:
        """Serialize DigestBatch security_interceptor registry state as JSON snapshot."""
        ntf_sein_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_sein_stage,
                "retry_count": r.retry_count_sein,
                "score": r.compute_digest_batch_score_sein(),
            }
            for r in self._ntf_sein_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "security_interceptor", "entity": "DigestBatch", "rows": ntf_sein_digest_rows}, indent=2)

@dataclass
class NotificationsSecurityInterceptorChannelRouteRecord:
    """Security Boundary Interceptor record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_sein_stage: str = "DELIVERED"
    digest_size_sein: float = 12.3
    ntf_sein_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "channel_route"])
    ntf_sein_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_sein(self, weight: float = 1.33) -> float:
        """Evaluate sein weighted digest_size score for ChannelRoute."""
        ntf_sein_channe_raw = (self.digest_size_sein * weight) + 0.3
        ntf_sein_channe_clamped = max(12.0, min(147.0, ntf_sein_channe_raw))
        return round(ntf_sein_channe_clamped, 4)

    def validate_channel_route_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute security_interceptor invariants and digest_size bounds [12.0, 147.0]."""
        ntf_sein_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_sein_channe_issues.append("NTF-sein-03: missing channel_route_id")
        if self.digest_size_sein < 12.0 or self.digest_size_sein > 147.0:
            ntf_sein_channe_issues.append(f"NTF-sein-03: digest_size={self.digest_size_sein} outside [12.0, 147.0]")
        if self.notifications_sein_stage not in NTF_SECURITY_INTERCEPTOR_STATES:
            ntf_sein_channe_issues.append(f"NTF-sein-03: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_channe_issues) == 0, ntf_sein_channe_issues


class NotificationsSecurityInterceptorChannelRouteProcessor:
    """Security Boundary Interceptor processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 147
    NTF_CHANNEL_ROUTE_FACTOR = 1.33

    def __init__(self):
        self._ntf_sein_channe_registry: Dict[str, NotificationsSecurityInterceptorChannelRouteRecord] = {}
        self._ntf_sein_channe_audit: List[str] = []

    def upsert_channel_route_sein(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsSecurityInterceptorChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in security_interceptor."""
        ntf_sein_channe_rec = NotificationsSecurityInterceptorChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_sein_stage=stage,
            digest_size_sein=float(value),
        )
        self._ntf_sein_channe_registry[rec_id] = ntf_sein_channe_rec
        self._ntf_sein_channe_audit.append(f"NTF:sein:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_sein_channe_rec

    def smooth_channel_route_series(self, ntf_sein_channe_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over ChannelRoute digest_size time series."""
        if not ntf_sein_channe_series:
            return {"entity": "ChannelRoute", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        ntf_sein_channe_ema = ntf_sein_channe_series[0] * self.NTF_CHANNEL_ROUTE_FACTOR
        ntf_sein_channe_prev = ntf_sein_channe_ema
        for ntf_sein_channe_pt in ntf_sein_channe_series[1:]:
            ntf_sein_channe_prev = ntf_sein_channe_ema
            ntf_sein_channe_adj = (ntf_sein_channe_pt * self.NTF_CHANNEL_ROUTE_FACTOR) + 0.3
            ntf_sein_channe_ema = (alpha * ntf_sein_channe_adj) + ((1.0 - alpha) * ntf_sein_channe_ema)
        return {
            "entity": "ChannelRoute",
            "metric": "digest_size",
            "ema": round(ntf_sein_channe_ema, 4),
            "slope": round(ntf_sein_channe_ema - ntf_sein_channe_prev, 4),
        }

    def filter_channel_route_above_sein(self, min_digest_size: float = 19.0) -> List[NotificationsSecurityInterceptorChannelRouteRecord]:
        """Return ChannelRoute records in security_interceptor where digest_size_sein >= threshold."""
        return [r for r in self._ntf_sein_channe_registry.values() if r.digest_size_sein >= min_digest_size]

    def export_channel_route_snapshot_sein(self) -> str:
        """Serialize ChannelRoute security_interceptor registry state as JSON snapshot."""
        ntf_sein_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_sein_stage,
                "digest_size": r.digest_size_sein,
                "score": r.compute_channel_route_score_sein(),
            }
            for r in self._ntf_sein_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "security_interceptor", "entity": "ChannelRoute", "rows": ntf_sein_channe_rows}, indent=2)

@dataclass
class NotificationsSecurityInterceptorInboxCursorRecord:
    """Security Boundary Interceptor record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_sein_stage: str = "READ"
    open_rate_sein: float = 24.3
    ntf_sein_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "inbox_cursor"])
    ntf_sein_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_sein(self, weight: float = 1.5) -> float:
        """Evaluate sein weighted open_rate score for InboxCursor."""
        ntf_sein_inbox__raw = (self.open_rate_sein * weight) + 1.3
        ntf_sein_inbox__clamped = max(23.0, min(176.0, ntf_sein_inbox__raw))
        return round(ntf_sein_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor security_interceptor invariants and open_rate bounds [23.0, 176.0]."""
        ntf_sein_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_sein_inbox__issues.append("NTF-sein-04: missing inbox_cursor_id")
        if self.open_rate_sein < 23.0 or self.open_rate_sein > 176.0:
            ntf_sein_inbox__issues.append(f"NTF-sein-04: open_rate={self.open_rate_sein} outside [23.0, 176.0]")
        if self.notifications_sein_stage not in NTF_SECURITY_INTERCEPTOR_STATES:
            ntf_sein_inbox__issues.append(f"NTF-sein-04: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_inbox__issues) == 0, ntf_sein_inbox__issues


class NotificationsSecurityInterceptorInboxCursorProcessor:
    """Security Boundary Interceptor processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 176
    NTF_INBOX_CURSOR_FACTOR = 1.5

    def __init__(self):
        self._ntf_sein_inbox__registry: Dict[str, NotificationsSecurityInterceptorInboxCursorRecord] = {}
        self._ntf_sein_inbox__audit: List[str] = []

    def upsert_inbox_cursor_sein(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsSecurityInterceptorInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in security_interceptor."""
        ntf_sein_inbox__rec = NotificationsSecurityInterceptorInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_sein_stage=stage,
            open_rate_sein=float(value),
        )
        self._ntf_sein_inbox__registry[rec_id] = ntf_sein_inbox__rec
        self._ntf_sein_inbox__audit.append(f"NTF:sein:InboxCursor:{rec_id}={value:.2f}")
        return ntf_sein_inbox__rec

    def quantiles_inbox_cursor_band(self, ntf_sein_inbox__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InboxCursor open_rate."""
        if not ntf_sein_inbox__values:
            return {"entity": "InboxCursor", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_sein_inbox__sorted = sorted(round(v * self.NTF_INBOX_CURSOR_FACTOR + 1.3, 4) for v in ntf_sein_inbox__values)
        ntf_sein_inbox__k = len(ntf_sein_inbox__sorted) - 1
        ntf_sein_inbox__p25 = ntf_sein_inbox__sorted[int(0.25 * ntf_sein_inbox__k)]
        ntf_sein_inbox__p50 = ntf_sein_inbox__sorted[int(0.50 * ntf_sein_inbox__k)]
        ntf_sein_inbox__p90 = ntf_sein_inbox__sorted[int(0.90 * ntf_sein_inbox__k)]
        return {
            "entity": "InboxCursor",
            "metric": "open_rate",
            "p25": ntf_sein_inbox__p25,
            "p50": ntf_sein_inbox__p50,
            "p90": ntf_sein_inbox__p90,
        }

    def filter_inbox_cursor_above_sein(self, min_open_rate: float = 33.5) -> List[NotificationsSecurityInterceptorInboxCursorRecord]:
        """Return InboxCursor records in security_interceptor where open_rate_sein >= threshold."""
        return [r for r in self._ntf_sein_inbox__registry.values() if r.open_rate_sein >= min_open_rate]

    def export_inbox_cursor_snapshot_sein(self) -> str:
        """Serialize InboxCursor security_interceptor registry state as JSON snapshot."""
        ntf_sein_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_sein_stage,
                "open_rate": r.open_rate_sein,
                "score": r.compute_inbox_cursor_score_sein(),
            }
            for r in self._ntf_sein_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "security_interceptor", "entity": "InboxCursor", "rows": ntf_sein_inbox__rows}, indent=2)

@dataclass
class NotificationsSecurityInterceptorQuietWindowRecord:
    """Security Boundary Interceptor record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_sein_stage: str = "QUEUED"
    delivery_ms_sein: float = 11.3
    ntf_sein_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "quiet_window"])
    ntf_sein_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_sein(self, weight: float = 1.67) -> float:
        """Evaluate sein weighted delivery_ms score for QuietWindow."""
        ntf_sein_quiet__raw = (self.delivery_ms_sein * weight) + 2.3
        ntf_sein_quiet__clamped = max(9.0, min(55.0, ntf_sein_quiet__raw))
        return round(ntf_sein_quiet__clamped, 4)

    def validate_quiet_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow security_interceptor invariants and delivery_ms bounds [9.0, 55.0]."""
        ntf_sein_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_sein_quiet__issues.append("NTF-sein-05: missing quiet_window_id")
        if self.delivery_ms_sein < 9.0 or self.delivery_ms_sein > 55.0:
            ntf_sein_quiet__issues.append(f"NTF-sein-05: delivery_ms={self.delivery_ms_sein} outside [9.0, 55.0]")
        if self.notifications_sein_stage not in NTF_SECURITY_INTERCEPTOR_STATES:
            ntf_sein_quiet__issues.append(f"NTF-sein-05: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_quiet__issues) == 0, ntf_sein_quiet__issues


class NotificationsSecurityInterceptorQuietWindowProcessor:
    """Security Boundary Interceptor processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 55
    NTF_QUIET_WINDOW_FACTOR = 1.67

    def __init__(self):
        self._ntf_sein_quiet__registry: Dict[str, NotificationsSecurityInterceptorQuietWindowRecord] = {}
        self._ntf_sein_quiet__audit: List[str] = []

    def upsert_quiet_window_sein(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsSecurityInterceptorQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in security_interceptor."""
        ntf_sein_quiet__rec = NotificationsSecurityInterceptorQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_sein_stage=stage,
            delivery_ms_sein=float(value),
        )
        self._ntf_sein_quiet__registry[rec_id] = ntf_sein_quiet__rec
        self._ntf_sein_quiet__audit.append(f"NTF:sein:QuietWindow:{rec_id}={value:.2f}")
        return ntf_sein_quiet__rec

    def audit_quiet_window_drift(self, ntf_sein_quiet__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QuietWindow threshold drift and integrity digest."""
        ntf_sein_quiet__breaches = [x for x in ntf_sein_quiet__obs if x < 9.0 or x > 55.0]
        ntf_sein_quiet__digest_src = f"NTF:sein:QuietWindow:{len(ntf_sein_quiet__obs)}:{len(ntf_sein_quiet__breaches)}"
        ntf_sein_quiet__digest = hashlib.sha256(ntf_sein_quiet__digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_sein_quiet__ratio = round(len(ntf_sein_quiet__breaches) / float(len(ntf_sein_quiet__obs)), 4) if ntf_sein_quiet__obs else 0.0
        return {
            "entity": "QuietWindow",
            "total": len(ntf_sein_quiet__obs),
            "breaches": len(ntf_sein_quiet__breaches),
            "breach_ratio": ntf_sein_quiet__ratio,
            "digest": ntf_sein_quiet__digest,
        }

    def filter_quiet_window_above_sein(self, min_delivery_ms: float = 23.0) -> List[NotificationsSecurityInterceptorQuietWindowRecord]:
        """Return QuietWindow records in security_interceptor where delivery_ms_sein >= threshold."""
        return [r for r in self._ntf_sein_quiet__registry.values() if r.delivery_ms_sein >= min_delivery_ms]

    def export_quiet_window_snapshot_sein(self) -> str:
        """Serialize QuietWindow security_interceptor registry state as JSON snapshot."""
        ntf_sein_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_sein_stage,
                "delivery_ms": r.delivery_ms_sein,
                "score": r.compute_quiet_window_score_sein(),
            }
            for r in self._ntf_sein_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "security_interceptor", "entity": "QuietWindow", "rows": ntf_sein_quiet__rows}, indent=2)

@dataclass
class NotificationsSecurityInterceptorRetryBackoffRecord:
    """Security Boundary Interceptor record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_sein_stage: str = "DISPATCHED"
    retry_count_sein: float = 23.3
    ntf_sein_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "retry_backoff"])
    ntf_sein_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_sein(self, weight: float = 1.84) -> float:
        """Evaluate sein weighted retry_count score for RetryBackoff."""
        ntf_sein_retry__raw = (self.retry_count_sein * weight) + 3.3
        ntf_sein_retry__clamped = max(20.0, min(84.0, ntf_sein_retry__raw))
        return round(ntf_sein_retry__clamped, 4)

    def validate_retry_backoff_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff security_interceptor invariants and retry_count bounds [20.0, 84.0]."""
        ntf_sein_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_sein_retry__issues.append("NTF-sein-06: missing retry_backoff_id")
        if self.retry_count_sein < 20.0 or self.retry_count_sein > 84.0:
            ntf_sein_retry__issues.append(f"NTF-sein-06: retry_count={self.retry_count_sein} outside [20.0, 84.0]")
        if self.notifications_sein_stage not in NTF_SECURITY_INTERCEPTOR_STATES:
            ntf_sein_retry__issues.append(f"NTF-sein-06: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_retry__issues) == 0, ntf_sein_retry__issues


class NotificationsSecurityInterceptorRetryBackoffProcessor:
    """Security Boundary Interceptor processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 84
    NTF_RETRY_BACKOFF_FACTOR = 1.84

    def __init__(self):
        self._ntf_sein_retry__registry: Dict[str, NotificationsSecurityInterceptorRetryBackoffRecord] = {}
        self._ntf_sein_retry__audit: List[str] = []

    def upsert_retry_backoff_sein(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsSecurityInterceptorRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in security_interceptor."""
        ntf_sein_retry__rec = NotificationsSecurityInterceptorRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_sein_stage=stage,
            retry_count_sein=float(value),
        )
        self._ntf_sein_retry__registry[rec_id] = ntf_sein_retry__rec
        self._ntf_sein_retry__audit.append(f"NTF:sein:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_sein_retry__rec

    def entropy_retry_backoff_buckets(self, ntf_sein_retry__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RetryBackoff."""
        if not ntf_sein_retry__points:
            return {"entity": "RetryBackoff", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ntf_sein_retry__lo, ntf_sein_retry__hi = min(ntf_sein_retry__points), max(ntf_sein_retry__points)
        ntf_sein_retry__span = (ntf_sein_retry__hi - ntf_sein_retry__lo) or 1.0
        ntf_sein_retry__hist = [0] * bins
        for ntf_sein_retry__p in ntf_sein_retry__points:
            ntf_sein_retry__bi = min(bins - 1, int(((ntf_sein_retry__p - ntf_sein_retry__lo) / ntf_sein_retry__span) * bins))
            ntf_sein_retry__hist[ntf_sein_retry__bi] += 1
        ntf_sein_retry__tot = float(len(ntf_sein_retry__points))
        ntf_sein_retry__ent = -sum((c / ntf_sein_retry__tot) * math.log2(c / ntf_sein_retry__tot) for c in ntf_sein_retry__hist if c > 0)
        return {
            "entity": "RetryBackoff",
            "bins": ntf_sein_retry__hist,
            "entropy": round(ntf_sein_retry__ent, 4),
        }

    def filter_retry_backoff_above_sein(self, min_retry_count: float = 37.5) -> List[NotificationsSecurityInterceptorRetryBackoffRecord]:
        """Return RetryBackoff records in security_interceptor where retry_count_sein >= threshold."""
        return [r for r in self._ntf_sein_retry__registry.values() if r.retry_count_sein >= min_retry_count]

    def export_retry_backoff_snapshot_sein(self) -> str:
        """Serialize RetryBackoff security_interceptor registry state as JSON snapshot."""
        ntf_sein_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_sein_stage,
                "retry_count": r.retry_count_sein,
                "score": r.compute_retry_backoff_score_sein(),
            }
            for r in self._ntf_sein_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "security_interceptor", "entity": "RetryBackoff", "rows": ntf_sein_retry__rows}, indent=2)
