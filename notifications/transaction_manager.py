"""Enterprise LMS Notifications: Transaction & Rollback Manager.

Domain Code: NTF | Module: notifications.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_TRANSACTION_MANAGER_VERSION = "2.6.5"
NTF_TRANSACTION_MANAGER_SEED = 255
NTF_TRANSACTION_MANAGER_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_TRANSACTION_MANAGER_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsTransactionManagerDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.3
    retry_count: float = 1.75
    digest_size: float = 85.0
    open_rate: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_transaction_manager_255"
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

class NotificationsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Notifications (NTF)."""

    def __init__(self):
        self._notifications_locks: Dict[str, str] = {}
        self._notifications_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_alert_envelope_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on AlertEnvelope resource_key for tx_id."""
        holder = self._notifications_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._notifications_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._notifications_journal)
        return True

    def record_digest_batch_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._notifications_journal.append((tx_id, key, dict(previous_state)))

    def rollback_digest_batch(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo DigestBatch mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._notifications_journal) > mark:
            j_tx, j_key, prev = self._notifications_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._notifications_locks.items() if v == tx_id]:
            del self._notifications_locks[rk]
        return reverted

@dataclass
class NotificationsTransactionManagerAlertEnvelopeRecord:
    """Transaction & Rollback Manager record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_trma_stage: str = "QUEUED"
    delivery_ms_trma: float = 7.3
    ntf_trma_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "trma", "alert_envelope"])
    ntf_trma_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_trma(self, weight: float = 1.0) -> float:
        """Evaluate trma weighted delivery_ms score for AlertEnvelope."""
        ntf_trma_alert__raw = (self.delivery_ms_trma * weight) + 1.3
        ntf_trma_alert__clamped = max(6.0, min(155.0, ntf_trma_alert__raw))
        return round(ntf_trma_alert__clamped, 4)

    def validate_alert_envelope_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope transaction_manager invariants and delivery_ms bounds [6.0, 155.0]."""
        ntf_trma_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_trma_alert__issues.append("NTF-trma-01: missing alert_envelope_id")
        if self.delivery_ms_trma < 6.0 or self.delivery_ms_trma > 155.0:
            ntf_trma_alert__issues.append(f"NTF-trma-01: delivery_ms={self.delivery_ms_trma} outside [6.0, 155.0]")
        if self.notifications_trma_stage not in NTF_TRANSACTION_MANAGER_STATES:
            ntf_trma_alert__issues.append(f"NTF-trma-01: invalid stage {self.notifications_trma_stage}")
        return len(ntf_trma_alert__issues) == 0, ntf_trma_alert__issues


class NotificationsTransactionManagerAlertEnvelopeProcessor:
    """Transaction & Rollback Manager processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 155
    NTF_ALERT_ENVELOPE_FACTOR = 1.0

    def __init__(self):
        self._ntf_trma_alert__registry: Dict[str, NotificationsTransactionManagerAlertEnvelopeRecord] = {}
        self._ntf_trma_alert__audit: List[str] = []

    def upsert_alert_envelope_trma(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsTransactionManagerAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in transaction_manager."""
        ntf_trma_alert__rec = NotificationsTransactionManagerAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_trma_stage=stage,
            delivery_ms_trma=float(value),
        )
        self._ntf_trma_alert__registry[rec_id] = ntf_trma_alert__rec
        self._ntf_trma_alert__audit.append(f"NTF:trma:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_trma_alert__rec

    def quantiles_alert_envelope_band(self, ntf_trma_alert__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AlertEnvelope delivery_ms."""
        if not ntf_trma_alert__values:
            return {"entity": "AlertEnvelope", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_trma_alert__sorted = sorted(round(v * self.NTF_ALERT_ENVELOPE_FACTOR + 1.3, 4) for v in ntf_trma_alert__values)
        ntf_trma_alert__k = len(ntf_trma_alert__sorted) - 1
        ntf_trma_alert__p25 = ntf_trma_alert__sorted[int(0.25 * ntf_trma_alert__k)]
        ntf_trma_alert__p50 = ntf_trma_alert__sorted[int(0.50 * ntf_trma_alert__k)]
        ntf_trma_alert__p90 = ntf_trma_alert__sorted[int(0.90 * ntf_trma_alert__k)]
        return {
            "entity": "AlertEnvelope",
            "metric": "delivery_ms",
            "p25": ntf_trma_alert__p25,
            "p50": ntf_trma_alert__p50,
            "p90": ntf_trma_alert__p90,
        }

    def filter_alert_envelope_above_trma(self, min_delivery_ms: float = 6.0) -> List[NotificationsTransactionManagerAlertEnvelopeRecord]:
        """Return AlertEnvelope records in transaction_manager where delivery_ms_trma >= threshold."""
        return [r for r in self._ntf_trma_alert__registry.values() if r.delivery_ms_trma >= min_delivery_ms]

    def export_alert_envelope_snapshot_trma(self) -> str:
        """Serialize AlertEnvelope transaction_manager registry state as JSON snapshot."""
        ntf_trma_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_trma_stage,
                "delivery_ms": r.delivery_ms_trma,
                "score": r.compute_alert_envelope_score_trma(),
            }
            for r in self._ntf_trma_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "transaction_manager", "entity": "AlertEnvelope", "rows": ntf_trma_alert__rows}, indent=2)

@dataclass
class NotificationsTransactionManagerDigestBatchRecord:
    """Transaction & Rollback Manager record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_trma_stage: str = "DISPATCHED"
    retry_count_trma: float = 20.3
    ntf_trma_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "trma", "digest_batch"])
    ntf_trma_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_trma(self, weight: float = 1.17) -> float:
        """Evaluate trma weighted retry_count score for DigestBatch."""
        ntf_trma_digest_raw = (self.retry_count_trma * weight) + 3.3
        ntf_trma_digest_clamped = max(17.0, min(184.0, ntf_trma_digest_raw))
        return round(ntf_trma_digest_clamped, 4)

    def validate_digest_batch_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch transaction_manager invariants and retry_count bounds [17.0, 184.0]."""
        ntf_trma_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_trma_digest_issues.append("NTF-trma-02: missing digest_batch_id")
        if self.retry_count_trma < 17.0 or self.retry_count_trma > 184.0:
            ntf_trma_digest_issues.append(f"NTF-trma-02: retry_count={self.retry_count_trma} outside [17.0, 184.0]")
        if self.notifications_trma_stage not in NTF_TRANSACTION_MANAGER_STATES:
            ntf_trma_digest_issues.append(f"NTF-trma-02: invalid stage {self.notifications_trma_stage}")
        return len(ntf_trma_digest_issues) == 0, ntf_trma_digest_issues


class NotificationsTransactionManagerDigestBatchProcessor:
    """Transaction & Rollback Manager processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 184
    NTF_DIGEST_BATCH_FACTOR = 1.17

    def __init__(self):
        self._ntf_trma_digest_registry: Dict[str, NotificationsTransactionManagerDigestBatchRecord] = {}
        self._ntf_trma_digest_audit: List[str] = []

    def upsert_digest_batch_trma(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsTransactionManagerDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in transaction_manager."""
        ntf_trma_digest_rec = NotificationsTransactionManagerDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_trma_stage=stage,
            retry_count_trma=float(value),
        )
        self._ntf_trma_digest_registry[rec_id] = ntf_trma_digest_rec
        self._ntf_trma_digest_audit.append(f"NTF:trma:DigestBatch:{rec_id}={value:.2f}")
        return ntf_trma_digest_rec

    def audit_digest_batch_drift(self, ntf_trma_digest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DigestBatch threshold drift and integrity digest."""
        ntf_trma_digest_breaches = [x for x in ntf_trma_digest_obs if x < 17.0 or x > 184.0]
        ntf_trma_digest_digest_src = f"NTF:trma:DigestBatch:{len(ntf_trma_digest_obs)}:{len(ntf_trma_digest_breaches)}"
        ntf_trma_digest_digest = hashlib.sha256(ntf_trma_digest_digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_trma_digest_ratio = round(len(ntf_trma_digest_breaches) / float(len(ntf_trma_digest_obs)), 4) if ntf_trma_digest_obs else 0.0
        return {
            "entity": "DigestBatch",
            "total": len(ntf_trma_digest_obs),
            "breaches": len(ntf_trma_digest_breaches),
            "breach_ratio": ntf_trma_digest_ratio,
            "digest": ntf_trma_digest_digest,
        }

    def filter_digest_batch_above_trma(self, min_retry_count: float = 20.5) -> List[NotificationsTransactionManagerDigestBatchRecord]:
        """Return DigestBatch records in transaction_manager where retry_count_trma >= threshold."""
        return [r for r in self._ntf_trma_digest_registry.values() if r.retry_count_trma >= min_retry_count]

    def export_digest_batch_snapshot_trma(self) -> str:
        """Serialize DigestBatch transaction_manager registry state as JSON snapshot."""
        ntf_trma_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_trma_stage,
                "retry_count": r.retry_count_trma,
                "score": r.compute_digest_batch_score_trma(),
            }
            for r in self._ntf_trma_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "transaction_manager", "entity": "DigestBatch", "rows": ntf_trma_digest_rows}, indent=2)

@dataclass
class NotificationsTransactionManagerChannelRouteRecord:
    """Transaction & Rollback Manager record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_trma_stage: str = "DELIVERED"
    digest_size_trma: float = 3.6
    ntf_trma_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "trma", "channel_route"])
    ntf_trma_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_trma(self, weight: float = 1.34) -> float:
        """Evaluate trma weighted digest_size score for ChannelRoute."""
        ntf_trma_channe_raw = (self.digest_size_trma * weight) + 0.6
        ntf_trma_channe_clamped = max(3.0, min(63.0, ntf_trma_channe_raw))
        return round(ntf_trma_channe_clamped, 4)

    def validate_channel_route_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute transaction_manager invariants and digest_size bounds [3.0, 63.0]."""
        ntf_trma_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_trma_channe_issues.append("NTF-trma-03: missing channel_route_id")
        if self.digest_size_trma < 3.0 or self.digest_size_trma > 63.0:
            ntf_trma_channe_issues.append(f"NTF-trma-03: digest_size={self.digest_size_trma} outside [3.0, 63.0]")
        if self.notifications_trma_stage not in NTF_TRANSACTION_MANAGER_STATES:
            ntf_trma_channe_issues.append(f"NTF-trma-03: invalid stage {self.notifications_trma_stage}")
        return len(ntf_trma_channe_issues) == 0, ntf_trma_channe_issues


class NotificationsTransactionManagerChannelRouteProcessor:
    """Transaction & Rollback Manager processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 63
    NTF_CHANNEL_ROUTE_FACTOR = 1.34

    def __init__(self):
        self._ntf_trma_channe_registry: Dict[str, NotificationsTransactionManagerChannelRouteRecord] = {}
        self._ntf_trma_channe_audit: List[str] = []

    def upsert_channel_route_trma(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsTransactionManagerChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in transaction_manager."""
        ntf_trma_channe_rec = NotificationsTransactionManagerChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_trma_stage=stage,
            digest_size_trma=float(value),
        )
        self._ntf_trma_channe_registry[rec_id] = ntf_trma_channe_rec
        self._ntf_trma_channe_audit.append(f"NTF:trma:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_trma_channe_rec

    def entropy_channel_route_buckets(self, ntf_trma_channe_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ChannelRoute."""
        if not ntf_trma_channe_points:
            return {"entity": "ChannelRoute", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        ntf_trma_channe_lo, ntf_trma_channe_hi = min(ntf_trma_channe_points), max(ntf_trma_channe_points)
        ntf_trma_channe_span = (ntf_trma_channe_hi - ntf_trma_channe_lo) or 1.0
        ntf_trma_channe_hist = [0] * bins
        for ntf_trma_channe_p in ntf_trma_channe_points:
            ntf_trma_channe_bi = min(bins - 1, int(((ntf_trma_channe_p - ntf_trma_channe_lo) / ntf_trma_channe_span) * bins))
            ntf_trma_channe_hist[ntf_trma_channe_bi] += 1
        ntf_trma_channe_tot = float(len(ntf_trma_channe_points))
        ntf_trma_channe_ent = -sum((c / ntf_trma_channe_tot) * math.log2(c / ntf_trma_channe_tot) for c in ntf_trma_channe_hist if c > 0)
        return {
            "entity": "ChannelRoute",
            "bins": ntf_trma_channe_hist,
            "entropy": round(ntf_trma_channe_ent, 4),
        }

    def filter_channel_route_above_trma(self, min_digest_size: float = 10.0) -> List[NotificationsTransactionManagerChannelRouteRecord]:
        """Return ChannelRoute records in transaction_manager where digest_size_trma >= threshold."""
        return [r for r in self._ntf_trma_channe_registry.values() if r.digest_size_trma >= min_digest_size]

    def export_channel_route_snapshot_trma(self) -> str:
        """Serialize ChannelRoute transaction_manager registry state as JSON snapshot."""
        ntf_trma_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_trma_stage,
                "digest_size": r.digest_size_trma,
                "score": r.compute_channel_route_score_trma(),
            }
            for r in self._ntf_trma_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "transaction_manager", "entity": "ChannelRoute", "rows": ntf_trma_channe_rows}, indent=2)

@dataclass
class NotificationsTransactionManagerInboxCursorRecord:
    """Transaction & Rollback Manager record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_trma_stage: str = "READ"
    open_rate_trma: float = 16.6
    ntf_trma_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "trma", "inbox_cursor"])
    ntf_trma_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_trma(self, weight: float = 1.51) -> float:
        """Evaluate trma weighted open_rate score for InboxCursor."""
        ntf_trma_inbox__raw = (self.open_rate_trma * weight) + 2.6
        ntf_trma_inbox__clamped = max(14.0, min(92.0, ntf_trma_inbox__raw))
        return round(ntf_trma_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor transaction_manager invariants and open_rate bounds [14.0, 92.0]."""
        ntf_trma_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_trma_inbox__issues.append("NTF-trma-04: missing inbox_cursor_id")
        if self.open_rate_trma < 14.0 or self.open_rate_trma > 92.0:
            ntf_trma_inbox__issues.append(f"NTF-trma-04: open_rate={self.open_rate_trma} outside [14.0, 92.0]")
        if self.notifications_trma_stage not in NTF_TRANSACTION_MANAGER_STATES:
            ntf_trma_inbox__issues.append(f"NTF-trma-04: invalid stage {self.notifications_trma_stage}")
        return len(ntf_trma_inbox__issues) == 0, ntf_trma_inbox__issues


class NotificationsTransactionManagerInboxCursorProcessor:
    """Transaction & Rollback Manager processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 92
    NTF_INBOX_CURSOR_FACTOR = 1.51

    def __init__(self):
        self._ntf_trma_inbox__registry: Dict[str, NotificationsTransactionManagerInboxCursorRecord] = {}
        self._ntf_trma_inbox__audit: List[str] = []

    def upsert_inbox_cursor_trma(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsTransactionManagerInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in transaction_manager."""
        ntf_trma_inbox__rec = NotificationsTransactionManagerInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_trma_stage=stage,
            open_rate_trma=float(value),
        )
        self._ntf_trma_inbox__registry[rec_id] = ntf_trma_inbox__rec
        self._ntf_trma_inbox__audit.append(f"NTF:trma:InboxCursor:{rec_id}={value:.2f}")
        return ntf_trma_inbox__rec

    def evaluate_inbox_cursor_cohort(self, ntf_trma_inbox__samples: List[float]) -> Dict[str, Any]:
        """Compute InboxCursor cohort dispersion and z-score outlier count."""
        if not ntf_trma_inbox__samples:
            return {"entity": "InboxCursor", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_trma_inbox__scaled = [round((v * self.NTF_INBOX_CURSOR_FACTOR) + 2.6, 4) for v in ntf_trma_inbox__samples]
        ntf_trma_inbox__n = len(ntf_trma_inbox__scaled)
        ntf_trma_inbox__mean = sum(ntf_trma_inbox__scaled) / float(ntf_trma_inbox__n)
        ntf_trma_inbox__var = sum((x - ntf_trma_inbox__mean) ** 2 for x in ntf_trma_inbox__scaled) / float(ntf_trma_inbox__n)
        ntf_trma_inbox__std = math.sqrt(ntf_trma_inbox__var) or 1e-6
        ntf_trma_inbox__outliers = sum(1 for x in ntf_trma_inbox__scaled if abs(x - ntf_trma_inbox__mean) > 2.0 * ntf_trma_inbox__std)
        return {
            "entity": "InboxCursor",
            "metric": "open_rate",
            "count": ntf_trma_inbox__n,
            "mean": round(ntf_trma_inbox__mean, 4),
            "std_dev": round(ntf_trma_inbox__std, 4),
            "outliers": ntf_trma_inbox__outliers,
        }

    def filter_inbox_cursor_above_trma(self, min_open_rate: float = 24.5) -> List[NotificationsTransactionManagerInboxCursorRecord]:
        """Return InboxCursor records in transaction_manager where open_rate_trma >= threshold."""
        return [r for r in self._ntf_trma_inbox__registry.values() if r.open_rate_trma >= min_open_rate]

    def export_inbox_cursor_snapshot_trma(self) -> str:
        """Serialize InboxCursor transaction_manager registry state as JSON snapshot."""
        ntf_trma_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_trma_stage,
                "open_rate": r.open_rate_trma,
                "score": r.compute_inbox_cursor_score_trma(),
            }
            for r in self._ntf_trma_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "transaction_manager", "entity": "InboxCursor", "rows": ntf_trma_inbox__rows}, indent=2)

@dataclass
class NotificationsTransactionManagerQuietWindowRecord:
    """Transaction & Rollback Manager record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_trma_stage: str = "QUEUED"
    delivery_ms_trma: float = 29.6
    ntf_trma_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "trma", "quiet_window"])
    ntf_trma_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_trma(self, weight: float = 1.68) -> float:
        """Evaluate trma weighted delivery_ms score for QuietWindow."""
        ntf_trma_quiet__raw = (self.delivery_ms_trma * weight) + 4.6
        ntf_trma_quiet__clamped = max(25.0, min(121.0, ntf_trma_quiet__raw))
        return round(ntf_trma_quiet__clamped, 4)

    def validate_quiet_window_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow transaction_manager invariants and delivery_ms bounds [25.0, 121.0]."""
        ntf_trma_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_trma_quiet__issues.append("NTF-trma-05: missing quiet_window_id")
        if self.delivery_ms_trma < 25.0 or self.delivery_ms_trma > 121.0:
            ntf_trma_quiet__issues.append(f"NTF-trma-05: delivery_ms={self.delivery_ms_trma} outside [25.0, 121.0]")
        if self.notifications_trma_stage not in NTF_TRANSACTION_MANAGER_STATES:
            ntf_trma_quiet__issues.append(f"NTF-trma-05: invalid stage {self.notifications_trma_stage}")
        return len(ntf_trma_quiet__issues) == 0, ntf_trma_quiet__issues


class NotificationsTransactionManagerQuietWindowProcessor:
    """Transaction & Rollback Manager processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 121
    NTF_QUIET_WINDOW_FACTOR = 1.68

    def __init__(self):
        self._ntf_trma_quiet__registry: Dict[str, NotificationsTransactionManagerQuietWindowRecord] = {}
        self._ntf_trma_quiet__audit: List[str] = []

    def upsert_quiet_window_trma(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsTransactionManagerQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in transaction_manager."""
        ntf_trma_quiet__rec = NotificationsTransactionManagerQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_trma_stage=stage,
            delivery_ms_trma=float(value),
        )
        self._ntf_trma_quiet__registry[rec_id] = ntf_trma_quiet__rec
        self._ntf_trma_quiet__audit.append(f"NTF:trma:QuietWindow:{rec_id}={value:.2f}")
        return ntf_trma_quiet__rec

    def smooth_quiet_window_series(self, ntf_trma_quiet__series: List[float], alpha: float = 0.34) -> Dict[str, Any]:
        """Apply exponential smoothing over QuietWindow delivery_ms time series."""
        if not ntf_trma_quiet__series:
            return {"entity": "QuietWindow", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        ntf_trma_quiet__ema = ntf_trma_quiet__series[0] * self.NTF_QUIET_WINDOW_FACTOR
        ntf_trma_quiet__prev = ntf_trma_quiet__ema
        for ntf_trma_quiet__pt in ntf_trma_quiet__series[1:]:
            ntf_trma_quiet__prev = ntf_trma_quiet__ema
            ntf_trma_quiet__adj = (ntf_trma_quiet__pt * self.NTF_QUIET_WINDOW_FACTOR) + 4.6
            ntf_trma_quiet__ema = (alpha * ntf_trma_quiet__adj) + ((1.0 - alpha) * ntf_trma_quiet__ema)
        return {
            "entity": "QuietWindow",
            "metric": "delivery_ms",
            "ema": round(ntf_trma_quiet__ema, 4),
            "slope": round(ntf_trma_quiet__ema - ntf_trma_quiet__prev, 4),
        }

    def filter_quiet_window_above_trma(self, min_delivery_ms: float = 39.0) -> List[NotificationsTransactionManagerQuietWindowRecord]:
        """Return QuietWindow records in transaction_manager where delivery_ms_trma >= threshold."""
        return [r for r in self._ntf_trma_quiet__registry.values() if r.delivery_ms_trma >= min_delivery_ms]

    def export_quiet_window_snapshot_trma(self) -> str:
        """Serialize QuietWindow transaction_manager registry state as JSON snapshot."""
        ntf_trma_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_trma_stage,
                "delivery_ms": r.delivery_ms_trma,
                "score": r.compute_quiet_window_score_trma(),
            }
            for r in self._ntf_trma_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "transaction_manager", "entity": "QuietWindow", "rows": ntf_trma_quiet__rows}, indent=2)

@dataclass
class NotificationsTransactionManagerRetryBackoffRecord:
    """Transaction & Rollback Manager record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_trma_stage: str = "DISPATCHED"
    retry_count_trma: float = 12.9
    ntf_trma_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "trma", "retry_backoff"])
    ntf_trma_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_trma(self, weight: float = 1.0) -> float:
        """Evaluate trma weighted retry_count score for RetryBackoff."""
        ntf_trma_retry__raw = (self.retry_count_trma * weight) + 1.9
        ntf_trma_retry__clamped = max(11.0, min(150.0, ntf_trma_retry__raw))
        return round(ntf_trma_retry__clamped, 4)

    def validate_retry_backoff_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff transaction_manager invariants and retry_count bounds [11.0, 150.0]."""
        ntf_trma_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_trma_retry__issues.append("NTF-trma-06: missing retry_backoff_id")
        if self.retry_count_trma < 11.0 or self.retry_count_trma > 150.0:
            ntf_trma_retry__issues.append(f"NTF-trma-06: retry_count={self.retry_count_trma} outside [11.0, 150.0]")
        if self.notifications_trma_stage not in NTF_TRANSACTION_MANAGER_STATES:
            ntf_trma_retry__issues.append(f"NTF-trma-06: invalid stage {self.notifications_trma_stage}")
        return len(ntf_trma_retry__issues) == 0, ntf_trma_retry__issues


class NotificationsTransactionManagerRetryBackoffProcessor:
    """Transaction & Rollback Manager processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 150
    NTF_RETRY_BACKOFF_FACTOR = 1.0

    def __init__(self):
        self._ntf_trma_retry__registry: Dict[str, NotificationsTransactionManagerRetryBackoffRecord] = {}
        self._ntf_trma_retry__audit: List[str] = []

    def upsert_retry_backoff_trma(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsTransactionManagerRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in transaction_manager."""
        ntf_trma_retry__rec = NotificationsTransactionManagerRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_trma_stage=stage,
            retry_count_trma=float(value),
        )
        self._ntf_trma_retry__registry[rec_id] = ntf_trma_retry__rec
        self._ntf_trma_retry__audit.append(f"NTF:trma:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_trma_retry__rec

    def quantiles_retry_backoff_band(self, ntf_trma_retry__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RetryBackoff retry_count."""
        if not ntf_trma_retry__values:
            return {"entity": "RetryBackoff", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_trma_retry__sorted = sorted(round(v * self.NTF_RETRY_BACKOFF_FACTOR + 1.9, 4) for v in ntf_trma_retry__values)
        ntf_trma_retry__k = len(ntf_trma_retry__sorted) - 1
        ntf_trma_retry__p25 = ntf_trma_retry__sorted[int(0.25 * ntf_trma_retry__k)]
        ntf_trma_retry__p50 = ntf_trma_retry__sorted[int(0.50 * ntf_trma_retry__k)]
        ntf_trma_retry__p90 = ntf_trma_retry__sorted[int(0.90 * ntf_trma_retry__k)]
        return {
            "entity": "RetryBackoff",
            "metric": "retry_count",
            "p25": ntf_trma_retry__p25,
            "p50": ntf_trma_retry__p50,
            "p90": ntf_trma_retry__p90,
        }

    def filter_retry_backoff_above_trma(self, min_retry_count: float = 28.5) -> List[NotificationsTransactionManagerRetryBackoffRecord]:
        """Return RetryBackoff records in transaction_manager where retry_count_trma >= threshold."""
        return [r for r in self._ntf_trma_retry__registry.values() if r.retry_count_trma >= min_retry_count]

    def export_retry_backoff_snapshot_trma(self) -> str:
        """Serialize RetryBackoff transaction_manager registry state as JSON snapshot."""
        ntf_trma_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_trma_stage,
                "retry_count": r.retry_count_trma,
                "score": r.compute_retry_backoff_score_trma(),
            }
            for r in self._ntf_trma_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "transaction_manager", "entity": "RetryBackoff", "rows": ntf_trma_retry__rows}, indent=2)
