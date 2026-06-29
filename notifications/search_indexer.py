"""Enterprise LMS Notifications: Full-Text Search Indexer.

Domain Code: NTF | Module: notifications.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_SEARCH_INDEXER_VERSION = "2.6.6"
NTF_SEARCH_INDEXER_SEED = 346
NTF_SEARCH_INDEXER_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_SEARCH_INDEXER_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsSearchIndexerDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.71
    retry_count: float = 1.8
    digest_size: float = 86.0
    open_rate: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_search_indexer_346"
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

class NotificationsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Notifications (NTF)."""

    def __init__(self):
        self._notifications_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_ntf(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_alert_envelope(self, doc_id: str, text: str) -> int:
        """Index AlertEnvelope document text into inverted postings."""
        tokens = self._tokenize_ntf(text)
        self._notifications_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_digest_batch(self, query: str, limit: int = 11) -> List[Tuple[str, float]]:
        """Rank matching DigestBatch documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_ntf(query)
        n_docs = len(self._notifications_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class NotificationsSearchIndexerAlertEnvelopeRecord:
    """Full-Text Search Indexer record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_sein_stage: str = "QUEUED"
    delivery_ms_sein: float = 22.4
    ntf_sein_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "alert_envelope"])
    ntf_sein_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_sein(self, weight: float = 1.06) -> float:
        """Evaluate sein weighted delivery_ms score for AlertEnvelope."""
        ntf_sein_alert__raw = (self.delivery_ms_sein * weight) + 0.4
        ntf_sein_alert__clamped = max(22.0, min(96.0, ntf_sein_alert__raw))
        return round(ntf_sein_alert__clamped, 4)

    def validate_alert_envelope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope search_indexer invariants and delivery_ms bounds [22.0, 96.0]."""
        ntf_sein_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_sein_alert__issues.append("NTF-sein-01: missing alert_envelope_id")
        if self.delivery_ms_sein < 22.0 or self.delivery_ms_sein > 96.0:
            ntf_sein_alert__issues.append(f"NTF-sein-01: delivery_ms={self.delivery_ms_sein} outside [22.0, 96.0]")
        if self.notifications_sein_stage not in NTF_SEARCH_INDEXER_STATES:
            ntf_sein_alert__issues.append(f"NTF-sein-01: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_alert__issues) == 0, ntf_sein_alert__issues


class NotificationsSearchIndexerAlertEnvelopeProcessor:
    """Full-Text Search Indexer processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 96
    NTF_ALERT_ENVELOPE_FACTOR = 1.06

    def __init__(self):
        self._ntf_sein_alert__registry: Dict[str, NotificationsSearchIndexerAlertEnvelopeRecord] = {}
        self._ntf_sein_alert__audit: List[str] = []

    def upsert_alert_envelope_sein(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsSearchIndexerAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in search_indexer."""
        ntf_sein_alert__rec = NotificationsSearchIndexerAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_sein_stage=stage,
            delivery_ms_sein=float(value),
        )
        self._ntf_sein_alert__registry[rec_id] = ntf_sein_alert__rec
        self._ntf_sein_alert__audit.append(f"NTF:sein:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_sein_alert__rec

    def evaluate_alert_envelope_cohort(self, ntf_sein_alert__samples: List[float]) -> Dict[str, Any]:
        """Compute AlertEnvelope cohort dispersion and z-score outlier count."""
        if not ntf_sein_alert__samples:
            return {"entity": "AlertEnvelope", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_sein_alert__scaled = [round((v * self.NTF_ALERT_ENVELOPE_FACTOR) + 0.4, 4) for v in ntf_sein_alert__samples]
        ntf_sein_alert__n = len(ntf_sein_alert__scaled)
        ntf_sein_alert__mean = sum(ntf_sein_alert__scaled) / float(ntf_sein_alert__n)
        ntf_sein_alert__var = sum((x - ntf_sein_alert__mean) ** 2 for x in ntf_sein_alert__scaled) / float(ntf_sein_alert__n)
        ntf_sein_alert__std = math.sqrt(ntf_sein_alert__var) or 1e-6
        ntf_sein_alert__outliers = sum(1 for x in ntf_sein_alert__scaled if abs(x - ntf_sein_alert__mean) > 2.0 * ntf_sein_alert__std)
        return {
            "entity": "AlertEnvelope",
            "metric": "delivery_ms",
            "count": ntf_sein_alert__n,
            "mean": round(ntf_sein_alert__mean, 4),
            "std_dev": round(ntf_sein_alert__std, 4),
            "outliers": ntf_sein_alert__outliers,
        }

    def filter_alert_envelope_above_sein(self, min_delivery_ms: float = 22.0) -> List[NotificationsSearchIndexerAlertEnvelopeRecord]:
        """Return AlertEnvelope records in search_indexer where delivery_ms_sein >= threshold."""
        return [r for r in self._ntf_sein_alert__registry.values() if r.delivery_ms_sein >= min_delivery_ms]

    def export_alert_envelope_snapshot_sein(self) -> str:
        """Serialize AlertEnvelope search_indexer registry state as JSON snapshot."""
        ntf_sein_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_sein_stage,
                "delivery_ms": r.delivery_ms_sein,
                "score": r.compute_alert_envelope_score_sein(),
            }
            for r in self._ntf_sein_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "search_indexer", "entity": "AlertEnvelope", "rows": ntf_sein_alert__rows}, indent=2)

@dataclass
class NotificationsSearchIndexerDigestBatchRecord:
    """Full-Text Search Indexer record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_sein_stage: str = "DISPATCHED"
    retry_count_sein: float = 10.1
    ntf_sein_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "digest_batch"])
    ntf_sein_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_sein(self, weight: float = 1.23) -> float:
        """Evaluate sein weighted retry_count score for DigestBatch."""
        ntf_sein_digest_raw = (self.retry_count_sein * weight) + 2.1
        ntf_sein_digest_clamped = max(8.0, min(125.0, ntf_sein_digest_raw))
        return round(ntf_sein_digest_clamped, 4)

    def validate_digest_batch_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch search_indexer invariants and retry_count bounds [8.0, 125.0]."""
        ntf_sein_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_sein_digest_issues.append("NTF-sein-02: missing digest_batch_id")
        if self.retry_count_sein < 8.0 or self.retry_count_sein > 125.0:
            ntf_sein_digest_issues.append(f"NTF-sein-02: retry_count={self.retry_count_sein} outside [8.0, 125.0]")
        if self.notifications_sein_stage not in NTF_SEARCH_INDEXER_STATES:
            ntf_sein_digest_issues.append(f"NTF-sein-02: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_digest_issues) == 0, ntf_sein_digest_issues


class NotificationsSearchIndexerDigestBatchProcessor:
    """Full-Text Search Indexer processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 125
    NTF_DIGEST_BATCH_FACTOR = 1.23

    def __init__(self):
        self._ntf_sein_digest_registry: Dict[str, NotificationsSearchIndexerDigestBatchRecord] = {}
        self._ntf_sein_digest_audit: List[str] = []

    def upsert_digest_batch_sein(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsSearchIndexerDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in search_indexer."""
        ntf_sein_digest_rec = NotificationsSearchIndexerDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_sein_stage=stage,
            retry_count_sein=float(value),
        )
        self._ntf_sein_digest_registry[rec_id] = ntf_sein_digest_rec
        self._ntf_sein_digest_audit.append(f"NTF:sein:DigestBatch:{rec_id}={value:.2f}")
        return ntf_sein_digest_rec

    def smooth_digest_batch_series(self, ntf_sein_digest_series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over DigestBatch retry_count time series."""
        if not ntf_sein_digest_series:
            return {"entity": "DigestBatch", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        ntf_sein_digest_ema = ntf_sein_digest_series[0] * self.NTF_DIGEST_BATCH_FACTOR
        ntf_sein_digest_prev = ntf_sein_digest_ema
        for ntf_sein_digest_pt in ntf_sein_digest_series[1:]:
            ntf_sein_digest_prev = ntf_sein_digest_ema
            ntf_sein_digest_adj = (ntf_sein_digest_pt * self.NTF_DIGEST_BATCH_FACTOR) + 2.1
            ntf_sein_digest_ema = (alpha * ntf_sein_digest_adj) + ((1.0 - alpha) * ntf_sein_digest_ema)
        return {
            "entity": "DigestBatch",
            "metric": "retry_count",
            "ema": round(ntf_sein_digest_ema, 4),
            "slope": round(ntf_sein_digest_ema - ntf_sein_digest_prev, 4),
        }

    def filter_digest_batch_above_sein(self, min_retry_count: float = 11.5) -> List[NotificationsSearchIndexerDigestBatchRecord]:
        """Return DigestBatch records in search_indexer where retry_count_sein >= threshold."""
        return [r for r in self._ntf_sein_digest_registry.values() if r.retry_count_sein >= min_retry_count]

    def export_digest_batch_snapshot_sein(self) -> str:
        """Serialize DigestBatch search_indexer registry state as JSON snapshot."""
        ntf_sein_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_sein_stage,
                "retry_count": r.retry_count_sein,
                "score": r.compute_digest_batch_score_sein(),
            }
            for r in self._ntf_sein_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "search_indexer", "entity": "DigestBatch", "rows": ntf_sein_digest_rows}, indent=2)

@dataclass
class NotificationsSearchIndexerChannelRouteRecord:
    """Full-Text Search Indexer record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_sein_stage: str = "DELIVERED"
    digest_size_sein: float = 22.8
    ntf_sein_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "channel_route"])
    ntf_sein_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_sein(self, weight: float = 1.4) -> float:
        """Evaluate sein weighted digest_size score for ChannelRoute."""
        ntf_sein_channe_raw = (self.digest_size_sein * weight) + 3.8
        ntf_sein_channe_clamped = max(19.0, min(154.0, ntf_sein_channe_raw))
        return round(ntf_sein_channe_clamped, 4)

    def validate_channel_route_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute search_indexer invariants and digest_size bounds [19.0, 154.0]."""
        ntf_sein_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_sein_channe_issues.append("NTF-sein-03: missing channel_route_id")
        if self.digest_size_sein < 19.0 or self.digest_size_sein > 154.0:
            ntf_sein_channe_issues.append(f"NTF-sein-03: digest_size={self.digest_size_sein} outside [19.0, 154.0]")
        if self.notifications_sein_stage not in NTF_SEARCH_INDEXER_STATES:
            ntf_sein_channe_issues.append(f"NTF-sein-03: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_channe_issues) == 0, ntf_sein_channe_issues


class NotificationsSearchIndexerChannelRouteProcessor:
    """Full-Text Search Indexer processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 154
    NTF_CHANNEL_ROUTE_FACTOR = 1.4

    def __init__(self):
        self._ntf_sein_channe_registry: Dict[str, NotificationsSearchIndexerChannelRouteRecord] = {}
        self._ntf_sein_channe_audit: List[str] = []

    def upsert_channel_route_sein(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsSearchIndexerChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in search_indexer."""
        ntf_sein_channe_rec = NotificationsSearchIndexerChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_sein_stage=stage,
            digest_size_sein=float(value),
        )
        self._ntf_sein_channe_registry[rec_id] = ntf_sein_channe_rec
        self._ntf_sein_channe_audit.append(f"NTF:sein:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_sein_channe_rec

    def quantiles_channel_route_band(self, ntf_sein_channe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ChannelRoute digest_size."""
        if not ntf_sein_channe_values:
            return {"entity": "ChannelRoute", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_sein_channe_sorted = sorted(round(v * self.NTF_CHANNEL_ROUTE_FACTOR + 3.8, 4) for v in ntf_sein_channe_values)
        ntf_sein_channe_k = len(ntf_sein_channe_sorted) - 1
        ntf_sein_channe_p25 = ntf_sein_channe_sorted[int(0.25 * ntf_sein_channe_k)]
        ntf_sein_channe_p50 = ntf_sein_channe_sorted[int(0.50 * ntf_sein_channe_k)]
        ntf_sein_channe_p90 = ntf_sein_channe_sorted[int(0.90 * ntf_sein_channe_k)]
        return {
            "entity": "ChannelRoute",
            "metric": "digest_size",
            "p25": ntf_sein_channe_p25,
            "p50": ntf_sein_channe_p50,
            "p90": ntf_sein_channe_p90,
        }

    def filter_channel_route_above_sein(self, min_digest_size: float = 26.0) -> List[NotificationsSearchIndexerChannelRouteRecord]:
        """Return ChannelRoute records in search_indexer where digest_size_sein >= threshold."""
        return [r for r in self._ntf_sein_channe_registry.values() if r.digest_size_sein >= min_digest_size]

    def export_channel_route_snapshot_sein(self) -> str:
        """Serialize ChannelRoute search_indexer registry state as JSON snapshot."""
        ntf_sein_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_sein_stage,
                "digest_size": r.digest_size_sein,
                "score": r.compute_channel_route_score_sein(),
            }
            for r in self._ntf_sein_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "search_indexer", "entity": "ChannelRoute", "rows": ntf_sein_channe_rows}, indent=2)

@dataclass
class NotificationsSearchIndexerInboxCursorRecord:
    """Full-Text Search Indexer record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_sein_stage: str = "READ"
    open_rate_sein: float = 5.8
    ntf_sein_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "inbox_cursor"])
    ntf_sein_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_sein(self, weight: float = 1.57) -> float:
        """Evaluate sein weighted open_rate score for InboxCursor."""
        ntf_sein_inbox__raw = (self.open_rate_sein * weight) + 0.8
        ntf_sein_inbox__clamped = max(5.0, min(183.0, ntf_sein_inbox__raw))
        return round(ntf_sein_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor search_indexer invariants and open_rate bounds [5.0, 183.0]."""
        ntf_sein_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_sein_inbox__issues.append("NTF-sein-04: missing inbox_cursor_id")
        if self.open_rate_sein < 5.0 or self.open_rate_sein > 183.0:
            ntf_sein_inbox__issues.append(f"NTF-sein-04: open_rate={self.open_rate_sein} outside [5.0, 183.0]")
        if self.notifications_sein_stage not in NTF_SEARCH_INDEXER_STATES:
            ntf_sein_inbox__issues.append(f"NTF-sein-04: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_inbox__issues) == 0, ntf_sein_inbox__issues


class NotificationsSearchIndexerInboxCursorProcessor:
    """Full-Text Search Indexer processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 183
    NTF_INBOX_CURSOR_FACTOR = 1.57

    def __init__(self):
        self._ntf_sein_inbox__registry: Dict[str, NotificationsSearchIndexerInboxCursorRecord] = {}
        self._ntf_sein_inbox__audit: List[str] = []

    def upsert_inbox_cursor_sein(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsSearchIndexerInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in search_indexer."""
        ntf_sein_inbox__rec = NotificationsSearchIndexerInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_sein_stage=stage,
            open_rate_sein=float(value),
        )
        self._ntf_sein_inbox__registry[rec_id] = ntf_sein_inbox__rec
        self._ntf_sein_inbox__audit.append(f"NTF:sein:InboxCursor:{rec_id}={value:.2f}")
        return ntf_sein_inbox__rec

    def audit_inbox_cursor_drift(self, ntf_sein_inbox__obs: List[float]) -> Dict[str, Any]:
        """Evaluate InboxCursor threshold drift and integrity digest."""
        ntf_sein_inbox__breaches = [x for x in ntf_sein_inbox__obs if x < 5.0 or x > 183.0]
        ntf_sein_inbox__digest_src = f"NTF:sein:InboxCursor:{len(ntf_sein_inbox__obs)}:{len(ntf_sein_inbox__breaches)}"
        ntf_sein_inbox__digest = hashlib.sha256(ntf_sein_inbox__digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_sein_inbox__ratio = round(len(ntf_sein_inbox__breaches) / float(len(ntf_sein_inbox__obs)), 4) if ntf_sein_inbox__obs else 0.0
        return {
            "entity": "InboxCursor",
            "total": len(ntf_sein_inbox__obs),
            "breaches": len(ntf_sein_inbox__breaches),
            "breach_ratio": ntf_sein_inbox__ratio,
            "digest": ntf_sein_inbox__digest,
        }

    def filter_inbox_cursor_above_sein(self, min_open_rate: float = 15.5) -> List[NotificationsSearchIndexerInboxCursorRecord]:
        """Return InboxCursor records in search_indexer where open_rate_sein >= threshold."""
        return [r for r in self._ntf_sein_inbox__registry.values() if r.open_rate_sein >= min_open_rate]

    def export_inbox_cursor_snapshot_sein(self) -> str:
        """Serialize InboxCursor search_indexer registry state as JSON snapshot."""
        ntf_sein_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_sein_stage,
                "open_rate": r.open_rate_sein,
                "score": r.compute_inbox_cursor_score_sein(),
            }
            for r in self._ntf_sein_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "search_indexer", "entity": "InboxCursor", "rows": ntf_sein_inbox__rows}, indent=2)

@dataclass
class NotificationsSearchIndexerQuietWindowRecord:
    """Full-Text Search Indexer record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_sein_stage: str = "QUEUED"
    delivery_ms_sein: float = 18.5
    ntf_sein_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "quiet_window"])
    ntf_sein_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_sein(self, weight: float = 1.74) -> float:
        """Evaluate sein weighted delivery_ms score for QuietWindow."""
        ntf_sein_quiet__raw = (self.delivery_ms_sein * weight) + 2.5
        ntf_sein_quiet__clamped = max(16.0, min(62.0, ntf_sein_quiet__raw))
        return round(ntf_sein_quiet__clamped, 4)

    def validate_quiet_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow search_indexer invariants and delivery_ms bounds [16.0, 62.0]."""
        ntf_sein_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_sein_quiet__issues.append("NTF-sein-05: missing quiet_window_id")
        if self.delivery_ms_sein < 16.0 or self.delivery_ms_sein > 62.0:
            ntf_sein_quiet__issues.append(f"NTF-sein-05: delivery_ms={self.delivery_ms_sein} outside [16.0, 62.0]")
        if self.notifications_sein_stage not in NTF_SEARCH_INDEXER_STATES:
            ntf_sein_quiet__issues.append(f"NTF-sein-05: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_quiet__issues) == 0, ntf_sein_quiet__issues


class NotificationsSearchIndexerQuietWindowProcessor:
    """Full-Text Search Indexer processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 62
    NTF_QUIET_WINDOW_FACTOR = 1.74

    def __init__(self):
        self._ntf_sein_quiet__registry: Dict[str, NotificationsSearchIndexerQuietWindowRecord] = {}
        self._ntf_sein_quiet__audit: List[str] = []

    def upsert_quiet_window_sein(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsSearchIndexerQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in search_indexer."""
        ntf_sein_quiet__rec = NotificationsSearchIndexerQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_sein_stage=stage,
            delivery_ms_sein=float(value),
        )
        self._ntf_sein_quiet__registry[rec_id] = ntf_sein_quiet__rec
        self._ntf_sein_quiet__audit.append(f"NTF:sein:QuietWindow:{rec_id}={value:.2f}")
        return ntf_sein_quiet__rec

    def entropy_quiet_window_buckets(self, ntf_sein_quiet__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for QuietWindow."""
        if not ntf_sein_quiet__points:
            return {"entity": "QuietWindow", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ntf_sein_quiet__lo, ntf_sein_quiet__hi = min(ntf_sein_quiet__points), max(ntf_sein_quiet__points)
        ntf_sein_quiet__span = (ntf_sein_quiet__hi - ntf_sein_quiet__lo) or 1.0
        ntf_sein_quiet__hist = [0] * bins
        for ntf_sein_quiet__p in ntf_sein_quiet__points:
            ntf_sein_quiet__bi = min(bins - 1, int(((ntf_sein_quiet__p - ntf_sein_quiet__lo) / ntf_sein_quiet__span) * bins))
            ntf_sein_quiet__hist[ntf_sein_quiet__bi] += 1
        ntf_sein_quiet__tot = float(len(ntf_sein_quiet__points))
        ntf_sein_quiet__ent = -sum((c / ntf_sein_quiet__tot) * math.log2(c / ntf_sein_quiet__tot) for c in ntf_sein_quiet__hist if c > 0)
        return {
            "entity": "QuietWindow",
            "bins": ntf_sein_quiet__hist,
            "entropy": round(ntf_sein_quiet__ent, 4),
        }

    def filter_quiet_window_above_sein(self, min_delivery_ms: float = 30.0) -> List[NotificationsSearchIndexerQuietWindowRecord]:
        """Return QuietWindow records in search_indexer where delivery_ms_sein >= threshold."""
        return [r for r in self._ntf_sein_quiet__registry.values() if r.delivery_ms_sein >= min_delivery_ms]

    def export_quiet_window_snapshot_sein(self) -> str:
        """Serialize QuietWindow search_indexer registry state as JSON snapshot."""
        ntf_sein_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_sein_stage,
                "delivery_ms": r.delivery_ms_sein,
                "score": r.compute_quiet_window_score_sein(),
            }
            for r in self._ntf_sein_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "search_indexer", "entity": "QuietWindow", "rows": ntf_sein_quiet__rows}, indent=2)

@dataclass
class NotificationsSearchIndexerRetryBackoffRecord:
    """Full-Text Search Indexer record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_sein_stage: str = "DISPATCHED"
    retry_count_sein: float = 6.2
    ntf_sein_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "sein", "retry_backoff"])
    ntf_sein_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_sein(self, weight: float = 1.06) -> float:
        """Evaluate sein weighted retry_count score for RetryBackoff."""
        ntf_sein_retry__raw = (self.retry_count_sein * weight) + 4.2
        ntf_sein_retry__clamped = max(2.0, min(91.0, ntf_sein_retry__raw))
        return round(ntf_sein_retry__clamped, 4)

    def validate_retry_backoff_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff search_indexer invariants and retry_count bounds [2.0, 91.0]."""
        ntf_sein_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_sein_retry__issues.append("NTF-sein-06: missing retry_backoff_id")
        if self.retry_count_sein < 2.0 or self.retry_count_sein > 91.0:
            ntf_sein_retry__issues.append(f"NTF-sein-06: retry_count={self.retry_count_sein} outside [2.0, 91.0]")
        if self.notifications_sein_stage not in NTF_SEARCH_INDEXER_STATES:
            ntf_sein_retry__issues.append(f"NTF-sein-06: invalid stage {self.notifications_sein_stage}")
        return len(ntf_sein_retry__issues) == 0, ntf_sein_retry__issues


class NotificationsSearchIndexerRetryBackoffProcessor:
    """Full-Text Search Indexer processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 91
    NTF_RETRY_BACKOFF_FACTOR = 1.06

    def __init__(self):
        self._ntf_sein_retry__registry: Dict[str, NotificationsSearchIndexerRetryBackoffRecord] = {}
        self._ntf_sein_retry__audit: List[str] = []

    def upsert_retry_backoff_sein(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsSearchIndexerRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in search_indexer."""
        ntf_sein_retry__rec = NotificationsSearchIndexerRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_sein_stage=stage,
            retry_count_sein=float(value),
        )
        self._ntf_sein_retry__registry[rec_id] = ntf_sein_retry__rec
        self._ntf_sein_retry__audit.append(f"NTF:sein:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_sein_retry__rec

    def evaluate_retry_backoff_cohort(self, ntf_sein_retry__samples: List[float]) -> Dict[str, Any]:
        """Compute RetryBackoff cohort dispersion and z-score outlier count."""
        if not ntf_sein_retry__samples:
            return {"entity": "RetryBackoff", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_sein_retry__scaled = [round((v * self.NTF_RETRY_BACKOFF_FACTOR) + 4.2, 4) for v in ntf_sein_retry__samples]
        ntf_sein_retry__n = len(ntf_sein_retry__scaled)
        ntf_sein_retry__mean = sum(ntf_sein_retry__scaled) / float(ntf_sein_retry__n)
        ntf_sein_retry__var = sum((x - ntf_sein_retry__mean) ** 2 for x in ntf_sein_retry__scaled) / float(ntf_sein_retry__n)
        ntf_sein_retry__std = math.sqrt(ntf_sein_retry__var) or 1e-6
        ntf_sein_retry__outliers = sum(1 for x in ntf_sein_retry__scaled if abs(x - ntf_sein_retry__mean) > 2.0 * ntf_sein_retry__std)
        return {
            "entity": "RetryBackoff",
            "metric": "retry_count",
            "count": ntf_sein_retry__n,
            "mean": round(ntf_sein_retry__mean, 4),
            "std_dev": round(ntf_sein_retry__std, 4),
            "outliers": ntf_sein_retry__outliers,
        }

    def filter_retry_backoff_above_sein(self, min_retry_count: float = 19.5) -> List[NotificationsSearchIndexerRetryBackoffRecord]:
        """Return RetryBackoff records in search_indexer where retry_count_sein >= threshold."""
        return [r for r in self._ntf_sein_retry__registry.values() if r.retry_count_sein >= min_retry_count]

    def export_retry_backoff_snapshot_sein(self) -> str:
        """Serialize RetryBackoff search_indexer registry state as JSON snapshot."""
        ntf_sein_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_sein_stage,
                "retry_count": r.retry_count_sein,
                "score": r.compute_retry_backoff_score_sein(),
            }
            for r in self._ntf_sein_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "search_indexer", "entity": "RetryBackoff", "rows": ntf_sein_retry__rows}, indent=2)
