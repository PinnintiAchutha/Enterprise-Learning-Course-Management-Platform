"""Enterprise LMS Notifications: Finite State Machine Engine.

Domain Code: NTF | Module: notifications.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for AlertEnvelope, DigestBatch, and ChannelRoute.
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

NTF_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
NTF_WORKFLOW_STATE_MACHINE_SEED = 353
NTF_WORKFLOW_STATE_MACHINE_STATES = ('QUEUED', 'DISPATCHED', 'DELIVERED', 'READ')
NTF_WORKFLOW_STATE_MACHINE_METRICS = ('delivery_ms', 'retry_count', 'digest_size', 'open_rate')


@dataclass
class NotificationsWorkflowStateMachineDescriptor:
    """Typed descriptor for Notifications AlertEnvelope (NTF)."""
    notifications_uid: str = field(default_factory=lambda: f"NTF-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AlertEnvelope"
    lifecycle_state: str = "QUEUED"
    delivery_ms: float = 0.28
    retry_count: float = 2.15
    digest_size: float = 93.0
    open_rate: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["notifications", "ntf", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ntf(self) -> str:
        """Generate deterministic SHA-256 signature for AlertEnvelope."""
        raw_str = f"{self.notifications_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.delivery_ms:.4f}|ntf_workflow_state_machine_353"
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

class NotificationsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Notifications (NTF)."""

    TRANSITIONS_NTF: Dict[str, Set[str]] = {
        "QUEUED": {"DISPATCHED", "READ"},
        "DISPATCHED": {"DELIVERED", "READ"},
        "DELIVERED": {"READ", "DISPATCHED"},
        "READ": set(),
    }

    def __init__(self):
        self._notifications_states: Dict[str, str] = {}
        self._notifications_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_alert_envelope_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_digest_batch(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for DigestBatch to target_state."""
        current = self._notifications_states.get(entity_id, "QUEUED")
        allowed = self.TRANSITIONS_NTF.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed notifications transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked notifications transition {current} -> {target_state}"
        self._notifications_states[entity_id] = target_state
        self._notifications_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class NotificationsWorkflowStateMachineAlertEnvelopeRecord:
    """Finite State Machine Engine record for AlertEnvelope in Notifications (NTF)."""
    alert_envelope_id: str
    notifications_wostma_stage: str = "QUEUED"
    delivery_ms_wostma: float = 6.5
    ntf_wostma_alert__tags: List[str] = field(default_factory=lambda: ["NTF", "wostma", "alert_envelope"])
    ntf_wostma_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_envelope_score_wostma(self, weight: float = 1.13) -> float:
        """Evaluate wostma weighted delivery_ms score for AlertEnvelope."""
        ntf_wostma_alert__raw = (self.delivery_ms_wostma * weight) + 2.5
        ntf_wostma_alert__clamped = max(4.0, min(103.0, ntf_wostma_alert__raw))
        return round(ntf_wostma_alert__clamped, 4)

    def validate_alert_envelope_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AlertEnvelope workflow_state_machine invariants and delivery_ms bounds [4.0, 103.0]."""
        ntf_wostma_alert__issues: List[str] = []
        if not self.alert_envelope_id:
            ntf_wostma_alert__issues.append("NTF-wostma-01: missing alert_envelope_id")
        if self.delivery_ms_wostma < 4.0 or self.delivery_ms_wostma > 103.0:
            ntf_wostma_alert__issues.append(f"NTF-wostma-01: delivery_ms={self.delivery_ms_wostma} outside [4.0, 103.0]")
        if self.notifications_wostma_stage not in NTF_WORKFLOW_STATE_MACHINE_STATES:
            ntf_wostma_alert__issues.append(f"NTF-wostma-01: invalid stage {self.notifications_wostma_stage}")
        return len(ntf_wostma_alert__issues) == 0, ntf_wostma_alert__issues


class NotificationsWorkflowStateMachineAlertEnvelopeProcessor:
    """Finite State Machine Engine processor for AlertEnvelope within Notifications (NTF)."""

    NTF_ALERT_ENVELOPE_LIMIT = 103
    NTF_ALERT_ENVELOPE_FACTOR = 1.13

    def __init__(self):
        self._ntf_wostma_alert__registry: Dict[str, NotificationsWorkflowStateMachineAlertEnvelopeRecord] = {}
        self._ntf_wostma_alert__audit: List[str] = []

    def upsert_alert_envelope_wostma(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsWorkflowStateMachineAlertEnvelopeRecord:
        """Create or update AlertEnvelope record with delivery_ms in workflow_state_machine."""
        ntf_wostma_alert__rec = NotificationsWorkflowStateMachineAlertEnvelopeRecord(
            alert_envelope_id=rec_id,
            notifications_wostma_stage=stage,
            delivery_ms_wostma=float(value),
        )
        self._ntf_wostma_alert__registry[rec_id] = ntf_wostma_alert__rec
        self._ntf_wostma_alert__audit.append(f"NTF:wostma:AlertEnvelope:{rec_id}={value:.2f}")
        return ntf_wostma_alert__rec

    def smooth_alert_envelope_series(self, ntf_wostma_alert__series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over AlertEnvelope delivery_ms time series."""
        if not ntf_wostma_alert__series:
            return {"entity": "AlertEnvelope", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        ntf_wostma_alert__ema = ntf_wostma_alert__series[0] * self.NTF_ALERT_ENVELOPE_FACTOR
        ntf_wostma_alert__prev = ntf_wostma_alert__ema
        for ntf_wostma_alert__pt in ntf_wostma_alert__series[1:]:
            ntf_wostma_alert__prev = ntf_wostma_alert__ema
            ntf_wostma_alert__adj = (ntf_wostma_alert__pt * self.NTF_ALERT_ENVELOPE_FACTOR) + 2.5
            ntf_wostma_alert__ema = (alpha * ntf_wostma_alert__adj) + ((1.0 - alpha) * ntf_wostma_alert__ema)
        return {
            "entity": "AlertEnvelope",
            "metric": "delivery_ms",
            "ema": round(ntf_wostma_alert__ema, 4),
            "slope": round(ntf_wostma_alert__ema - ntf_wostma_alert__prev, 4),
        }

    def filter_alert_envelope_above_wostma(self, min_delivery_ms: float = 4.0) -> List[NotificationsWorkflowStateMachineAlertEnvelopeRecord]:
        """Return AlertEnvelope records in workflow_state_machine where delivery_ms_wostma >= threshold."""
        return [r for r in self._ntf_wostma_alert__registry.values() if r.delivery_ms_wostma >= min_delivery_ms]

    def export_alert_envelope_snapshot_wostma(self) -> str:
        """Serialize AlertEnvelope workflow_state_machine registry state as JSON snapshot."""
        ntf_wostma_alert__rows = [
            {
                "id": r.alert_envelope_id,
                "stage": r.notifications_wostma_stage,
                "delivery_ms": r.delivery_ms_wostma,
                "score": r.compute_alert_envelope_score_wostma(),
            }
            for r in self._ntf_wostma_alert__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "workflow_state_machine", "entity": "AlertEnvelope", "rows": ntf_wostma_alert__rows}, indent=2)

@dataclass
class NotificationsWorkflowStateMachineDigestBatchRecord:
    """Finite State Machine Engine record for DigestBatch in Notifications (NTF)."""
    digest_batch_id: str
    notifications_wostma_stage: str = "DISPATCHED"
    retry_count_wostma: float = 15.2
    ntf_wostma_digest_tags: List[str] = field(default_factory=lambda: ["NTF", "wostma", "digest_batch"])
    ntf_wostma_digest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_digest_batch_score_wostma(self, weight: float = 1.3) -> float:
        """Evaluate wostma weighted retry_count score for DigestBatch."""
        ntf_wostma_digest_raw = (self.retry_count_wostma * weight) + 0.2
        ntf_wostma_digest_clamped = max(15.0, min(132.0, ntf_wostma_digest_raw))
        return round(ntf_wostma_digest_clamped, 4)

    def validate_digest_batch_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DigestBatch workflow_state_machine invariants and retry_count bounds [15.0, 132.0]."""
        ntf_wostma_digest_issues: List[str] = []
        if not self.digest_batch_id:
            ntf_wostma_digest_issues.append("NTF-wostma-02: missing digest_batch_id")
        if self.retry_count_wostma < 15.0 or self.retry_count_wostma > 132.0:
            ntf_wostma_digest_issues.append(f"NTF-wostma-02: retry_count={self.retry_count_wostma} outside [15.0, 132.0]")
        if self.notifications_wostma_stage not in NTF_WORKFLOW_STATE_MACHINE_STATES:
            ntf_wostma_digest_issues.append(f"NTF-wostma-02: invalid stage {self.notifications_wostma_stage}")
        return len(ntf_wostma_digest_issues) == 0, ntf_wostma_digest_issues


class NotificationsWorkflowStateMachineDigestBatchProcessor:
    """Finite State Machine Engine processor for DigestBatch within Notifications (NTF)."""

    NTF_DIGEST_BATCH_LIMIT = 132
    NTF_DIGEST_BATCH_FACTOR = 1.3

    def __init__(self):
        self._ntf_wostma_digest_registry: Dict[str, NotificationsWorkflowStateMachineDigestBatchRecord] = {}
        self._ntf_wostma_digest_audit: List[str] = []

    def upsert_digest_batch_wostma(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsWorkflowStateMachineDigestBatchRecord:
        """Create or update DigestBatch record with retry_count in workflow_state_machine."""
        ntf_wostma_digest_rec = NotificationsWorkflowStateMachineDigestBatchRecord(
            digest_batch_id=rec_id,
            notifications_wostma_stage=stage,
            retry_count_wostma=float(value),
        )
        self._ntf_wostma_digest_registry[rec_id] = ntf_wostma_digest_rec
        self._ntf_wostma_digest_audit.append(f"NTF:wostma:DigestBatch:{rec_id}={value:.2f}")
        return ntf_wostma_digest_rec

    def quantiles_digest_batch_band(self, ntf_wostma_digest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DigestBatch retry_count."""
        if not ntf_wostma_digest_values:
            return {"entity": "DigestBatch", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ntf_wostma_digest_sorted = sorted(round(v * self.NTF_DIGEST_BATCH_FACTOR + 0.2, 4) for v in ntf_wostma_digest_values)
        ntf_wostma_digest_k = len(ntf_wostma_digest_sorted) - 1
        ntf_wostma_digest_p25 = ntf_wostma_digest_sorted[int(0.25 * ntf_wostma_digest_k)]
        ntf_wostma_digest_p50 = ntf_wostma_digest_sorted[int(0.50 * ntf_wostma_digest_k)]
        ntf_wostma_digest_p90 = ntf_wostma_digest_sorted[int(0.90 * ntf_wostma_digest_k)]
        return {
            "entity": "DigestBatch",
            "metric": "retry_count",
            "p25": ntf_wostma_digest_p25,
            "p50": ntf_wostma_digest_p50,
            "p90": ntf_wostma_digest_p90,
        }

    def filter_digest_batch_above_wostma(self, min_retry_count: float = 18.5) -> List[NotificationsWorkflowStateMachineDigestBatchRecord]:
        """Return DigestBatch records in workflow_state_machine where retry_count_wostma >= threshold."""
        return [r for r in self._ntf_wostma_digest_registry.values() if r.retry_count_wostma >= min_retry_count]

    def export_digest_batch_snapshot_wostma(self) -> str:
        """Serialize DigestBatch workflow_state_machine registry state as JSON snapshot."""
        ntf_wostma_digest_rows = [
            {
                "id": r.digest_batch_id,
                "stage": r.notifications_wostma_stage,
                "retry_count": r.retry_count_wostma,
                "score": r.compute_digest_batch_score_wostma(),
            }
            for r in self._ntf_wostma_digest_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "workflow_state_machine", "entity": "DigestBatch", "rows": ntf_wostma_digest_rows}, indent=2)

@dataclass
class NotificationsWorkflowStateMachineChannelRouteRecord:
    """Finite State Machine Engine record for ChannelRoute in Notifications (NTF)."""
    channel_route_id: str
    notifications_wostma_stage: str = "DELIVERED"
    digest_size_wostma: float = 3.6
    ntf_wostma_channe_tags: List[str] = field(default_factory=lambda: ["NTF", "wostma", "channel_route"])
    ntf_wostma_channe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_channel_route_score_wostma(self, weight: float = 1.47) -> float:
        """Evaluate wostma weighted digest_size score for ChannelRoute."""
        ntf_wostma_channe_raw = (self.digest_size_wostma * weight) + 2.6
        ntf_wostma_channe_clamped = max(1.0, min(161.0, ntf_wostma_channe_raw))
        return round(ntf_wostma_channe_clamped, 4)

    def validate_channel_route_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ChannelRoute workflow_state_machine invariants and digest_size bounds [1.0, 161.0]."""
        ntf_wostma_channe_issues: List[str] = []
        if not self.channel_route_id:
            ntf_wostma_channe_issues.append("NTF-wostma-03: missing channel_route_id")
        if self.digest_size_wostma < 1.0 or self.digest_size_wostma > 161.0:
            ntf_wostma_channe_issues.append(f"NTF-wostma-03: digest_size={self.digest_size_wostma} outside [1.0, 161.0]")
        if self.notifications_wostma_stage not in NTF_WORKFLOW_STATE_MACHINE_STATES:
            ntf_wostma_channe_issues.append(f"NTF-wostma-03: invalid stage {self.notifications_wostma_stage}")
        return len(ntf_wostma_channe_issues) == 0, ntf_wostma_channe_issues


class NotificationsWorkflowStateMachineChannelRouteProcessor:
    """Finite State Machine Engine processor for ChannelRoute within Notifications (NTF)."""

    NTF_CHANNEL_ROUTE_LIMIT = 161
    NTF_CHANNEL_ROUTE_FACTOR = 1.47

    def __init__(self):
        self._ntf_wostma_channe_registry: Dict[str, NotificationsWorkflowStateMachineChannelRouteRecord] = {}
        self._ntf_wostma_channe_audit: List[str] = []

    def upsert_channel_route_wostma(self, rec_id: str, value: float, stage: str = "DELIVERED") -> NotificationsWorkflowStateMachineChannelRouteRecord:
        """Create or update ChannelRoute record with digest_size in workflow_state_machine."""
        ntf_wostma_channe_rec = NotificationsWorkflowStateMachineChannelRouteRecord(
            channel_route_id=rec_id,
            notifications_wostma_stage=stage,
            digest_size_wostma=float(value),
        )
        self._ntf_wostma_channe_registry[rec_id] = ntf_wostma_channe_rec
        self._ntf_wostma_channe_audit.append(f"NTF:wostma:ChannelRoute:{rec_id}={value:.2f}")
        return ntf_wostma_channe_rec

    def audit_channel_route_drift(self, ntf_wostma_channe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ChannelRoute threshold drift and integrity digest."""
        ntf_wostma_channe_breaches = [x for x in ntf_wostma_channe_obs if x < 1.0 or x > 161.0]
        ntf_wostma_channe_digest_src = f"NTF:wostma:ChannelRoute:{len(ntf_wostma_channe_obs)}:{len(ntf_wostma_channe_breaches)}"
        ntf_wostma_channe_digest = hashlib.sha256(ntf_wostma_channe_digest_src.encode("utf-8")).hexdigest()[:16]
        ntf_wostma_channe_ratio = round(len(ntf_wostma_channe_breaches) / float(len(ntf_wostma_channe_obs)), 4) if ntf_wostma_channe_obs else 0.0
        return {
            "entity": "ChannelRoute",
            "total": len(ntf_wostma_channe_obs),
            "breaches": len(ntf_wostma_channe_breaches),
            "breach_ratio": ntf_wostma_channe_ratio,
            "digest": ntf_wostma_channe_digest,
        }

    def filter_channel_route_above_wostma(self, min_digest_size: float = 8.0) -> List[NotificationsWorkflowStateMachineChannelRouteRecord]:
        """Return ChannelRoute records in workflow_state_machine where digest_size_wostma >= threshold."""
        return [r for r in self._ntf_wostma_channe_registry.values() if r.digest_size_wostma >= min_digest_size]

    def export_channel_route_snapshot_wostma(self) -> str:
        """Serialize ChannelRoute workflow_state_machine registry state as JSON snapshot."""
        ntf_wostma_channe_rows = [
            {
                "id": r.channel_route_id,
                "stage": r.notifications_wostma_stage,
                "digest_size": r.digest_size_wostma,
                "score": r.compute_channel_route_score_wostma(),
            }
            for r in self._ntf_wostma_channe_registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "workflow_state_machine", "entity": "ChannelRoute", "rows": ntf_wostma_channe_rows}, indent=2)

@dataclass
class NotificationsWorkflowStateMachineInboxCursorRecord:
    """Finite State Machine Engine record for InboxCursor in Notifications (NTF)."""
    inbox_cursor_id: str
    notifications_wostma_stage: str = "READ"
    open_rate_wostma: float = 12.3
    ntf_wostma_inbox__tags: List[str] = field(default_factory=lambda: ["NTF", "wostma", "inbox_cursor"])
    ntf_wostma_inbox__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inbox_cursor_score_wostma(self, weight: float = 1.64) -> float:
        """Evaluate wostma weighted open_rate score for InboxCursor."""
        ntf_wostma_inbox__raw = (self.open_rate_wostma * weight) + 0.3
        ntf_wostma_inbox__clamped = max(12.0, min(190.0, ntf_wostma_inbox__raw))
        return round(ntf_wostma_inbox__clamped, 4)

    def validate_inbox_cursor_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify InboxCursor workflow_state_machine invariants and open_rate bounds [12.0, 190.0]."""
        ntf_wostma_inbox__issues: List[str] = []
        if not self.inbox_cursor_id:
            ntf_wostma_inbox__issues.append("NTF-wostma-04: missing inbox_cursor_id")
        if self.open_rate_wostma < 12.0 or self.open_rate_wostma > 190.0:
            ntf_wostma_inbox__issues.append(f"NTF-wostma-04: open_rate={self.open_rate_wostma} outside [12.0, 190.0]")
        if self.notifications_wostma_stage not in NTF_WORKFLOW_STATE_MACHINE_STATES:
            ntf_wostma_inbox__issues.append(f"NTF-wostma-04: invalid stage {self.notifications_wostma_stage}")
        return len(ntf_wostma_inbox__issues) == 0, ntf_wostma_inbox__issues


class NotificationsWorkflowStateMachineInboxCursorProcessor:
    """Finite State Machine Engine processor for InboxCursor within Notifications (NTF)."""

    NTF_INBOX_CURSOR_LIMIT = 190
    NTF_INBOX_CURSOR_FACTOR = 1.64

    def __init__(self):
        self._ntf_wostma_inbox__registry: Dict[str, NotificationsWorkflowStateMachineInboxCursorRecord] = {}
        self._ntf_wostma_inbox__audit: List[str] = []

    def upsert_inbox_cursor_wostma(self, rec_id: str, value: float, stage: str = "READ") -> NotificationsWorkflowStateMachineInboxCursorRecord:
        """Create or update InboxCursor record with open_rate in workflow_state_machine."""
        ntf_wostma_inbox__rec = NotificationsWorkflowStateMachineInboxCursorRecord(
            inbox_cursor_id=rec_id,
            notifications_wostma_stage=stage,
            open_rate_wostma=float(value),
        )
        self._ntf_wostma_inbox__registry[rec_id] = ntf_wostma_inbox__rec
        self._ntf_wostma_inbox__audit.append(f"NTF:wostma:InboxCursor:{rec_id}={value:.2f}")
        return ntf_wostma_inbox__rec

    def entropy_inbox_cursor_buckets(self, ntf_wostma_inbox__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for InboxCursor."""
        if not ntf_wostma_inbox__points:
            return {"entity": "InboxCursor", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        ntf_wostma_inbox__lo, ntf_wostma_inbox__hi = min(ntf_wostma_inbox__points), max(ntf_wostma_inbox__points)
        ntf_wostma_inbox__span = (ntf_wostma_inbox__hi - ntf_wostma_inbox__lo) or 1.0
        ntf_wostma_inbox__hist = [0] * bins
        for ntf_wostma_inbox__p in ntf_wostma_inbox__points:
            ntf_wostma_inbox__bi = min(bins - 1, int(((ntf_wostma_inbox__p - ntf_wostma_inbox__lo) / ntf_wostma_inbox__span) * bins))
            ntf_wostma_inbox__hist[ntf_wostma_inbox__bi] += 1
        ntf_wostma_inbox__tot = float(len(ntf_wostma_inbox__points))
        ntf_wostma_inbox__ent = -sum((c / ntf_wostma_inbox__tot) * math.log2(c / ntf_wostma_inbox__tot) for c in ntf_wostma_inbox__hist if c > 0)
        return {
            "entity": "InboxCursor",
            "bins": ntf_wostma_inbox__hist,
            "entropy": round(ntf_wostma_inbox__ent, 4),
        }

    def filter_inbox_cursor_above_wostma(self, min_open_rate: float = 22.5) -> List[NotificationsWorkflowStateMachineInboxCursorRecord]:
        """Return InboxCursor records in workflow_state_machine where open_rate_wostma >= threshold."""
        return [r for r in self._ntf_wostma_inbox__registry.values() if r.open_rate_wostma >= min_open_rate]

    def export_inbox_cursor_snapshot_wostma(self) -> str:
        """Serialize InboxCursor workflow_state_machine registry state as JSON snapshot."""
        ntf_wostma_inbox__rows = [
            {
                "id": r.inbox_cursor_id,
                "stage": r.notifications_wostma_stage,
                "open_rate": r.open_rate_wostma,
                "score": r.compute_inbox_cursor_score_wostma(),
            }
            for r in self._ntf_wostma_inbox__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "workflow_state_machine", "entity": "InboxCursor", "rows": ntf_wostma_inbox__rows}, indent=2)

@dataclass
class NotificationsWorkflowStateMachineQuietWindowRecord:
    """Finite State Machine Engine record for QuietWindow in Notifications (NTF)."""
    quiet_window_id: str
    notifications_wostma_stage: str = "QUEUED"
    delivery_ms_wostma: float = 25.7
    ntf_wostma_quiet__tags: List[str] = field(default_factory=lambda: ["NTF", "wostma", "quiet_window"])
    ntf_wostma_quiet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quiet_window_score_wostma(self, weight: float = 1.81) -> float:
        """Evaluate wostma weighted delivery_ms score for QuietWindow."""
        ntf_wostma_quiet__raw = (self.delivery_ms_wostma * weight) + 2.7
        ntf_wostma_quiet__clamped = max(23.0, min(69.0, ntf_wostma_quiet__raw))
        return round(ntf_wostma_quiet__clamped, 4)

    def validate_quiet_window_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify QuietWindow workflow_state_machine invariants and delivery_ms bounds [23.0, 69.0]."""
        ntf_wostma_quiet__issues: List[str] = []
        if not self.quiet_window_id:
            ntf_wostma_quiet__issues.append("NTF-wostma-05: missing quiet_window_id")
        if self.delivery_ms_wostma < 23.0 or self.delivery_ms_wostma > 69.0:
            ntf_wostma_quiet__issues.append(f"NTF-wostma-05: delivery_ms={self.delivery_ms_wostma} outside [23.0, 69.0]")
        if self.notifications_wostma_stage not in NTF_WORKFLOW_STATE_MACHINE_STATES:
            ntf_wostma_quiet__issues.append(f"NTF-wostma-05: invalid stage {self.notifications_wostma_stage}")
        return len(ntf_wostma_quiet__issues) == 0, ntf_wostma_quiet__issues


class NotificationsWorkflowStateMachineQuietWindowProcessor:
    """Finite State Machine Engine processor for QuietWindow within Notifications (NTF)."""

    NTF_QUIET_WINDOW_LIMIT = 69
    NTF_QUIET_WINDOW_FACTOR = 1.81

    def __init__(self):
        self._ntf_wostma_quiet__registry: Dict[str, NotificationsWorkflowStateMachineQuietWindowRecord] = {}
        self._ntf_wostma_quiet__audit: List[str] = []

    def upsert_quiet_window_wostma(self, rec_id: str, value: float, stage: str = "QUEUED") -> NotificationsWorkflowStateMachineQuietWindowRecord:
        """Create or update QuietWindow record with delivery_ms in workflow_state_machine."""
        ntf_wostma_quiet__rec = NotificationsWorkflowStateMachineQuietWindowRecord(
            quiet_window_id=rec_id,
            notifications_wostma_stage=stage,
            delivery_ms_wostma=float(value),
        )
        self._ntf_wostma_quiet__registry[rec_id] = ntf_wostma_quiet__rec
        self._ntf_wostma_quiet__audit.append(f"NTF:wostma:QuietWindow:{rec_id}={value:.2f}")
        return ntf_wostma_quiet__rec

    def evaluate_quiet_window_cohort(self, ntf_wostma_quiet__samples: List[float]) -> Dict[str, Any]:
        """Compute QuietWindow cohort dispersion and z-score outlier count."""
        if not ntf_wostma_quiet__samples:
            return {"entity": "QuietWindow", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        ntf_wostma_quiet__scaled = [round((v * self.NTF_QUIET_WINDOW_FACTOR) + 2.7, 4) for v in ntf_wostma_quiet__samples]
        ntf_wostma_quiet__n = len(ntf_wostma_quiet__scaled)
        ntf_wostma_quiet__mean = sum(ntf_wostma_quiet__scaled) / float(ntf_wostma_quiet__n)
        ntf_wostma_quiet__var = sum((x - ntf_wostma_quiet__mean) ** 2 for x in ntf_wostma_quiet__scaled) / float(ntf_wostma_quiet__n)
        ntf_wostma_quiet__std = math.sqrt(ntf_wostma_quiet__var) or 1e-6
        ntf_wostma_quiet__outliers = sum(1 for x in ntf_wostma_quiet__scaled if abs(x - ntf_wostma_quiet__mean) > 2.0 * ntf_wostma_quiet__std)
        return {
            "entity": "QuietWindow",
            "metric": "delivery_ms",
            "count": ntf_wostma_quiet__n,
            "mean": round(ntf_wostma_quiet__mean, 4),
            "std_dev": round(ntf_wostma_quiet__std, 4),
            "outliers": ntf_wostma_quiet__outliers,
        }

    def filter_quiet_window_above_wostma(self, min_delivery_ms: float = 37.0) -> List[NotificationsWorkflowStateMachineQuietWindowRecord]:
        """Return QuietWindow records in workflow_state_machine where delivery_ms_wostma >= threshold."""
        return [r for r in self._ntf_wostma_quiet__registry.values() if r.delivery_ms_wostma >= min_delivery_ms]

    def export_quiet_window_snapshot_wostma(self) -> str:
        """Serialize QuietWindow workflow_state_machine registry state as JSON snapshot."""
        ntf_wostma_quiet__rows = [
            {
                "id": r.quiet_window_id,
                "stage": r.notifications_wostma_stage,
                "delivery_ms": r.delivery_ms_wostma,
                "score": r.compute_quiet_window_score_wostma(),
            }
            for r in self._ntf_wostma_quiet__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "workflow_state_machine", "entity": "QuietWindow", "rows": ntf_wostma_quiet__rows}, indent=2)

@dataclass
class NotificationsWorkflowStateMachineRetryBackoffRecord:
    """Finite State Machine Engine record for RetryBackoff in Notifications (NTF)."""
    retry_backoff_id: str
    notifications_wostma_stage: str = "DISPATCHED"
    retry_count_wostma: float = 9.4
    ntf_wostma_retry__tags: List[str] = field(default_factory=lambda: ["NTF", "wostma", "retry_backoff"])
    ntf_wostma_retry__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retry_backoff_score_wostma(self, weight: float = 1.13) -> float:
        """Evaluate wostma weighted retry_count score for RetryBackoff."""
        ntf_wostma_retry__raw = (self.retry_count_wostma * weight) + 0.4
        ntf_wostma_retry__clamped = max(9.0, min(98.0, ntf_wostma_retry__raw))
        return round(ntf_wostma_retry__clamped, 4)

    def validate_retry_backoff_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RetryBackoff workflow_state_machine invariants and retry_count bounds [9.0, 98.0]."""
        ntf_wostma_retry__issues: List[str] = []
        if not self.retry_backoff_id:
            ntf_wostma_retry__issues.append("NTF-wostma-06: missing retry_backoff_id")
        if self.retry_count_wostma < 9.0 or self.retry_count_wostma > 98.0:
            ntf_wostma_retry__issues.append(f"NTF-wostma-06: retry_count={self.retry_count_wostma} outside [9.0, 98.0]")
        if self.notifications_wostma_stage not in NTF_WORKFLOW_STATE_MACHINE_STATES:
            ntf_wostma_retry__issues.append(f"NTF-wostma-06: invalid stage {self.notifications_wostma_stage}")
        return len(ntf_wostma_retry__issues) == 0, ntf_wostma_retry__issues


class NotificationsWorkflowStateMachineRetryBackoffProcessor:
    """Finite State Machine Engine processor for RetryBackoff within Notifications (NTF)."""

    NTF_RETRY_BACKOFF_LIMIT = 98
    NTF_RETRY_BACKOFF_FACTOR = 1.13

    def __init__(self):
        self._ntf_wostma_retry__registry: Dict[str, NotificationsWorkflowStateMachineRetryBackoffRecord] = {}
        self._ntf_wostma_retry__audit: List[str] = []

    def upsert_retry_backoff_wostma(self, rec_id: str, value: float, stage: str = "DISPATCHED") -> NotificationsWorkflowStateMachineRetryBackoffRecord:
        """Create or update RetryBackoff record with retry_count in workflow_state_machine."""
        ntf_wostma_retry__rec = NotificationsWorkflowStateMachineRetryBackoffRecord(
            retry_backoff_id=rec_id,
            notifications_wostma_stage=stage,
            retry_count_wostma=float(value),
        )
        self._ntf_wostma_retry__registry[rec_id] = ntf_wostma_retry__rec
        self._ntf_wostma_retry__audit.append(f"NTF:wostma:RetryBackoff:{rec_id}={value:.2f}")
        return ntf_wostma_retry__rec

    def smooth_retry_backoff_series(self, ntf_wostma_retry__series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over RetryBackoff retry_count time series."""
        if not ntf_wostma_retry__series:
            return {"entity": "RetryBackoff", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        ntf_wostma_retry__ema = ntf_wostma_retry__series[0] * self.NTF_RETRY_BACKOFF_FACTOR
        ntf_wostma_retry__prev = ntf_wostma_retry__ema
        for ntf_wostma_retry__pt in ntf_wostma_retry__series[1:]:
            ntf_wostma_retry__prev = ntf_wostma_retry__ema
            ntf_wostma_retry__adj = (ntf_wostma_retry__pt * self.NTF_RETRY_BACKOFF_FACTOR) + 0.4
            ntf_wostma_retry__ema = (alpha * ntf_wostma_retry__adj) + ((1.0 - alpha) * ntf_wostma_retry__ema)
        return {
            "entity": "RetryBackoff",
            "metric": "retry_count",
            "ema": round(ntf_wostma_retry__ema, 4),
            "slope": round(ntf_wostma_retry__ema - ntf_wostma_retry__prev, 4),
        }

    def filter_retry_backoff_above_wostma(self, min_retry_count: float = 26.5) -> List[NotificationsWorkflowStateMachineRetryBackoffRecord]:
        """Return RetryBackoff records in workflow_state_machine where retry_count_wostma >= threshold."""
        return [r for r in self._ntf_wostma_retry__registry.values() if r.retry_count_wostma >= min_retry_count]

    def export_retry_backoff_snapshot_wostma(self) -> str:
        """Serialize RetryBackoff workflow_state_machine registry state as JSON snapshot."""
        ntf_wostma_retry__rows = [
            {
                "id": r.retry_backoff_id,
                "stage": r.notifications_wostma_stage,
                "retry_count": r.retry_count_wostma,
                "score": r.compute_retry_backoff_score_wostma(),
            }
            for r in self._ntf_wostma_retry__registry.values()
        ]
        return json.dumps({"domain": "notifications", "module": "workflow_state_machine", "entity": "RetryBackoff", "rows": ntf_wostma_retry__rows}, indent=2)
