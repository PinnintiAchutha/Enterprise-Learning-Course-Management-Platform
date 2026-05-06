"""Enterprise LMS Authentication: Domain Event Bus Subscriber.

Domain Code: AUT | Module: authentication.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for SessionTicket, LockoutCounter, and PortalBoundary.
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

AUT_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
AUT_EVENT_BUS_SUBSCRIBER_SEED = 152
AUT_EVENT_BUS_SUBSCRIBER_STATES = ('ISSUED', 'AUTHENTICATED', 'CHALLENGED', 'REVOKED')
AUT_EVENT_BUS_SUBSCRIBER_METRICS = ('attempt_rate', 'lockout_score', 'token_ttl', 'entropy_bits')


@dataclass
class AuthenticationEventBusSubscriberDescriptor:
    """Typed descriptor for Authentication SessionTicket (AUT)."""
    authentication_uid: str = field(default_factory=lambda: f"AUT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionTicket"
    lifecycle_state: str = "ISSUED"
    attempt_rate: float = 0.27
    lockout_score: float = 1.1
    token_ttl: float = 72.0
    entropy_bits: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["authentication", "aut", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aut(self) -> str:
        """Generate deterministic SHA-256 signature for SessionTicket."""
        raw_str = f"{self.authentication_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.attempt_rate:.4f}|aut_event_bus_subscriber_152"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_aut_map(self) -> Dict[str, Any]:
        """Convert SessionTicket descriptor to canonical dictionary."""
        return {
            "authentication_uid": self.authentication_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "attempt_rate": self.attempt_rate,
            "lockout_score": self.lockout_score,
            "token_ttl": self.token_ttl,
            "entropy_bits": self.entropy_bits,
            "signature": self.signature_aut(),
        }

class AuthenticationEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Authentication (AUT)."""

    def __init__(self, capacity: int = 252):
        self.capacity = capacity
        self._authentication_event_bus_subscriber_items: Dict[str, AuthenticationEventBusSubscriberDescriptor] = {}
        self._authentication_event_bus_subscriber_events: List[str] = []

    def register_session_ticket_aut(self, item: AuthenticationEventBusSubscriberDescriptor) -> AuthenticationEventBusSubscriberDescriptor:
        """Register SessionTicket descriptor inside Authentication event_bus_subscriber."""
        uid = item.authentication_uid
        self._authentication_event_bus_subscriber_items[uid] = item
        self._authentication_event_bus_subscriber_events.append(f"AUT:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_lockout_counter_aut(self) -> Dict[str, Any]:
        """Summarize attempt_rate and lockout_score across registered LockoutCounter records."""
        items = list(self._authentication_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "authentication", "archetype": "event_bus_subscriber", "count": 0, "attempt_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "attempt_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lockout_score", 0.0) for it in items) / len(items)
        return {
            "domain": "authentication",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "attempt_rate_avg": round(avg_m0, 4),
            "lockout_score_avg": round(avg_m1, 4),
        }

@dataclass
class AuthenticationEventBusSubscriberSessionTicketRecord:
    """Domain Event Bus Subscriber record for SessionTicket in Authentication (AUT)."""
    session_ticket_id: str
    authentication_evbusu_stage: str = "ISSUED"
    attempt_rate_evbusu: float = 6.3
    aut_evbusu_sessio_tags: List[str] = field(default_factory=lambda: ["AUT", "evbusu", "session_ticket"])
    aut_evbusu_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_ticket_score_evbusu(self, weight: float = 1.67) -> float:
        """Evaluate evbusu weighted attempt_rate score for SessionTicket."""
        aut_evbusu_sessio_raw = (self.attempt_rate_evbusu * weight) + 3.3
        aut_evbusu_sessio_clamped = max(3.0, min(52.0, aut_evbusu_sessio_raw))
        return round(aut_evbusu_sessio_clamped, 4)

    def validate_session_ticket_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SessionTicket event_bus_subscriber invariants and attempt_rate bounds [3.0, 52.0]."""
        aut_evbusu_sessio_issues: List[str] = []
        if not self.session_ticket_id:
            aut_evbusu_sessio_issues.append("AUT-evbusu-01: missing session_ticket_id")
        if self.attempt_rate_evbusu < 3.0 or self.attempt_rate_evbusu > 52.0:
            aut_evbusu_sessio_issues.append(f"AUT-evbusu-01: attempt_rate={self.attempt_rate_evbusu} outside [3.0, 52.0]")
        if self.authentication_evbusu_stage not in AUT_EVENT_BUS_SUBSCRIBER_STATES:
            aut_evbusu_sessio_issues.append(f"AUT-evbusu-01: invalid stage {self.authentication_evbusu_stage}")
        return len(aut_evbusu_sessio_issues) == 0, aut_evbusu_sessio_issues


class AuthenticationEventBusSubscriberSessionTicketProcessor:
    """Domain Event Bus Subscriber processor for SessionTicket within Authentication (AUT)."""

    AUT_SESSION_TICKET_LIMIT = 52
    AUT_SESSION_TICKET_FACTOR = 1.67

    def __init__(self):
        self._aut_evbusu_sessio_registry: Dict[str, AuthenticationEventBusSubscriberSessionTicketRecord] = {}
        self._aut_evbusu_sessio_audit: List[str] = []

    def upsert_session_ticket_evbusu(self, rec_id: str, value: float, stage: str = "ISSUED") -> AuthenticationEventBusSubscriberSessionTicketRecord:
        """Create or update SessionTicket record with attempt_rate in event_bus_subscriber."""
        aut_evbusu_sessio_rec = AuthenticationEventBusSubscriberSessionTicketRecord(
            session_ticket_id=rec_id,
            authentication_evbusu_stage=stage,
            attempt_rate_evbusu=float(value),
        )
        self._aut_evbusu_sessio_registry[rec_id] = aut_evbusu_sessio_rec
        self._aut_evbusu_sessio_audit.append(f"AUT:evbusu:SessionTicket:{rec_id}={value:.2f}")
        return aut_evbusu_sessio_rec

    def audit_session_ticket_drift(self, aut_evbusu_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionTicket threshold drift and integrity digest."""
        aut_evbusu_sessio_breaches = [x for x in aut_evbusu_sessio_obs if x < 3.0 or x > 52.0]
        aut_evbusu_sessio_digest_src = f"AUT:evbusu:SessionTicket:{len(aut_evbusu_sessio_obs)}:{len(aut_evbusu_sessio_breaches)}"
        aut_evbusu_sessio_digest = hashlib.sha256(aut_evbusu_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        aut_evbusu_sessio_ratio = round(len(aut_evbusu_sessio_breaches) / float(len(aut_evbusu_sessio_obs)), 4) if aut_evbusu_sessio_obs else 0.0
        return {
            "entity": "SessionTicket",
            "total": len(aut_evbusu_sessio_obs),
            "breaches": len(aut_evbusu_sessio_breaches),
            "breach_ratio": aut_evbusu_sessio_ratio,
            "digest": aut_evbusu_sessio_digest,
        }

    def filter_session_ticket_above_evbusu(self, min_attempt_rate: float = 3.0) -> List[AuthenticationEventBusSubscriberSessionTicketRecord]:
        """Return SessionTicket records in event_bus_subscriber where attempt_rate_evbusu >= threshold."""
        return [r for r in self._aut_evbusu_sessio_registry.values() if r.attempt_rate_evbusu >= min_attempt_rate]

    def export_session_ticket_snapshot_evbusu(self) -> str:
        """Serialize SessionTicket event_bus_subscriber registry state as JSON snapshot."""
        aut_evbusu_sessio_rows = [
            {
                "id": r.session_ticket_id,
                "stage": r.authentication_evbusu_stage,
                "attempt_rate": r.attempt_rate_evbusu,
                "score": r.compute_session_ticket_score_evbusu(),
            }
            for r in self._aut_evbusu_sessio_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "event_bus_subscriber", "entity": "SessionTicket", "rows": aut_evbusu_sessio_rows}, indent=2)

@dataclass
class AuthenticationEventBusSubscriberLockoutCounterRecord:
    """Domain Event Bus Subscriber record for LockoutCounter in Authentication (AUT)."""
    lockout_counter_id: str
    authentication_evbusu_stage: str = "AUTHENTICATED"
    lockout_score_evbusu: float = 18.4
    aut_evbusu_lockou_tags: List[str] = field(default_factory=lambda: ["AUT", "evbusu", "lockout_counter"])
    aut_evbusu_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_counter_score_evbusu(self, weight: float = 1.84) -> float:
        """Evaluate evbusu weighted lockout_score score for LockoutCounter."""
        aut_evbusu_lockou_raw = (self.lockout_score_evbusu * weight) + 4.4
        aut_evbusu_lockou_clamped = max(14.0, min(81.0, aut_evbusu_lockou_raw))
        return round(aut_evbusu_lockou_clamped, 4)

    def validate_lockout_counter_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LockoutCounter event_bus_subscriber invariants and lockout_score bounds [14.0, 81.0]."""
        aut_evbusu_lockou_issues: List[str] = []
        if not self.lockout_counter_id:
            aut_evbusu_lockou_issues.append("AUT-evbusu-02: missing lockout_counter_id")
        if self.lockout_score_evbusu < 14.0 or self.lockout_score_evbusu > 81.0:
            aut_evbusu_lockou_issues.append(f"AUT-evbusu-02: lockout_score={self.lockout_score_evbusu} outside [14.0, 81.0]")
        if self.authentication_evbusu_stage not in AUT_EVENT_BUS_SUBSCRIBER_STATES:
            aut_evbusu_lockou_issues.append(f"AUT-evbusu-02: invalid stage {self.authentication_evbusu_stage}")
        return len(aut_evbusu_lockou_issues) == 0, aut_evbusu_lockou_issues


class AuthenticationEventBusSubscriberLockoutCounterProcessor:
    """Domain Event Bus Subscriber processor for LockoutCounter within Authentication (AUT)."""

    AUT_LOCKOUT_COUNTER_LIMIT = 81
    AUT_LOCKOUT_COUNTER_FACTOR = 1.84

    def __init__(self):
        self._aut_evbusu_lockou_registry: Dict[str, AuthenticationEventBusSubscriberLockoutCounterRecord] = {}
        self._aut_evbusu_lockou_audit: List[str] = []

    def upsert_lockout_counter_evbusu(self, rec_id: str, value: float, stage: str = "AUTHENTICATED") -> AuthenticationEventBusSubscriberLockoutCounterRecord:
        """Create or update LockoutCounter record with lockout_score in event_bus_subscriber."""
        aut_evbusu_lockou_rec = AuthenticationEventBusSubscriberLockoutCounterRecord(
            lockout_counter_id=rec_id,
            authentication_evbusu_stage=stage,
            lockout_score_evbusu=float(value),
        )
        self._aut_evbusu_lockou_registry[rec_id] = aut_evbusu_lockou_rec
        self._aut_evbusu_lockou_audit.append(f"AUT:evbusu:LockoutCounter:{rec_id}={value:.2f}")
        return aut_evbusu_lockou_rec

    def entropy_lockout_counter_buckets(self, aut_evbusu_lockou_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LockoutCounter."""
        if not aut_evbusu_lockou_points:
            return {"entity": "LockoutCounter", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        aut_evbusu_lockou_lo, aut_evbusu_lockou_hi = min(aut_evbusu_lockou_points), max(aut_evbusu_lockou_points)
        aut_evbusu_lockou_span = (aut_evbusu_lockou_hi - aut_evbusu_lockou_lo) or 1.0
        aut_evbusu_lockou_hist = [0] * bins
        for aut_evbusu_lockou_p in aut_evbusu_lockou_points:
            aut_evbusu_lockou_bi = min(bins - 1, int(((aut_evbusu_lockou_p - aut_evbusu_lockou_lo) / aut_evbusu_lockou_span) * bins))
            aut_evbusu_lockou_hist[aut_evbusu_lockou_bi] += 1
        aut_evbusu_lockou_tot = float(len(aut_evbusu_lockou_points))
        aut_evbusu_lockou_ent = -sum((c / aut_evbusu_lockou_tot) * math.log2(c / aut_evbusu_lockou_tot) for c in aut_evbusu_lockou_hist if c > 0)
        return {
            "entity": "LockoutCounter",
            "bins": aut_evbusu_lockou_hist,
            "entropy": round(aut_evbusu_lockou_ent, 4),
        }

    def filter_lockout_counter_above_evbusu(self, min_lockout_score: float = 17.5) -> List[AuthenticationEventBusSubscriberLockoutCounterRecord]:
        """Return LockoutCounter records in event_bus_subscriber where lockout_score_evbusu >= threshold."""
        return [r for r in self._aut_evbusu_lockou_registry.values() if r.lockout_score_evbusu >= min_lockout_score]

    def export_lockout_counter_snapshot_evbusu(self) -> str:
        """Serialize LockoutCounter event_bus_subscriber registry state as JSON snapshot."""
        aut_evbusu_lockou_rows = [
            {
                "id": r.lockout_counter_id,
                "stage": r.authentication_evbusu_stage,
                "lockout_score": r.lockout_score_evbusu,
                "score": r.compute_lockout_counter_score_evbusu(),
            }
            for r in self._aut_evbusu_lockou_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "event_bus_subscriber", "entity": "LockoutCounter", "rows": aut_evbusu_lockou_rows}, indent=2)

@dataclass
class AuthenticationEventBusSubscriberPortalBoundaryRecord:
    """Domain Event Bus Subscriber record for PortalBoundary in Authentication (AUT)."""
    portal_boundary_id: str
    authentication_evbusu_stage: str = "CHALLENGED"
    token_ttl_evbusu: float = 25.8
    aut_evbusu_portal_tags: List[str] = field(default_factory=lambda: ["AUT", "evbusu", "portal_boundary"])
    aut_evbusu_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_boundary_score_evbusu(self, weight: float = 1.16) -> float:
        """Evaluate evbusu weighted token_ttl score for PortalBoundary."""
        aut_evbusu_portal_raw = (self.token_ttl_evbusu * weight) + 0.8
        aut_evbusu_portal_clamped = max(25.0, min(110.0, aut_evbusu_portal_raw))
        return round(aut_evbusu_portal_clamped, 4)

    def validate_portal_boundary_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PortalBoundary event_bus_subscriber invariants and token_ttl bounds [25.0, 110.0]."""
        aut_evbusu_portal_issues: List[str] = []
        if not self.portal_boundary_id:
            aut_evbusu_portal_issues.append("AUT-evbusu-03: missing portal_boundary_id")
        if self.token_ttl_evbusu < 25.0 or self.token_ttl_evbusu > 110.0:
            aut_evbusu_portal_issues.append(f"AUT-evbusu-03: token_ttl={self.token_ttl_evbusu} outside [25.0, 110.0]")
        if self.authentication_evbusu_stage not in AUT_EVENT_BUS_SUBSCRIBER_STATES:
            aut_evbusu_portal_issues.append(f"AUT-evbusu-03: invalid stage {self.authentication_evbusu_stage}")
        return len(aut_evbusu_portal_issues) == 0, aut_evbusu_portal_issues


class AuthenticationEventBusSubscriberPortalBoundaryProcessor:
    """Domain Event Bus Subscriber processor for PortalBoundary within Authentication (AUT)."""

    AUT_PORTAL_BOUNDARY_LIMIT = 110
    AUT_PORTAL_BOUNDARY_FACTOR = 1.16

    def __init__(self):
        self._aut_evbusu_portal_registry: Dict[str, AuthenticationEventBusSubscriberPortalBoundaryRecord] = {}
        self._aut_evbusu_portal_audit: List[str] = []

    def upsert_portal_boundary_evbusu(self, rec_id: str, value: float, stage: str = "CHALLENGED") -> AuthenticationEventBusSubscriberPortalBoundaryRecord:
        """Create or update PortalBoundary record with token_ttl in event_bus_subscriber."""
        aut_evbusu_portal_rec = AuthenticationEventBusSubscriberPortalBoundaryRecord(
            portal_boundary_id=rec_id,
            authentication_evbusu_stage=stage,
            token_ttl_evbusu=float(value),
        )
        self._aut_evbusu_portal_registry[rec_id] = aut_evbusu_portal_rec
        self._aut_evbusu_portal_audit.append(f"AUT:evbusu:PortalBoundary:{rec_id}={value:.2f}")
        return aut_evbusu_portal_rec

    def evaluate_portal_boundary_cohort(self, aut_evbusu_portal_samples: List[float]) -> Dict[str, Any]:
        """Compute PortalBoundary cohort dispersion and z-score outlier count."""
        if not aut_evbusu_portal_samples:
            return {"entity": "PortalBoundary", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        aut_evbusu_portal_scaled = [round((v * self.AUT_PORTAL_BOUNDARY_FACTOR) + 0.8, 4) for v in aut_evbusu_portal_samples]
        aut_evbusu_portal_n = len(aut_evbusu_portal_scaled)
        aut_evbusu_portal_mean = sum(aut_evbusu_portal_scaled) / float(aut_evbusu_portal_n)
        aut_evbusu_portal_var = sum((x - aut_evbusu_portal_mean) ** 2 for x in aut_evbusu_portal_scaled) / float(aut_evbusu_portal_n)
        aut_evbusu_portal_std = math.sqrt(aut_evbusu_portal_var) or 1e-6
        aut_evbusu_portal_outliers = sum(1 for x in aut_evbusu_portal_scaled if abs(x - aut_evbusu_portal_mean) > 2.0 * aut_evbusu_portal_std)
        return {
            "entity": "PortalBoundary",
            "metric": "token_ttl",
            "count": aut_evbusu_portal_n,
            "mean": round(aut_evbusu_portal_mean, 4),
            "std_dev": round(aut_evbusu_portal_std, 4),
            "outliers": aut_evbusu_portal_outliers,
        }

    def filter_portal_boundary_above_evbusu(self, min_token_ttl: float = 32.0) -> List[AuthenticationEventBusSubscriberPortalBoundaryRecord]:
        """Return PortalBoundary records in event_bus_subscriber where token_ttl_evbusu >= threshold."""
        return [r for r in self._aut_evbusu_portal_registry.values() if r.token_ttl_evbusu >= min_token_ttl]

    def export_portal_boundary_snapshot_evbusu(self) -> str:
        """Serialize PortalBoundary event_bus_subscriber registry state as JSON snapshot."""
        aut_evbusu_portal_rows = [
            {
                "id": r.portal_boundary_id,
                "stage": r.authentication_evbusu_stage,
                "token_ttl": r.token_ttl_evbusu,
                "score": r.compute_portal_boundary_score_evbusu(),
            }
            for r in self._aut_evbusu_portal_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "event_bus_subscriber", "entity": "PortalBoundary", "rows": aut_evbusu_portal_rows}, indent=2)

@dataclass
class AuthenticationEventBusSubscriberCredentialSaltRecord:
    """Domain Event Bus Subscriber record for CredentialSalt in Authentication (AUT)."""
    credential_salt_id: str
    authentication_evbusu_stage: str = "REVOKED"
    entropy_bits_evbusu: float = 12.9
    aut_evbusu_creden_tags: List[str] = field(default_factory=lambda: ["AUT", "evbusu", "credential_salt"])
    aut_evbusu_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_salt_score_evbusu(self, weight: float = 1.33) -> float:
        """Evaluate evbusu weighted entropy_bits score for CredentialSalt."""
        aut_evbusu_creden_raw = (self.entropy_bits_evbusu * weight) + 1.9
        aut_evbusu_creden_clamped = max(11.0, min(139.0, aut_evbusu_creden_raw))
        return round(aut_evbusu_creden_clamped, 4)

    def validate_credential_salt_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CredentialSalt event_bus_subscriber invariants and entropy_bits bounds [11.0, 139.0]."""
        aut_evbusu_creden_issues: List[str] = []
        if not self.credential_salt_id:
            aut_evbusu_creden_issues.append("AUT-evbusu-04: missing credential_salt_id")
        if self.entropy_bits_evbusu < 11.0 or self.entropy_bits_evbusu > 139.0:
            aut_evbusu_creden_issues.append(f"AUT-evbusu-04: entropy_bits={self.entropy_bits_evbusu} outside [11.0, 139.0]")
        if self.authentication_evbusu_stage not in AUT_EVENT_BUS_SUBSCRIBER_STATES:
            aut_evbusu_creden_issues.append(f"AUT-evbusu-04: invalid stage {self.authentication_evbusu_stage}")
        return len(aut_evbusu_creden_issues) == 0, aut_evbusu_creden_issues


class AuthenticationEventBusSubscriberCredentialSaltProcessor:
    """Domain Event Bus Subscriber processor for CredentialSalt within Authentication (AUT)."""

    AUT_CREDENTIAL_SALT_LIMIT = 139
    AUT_CREDENTIAL_SALT_FACTOR = 1.33

    def __init__(self):
        self._aut_evbusu_creden_registry: Dict[str, AuthenticationEventBusSubscriberCredentialSaltRecord] = {}
        self._aut_evbusu_creden_audit: List[str] = []

    def upsert_credential_salt_evbusu(self, rec_id: str, value: float, stage: str = "REVOKED") -> AuthenticationEventBusSubscriberCredentialSaltRecord:
        """Create or update CredentialSalt record with entropy_bits in event_bus_subscriber."""
        aut_evbusu_creden_rec = AuthenticationEventBusSubscriberCredentialSaltRecord(
            credential_salt_id=rec_id,
            authentication_evbusu_stage=stage,
            entropy_bits_evbusu=float(value),
        )
        self._aut_evbusu_creden_registry[rec_id] = aut_evbusu_creden_rec
        self._aut_evbusu_creden_audit.append(f"AUT:evbusu:CredentialSalt:{rec_id}={value:.2f}")
        return aut_evbusu_creden_rec

    def smooth_credential_salt_series(self, aut_evbusu_creden_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over CredentialSalt entropy_bits time series."""
        if not aut_evbusu_creden_series:
            return {"entity": "CredentialSalt", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        aut_evbusu_creden_ema = aut_evbusu_creden_series[0] * self.AUT_CREDENTIAL_SALT_FACTOR
        aut_evbusu_creden_prev = aut_evbusu_creden_ema
        for aut_evbusu_creden_pt in aut_evbusu_creden_series[1:]:
            aut_evbusu_creden_prev = aut_evbusu_creden_ema
            aut_evbusu_creden_adj = (aut_evbusu_creden_pt * self.AUT_CREDENTIAL_SALT_FACTOR) + 1.9
            aut_evbusu_creden_ema = (alpha * aut_evbusu_creden_adj) + ((1.0 - alpha) * aut_evbusu_creden_ema)
        return {
            "entity": "CredentialSalt",
            "metric": "entropy_bits",
            "ema": round(aut_evbusu_creden_ema, 4),
            "slope": round(aut_evbusu_creden_ema - aut_evbusu_creden_prev, 4),
        }

    def filter_credential_salt_above_evbusu(self, min_entropy_bits: float = 21.5) -> List[AuthenticationEventBusSubscriberCredentialSaltRecord]:
        """Return CredentialSalt records in event_bus_subscriber where entropy_bits_evbusu >= threshold."""
        return [r for r in self._aut_evbusu_creden_registry.values() if r.entropy_bits_evbusu >= min_entropy_bits]

    def export_credential_salt_snapshot_evbusu(self) -> str:
        """Serialize CredentialSalt event_bus_subscriber registry state as JSON snapshot."""
        aut_evbusu_creden_rows = [
            {
                "id": r.credential_salt_id,
                "stage": r.authentication_evbusu_stage,
                "entropy_bits": r.entropy_bits_evbusu,
                "score": r.compute_credential_salt_score_evbusu(),
            }
            for r in self._aut_evbusu_creden_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "event_bus_subscriber", "entity": "CredentialSalt", "rows": aut_evbusu_creden_rows}, indent=2)

@dataclass
class AuthenticationEventBusSubscriberTokenRevocationRecord:
    """Domain Event Bus Subscriber record for TokenRevocation in Authentication (AUT)."""
    token_revocation_id: str
    authentication_evbusu_stage: str = "ISSUED"
    attempt_rate_evbusu: float = 25.0
    aut_evbusu_token__tags: List[str] = field(default_factory=lambda: ["AUT", "evbusu", "token_revocation"])
    aut_evbusu_token__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_token_revocation_score_evbusu(self, weight: float = 1.5) -> float:
        """Evaluate evbusu weighted attempt_rate score for TokenRevocation."""
        aut_evbusu_token__raw = (self.attempt_rate_evbusu * weight) + 3.0
        aut_evbusu_token__clamped = max(22.0, min(168.0, aut_evbusu_token__raw))
        return round(aut_evbusu_token__clamped, 4)

    def validate_token_revocation_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TokenRevocation event_bus_subscriber invariants and attempt_rate bounds [22.0, 168.0]."""
        aut_evbusu_token__issues: List[str] = []
        if not self.token_revocation_id:
            aut_evbusu_token__issues.append("AUT-evbusu-05: missing token_revocation_id")
        if self.attempt_rate_evbusu < 22.0 or self.attempt_rate_evbusu > 168.0:
            aut_evbusu_token__issues.append(f"AUT-evbusu-05: attempt_rate={self.attempt_rate_evbusu} outside [22.0, 168.0]")
        if self.authentication_evbusu_stage not in AUT_EVENT_BUS_SUBSCRIBER_STATES:
            aut_evbusu_token__issues.append(f"AUT-evbusu-05: invalid stage {self.authentication_evbusu_stage}")
        return len(aut_evbusu_token__issues) == 0, aut_evbusu_token__issues


class AuthenticationEventBusSubscriberTokenRevocationProcessor:
    """Domain Event Bus Subscriber processor for TokenRevocation within Authentication (AUT)."""

    AUT_TOKEN_REVOCATION_LIMIT = 168
    AUT_TOKEN_REVOCATION_FACTOR = 1.5

    def __init__(self):
        self._aut_evbusu_token__registry: Dict[str, AuthenticationEventBusSubscriberTokenRevocationRecord] = {}
        self._aut_evbusu_token__audit: List[str] = []

    def upsert_token_revocation_evbusu(self, rec_id: str, value: float, stage: str = "ISSUED") -> AuthenticationEventBusSubscriberTokenRevocationRecord:
        """Create or update TokenRevocation record with attempt_rate in event_bus_subscriber."""
        aut_evbusu_token__rec = AuthenticationEventBusSubscriberTokenRevocationRecord(
            token_revocation_id=rec_id,
            authentication_evbusu_stage=stage,
            attempt_rate_evbusu=float(value),
        )
        self._aut_evbusu_token__registry[rec_id] = aut_evbusu_token__rec
        self._aut_evbusu_token__audit.append(f"AUT:evbusu:TokenRevocation:{rec_id}={value:.2f}")
        return aut_evbusu_token__rec

    def quantiles_token_revocation_band(self, aut_evbusu_token__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TokenRevocation attempt_rate."""
        if not aut_evbusu_token__values:
            return {"entity": "TokenRevocation", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aut_evbusu_token__sorted = sorted(round(v * self.AUT_TOKEN_REVOCATION_FACTOR + 3.0, 4) for v in aut_evbusu_token__values)
        aut_evbusu_token__k = len(aut_evbusu_token__sorted) - 1
        aut_evbusu_token__p25 = aut_evbusu_token__sorted[int(0.25 * aut_evbusu_token__k)]
        aut_evbusu_token__p50 = aut_evbusu_token__sorted[int(0.50 * aut_evbusu_token__k)]
        aut_evbusu_token__p90 = aut_evbusu_token__sorted[int(0.90 * aut_evbusu_token__k)]
        return {
            "entity": "TokenRevocation",
            "metric": "attempt_rate",
            "p25": aut_evbusu_token__p25,
            "p50": aut_evbusu_token__p50,
            "p90": aut_evbusu_token__p90,
        }

    def filter_token_revocation_above_evbusu(self, min_attempt_rate: float = 36.0) -> List[AuthenticationEventBusSubscriberTokenRevocationRecord]:
        """Return TokenRevocation records in event_bus_subscriber where attempt_rate_evbusu >= threshold."""
        return [r for r in self._aut_evbusu_token__registry.values() if r.attempt_rate_evbusu >= min_attempt_rate]

    def export_token_revocation_snapshot_evbusu(self) -> str:
        """Serialize TokenRevocation event_bus_subscriber registry state as JSON snapshot."""
        aut_evbusu_token__rows = [
            {
                "id": r.token_revocation_id,
                "stage": r.authentication_evbusu_stage,
                "attempt_rate": r.attempt_rate_evbusu,
                "score": r.compute_token_revocation_score_evbusu(),
            }
            for r in self._aut_evbusu_token__registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "event_bus_subscriber", "entity": "TokenRevocation", "rows": aut_evbusu_token__rows}, indent=2)

@dataclass
class AuthenticationEventBusSubscriberMfaChallengeRecord:
    """Domain Event Bus Subscriber record for MfaChallenge in Authentication (AUT)."""
    mfa_challenge_id: str
    authentication_evbusu_stage: str = "AUTHENTICATED"
    lockout_score_evbusu: float = 12.1
    aut_evbusu_mfa_ch_tags: List[str] = field(default_factory=lambda: ["AUT", "evbusu", "mfa_challenge"])
    aut_evbusu_mfa_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mfa_challenge_score_evbusu(self, weight: float = 1.67) -> float:
        """Evaluate evbusu weighted lockout_score score for MfaChallenge."""
        aut_evbusu_mfa_ch_raw = (self.lockout_score_evbusu * weight) + 4.1
        aut_evbusu_mfa_ch_clamped = max(8.0, min(197.0, aut_evbusu_mfa_ch_raw))
        return round(aut_evbusu_mfa_ch_clamped, 4)

    def validate_mfa_challenge_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MfaChallenge event_bus_subscriber invariants and lockout_score bounds [8.0, 197.0]."""
        aut_evbusu_mfa_ch_issues: List[str] = []
        if not self.mfa_challenge_id:
            aut_evbusu_mfa_ch_issues.append("AUT-evbusu-06: missing mfa_challenge_id")
        if self.lockout_score_evbusu < 8.0 or self.lockout_score_evbusu > 197.0:
            aut_evbusu_mfa_ch_issues.append(f"AUT-evbusu-06: lockout_score={self.lockout_score_evbusu} outside [8.0, 197.0]")
        if self.authentication_evbusu_stage not in AUT_EVENT_BUS_SUBSCRIBER_STATES:
            aut_evbusu_mfa_ch_issues.append(f"AUT-evbusu-06: invalid stage {self.authentication_evbusu_stage}")
        return len(aut_evbusu_mfa_ch_issues) == 0, aut_evbusu_mfa_ch_issues


class AuthenticationEventBusSubscriberMfaChallengeProcessor:
    """Domain Event Bus Subscriber processor for MfaChallenge within Authentication (AUT)."""

    AUT_MFA_CHALLENGE_LIMIT = 197
    AUT_MFA_CHALLENGE_FACTOR = 1.67

    def __init__(self):
        self._aut_evbusu_mfa_ch_registry: Dict[str, AuthenticationEventBusSubscriberMfaChallengeRecord] = {}
        self._aut_evbusu_mfa_ch_audit: List[str] = []

    def upsert_mfa_challenge_evbusu(self, rec_id: str, value: float, stage: str = "AUTHENTICATED") -> AuthenticationEventBusSubscriberMfaChallengeRecord:
        """Create or update MfaChallenge record with lockout_score in event_bus_subscriber."""
        aut_evbusu_mfa_ch_rec = AuthenticationEventBusSubscriberMfaChallengeRecord(
            mfa_challenge_id=rec_id,
            authentication_evbusu_stage=stage,
            lockout_score_evbusu=float(value),
        )
        self._aut_evbusu_mfa_ch_registry[rec_id] = aut_evbusu_mfa_ch_rec
        self._aut_evbusu_mfa_ch_audit.append(f"AUT:evbusu:MfaChallenge:{rec_id}={value:.2f}")
        return aut_evbusu_mfa_ch_rec

    def audit_mfa_challenge_drift(self, aut_evbusu_mfa_ch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MfaChallenge threshold drift and integrity digest."""
        aut_evbusu_mfa_ch_breaches = [x for x in aut_evbusu_mfa_ch_obs if x < 8.0 or x > 197.0]
        aut_evbusu_mfa_ch_digest_src = f"AUT:evbusu:MfaChallenge:{len(aut_evbusu_mfa_ch_obs)}:{len(aut_evbusu_mfa_ch_breaches)}"
        aut_evbusu_mfa_ch_digest = hashlib.sha256(aut_evbusu_mfa_ch_digest_src.encode("utf-8")).hexdigest()[:16]
        aut_evbusu_mfa_ch_ratio = round(len(aut_evbusu_mfa_ch_breaches) / float(len(aut_evbusu_mfa_ch_obs)), 4) if aut_evbusu_mfa_ch_obs else 0.0
        return {
            "entity": "MfaChallenge",
            "total": len(aut_evbusu_mfa_ch_obs),
            "breaches": len(aut_evbusu_mfa_ch_breaches),
            "breach_ratio": aut_evbusu_mfa_ch_ratio,
            "digest": aut_evbusu_mfa_ch_digest,
        }

    def filter_mfa_challenge_above_evbusu(self, min_lockout_score: float = 25.5) -> List[AuthenticationEventBusSubscriberMfaChallengeRecord]:
        """Return MfaChallenge records in event_bus_subscriber where lockout_score_evbusu >= threshold."""
        return [r for r in self._aut_evbusu_mfa_ch_registry.values() if r.lockout_score_evbusu >= min_lockout_score]

    def export_mfa_challenge_snapshot_evbusu(self) -> str:
        """Serialize MfaChallenge event_bus_subscriber registry state as JSON snapshot."""
        aut_evbusu_mfa_ch_rows = [
            {
                "id": r.mfa_challenge_id,
                "stage": r.authentication_evbusu_stage,
                "lockout_score": r.lockout_score_evbusu,
                "score": r.compute_mfa_challenge_score_evbusu(),
            }
            for r in self._aut_evbusu_mfa_ch_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "event_bus_subscriber", "entity": "MfaChallenge", "rows": aut_evbusu_mfa_ch_rows}, indent=2)
