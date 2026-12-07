"""Enterprise LMS Authentication: Alert & Notification Dispatcher.

Domain Code: AUT | Module: authentication.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for SessionTicket, LockoutCounter, and PortalBoundary.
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

AUT_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
AUT_NOTIFICATION_DISPATCHER_SEED = 250
AUT_NOTIFICATION_DISPATCHER_STATES = ('ISSUED', 'AUTHENTICATED', 'CHALLENGED', 'REVOKED')
AUT_NOTIFICATION_DISPATCHER_METRICS = ('attempt_rate', 'lockout_score', 'token_ttl', 'entropy_bits')


@dataclass
class AuthenticationNotificationDispatcherDescriptor:
    """Typed descriptor for Authentication SessionTicket (AUT)."""
    authentication_uid: str = field(default_factory=lambda: f"AUT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionTicket"
    lifecycle_state: str = "ISSUED"
    attempt_rate: float = 0.25
    lockout_score: float = 1.5
    token_ttl: float = 80.0
    entropy_bits: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["authentication", "aut", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aut(self) -> str:
        """Generate deterministic SHA-256 signature for SessionTicket."""
        raw_str = f"{self.authentication_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.attempt_rate:.4f}|aut_notification_dispatcher_250"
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

class AuthenticationNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Authentication (AUT)."""

    def __init__(self, capacity: int = 350):
        self.capacity = capacity
        self._authentication_notification_dispatcher_items: Dict[str, AuthenticationNotificationDispatcherDescriptor] = {}
        self._authentication_notification_dispatcher_events: List[str] = []

    def register_session_ticket_aut(self, item: AuthenticationNotificationDispatcherDescriptor) -> AuthenticationNotificationDispatcherDescriptor:
        """Register SessionTicket descriptor inside Authentication notification_dispatcher."""
        uid = item.authentication_uid
        self._authentication_notification_dispatcher_items[uid] = item
        self._authentication_notification_dispatcher_events.append(f"AUT:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_lockout_counter_aut(self) -> Dict[str, Any]:
        """Summarize attempt_rate and lockout_score across registered LockoutCounter records."""
        items = list(self._authentication_notification_dispatcher_items.values())
        if not items:
            return {"domain": "authentication", "archetype": "notification_dispatcher", "count": 0, "attempt_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "attempt_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lockout_score", 0.0) for it in items) / len(items)
        return {
            "domain": "authentication",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "attempt_rate_avg": round(avg_m0, 4),
            "lockout_score_avg": round(avg_m1, 4),
        }

@dataclass
class AuthenticationNotificationDispatcherSessionTicketRecord:
    """Alert & Notification Dispatcher record for SessionTicket in Authentication (AUT)."""
    session_ticket_id: str
    authentication_nodi_stage: str = "ISSUED"
    attempt_rate_nodi: float = 5.5
    aut_nodi_sessio_tags: List[str] = field(default_factory=lambda: ["AUT", "nodi", "session_ticket"])
    aut_nodi_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_ticket_score_nodi(self, weight: float = 1.8) -> float:
        """Evaluate nodi weighted attempt_rate score for SessionTicket."""
        aut_nodi_sessio_raw = (self.attempt_rate_nodi * weight) + 4.5
        aut_nodi_sessio_clamped = max(1.0, min(150.0, aut_nodi_sessio_raw))
        return round(aut_nodi_sessio_clamped, 4)

    def validate_session_ticket_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SessionTicket notification_dispatcher invariants and attempt_rate bounds [1.0, 150.0]."""
        aut_nodi_sessio_issues: List[str] = []
        if not self.session_ticket_id:
            aut_nodi_sessio_issues.append("AUT-nodi-01: missing session_ticket_id")
        if self.attempt_rate_nodi < 1.0 or self.attempt_rate_nodi > 150.0:
            aut_nodi_sessio_issues.append(f"AUT-nodi-01: attempt_rate={self.attempt_rate_nodi} outside [1.0, 150.0]")
        if self.authentication_nodi_stage not in AUT_NOTIFICATION_DISPATCHER_STATES:
            aut_nodi_sessio_issues.append(f"AUT-nodi-01: invalid stage {self.authentication_nodi_stage}")
        return len(aut_nodi_sessio_issues) == 0, aut_nodi_sessio_issues


class AuthenticationNotificationDispatcherSessionTicketProcessor:
    """Alert & Notification Dispatcher processor for SessionTicket within Authentication (AUT)."""

    AUT_SESSION_TICKET_LIMIT = 150
    AUT_SESSION_TICKET_FACTOR = 1.8

    def __init__(self):
        self._aut_nodi_sessio_registry: Dict[str, AuthenticationNotificationDispatcherSessionTicketRecord] = {}
        self._aut_nodi_sessio_audit: List[str] = []

    def upsert_session_ticket_nodi(self, rec_id: str, value: float, stage: str = "ISSUED") -> AuthenticationNotificationDispatcherSessionTicketRecord:
        """Create or update SessionTicket record with attempt_rate in notification_dispatcher."""
        aut_nodi_sessio_rec = AuthenticationNotificationDispatcherSessionTicketRecord(
            session_ticket_id=rec_id,
            authentication_nodi_stage=stage,
            attempt_rate_nodi=float(value),
        )
        self._aut_nodi_sessio_registry[rec_id] = aut_nodi_sessio_rec
        self._aut_nodi_sessio_audit.append(f"AUT:nodi:SessionTicket:{rec_id}={value:.2f}")
        return aut_nodi_sessio_rec

    def quantiles_session_ticket_band(self, aut_nodi_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionTicket attempt_rate."""
        if not aut_nodi_sessio_values:
            return {"entity": "SessionTicket", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aut_nodi_sessio_sorted = sorted(round(v * self.AUT_SESSION_TICKET_FACTOR + 4.5, 4) for v in aut_nodi_sessio_values)
        aut_nodi_sessio_k = len(aut_nodi_sessio_sorted) - 1
        aut_nodi_sessio_p25 = aut_nodi_sessio_sorted[int(0.25 * aut_nodi_sessio_k)]
        aut_nodi_sessio_p50 = aut_nodi_sessio_sorted[int(0.50 * aut_nodi_sessio_k)]
        aut_nodi_sessio_p90 = aut_nodi_sessio_sorted[int(0.90 * aut_nodi_sessio_k)]
        return {
            "entity": "SessionTicket",
            "metric": "attempt_rate",
            "p25": aut_nodi_sessio_p25,
            "p50": aut_nodi_sessio_p50,
            "p90": aut_nodi_sessio_p90,
        }

    def filter_session_ticket_above_nodi(self, min_attempt_rate: float = 1.0) -> List[AuthenticationNotificationDispatcherSessionTicketRecord]:
        """Return SessionTicket records in notification_dispatcher where attempt_rate_nodi >= threshold."""
        return [r for r in self._aut_nodi_sessio_registry.values() if r.attempt_rate_nodi >= min_attempt_rate]

    def export_session_ticket_snapshot_nodi(self) -> str:
        """Serialize SessionTicket notification_dispatcher registry state as JSON snapshot."""
        aut_nodi_sessio_rows = [
            {
                "id": r.session_ticket_id,
                "stage": r.authentication_nodi_stage,
                "attempt_rate": r.attempt_rate_nodi,
                "score": r.compute_session_ticket_score_nodi(),
            }
            for r in self._aut_nodi_sessio_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "notification_dispatcher", "entity": "SessionTicket", "rows": aut_nodi_sessio_rows}, indent=2)

@dataclass
class AuthenticationNotificationDispatcherLockoutCounterRecord:
    """Alert & Notification Dispatcher record for LockoutCounter in Authentication (AUT)."""
    lockout_counter_id: str
    authentication_nodi_stage: str = "AUTHENTICATED"
    lockout_score_nodi: float = 13.3
    aut_nodi_lockou_tags: List[str] = field(default_factory=lambda: ["AUT", "nodi", "lockout_counter"])
    aut_nodi_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_counter_score_nodi(self, weight: float = 1.12) -> float:
        """Evaluate nodi weighted lockout_score score for LockoutCounter."""
        aut_nodi_lockou_raw = (self.lockout_score_nodi * weight) + 1.3
        aut_nodi_lockou_clamped = max(12.0, min(179.0, aut_nodi_lockou_raw))
        return round(aut_nodi_lockou_clamped, 4)

    def validate_lockout_counter_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LockoutCounter notification_dispatcher invariants and lockout_score bounds [12.0, 179.0]."""
        aut_nodi_lockou_issues: List[str] = []
        if not self.lockout_counter_id:
            aut_nodi_lockou_issues.append("AUT-nodi-02: missing lockout_counter_id")
        if self.lockout_score_nodi < 12.0 or self.lockout_score_nodi > 179.0:
            aut_nodi_lockou_issues.append(f"AUT-nodi-02: lockout_score={self.lockout_score_nodi} outside [12.0, 179.0]")
        if self.authentication_nodi_stage not in AUT_NOTIFICATION_DISPATCHER_STATES:
            aut_nodi_lockou_issues.append(f"AUT-nodi-02: invalid stage {self.authentication_nodi_stage}")
        return len(aut_nodi_lockou_issues) == 0, aut_nodi_lockou_issues


class AuthenticationNotificationDispatcherLockoutCounterProcessor:
    """Alert & Notification Dispatcher processor for LockoutCounter within Authentication (AUT)."""

    AUT_LOCKOUT_COUNTER_LIMIT = 179
    AUT_LOCKOUT_COUNTER_FACTOR = 1.12

    def __init__(self):
        self._aut_nodi_lockou_registry: Dict[str, AuthenticationNotificationDispatcherLockoutCounterRecord] = {}
        self._aut_nodi_lockou_audit: List[str] = []

    def upsert_lockout_counter_nodi(self, rec_id: str, value: float, stage: str = "AUTHENTICATED") -> AuthenticationNotificationDispatcherLockoutCounterRecord:
        """Create or update LockoutCounter record with lockout_score in notification_dispatcher."""
        aut_nodi_lockou_rec = AuthenticationNotificationDispatcherLockoutCounterRecord(
            lockout_counter_id=rec_id,
            authentication_nodi_stage=stage,
            lockout_score_nodi=float(value),
        )
        self._aut_nodi_lockou_registry[rec_id] = aut_nodi_lockou_rec
        self._aut_nodi_lockou_audit.append(f"AUT:nodi:LockoutCounter:{rec_id}={value:.2f}")
        return aut_nodi_lockou_rec

    def audit_lockout_counter_drift(self, aut_nodi_lockou_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LockoutCounter threshold drift and integrity digest."""
        aut_nodi_lockou_breaches = [x for x in aut_nodi_lockou_obs if x < 12.0 or x > 179.0]
        aut_nodi_lockou_digest_src = f"AUT:nodi:LockoutCounter:{len(aut_nodi_lockou_obs)}:{len(aut_nodi_lockou_breaches)}"
        aut_nodi_lockou_digest = hashlib.sha256(aut_nodi_lockou_digest_src.encode("utf-8")).hexdigest()[:16]
        aut_nodi_lockou_ratio = round(len(aut_nodi_lockou_breaches) / float(len(aut_nodi_lockou_obs)), 4) if aut_nodi_lockou_obs else 0.0
        return {
            "entity": "LockoutCounter",
            "total": len(aut_nodi_lockou_obs),
            "breaches": len(aut_nodi_lockou_breaches),
            "breach_ratio": aut_nodi_lockou_ratio,
            "digest": aut_nodi_lockou_digest,
        }

    def filter_lockout_counter_above_nodi(self, min_lockout_score: float = 15.5) -> List[AuthenticationNotificationDispatcherLockoutCounterRecord]:
        """Return LockoutCounter records in notification_dispatcher where lockout_score_nodi >= threshold."""
        return [r for r in self._aut_nodi_lockou_registry.values() if r.lockout_score_nodi >= min_lockout_score]

    def export_lockout_counter_snapshot_nodi(self) -> str:
        """Serialize LockoutCounter notification_dispatcher registry state as JSON snapshot."""
        aut_nodi_lockou_rows = [
            {
                "id": r.lockout_counter_id,
                "stage": r.authentication_nodi_stage,
                "lockout_score": r.lockout_score_nodi,
                "score": r.compute_lockout_counter_score_nodi(),
            }
            for r in self._aut_nodi_lockou_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "notification_dispatcher", "entity": "LockoutCounter", "rows": aut_nodi_lockou_rows}, indent=2)

@dataclass
class AuthenticationNotificationDispatcherPortalBoundaryRecord:
    """Alert & Notification Dispatcher record for PortalBoundary in Authentication (AUT)."""
    portal_boundary_id: str
    authentication_nodi_stage: str = "CHALLENGED"
    token_ttl_nodi: float = 25.8
    aut_nodi_portal_tags: List[str] = field(default_factory=lambda: ["AUT", "nodi", "portal_boundary"])
    aut_nodi_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_boundary_score_nodi(self, weight: float = 1.29) -> float:
        """Evaluate nodi weighted token_ttl score for PortalBoundary."""
        aut_nodi_portal_raw = (self.token_ttl_nodi * weight) + 2.8
        aut_nodi_portal_clamped = max(23.0, min(58.0, aut_nodi_portal_raw))
        return round(aut_nodi_portal_clamped, 4)

    def validate_portal_boundary_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PortalBoundary notification_dispatcher invariants and token_ttl bounds [23.0, 58.0]."""
        aut_nodi_portal_issues: List[str] = []
        if not self.portal_boundary_id:
            aut_nodi_portal_issues.append("AUT-nodi-03: missing portal_boundary_id")
        if self.token_ttl_nodi < 23.0 or self.token_ttl_nodi > 58.0:
            aut_nodi_portal_issues.append(f"AUT-nodi-03: token_ttl={self.token_ttl_nodi} outside [23.0, 58.0]")
        if self.authentication_nodi_stage not in AUT_NOTIFICATION_DISPATCHER_STATES:
            aut_nodi_portal_issues.append(f"AUT-nodi-03: invalid stage {self.authentication_nodi_stage}")
        return len(aut_nodi_portal_issues) == 0, aut_nodi_portal_issues


class AuthenticationNotificationDispatcherPortalBoundaryProcessor:
    """Alert & Notification Dispatcher processor for PortalBoundary within Authentication (AUT)."""

    AUT_PORTAL_BOUNDARY_LIMIT = 58
    AUT_PORTAL_BOUNDARY_FACTOR = 1.29

    def __init__(self):
        self._aut_nodi_portal_registry: Dict[str, AuthenticationNotificationDispatcherPortalBoundaryRecord] = {}
        self._aut_nodi_portal_audit: List[str] = []

    def upsert_portal_boundary_nodi(self, rec_id: str, value: float, stage: str = "CHALLENGED") -> AuthenticationNotificationDispatcherPortalBoundaryRecord:
        """Create or update PortalBoundary record with token_ttl in notification_dispatcher."""
        aut_nodi_portal_rec = AuthenticationNotificationDispatcherPortalBoundaryRecord(
            portal_boundary_id=rec_id,
            authentication_nodi_stage=stage,
            token_ttl_nodi=float(value),
        )
        self._aut_nodi_portal_registry[rec_id] = aut_nodi_portal_rec
        self._aut_nodi_portal_audit.append(f"AUT:nodi:PortalBoundary:{rec_id}={value:.2f}")
        return aut_nodi_portal_rec

    def entropy_portal_boundary_buckets(self, aut_nodi_portal_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PortalBoundary."""
        if not aut_nodi_portal_points:
            return {"entity": "PortalBoundary", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        aut_nodi_portal_lo, aut_nodi_portal_hi = min(aut_nodi_portal_points), max(aut_nodi_portal_points)
        aut_nodi_portal_span = (aut_nodi_portal_hi - aut_nodi_portal_lo) or 1.0
        aut_nodi_portal_hist = [0] * bins
        for aut_nodi_portal_p in aut_nodi_portal_points:
            aut_nodi_portal_bi = min(bins - 1, int(((aut_nodi_portal_p - aut_nodi_portal_lo) / aut_nodi_portal_span) * bins))
            aut_nodi_portal_hist[aut_nodi_portal_bi] += 1
        aut_nodi_portal_tot = float(len(aut_nodi_portal_points))
        aut_nodi_portal_ent = -sum((c / aut_nodi_portal_tot) * math.log2(c / aut_nodi_portal_tot) for c in aut_nodi_portal_hist if c > 0)
        return {
            "entity": "PortalBoundary",
            "bins": aut_nodi_portal_hist,
            "entropy": round(aut_nodi_portal_ent, 4),
        }

    def filter_portal_boundary_above_nodi(self, min_token_ttl: float = 30.0) -> List[AuthenticationNotificationDispatcherPortalBoundaryRecord]:
        """Return PortalBoundary records in notification_dispatcher where token_ttl_nodi >= threshold."""
        return [r for r in self._aut_nodi_portal_registry.values() if r.token_ttl_nodi >= min_token_ttl]

    def export_portal_boundary_snapshot_nodi(self) -> str:
        """Serialize PortalBoundary notification_dispatcher registry state as JSON snapshot."""
        aut_nodi_portal_rows = [
            {
                "id": r.portal_boundary_id,
                "stage": r.authentication_nodi_stage,
                "token_ttl": r.token_ttl_nodi,
                "score": r.compute_portal_boundary_score_nodi(),
            }
            for r in self._aut_nodi_portal_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "notification_dispatcher", "entity": "PortalBoundary", "rows": aut_nodi_portal_rows}, indent=2)

@dataclass
class AuthenticationNotificationDispatcherCredentialSaltRecord:
    """Alert & Notification Dispatcher record for CredentialSalt in Authentication (AUT)."""
    credential_salt_id: str
    authentication_nodi_stage: str = "REVOKED"
    entropy_bits_nodi: float = 13.3
    aut_nodi_creden_tags: List[str] = field(default_factory=lambda: ["AUT", "nodi", "credential_salt"])
    aut_nodi_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_salt_score_nodi(self, weight: float = 1.46) -> float:
        """Evaluate nodi weighted entropy_bits score for CredentialSalt."""
        aut_nodi_creden_raw = (self.entropy_bits_nodi * weight) + 4.3
        aut_nodi_creden_clamped = max(9.0, min(87.0, aut_nodi_creden_raw))
        return round(aut_nodi_creden_clamped, 4)

    def validate_credential_salt_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CredentialSalt notification_dispatcher invariants and entropy_bits bounds [9.0, 87.0]."""
        aut_nodi_creden_issues: List[str] = []
        if not self.credential_salt_id:
            aut_nodi_creden_issues.append("AUT-nodi-04: missing credential_salt_id")
        if self.entropy_bits_nodi < 9.0 or self.entropy_bits_nodi > 87.0:
            aut_nodi_creden_issues.append(f"AUT-nodi-04: entropy_bits={self.entropy_bits_nodi} outside [9.0, 87.0]")
        if self.authentication_nodi_stage not in AUT_NOTIFICATION_DISPATCHER_STATES:
            aut_nodi_creden_issues.append(f"AUT-nodi-04: invalid stage {self.authentication_nodi_stage}")
        return len(aut_nodi_creden_issues) == 0, aut_nodi_creden_issues


class AuthenticationNotificationDispatcherCredentialSaltProcessor:
    """Alert & Notification Dispatcher processor for CredentialSalt within Authentication (AUT)."""

    AUT_CREDENTIAL_SALT_LIMIT = 87
    AUT_CREDENTIAL_SALT_FACTOR = 1.46

    def __init__(self):
        self._aut_nodi_creden_registry: Dict[str, AuthenticationNotificationDispatcherCredentialSaltRecord] = {}
        self._aut_nodi_creden_audit: List[str] = []

    def upsert_credential_salt_nodi(self, rec_id: str, value: float, stage: str = "REVOKED") -> AuthenticationNotificationDispatcherCredentialSaltRecord:
        """Create or update CredentialSalt record with entropy_bits in notification_dispatcher."""
        aut_nodi_creden_rec = AuthenticationNotificationDispatcherCredentialSaltRecord(
            credential_salt_id=rec_id,
            authentication_nodi_stage=stage,
            entropy_bits_nodi=float(value),
        )
        self._aut_nodi_creden_registry[rec_id] = aut_nodi_creden_rec
        self._aut_nodi_creden_audit.append(f"AUT:nodi:CredentialSalt:{rec_id}={value:.2f}")
        return aut_nodi_creden_rec

    def evaluate_credential_salt_cohort(self, aut_nodi_creden_samples: List[float]) -> Dict[str, Any]:
        """Compute CredentialSalt cohort dispersion and z-score outlier count."""
        if not aut_nodi_creden_samples:
            return {"entity": "CredentialSalt", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        aut_nodi_creden_scaled = [round((v * self.AUT_CREDENTIAL_SALT_FACTOR) + 4.3, 4) for v in aut_nodi_creden_samples]
        aut_nodi_creden_n = len(aut_nodi_creden_scaled)
        aut_nodi_creden_mean = sum(aut_nodi_creden_scaled) / float(aut_nodi_creden_n)
        aut_nodi_creden_var = sum((x - aut_nodi_creden_mean) ** 2 for x in aut_nodi_creden_scaled) / float(aut_nodi_creden_n)
        aut_nodi_creden_std = math.sqrt(aut_nodi_creden_var) or 1e-6
        aut_nodi_creden_outliers = sum(1 for x in aut_nodi_creden_scaled if abs(x - aut_nodi_creden_mean) > 2.0 * aut_nodi_creden_std)
        return {
            "entity": "CredentialSalt",
            "metric": "entropy_bits",
            "count": aut_nodi_creden_n,
            "mean": round(aut_nodi_creden_mean, 4),
            "std_dev": round(aut_nodi_creden_std, 4),
            "outliers": aut_nodi_creden_outliers,
        }

    def filter_credential_salt_above_nodi(self, min_entropy_bits: float = 19.5) -> List[AuthenticationNotificationDispatcherCredentialSaltRecord]:
        """Return CredentialSalt records in notification_dispatcher where entropy_bits_nodi >= threshold."""
        return [r for r in self._aut_nodi_creden_registry.values() if r.entropy_bits_nodi >= min_entropy_bits]

    def export_credential_salt_snapshot_nodi(self) -> str:
        """Serialize CredentialSalt notification_dispatcher registry state as JSON snapshot."""
        aut_nodi_creden_rows = [
            {
                "id": r.credential_salt_id,
                "stage": r.authentication_nodi_stage,
                "entropy_bits": r.entropy_bits_nodi,
                "score": r.compute_credential_salt_score_nodi(),
            }
            for r in self._aut_nodi_creden_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "notification_dispatcher", "entity": "CredentialSalt", "rows": aut_nodi_creden_rows}, indent=2)

@dataclass
class AuthenticationNotificationDispatcherTokenRevocationRecord:
    """Alert & Notification Dispatcher record for TokenRevocation in Authentication (AUT)."""
    token_revocation_id: str
    authentication_nodi_stage: str = "ISSUED"
    attempt_rate_nodi: float = 21.1
    aut_nodi_token__tags: List[str] = field(default_factory=lambda: ["AUT", "nodi", "token_revocation"])
    aut_nodi_token__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_token_revocation_score_nodi(self, weight: float = 1.63) -> float:
        """Evaluate nodi weighted attempt_rate score for TokenRevocation."""
        aut_nodi_token__raw = (self.attempt_rate_nodi * weight) + 1.1
        aut_nodi_token__clamped = max(20.0, min(116.0, aut_nodi_token__raw))
        return round(aut_nodi_token__clamped, 4)

    def validate_token_revocation_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TokenRevocation notification_dispatcher invariants and attempt_rate bounds [20.0, 116.0]."""
        aut_nodi_token__issues: List[str] = []
        if not self.token_revocation_id:
            aut_nodi_token__issues.append("AUT-nodi-05: missing token_revocation_id")
        if self.attempt_rate_nodi < 20.0 or self.attempt_rate_nodi > 116.0:
            aut_nodi_token__issues.append(f"AUT-nodi-05: attempt_rate={self.attempt_rate_nodi} outside [20.0, 116.0]")
        if self.authentication_nodi_stage not in AUT_NOTIFICATION_DISPATCHER_STATES:
            aut_nodi_token__issues.append(f"AUT-nodi-05: invalid stage {self.authentication_nodi_stage}")
        return len(aut_nodi_token__issues) == 0, aut_nodi_token__issues


class AuthenticationNotificationDispatcherTokenRevocationProcessor:
    """Alert & Notification Dispatcher processor for TokenRevocation within Authentication (AUT)."""

    AUT_TOKEN_REVOCATION_LIMIT = 116
    AUT_TOKEN_REVOCATION_FACTOR = 1.63

    def __init__(self):
        self._aut_nodi_token__registry: Dict[str, AuthenticationNotificationDispatcherTokenRevocationRecord] = {}
        self._aut_nodi_token__audit: List[str] = []

    def upsert_token_revocation_nodi(self, rec_id: str, value: float, stage: str = "ISSUED") -> AuthenticationNotificationDispatcherTokenRevocationRecord:
        """Create or update TokenRevocation record with attempt_rate in notification_dispatcher."""
        aut_nodi_token__rec = AuthenticationNotificationDispatcherTokenRevocationRecord(
            token_revocation_id=rec_id,
            authentication_nodi_stage=stage,
            attempt_rate_nodi=float(value),
        )
        self._aut_nodi_token__registry[rec_id] = aut_nodi_token__rec
        self._aut_nodi_token__audit.append(f"AUT:nodi:TokenRevocation:{rec_id}={value:.2f}")
        return aut_nodi_token__rec

    def smooth_token_revocation_series(self, aut_nodi_token__series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over TokenRevocation attempt_rate time series."""
        if not aut_nodi_token__series:
            return {"entity": "TokenRevocation", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        aut_nodi_token__ema = aut_nodi_token__series[0] * self.AUT_TOKEN_REVOCATION_FACTOR
        aut_nodi_token__prev = aut_nodi_token__ema
        for aut_nodi_token__pt in aut_nodi_token__series[1:]:
            aut_nodi_token__prev = aut_nodi_token__ema
            aut_nodi_token__adj = (aut_nodi_token__pt * self.AUT_TOKEN_REVOCATION_FACTOR) + 1.1
            aut_nodi_token__ema = (alpha * aut_nodi_token__adj) + ((1.0 - alpha) * aut_nodi_token__ema)
        return {
            "entity": "TokenRevocation",
            "metric": "attempt_rate",
            "ema": round(aut_nodi_token__ema, 4),
            "slope": round(aut_nodi_token__ema - aut_nodi_token__prev, 4),
        }

    def filter_token_revocation_above_nodi(self, min_attempt_rate: float = 34.0) -> List[AuthenticationNotificationDispatcherTokenRevocationRecord]:
        """Return TokenRevocation records in notification_dispatcher where attempt_rate_nodi >= threshold."""
        return [r for r in self._aut_nodi_token__registry.values() if r.attempt_rate_nodi >= min_attempt_rate]

    def export_token_revocation_snapshot_nodi(self) -> str:
        """Serialize TokenRevocation notification_dispatcher registry state as JSON snapshot."""
        aut_nodi_token__rows = [
            {
                "id": r.token_revocation_id,
                "stage": r.authentication_nodi_stage,
                "attempt_rate": r.attempt_rate_nodi,
                "score": r.compute_token_revocation_score_nodi(),
            }
            for r in self._aut_nodi_token__registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "notification_dispatcher", "entity": "TokenRevocation", "rows": aut_nodi_token__rows}, indent=2)

@dataclass
class AuthenticationNotificationDispatcherMfaChallengeRecord:
    """Alert & Notification Dispatcher record for MfaChallenge in Authentication (AUT)."""
    mfa_challenge_id: str
    authentication_nodi_stage: str = "AUTHENTICATED"
    lockout_score_nodi: float = 8.6
    aut_nodi_mfa_ch_tags: List[str] = field(default_factory=lambda: ["AUT", "nodi", "mfa_challenge"])
    aut_nodi_mfa_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mfa_challenge_score_nodi(self, weight: float = 1.8) -> float:
        """Evaluate nodi weighted lockout_score score for MfaChallenge."""
        aut_nodi_mfa_ch_raw = (self.lockout_score_nodi * weight) + 2.6
        aut_nodi_mfa_ch_clamped = max(6.0, min(145.0, aut_nodi_mfa_ch_raw))
        return round(aut_nodi_mfa_ch_clamped, 4)

    def validate_mfa_challenge_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MfaChallenge notification_dispatcher invariants and lockout_score bounds [6.0, 145.0]."""
        aut_nodi_mfa_ch_issues: List[str] = []
        if not self.mfa_challenge_id:
            aut_nodi_mfa_ch_issues.append("AUT-nodi-06: missing mfa_challenge_id")
        if self.lockout_score_nodi < 6.0 or self.lockout_score_nodi > 145.0:
            aut_nodi_mfa_ch_issues.append(f"AUT-nodi-06: lockout_score={self.lockout_score_nodi} outside [6.0, 145.0]")
        if self.authentication_nodi_stage not in AUT_NOTIFICATION_DISPATCHER_STATES:
            aut_nodi_mfa_ch_issues.append(f"AUT-nodi-06: invalid stage {self.authentication_nodi_stage}")
        return len(aut_nodi_mfa_ch_issues) == 0, aut_nodi_mfa_ch_issues


class AuthenticationNotificationDispatcherMfaChallengeProcessor:
    """Alert & Notification Dispatcher processor for MfaChallenge within Authentication (AUT)."""

    AUT_MFA_CHALLENGE_LIMIT = 145
    AUT_MFA_CHALLENGE_FACTOR = 1.8

    def __init__(self):
        self._aut_nodi_mfa_ch_registry: Dict[str, AuthenticationNotificationDispatcherMfaChallengeRecord] = {}
        self._aut_nodi_mfa_ch_audit: List[str] = []

    def upsert_mfa_challenge_nodi(self, rec_id: str, value: float, stage: str = "AUTHENTICATED") -> AuthenticationNotificationDispatcherMfaChallengeRecord:
        """Create or update MfaChallenge record with lockout_score in notification_dispatcher."""
        aut_nodi_mfa_ch_rec = AuthenticationNotificationDispatcherMfaChallengeRecord(
            mfa_challenge_id=rec_id,
            authentication_nodi_stage=stage,
            lockout_score_nodi=float(value),
        )
        self._aut_nodi_mfa_ch_registry[rec_id] = aut_nodi_mfa_ch_rec
        self._aut_nodi_mfa_ch_audit.append(f"AUT:nodi:MfaChallenge:{rec_id}={value:.2f}")
        return aut_nodi_mfa_ch_rec

    def quantiles_mfa_challenge_band(self, aut_nodi_mfa_ch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MfaChallenge lockout_score."""
        if not aut_nodi_mfa_ch_values:
            return {"entity": "MfaChallenge", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aut_nodi_mfa_ch_sorted = sorted(round(v * self.AUT_MFA_CHALLENGE_FACTOR + 2.6, 4) for v in aut_nodi_mfa_ch_values)
        aut_nodi_mfa_ch_k = len(aut_nodi_mfa_ch_sorted) - 1
        aut_nodi_mfa_ch_p25 = aut_nodi_mfa_ch_sorted[int(0.25 * aut_nodi_mfa_ch_k)]
        aut_nodi_mfa_ch_p50 = aut_nodi_mfa_ch_sorted[int(0.50 * aut_nodi_mfa_ch_k)]
        aut_nodi_mfa_ch_p90 = aut_nodi_mfa_ch_sorted[int(0.90 * aut_nodi_mfa_ch_k)]
        return {
            "entity": "MfaChallenge",
            "metric": "lockout_score",
            "p25": aut_nodi_mfa_ch_p25,
            "p50": aut_nodi_mfa_ch_p50,
            "p90": aut_nodi_mfa_ch_p90,
        }

    def filter_mfa_challenge_above_nodi(self, min_lockout_score: float = 23.5) -> List[AuthenticationNotificationDispatcherMfaChallengeRecord]:
        """Return MfaChallenge records in notification_dispatcher where lockout_score_nodi >= threshold."""
        return [r for r in self._aut_nodi_mfa_ch_registry.values() if r.lockout_score_nodi >= min_lockout_score]

    def export_mfa_challenge_snapshot_nodi(self) -> str:
        """Serialize MfaChallenge notification_dispatcher registry state as JSON snapshot."""
        aut_nodi_mfa_ch_rows = [
            {
                "id": r.mfa_challenge_id,
                "stage": r.authentication_nodi_stage,
                "lockout_score": r.lockout_score_nodi,
                "score": r.compute_mfa_challenge_score_nodi(),
            }
            for r in self._aut_nodi_mfa_ch_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "notification_dispatcher", "entity": "MfaChallenge", "rows": aut_nodi_mfa_ch_rows}, indent=2)
