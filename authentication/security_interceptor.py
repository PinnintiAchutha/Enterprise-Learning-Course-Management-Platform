"""Enterprise LMS Authentication: Security Boundary Interceptor.

Domain Code: AUT | Module: authentication.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for SessionTicket, LockoutCounter, and PortalBoundary.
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

AUT_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
AUT_SECURITY_INTERCEPTOR_SEED = 229
AUT_SECURITY_INTERCEPTOR_STATES = ('ISSUED', 'AUTHENTICATED', 'CHALLENGED', 'REVOKED')
AUT_SECURITY_INTERCEPTOR_METRICS = ('attempt_rate', 'lockout_score', 'token_ttl', 'entropy_bits')


@dataclass
class AuthenticationSecurityInterceptorDescriptor:
    """Typed descriptor for Authentication SessionTicket (AUT)."""
    authentication_uid: str = field(default_factory=lambda: f"AUT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionTicket"
    lifecycle_state: str = "ISSUED"
    attempt_rate: float = 0.54
    lockout_score: float = 1.95
    token_ttl: float = 59.0
    entropy_bits: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["authentication", "aut", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aut(self) -> str:
        """Generate deterministic SHA-256 signature for SessionTicket."""
        raw_str = f"{self.authentication_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.attempt_rate:.4f}|aut_security_interceptor_229"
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

class AuthenticationSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Authentication (AUT)."""

    def __init__(self, capacity: float = 49.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._authentication_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_session_ticket_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for SessionTicket actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._authentication_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._authentication_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._authentication_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_lockout_counter_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from LockoutCounter input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class AuthenticationSecurityInterceptorSessionTicketRecord:
    """Security Boundary Interceptor record for SessionTicket in Authentication (AUT)."""
    session_ticket_id: str
    authentication_sein_stage: str = "ISSUED"
    attempt_rate_sein: float = 7.9
    aut_sein_sessio_tags: List[str] = field(default_factory=lambda: ["AUT", "sein", "session_ticket"])
    aut_sein_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_ticket_score_sein(self, weight: float = 1.59) -> float:
        """Evaluate sein weighted attempt_rate score for SessionTicket."""
        aut_sein_sessio_raw = (self.attempt_rate_sein * weight) + 2.9
        aut_sein_sessio_clamped = max(5.0, min(129.0, aut_sein_sessio_raw))
        return round(aut_sein_sessio_clamped, 4)

    def validate_session_ticket_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SessionTicket security_interceptor invariants and attempt_rate bounds [5.0, 129.0]."""
        aut_sein_sessio_issues: List[str] = []
        if not self.session_ticket_id:
            aut_sein_sessio_issues.append("AUT-sein-01: missing session_ticket_id")
        if self.attempt_rate_sein < 5.0 or self.attempt_rate_sein > 129.0:
            aut_sein_sessio_issues.append(f"AUT-sein-01: attempt_rate={self.attempt_rate_sein} outside [5.0, 129.0]")
        if self.authentication_sein_stage not in AUT_SECURITY_INTERCEPTOR_STATES:
            aut_sein_sessio_issues.append(f"AUT-sein-01: invalid stage {self.authentication_sein_stage}")
        return len(aut_sein_sessio_issues) == 0, aut_sein_sessio_issues


class AuthenticationSecurityInterceptorSessionTicketProcessor:
    """Security Boundary Interceptor processor for SessionTicket within Authentication (AUT)."""

    AUT_SESSION_TICKET_LIMIT = 129
    AUT_SESSION_TICKET_FACTOR = 1.59

    def __init__(self):
        self._aut_sein_sessio_registry: Dict[str, AuthenticationSecurityInterceptorSessionTicketRecord] = {}
        self._aut_sein_sessio_audit: List[str] = []

    def upsert_session_ticket_sein(self, rec_id: str, value: float, stage: str = "ISSUED") -> AuthenticationSecurityInterceptorSessionTicketRecord:
        """Create or update SessionTicket record with attempt_rate in security_interceptor."""
        aut_sein_sessio_rec = AuthenticationSecurityInterceptorSessionTicketRecord(
            session_ticket_id=rec_id,
            authentication_sein_stage=stage,
            attempt_rate_sein=float(value),
        )
        self._aut_sein_sessio_registry[rec_id] = aut_sein_sessio_rec
        self._aut_sein_sessio_audit.append(f"AUT:sein:SessionTicket:{rec_id}={value:.2f}")
        return aut_sein_sessio_rec

    def entropy_session_ticket_buckets(self, aut_sein_sessio_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SessionTicket."""
        if not aut_sein_sessio_points:
            return {"entity": "SessionTicket", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        aut_sein_sessio_lo, aut_sein_sessio_hi = min(aut_sein_sessio_points), max(aut_sein_sessio_points)
        aut_sein_sessio_span = (aut_sein_sessio_hi - aut_sein_sessio_lo) or 1.0
        aut_sein_sessio_hist = [0] * bins
        for aut_sein_sessio_p in aut_sein_sessio_points:
            aut_sein_sessio_bi = min(bins - 1, int(((aut_sein_sessio_p - aut_sein_sessio_lo) / aut_sein_sessio_span) * bins))
            aut_sein_sessio_hist[aut_sein_sessio_bi] += 1
        aut_sein_sessio_tot = float(len(aut_sein_sessio_points))
        aut_sein_sessio_ent = -sum((c / aut_sein_sessio_tot) * math.log2(c / aut_sein_sessio_tot) for c in aut_sein_sessio_hist if c > 0)
        return {
            "entity": "SessionTicket",
            "bins": aut_sein_sessio_hist,
            "entropy": round(aut_sein_sessio_ent, 4),
        }

    def filter_session_ticket_above_sein(self, min_attempt_rate: float = 5.0) -> List[AuthenticationSecurityInterceptorSessionTicketRecord]:
        """Return SessionTicket records in security_interceptor where attempt_rate_sein >= threshold."""
        return [r for r in self._aut_sein_sessio_registry.values() if r.attempt_rate_sein >= min_attempt_rate]

    def export_session_ticket_snapshot_sein(self) -> str:
        """Serialize SessionTicket security_interceptor registry state as JSON snapshot."""
        aut_sein_sessio_rows = [
            {
                "id": r.session_ticket_id,
                "stage": r.authentication_sein_stage,
                "attempt_rate": r.attempt_rate_sein,
                "score": r.compute_session_ticket_score_sein(),
            }
            for r in self._aut_sein_sessio_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "security_interceptor", "entity": "SessionTicket", "rows": aut_sein_sessio_rows}, indent=2)

@dataclass
class AuthenticationSecurityInterceptorLockoutCounterRecord:
    """Security Boundary Interceptor record for LockoutCounter in Authentication (AUT)."""
    lockout_counter_id: str
    authentication_sein_stage: str = "AUTHENTICATED"
    lockout_score_sein: float = 18.3
    aut_sein_lockou_tags: List[str] = field(default_factory=lambda: ["AUT", "sein", "lockout_counter"])
    aut_sein_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_counter_score_sein(self, weight: float = 1.76) -> float:
        """Evaluate sein weighted lockout_score score for LockoutCounter."""
        aut_sein_lockou_raw = (self.lockout_score_sein * weight) + 2.3
        aut_sein_lockou_clamped = max(16.0, min(158.0, aut_sein_lockou_raw))
        return round(aut_sein_lockou_clamped, 4)

    def validate_lockout_counter_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LockoutCounter security_interceptor invariants and lockout_score bounds [16.0, 158.0]."""
        aut_sein_lockou_issues: List[str] = []
        if not self.lockout_counter_id:
            aut_sein_lockou_issues.append("AUT-sein-02: missing lockout_counter_id")
        if self.lockout_score_sein < 16.0 or self.lockout_score_sein > 158.0:
            aut_sein_lockou_issues.append(f"AUT-sein-02: lockout_score={self.lockout_score_sein} outside [16.0, 158.0]")
        if self.authentication_sein_stage not in AUT_SECURITY_INTERCEPTOR_STATES:
            aut_sein_lockou_issues.append(f"AUT-sein-02: invalid stage {self.authentication_sein_stage}")
        return len(aut_sein_lockou_issues) == 0, aut_sein_lockou_issues


class AuthenticationSecurityInterceptorLockoutCounterProcessor:
    """Security Boundary Interceptor processor for LockoutCounter within Authentication (AUT)."""

    AUT_LOCKOUT_COUNTER_LIMIT = 158
    AUT_LOCKOUT_COUNTER_FACTOR = 1.76

    def __init__(self):
        self._aut_sein_lockou_registry: Dict[str, AuthenticationSecurityInterceptorLockoutCounterRecord] = {}
        self._aut_sein_lockou_audit: List[str] = []

    def upsert_lockout_counter_sein(self, rec_id: str, value: float, stage: str = "AUTHENTICATED") -> AuthenticationSecurityInterceptorLockoutCounterRecord:
        """Create or update LockoutCounter record with lockout_score in security_interceptor."""
        aut_sein_lockou_rec = AuthenticationSecurityInterceptorLockoutCounterRecord(
            lockout_counter_id=rec_id,
            authentication_sein_stage=stage,
            lockout_score_sein=float(value),
        )
        self._aut_sein_lockou_registry[rec_id] = aut_sein_lockou_rec
        self._aut_sein_lockou_audit.append(f"AUT:sein:LockoutCounter:{rec_id}={value:.2f}")
        return aut_sein_lockou_rec

    def evaluate_lockout_counter_cohort(self, aut_sein_lockou_samples: List[float]) -> Dict[str, Any]:
        """Compute LockoutCounter cohort dispersion and z-score outlier count."""
        if not aut_sein_lockou_samples:
            return {"entity": "LockoutCounter", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        aut_sein_lockou_scaled = [round((v * self.AUT_LOCKOUT_COUNTER_FACTOR) + 2.3, 4) for v in aut_sein_lockou_samples]
        aut_sein_lockou_n = len(aut_sein_lockou_scaled)
        aut_sein_lockou_mean = sum(aut_sein_lockou_scaled) / float(aut_sein_lockou_n)
        aut_sein_lockou_var = sum((x - aut_sein_lockou_mean) ** 2 for x in aut_sein_lockou_scaled) / float(aut_sein_lockou_n)
        aut_sein_lockou_std = math.sqrt(aut_sein_lockou_var) or 1e-6
        aut_sein_lockou_outliers = sum(1 for x in aut_sein_lockou_scaled if abs(x - aut_sein_lockou_mean) > 2.0 * aut_sein_lockou_std)
        return {
            "entity": "LockoutCounter",
            "metric": "lockout_score",
            "count": aut_sein_lockou_n,
            "mean": round(aut_sein_lockou_mean, 4),
            "std_dev": round(aut_sein_lockou_std, 4),
            "outliers": aut_sein_lockou_outliers,
        }

    def filter_lockout_counter_above_sein(self, min_lockout_score: float = 19.5) -> List[AuthenticationSecurityInterceptorLockoutCounterRecord]:
        """Return LockoutCounter records in security_interceptor where lockout_score_sein >= threshold."""
        return [r for r in self._aut_sein_lockou_registry.values() if r.lockout_score_sein >= min_lockout_score]

    def export_lockout_counter_snapshot_sein(self) -> str:
        """Serialize LockoutCounter security_interceptor registry state as JSON snapshot."""
        aut_sein_lockou_rows = [
            {
                "id": r.lockout_counter_id,
                "stage": r.authentication_sein_stage,
                "lockout_score": r.lockout_score_sein,
                "score": r.compute_lockout_counter_score_sein(),
            }
            for r in self._aut_sein_lockou_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "security_interceptor", "entity": "LockoutCounter", "rows": aut_sein_lockou_rows}, indent=2)

@dataclass
class AuthenticationSecurityInterceptorPortalBoundaryRecord:
    """Security Boundary Interceptor record for PortalBoundary in Authentication (AUT)."""
    portal_boundary_id: str
    authentication_sein_stage: str = "CHALLENGED"
    token_ttl_sein: float = 3.7
    aut_sein_portal_tags: List[str] = field(default_factory=lambda: ["AUT", "sein", "portal_boundary"])
    aut_sein_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_boundary_score_sein(self, weight: float = 1.08) -> float:
        """Evaluate sein weighted token_ttl score for PortalBoundary."""
        aut_sein_portal_raw = (self.token_ttl_sein * weight) + 1.7
        aut_sein_portal_clamped = max(2.0, min(187.0, aut_sein_portal_raw))
        return round(aut_sein_portal_clamped, 4)

    def validate_portal_boundary_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PortalBoundary security_interceptor invariants and token_ttl bounds [2.0, 187.0]."""
        aut_sein_portal_issues: List[str] = []
        if not self.portal_boundary_id:
            aut_sein_portal_issues.append("AUT-sein-03: missing portal_boundary_id")
        if self.token_ttl_sein < 2.0 or self.token_ttl_sein > 187.0:
            aut_sein_portal_issues.append(f"AUT-sein-03: token_ttl={self.token_ttl_sein} outside [2.0, 187.0]")
        if self.authentication_sein_stage not in AUT_SECURITY_INTERCEPTOR_STATES:
            aut_sein_portal_issues.append(f"AUT-sein-03: invalid stage {self.authentication_sein_stage}")
        return len(aut_sein_portal_issues) == 0, aut_sein_portal_issues


class AuthenticationSecurityInterceptorPortalBoundaryProcessor:
    """Security Boundary Interceptor processor for PortalBoundary within Authentication (AUT)."""

    AUT_PORTAL_BOUNDARY_LIMIT = 187
    AUT_PORTAL_BOUNDARY_FACTOR = 1.08

    def __init__(self):
        self._aut_sein_portal_registry: Dict[str, AuthenticationSecurityInterceptorPortalBoundaryRecord] = {}
        self._aut_sein_portal_audit: List[str] = []

    def upsert_portal_boundary_sein(self, rec_id: str, value: float, stage: str = "CHALLENGED") -> AuthenticationSecurityInterceptorPortalBoundaryRecord:
        """Create or update PortalBoundary record with token_ttl in security_interceptor."""
        aut_sein_portal_rec = AuthenticationSecurityInterceptorPortalBoundaryRecord(
            portal_boundary_id=rec_id,
            authentication_sein_stage=stage,
            token_ttl_sein=float(value),
        )
        self._aut_sein_portal_registry[rec_id] = aut_sein_portal_rec
        self._aut_sein_portal_audit.append(f"AUT:sein:PortalBoundary:{rec_id}={value:.2f}")
        return aut_sein_portal_rec

    def smooth_portal_boundary_series(self, aut_sein_portal_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over PortalBoundary token_ttl time series."""
        if not aut_sein_portal_series:
            return {"entity": "PortalBoundary", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        aut_sein_portal_ema = aut_sein_portal_series[0] * self.AUT_PORTAL_BOUNDARY_FACTOR
        aut_sein_portal_prev = aut_sein_portal_ema
        for aut_sein_portal_pt in aut_sein_portal_series[1:]:
            aut_sein_portal_prev = aut_sein_portal_ema
            aut_sein_portal_adj = (aut_sein_portal_pt * self.AUT_PORTAL_BOUNDARY_FACTOR) + 1.7
            aut_sein_portal_ema = (alpha * aut_sein_portal_adj) + ((1.0 - alpha) * aut_sein_portal_ema)
        return {
            "entity": "PortalBoundary",
            "metric": "token_ttl",
            "ema": round(aut_sein_portal_ema, 4),
            "slope": round(aut_sein_portal_ema - aut_sein_portal_prev, 4),
        }

    def filter_portal_boundary_above_sein(self, min_token_ttl: float = 9.0) -> List[AuthenticationSecurityInterceptorPortalBoundaryRecord]:
        """Return PortalBoundary records in security_interceptor where token_ttl_sein >= threshold."""
        return [r for r in self._aut_sein_portal_registry.values() if r.token_ttl_sein >= min_token_ttl]

    def export_portal_boundary_snapshot_sein(self) -> str:
        """Serialize PortalBoundary security_interceptor registry state as JSON snapshot."""
        aut_sein_portal_rows = [
            {
                "id": r.portal_boundary_id,
                "stage": r.authentication_sein_stage,
                "token_ttl": r.token_ttl_sein,
                "score": r.compute_portal_boundary_score_sein(),
            }
            for r in self._aut_sein_portal_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "security_interceptor", "entity": "PortalBoundary", "rows": aut_sein_portal_rows}, indent=2)

@dataclass
class AuthenticationSecurityInterceptorCredentialSaltRecord:
    """Security Boundary Interceptor record for CredentialSalt in Authentication (AUT)."""
    credential_salt_id: str
    authentication_sein_stage: str = "REVOKED"
    entropy_bits_sein: float = 14.1
    aut_sein_creden_tags: List[str] = field(default_factory=lambda: ["AUT", "sein", "credential_salt"])
    aut_sein_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_salt_score_sein(self, weight: float = 1.25) -> float:
        """Evaluate sein weighted entropy_bits score for CredentialSalt."""
        aut_sein_creden_raw = (self.entropy_bits_sein * weight) + 1.1
        aut_sein_creden_clamped = max(13.0, min(66.0, aut_sein_creden_raw))
        return round(aut_sein_creden_clamped, 4)

    def validate_credential_salt_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CredentialSalt security_interceptor invariants and entropy_bits bounds [13.0, 66.0]."""
        aut_sein_creden_issues: List[str] = []
        if not self.credential_salt_id:
            aut_sein_creden_issues.append("AUT-sein-04: missing credential_salt_id")
        if self.entropy_bits_sein < 13.0 or self.entropy_bits_sein > 66.0:
            aut_sein_creden_issues.append(f"AUT-sein-04: entropy_bits={self.entropy_bits_sein} outside [13.0, 66.0]")
        if self.authentication_sein_stage not in AUT_SECURITY_INTERCEPTOR_STATES:
            aut_sein_creden_issues.append(f"AUT-sein-04: invalid stage {self.authentication_sein_stage}")
        return len(aut_sein_creden_issues) == 0, aut_sein_creden_issues


class AuthenticationSecurityInterceptorCredentialSaltProcessor:
    """Security Boundary Interceptor processor for CredentialSalt within Authentication (AUT)."""

    AUT_CREDENTIAL_SALT_LIMIT = 66
    AUT_CREDENTIAL_SALT_FACTOR = 1.25

    def __init__(self):
        self._aut_sein_creden_registry: Dict[str, AuthenticationSecurityInterceptorCredentialSaltRecord] = {}
        self._aut_sein_creden_audit: List[str] = []

    def upsert_credential_salt_sein(self, rec_id: str, value: float, stage: str = "REVOKED") -> AuthenticationSecurityInterceptorCredentialSaltRecord:
        """Create or update CredentialSalt record with entropy_bits in security_interceptor."""
        aut_sein_creden_rec = AuthenticationSecurityInterceptorCredentialSaltRecord(
            credential_salt_id=rec_id,
            authentication_sein_stage=stage,
            entropy_bits_sein=float(value),
        )
        self._aut_sein_creden_registry[rec_id] = aut_sein_creden_rec
        self._aut_sein_creden_audit.append(f"AUT:sein:CredentialSalt:{rec_id}={value:.2f}")
        return aut_sein_creden_rec

    def quantiles_credential_salt_band(self, aut_sein_creden_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CredentialSalt entropy_bits."""
        if not aut_sein_creden_values:
            return {"entity": "CredentialSalt", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aut_sein_creden_sorted = sorted(round(v * self.AUT_CREDENTIAL_SALT_FACTOR + 1.1, 4) for v in aut_sein_creden_values)
        aut_sein_creden_k = len(aut_sein_creden_sorted) - 1
        aut_sein_creden_p25 = aut_sein_creden_sorted[int(0.25 * aut_sein_creden_k)]
        aut_sein_creden_p50 = aut_sein_creden_sorted[int(0.50 * aut_sein_creden_k)]
        aut_sein_creden_p90 = aut_sein_creden_sorted[int(0.90 * aut_sein_creden_k)]
        return {
            "entity": "CredentialSalt",
            "metric": "entropy_bits",
            "p25": aut_sein_creden_p25,
            "p50": aut_sein_creden_p50,
            "p90": aut_sein_creden_p90,
        }

    def filter_credential_salt_above_sein(self, min_entropy_bits: float = 23.5) -> List[AuthenticationSecurityInterceptorCredentialSaltRecord]:
        """Return CredentialSalt records in security_interceptor where entropy_bits_sein >= threshold."""
        return [r for r in self._aut_sein_creden_registry.values() if r.entropy_bits_sein >= min_entropy_bits]

    def export_credential_salt_snapshot_sein(self) -> str:
        """Serialize CredentialSalt security_interceptor registry state as JSON snapshot."""
        aut_sein_creden_rows = [
            {
                "id": r.credential_salt_id,
                "stage": r.authentication_sein_stage,
                "entropy_bits": r.entropy_bits_sein,
                "score": r.compute_credential_salt_score_sein(),
            }
            for r in self._aut_sein_creden_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "security_interceptor", "entity": "CredentialSalt", "rows": aut_sein_creden_rows}, indent=2)

@dataclass
class AuthenticationSecurityInterceptorTokenRevocationRecord:
    """Security Boundary Interceptor record for TokenRevocation in Authentication (AUT)."""
    token_revocation_id: str
    authentication_sein_stage: str = "ISSUED"
    attempt_rate_sein: float = 24.5
    aut_sein_token__tags: List[str] = field(default_factory=lambda: ["AUT", "sein", "token_revocation"])
    aut_sein_token__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_token_revocation_score_sein(self, weight: float = 1.42) -> float:
        """Evaluate sein weighted attempt_rate score for TokenRevocation."""
        aut_sein_token__raw = (self.attempt_rate_sein * weight) + 0.5
        aut_sein_token__clamped = max(24.0, min(95.0, aut_sein_token__raw))
        return round(aut_sein_token__clamped, 4)

    def validate_token_revocation_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TokenRevocation security_interceptor invariants and attempt_rate bounds [24.0, 95.0]."""
        aut_sein_token__issues: List[str] = []
        if not self.token_revocation_id:
            aut_sein_token__issues.append("AUT-sein-05: missing token_revocation_id")
        if self.attempt_rate_sein < 24.0 or self.attempt_rate_sein > 95.0:
            aut_sein_token__issues.append(f"AUT-sein-05: attempt_rate={self.attempt_rate_sein} outside [24.0, 95.0]")
        if self.authentication_sein_stage not in AUT_SECURITY_INTERCEPTOR_STATES:
            aut_sein_token__issues.append(f"AUT-sein-05: invalid stage {self.authentication_sein_stage}")
        return len(aut_sein_token__issues) == 0, aut_sein_token__issues


class AuthenticationSecurityInterceptorTokenRevocationProcessor:
    """Security Boundary Interceptor processor for TokenRevocation within Authentication (AUT)."""

    AUT_TOKEN_REVOCATION_LIMIT = 95
    AUT_TOKEN_REVOCATION_FACTOR = 1.42

    def __init__(self):
        self._aut_sein_token__registry: Dict[str, AuthenticationSecurityInterceptorTokenRevocationRecord] = {}
        self._aut_sein_token__audit: List[str] = []

    def upsert_token_revocation_sein(self, rec_id: str, value: float, stage: str = "ISSUED") -> AuthenticationSecurityInterceptorTokenRevocationRecord:
        """Create or update TokenRevocation record with attempt_rate in security_interceptor."""
        aut_sein_token__rec = AuthenticationSecurityInterceptorTokenRevocationRecord(
            token_revocation_id=rec_id,
            authentication_sein_stage=stage,
            attempt_rate_sein=float(value),
        )
        self._aut_sein_token__registry[rec_id] = aut_sein_token__rec
        self._aut_sein_token__audit.append(f"AUT:sein:TokenRevocation:{rec_id}={value:.2f}")
        return aut_sein_token__rec

    def audit_token_revocation_drift(self, aut_sein_token__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TokenRevocation threshold drift and integrity digest."""
        aut_sein_token__breaches = [x for x in aut_sein_token__obs if x < 24.0 or x > 95.0]
        aut_sein_token__digest_src = f"AUT:sein:TokenRevocation:{len(aut_sein_token__obs)}:{len(aut_sein_token__breaches)}"
        aut_sein_token__digest = hashlib.sha256(aut_sein_token__digest_src.encode("utf-8")).hexdigest()[:16]
        aut_sein_token__ratio = round(len(aut_sein_token__breaches) / float(len(aut_sein_token__obs)), 4) if aut_sein_token__obs else 0.0
        return {
            "entity": "TokenRevocation",
            "total": len(aut_sein_token__obs),
            "breaches": len(aut_sein_token__breaches),
            "breach_ratio": aut_sein_token__ratio,
            "digest": aut_sein_token__digest,
        }

    def filter_token_revocation_above_sein(self, min_attempt_rate: float = 38.0) -> List[AuthenticationSecurityInterceptorTokenRevocationRecord]:
        """Return TokenRevocation records in security_interceptor where attempt_rate_sein >= threshold."""
        return [r for r in self._aut_sein_token__registry.values() if r.attempt_rate_sein >= min_attempt_rate]

    def export_token_revocation_snapshot_sein(self) -> str:
        """Serialize TokenRevocation security_interceptor registry state as JSON snapshot."""
        aut_sein_token__rows = [
            {
                "id": r.token_revocation_id,
                "stage": r.authentication_sein_stage,
                "attempt_rate": r.attempt_rate_sein,
                "score": r.compute_token_revocation_score_sein(),
            }
            for r in self._aut_sein_token__registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "security_interceptor", "entity": "TokenRevocation", "rows": aut_sein_token__rows}, indent=2)

@dataclass
class AuthenticationSecurityInterceptorMfaChallengeRecord:
    """Security Boundary Interceptor record for MfaChallenge in Authentication (AUT)."""
    mfa_challenge_id: str
    authentication_sein_stage: str = "AUTHENTICATED"
    lockout_score_sein: float = 14.6
    aut_sein_mfa_ch_tags: List[str] = field(default_factory=lambda: ["AUT", "sein", "mfa_challenge"])
    aut_sein_mfa_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mfa_challenge_score_sein(self, weight: float = 1.59) -> float:
        """Evaluate sein weighted lockout_score score for MfaChallenge."""
        aut_sein_mfa_ch_raw = (self.lockout_score_sein * weight) + 4.6
        aut_sein_mfa_ch_clamped = max(10.0, min(124.0, aut_sein_mfa_ch_raw))
        return round(aut_sein_mfa_ch_clamped, 4)

    def validate_mfa_challenge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MfaChallenge security_interceptor invariants and lockout_score bounds [10.0, 124.0]."""
        aut_sein_mfa_ch_issues: List[str] = []
        if not self.mfa_challenge_id:
            aut_sein_mfa_ch_issues.append("AUT-sein-06: missing mfa_challenge_id")
        if self.lockout_score_sein < 10.0 or self.lockout_score_sein > 124.0:
            aut_sein_mfa_ch_issues.append(f"AUT-sein-06: lockout_score={self.lockout_score_sein} outside [10.0, 124.0]")
        if self.authentication_sein_stage not in AUT_SECURITY_INTERCEPTOR_STATES:
            aut_sein_mfa_ch_issues.append(f"AUT-sein-06: invalid stage {self.authentication_sein_stage}")
        return len(aut_sein_mfa_ch_issues) == 0, aut_sein_mfa_ch_issues


class AuthenticationSecurityInterceptorMfaChallengeProcessor:
    """Security Boundary Interceptor processor for MfaChallenge within Authentication (AUT)."""

    AUT_MFA_CHALLENGE_LIMIT = 124
    AUT_MFA_CHALLENGE_FACTOR = 1.59

    def __init__(self):
        self._aut_sein_mfa_ch_registry: Dict[str, AuthenticationSecurityInterceptorMfaChallengeRecord] = {}
        self._aut_sein_mfa_ch_audit: List[str] = []

    def upsert_mfa_challenge_sein(self, rec_id: str, value: float, stage: str = "AUTHENTICATED") -> AuthenticationSecurityInterceptorMfaChallengeRecord:
        """Create or update MfaChallenge record with lockout_score in security_interceptor."""
        aut_sein_mfa_ch_rec = AuthenticationSecurityInterceptorMfaChallengeRecord(
            mfa_challenge_id=rec_id,
            authentication_sein_stage=stage,
            lockout_score_sein=float(value),
        )
        self._aut_sein_mfa_ch_registry[rec_id] = aut_sein_mfa_ch_rec
        self._aut_sein_mfa_ch_audit.append(f"AUT:sein:MfaChallenge:{rec_id}={value:.2f}")
        return aut_sein_mfa_ch_rec

    def entropy_mfa_challenge_buckets(self, aut_sein_mfa_ch_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MfaChallenge."""
        if not aut_sein_mfa_ch_points:
            return {"entity": "MfaChallenge", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        aut_sein_mfa_ch_lo, aut_sein_mfa_ch_hi = min(aut_sein_mfa_ch_points), max(aut_sein_mfa_ch_points)
        aut_sein_mfa_ch_span = (aut_sein_mfa_ch_hi - aut_sein_mfa_ch_lo) or 1.0
        aut_sein_mfa_ch_hist = [0] * bins
        for aut_sein_mfa_ch_p in aut_sein_mfa_ch_points:
            aut_sein_mfa_ch_bi = min(bins - 1, int(((aut_sein_mfa_ch_p - aut_sein_mfa_ch_lo) / aut_sein_mfa_ch_span) * bins))
            aut_sein_mfa_ch_hist[aut_sein_mfa_ch_bi] += 1
        aut_sein_mfa_ch_tot = float(len(aut_sein_mfa_ch_points))
        aut_sein_mfa_ch_ent = -sum((c / aut_sein_mfa_ch_tot) * math.log2(c / aut_sein_mfa_ch_tot) for c in aut_sein_mfa_ch_hist if c > 0)
        return {
            "entity": "MfaChallenge",
            "bins": aut_sein_mfa_ch_hist,
            "entropy": round(aut_sein_mfa_ch_ent, 4),
        }

    def filter_mfa_challenge_above_sein(self, min_lockout_score: float = 27.5) -> List[AuthenticationSecurityInterceptorMfaChallengeRecord]:
        """Return MfaChallenge records in security_interceptor where lockout_score_sein >= threshold."""
        return [r for r in self._aut_sein_mfa_ch_registry.values() if r.lockout_score_sein >= min_lockout_score]

    def export_mfa_challenge_snapshot_sein(self) -> str:
        """Serialize MfaChallenge security_interceptor registry state as JSON snapshot."""
        aut_sein_mfa_ch_rows = [
            {
                "id": r.mfa_challenge_id,
                "stage": r.authentication_sein_stage,
                "lockout_score": r.lockout_score_sein,
                "score": r.compute_mfa_challenge_score_sein(),
            }
            for r in self._aut_sein_mfa_ch_registry.values()
        ]
        return json.dumps({"domain": "authentication", "module": "security_interceptor", "entity": "MfaChallenge", "rows": aut_sein_mfa_ch_rows}, indent=2)
