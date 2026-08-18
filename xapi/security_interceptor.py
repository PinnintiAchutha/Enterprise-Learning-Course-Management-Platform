"""Enterprise LMS Xapi: Security Boundary Interceptor.

Domain Code: XAP | Module: xapi.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for StatementBody, LrsStore, and ActorProfile.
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

XAP_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
XAP_SECURITY_INTERCEPTOR_SEED = 465
XAP_SECURITY_INTERCEPTOR_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_SECURITY_INTERCEPTOR_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiSecurityInterceptorDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.4
    batch_bytes: float = 1.75
    schema_score: float = 25.0
    query_ms: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_security_interceptor_465"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_xap_map(self) -> Dict[str, Any]:
        """Convert StatementBody descriptor to canonical dictionary."""
        return {
            "xapi_uid": self.xapi_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "ingest_rate": self.ingest_rate,
            "batch_bytes": self.batch_bytes,
            "schema_score": self.schema_score,
            "query_ms": self.query_ms,
            "signature": self.signature_xap(),
        }

class XapiSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Xapi (XAP)."""

    def __init__(self, capacity: float = 45.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._xapi_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_statement_body_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for StatementBody actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._xapi_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._xapi_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._xapi_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_lrs_store_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from LrsStore input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class XapiSecurityInterceptorStatementBodyRecord:
    """Security Boundary Interceptor record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_sein_stage: str = "RECEIVED"
    ingest_rate_sein: float = 19.2
    xap_sein_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "statement_body"])
    xap_sein_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_sein(self, weight: float = 1.4) -> float:
        """Evaluate sein weighted ingest_rate score for StatementBody."""
        xap_sein_statem_raw = (self.ingest_rate_sein * weight) + 3.2
        xap_sein_statem_clamped = max(16.0, min(65.0, xap_sein_statem_raw))
        return round(xap_sein_statem_clamped, 4)

    def validate_statement_body_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody security_interceptor invariants and ingest_rate bounds [16.0, 65.0]."""
        xap_sein_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_sein_statem_issues.append("XAP-sein-01: missing statement_body_id")
        if self.ingest_rate_sein < 16.0 or self.ingest_rate_sein > 65.0:
            xap_sein_statem_issues.append(f"XAP-sein-01: ingest_rate={self.ingest_rate_sein} outside [16.0, 65.0]")
        if self.xapi_sein_stage not in XAP_SECURITY_INTERCEPTOR_STATES:
            xap_sein_statem_issues.append(f"XAP-sein-01: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_statem_issues) == 0, xap_sein_statem_issues


class XapiSecurityInterceptorStatementBodyProcessor:
    """Security Boundary Interceptor processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 65
    XAP_STATEMENT_BODY_FACTOR = 1.4

    def __init__(self):
        self._xap_sein_statem_registry: Dict[str, XapiSecurityInterceptorStatementBodyRecord] = {}
        self._xap_sein_statem_audit: List[str] = []

    def upsert_statement_body_sein(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiSecurityInterceptorStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in security_interceptor."""
        xap_sein_statem_rec = XapiSecurityInterceptorStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_sein_stage=stage,
            ingest_rate_sein=float(value),
        )
        self._xap_sein_statem_registry[rec_id] = xap_sein_statem_rec
        self._xap_sein_statem_audit.append(f"XAP:sein:StatementBody:{rec_id}={value:.2f}")
        return xap_sein_statem_rec

    def entropy_statement_body_buckets(self, xap_sein_statem_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for StatementBody."""
        if not xap_sein_statem_points:
            return {"entity": "StatementBody", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        xap_sein_statem_lo, xap_sein_statem_hi = min(xap_sein_statem_points), max(xap_sein_statem_points)
        xap_sein_statem_span = (xap_sein_statem_hi - xap_sein_statem_lo) or 1.0
        xap_sein_statem_hist = [0] * bins
        for xap_sein_statem_p in xap_sein_statem_points:
            xap_sein_statem_bi = min(bins - 1, int(((xap_sein_statem_p - xap_sein_statem_lo) / xap_sein_statem_span) * bins))
            xap_sein_statem_hist[xap_sein_statem_bi] += 1
        xap_sein_statem_tot = float(len(xap_sein_statem_points))
        xap_sein_statem_ent = -sum((c / xap_sein_statem_tot) * math.log2(c / xap_sein_statem_tot) for c in xap_sein_statem_hist if c > 0)
        return {
            "entity": "StatementBody",
            "bins": xap_sein_statem_hist,
            "entropy": round(xap_sein_statem_ent, 4),
        }

    def filter_statement_body_above_sein(self, min_ingest_rate: float = 16.0) -> List[XapiSecurityInterceptorStatementBodyRecord]:
        """Return StatementBody records in security_interceptor where ingest_rate_sein >= threshold."""
        return [r for r in self._xap_sein_statem_registry.values() if r.ingest_rate_sein >= min_ingest_rate]

    def export_statement_body_snapshot_sein(self) -> str:
        """Serialize StatementBody security_interceptor registry state as JSON snapshot."""
        xap_sein_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_sein_stage,
                "ingest_rate": r.ingest_rate_sein,
                "score": r.compute_statement_body_score_sein(),
            }
            for r in self._xap_sein_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "security_interceptor", "entity": "StatementBody", "rows": xap_sein_statem_rows}, indent=2)

@dataclass
class XapiSecurityInterceptorLrsStoreRecord:
    """Security Boundary Interceptor record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_sein_stage: str = "VALIDATED"
    batch_bytes_sein: float = 4.7
    xap_sein_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "lrs_store"])
    xap_sein_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_sein(self, weight: float = 1.57) -> float:
        """Evaluate sein weighted batch_bytes score for LrsStore."""
        xap_sein_lrs_st_raw = (self.batch_bytes_sein * weight) + 2.7
        xap_sein_lrs_st_clamped = max(2.0, min(94.0, xap_sein_lrs_st_raw))
        return round(xap_sein_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore security_interceptor invariants and batch_bytes bounds [2.0, 94.0]."""
        xap_sein_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_sein_lrs_st_issues.append("XAP-sein-02: missing lrs_store_id")
        if self.batch_bytes_sein < 2.0 or self.batch_bytes_sein > 94.0:
            xap_sein_lrs_st_issues.append(f"XAP-sein-02: batch_bytes={self.batch_bytes_sein} outside [2.0, 94.0]")
        if self.xapi_sein_stage not in XAP_SECURITY_INTERCEPTOR_STATES:
            xap_sein_lrs_st_issues.append(f"XAP-sein-02: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_lrs_st_issues) == 0, xap_sein_lrs_st_issues


class XapiSecurityInterceptorLrsStoreProcessor:
    """Security Boundary Interceptor processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 94
    XAP_LRS_STORE_FACTOR = 1.57

    def __init__(self):
        self._xap_sein_lrs_st_registry: Dict[str, XapiSecurityInterceptorLrsStoreRecord] = {}
        self._xap_sein_lrs_st_audit: List[str] = []

    def upsert_lrs_store_sein(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiSecurityInterceptorLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in security_interceptor."""
        xap_sein_lrs_st_rec = XapiSecurityInterceptorLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_sein_stage=stage,
            batch_bytes_sein=float(value),
        )
        self._xap_sein_lrs_st_registry[rec_id] = xap_sein_lrs_st_rec
        self._xap_sein_lrs_st_audit.append(f"XAP:sein:LrsStore:{rec_id}={value:.2f}")
        return xap_sein_lrs_st_rec

    def evaluate_lrs_store_cohort(self, xap_sein_lrs_st_samples: List[float]) -> Dict[str, Any]:
        """Compute LrsStore cohort dispersion and z-score outlier count."""
        if not xap_sein_lrs_st_samples:
            return {"entity": "LrsStore", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        xap_sein_lrs_st_scaled = [round((v * self.XAP_LRS_STORE_FACTOR) + 2.7, 4) for v in xap_sein_lrs_st_samples]
        xap_sein_lrs_st_n = len(xap_sein_lrs_st_scaled)
        xap_sein_lrs_st_mean = sum(xap_sein_lrs_st_scaled) / float(xap_sein_lrs_st_n)
        xap_sein_lrs_st_var = sum((x - xap_sein_lrs_st_mean) ** 2 for x in xap_sein_lrs_st_scaled) / float(xap_sein_lrs_st_n)
        xap_sein_lrs_st_std = math.sqrt(xap_sein_lrs_st_var) or 1e-6
        xap_sein_lrs_st_outliers = sum(1 for x in xap_sein_lrs_st_scaled if abs(x - xap_sein_lrs_st_mean) > 2.0 * xap_sein_lrs_st_std)
        return {
            "entity": "LrsStore",
            "metric": "batch_bytes",
            "count": xap_sein_lrs_st_n,
            "mean": round(xap_sein_lrs_st_mean, 4),
            "std_dev": round(xap_sein_lrs_st_std, 4),
            "outliers": xap_sein_lrs_st_outliers,
        }

    def filter_lrs_store_above_sein(self, min_batch_bytes: float = 5.5) -> List[XapiSecurityInterceptorLrsStoreRecord]:
        """Return LrsStore records in security_interceptor where batch_bytes_sein >= threshold."""
        return [r for r in self._xap_sein_lrs_st_registry.values() if r.batch_bytes_sein >= min_batch_bytes]

    def export_lrs_store_snapshot_sein(self) -> str:
        """Serialize LrsStore security_interceptor registry state as JSON snapshot."""
        xap_sein_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_sein_stage,
                "batch_bytes": r.batch_bytes_sein,
                "score": r.compute_lrs_store_score_sein(),
            }
            for r in self._xap_sein_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "security_interceptor", "entity": "LrsStore", "rows": xap_sein_lrs_st_rows}, indent=2)

@dataclass
class XapiSecurityInterceptorActorProfileRecord:
    """Security Boundary Interceptor record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_sein_stage: str = "STORED"
    schema_score_sein: float = 15.2
    xap_sein_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "actor_profile"])
    xap_sein_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_sein(self, weight: float = 1.74) -> float:
        """Evaluate sein weighted schema_score score for ActorProfile."""
        xap_sein_actor__raw = (self.schema_score_sein * weight) + 2.2
        xap_sein_actor__clamped = max(13.0, min(123.0, xap_sein_actor__raw))
        return round(xap_sein_actor__clamped, 4)

    def validate_actor_profile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile security_interceptor invariants and schema_score bounds [13.0, 123.0]."""
        xap_sein_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_sein_actor__issues.append("XAP-sein-03: missing actor_profile_id")
        if self.schema_score_sein < 13.0 or self.schema_score_sein > 123.0:
            xap_sein_actor__issues.append(f"XAP-sein-03: schema_score={self.schema_score_sein} outside [13.0, 123.0]")
        if self.xapi_sein_stage not in XAP_SECURITY_INTERCEPTOR_STATES:
            xap_sein_actor__issues.append(f"XAP-sein-03: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_actor__issues) == 0, xap_sein_actor__issues


class XapiSecurityInterceptorActorProfileProcessor:
    """Security Boundary Interceptor processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 123
    XAP_ACTOR_PROFILE_FACTOR = 1.74

    def __init__(self):
        self._xap_sein_actor__registry: Dict[str, XapiSecurityInterceptorActorProfileRecord] = {}
        self._xap_sein_actor__audit: List[str] = []

    def upsert_actor_profile_sein(self, rec_id: str, value: float, stage: str = "STORED") -> XapiSecurityInterceptorActorProfileRecord:
        """Create or update ActorProfile record with schema_score in security_interceptor."""
        xap_sein_actor__rec = XapiSecurityInterceptorActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_sein_stage=stage,
            schema_score_sein=float(value),
        )
        self._xap_sein_actor__registry[rec_id] = xap_sein_actor__rec
        self._xap_sein_actor__audit.append(f"XAP:sein:ActorProfile:{rec_id}={value:.2f}")
        return xap_sein_actor__rec

    def smooth_actor_profile_series(self, xap_sein_actor__series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over ActorProfile schema_score time series."""
        if not xap_sein_actor__series:
            return {"entity": "ActorProfile", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        xap_sein_actor__ema = xap_sein_actor__series[0] * self.XAP_ACTOR_PROFILE_FACTOR
        xap_sein_actor__prev = xap_sein_actor__ema
        for xap_sein_actor__pt in xap_sein_actor__series[1:]:
            xap_sein_actor__prev = xap_sein_actor__ema
            xap_sein_actor__adj = (xap_sein_actor__pt * self.XAP_ACTOR_PROFILE_FACTOR) + 2.2
            xap_sein_actor__ema = (alpha * xap_sein_actor__adj) + ((1.0 - alpha) * xap_sein_actor__ema)
        return {
            "entity": "ActorProfile",
            "metric": "schema_score",
            "ema": round(xap_sein_actor__ema, 4),
            "slope": round(xap_sein_actor__ema - xap_sein_actor__prev, 4),
        }

    def filter_actor_profile_above_sein(self, min_schema_score: float = 20.0) -> List[XapiSecurityInterceptorActorProfileRecord]:
        """Return ActorProfile records in security_interceptor where schema_score_sein >= threshold."""
        return [r for r in self._xap_sein_actor__registry.values() if r.schema_score_sein >= min_schema_score]

    def export_actor_profile_snapshot_sein(self) -> str:
        """Serialize ActorProfile security_interceptor registry state as JSON snapshot."""
        xap_sein_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_sein_stage,
                "schema_score": r.schema_score_sein,
                "score": r.compute_actor_profile_score_sein(),
            }
            for r in self._xap_sein_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "security_interceptor", "entity": "ActorProfile", "rows": xap_sein_actor__rows}, indent=2)

@dataclass
class XapiSecurityInterceptorVerbRegistryRecord:
    """Security Boundary Interceptor record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_sein_stage: str = "VOIDED"
    query_ms_sein: float = 25.7
    xap_sein_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "verb_registry"])
    xap_sein_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_sein(self, weight: float = 1.06) -> float:
        """Evaluate sein weighted query_ms score for VerbRegistry."""
        xap_sein_verb_r_raw = (self.query_ms_sein * weight) + 1.7
        xap_sein_verb_r_clamped = max(24.0, min(152.0, xap_sein_verb_r_raw))
        return round(xap_sein_verb_r_clamped, 4)

    def validate_verb_registry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry security_interceptor invariants and query_ms bounds [24.0, 152.0]."""
        xap_sein_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_sein_verb_r_issues.append("XAP-sein-04: missing verb_registry_id")
        if self.query_ms_sein < 24.0 or self.query_ms_sein > 152.0:
            xap_sein_verb_r_issues.append(f"XAP-sein-04: query_ms={self.query_ms_sein} outside [24.0, 152.0]")
        if self.xapi_sein_stage not in XAP_SECURITY_INTERCEPTOR_STATES:
            xap_sein_verb_r_issues.append(f"XAP-sein-04: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_verb_r_issues) == 0, xap_sein_verb_r_issues


class XapiSecurityInterceptorVerbRegistryProcessor:
    """Security Boundary Interceptor processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 152
    XAP_VERB_REGISTRY_FACTOR = 1.06

    def __init__(self):
        self._xap_sein_verb_r_registry: Dict[str, XapiSecurityInterceptorVerbRegistryRecord] = {}
        self._xap_sein_verb_r_audit: List[str] = []

    def upsert_verb_registry_sein(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiSecurityInterceptorVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in security_interceptor."""
        xap_sein_verb_r_rec = XapiSecurityInterceptorVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_sein_stage=stage,
            query_ms_sein=float(value),
        )
        self._xap_sein_verb_r_registry[rec_id] = xap_sein_verb_r_rec
        self._xap_sein_verb_r_audit.append(f"XAP:sein:VerbRegistry:{rec_id}={value:.2f}")
        return xap_sein_verb_r_rec

    def quantiles_verb_registry_band(self, xap_sein_verb_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VerbRegistry query_ms."""
        if not xap_sein_verb_r_values:
            return {"entity": "VerbRegistry", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_sein_verb_r_sorted = sorted(round(v * self.XAP_VERB_REGISTRY_FACTOR + 1.7, 4) for v in xap_sein_verb_r_values)
        xap_sein_verb_r_k = len(xap_sein_verb_r_sorted) - 1
        xap_sein_verb_r_p25 = xap_sein_verb_r_sorted[int(0.25 * xap_sein_verb_r_k)]
        xap_sein_verb_r_p50 = xap_sein_verb_r_sorted[int(0.50 * xap_sein_verb_r_k)]
        xap_sein_verb_r_p90 = xap_sein_verb_r_sorted[int(0.90 * xap_sein_verb_r_k)]
        return {
            "entity": "VerbRegistry",
            "metric": "query_ms",
            "p25": xap_sein_verb_r_p25,
            "p50": xap_sein_verb_r_p50,
            "p90": xap_sein_verb_r_p90,
        }

    def filter_verb_registry_above_sein(self, min_query_ms: float = 34.5) -> List[XapiSecurityInterceptorVerbRegistryRecord]:
        """Return VerbRegistry records in security_interceptor where query_ms_sein >= threshold."""
        return [r for r in self._xap_sein_verb_r_registry.values() if r.query_ms_sein >= min_query_ms]

    def export_verb_registry_snapshot_sein(self) -> str:
        """Serialize VerbRegistry security_interceptor registry state as JSON snapshot."""
        xap_sein_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_sein_stage,
                "query_ms": r.query_ms_sein,
                "score": r.compute_verb_registry_score_sein(),
            }
            for r in self._xap_sein_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "security_interceptor", "entity": "VerbRegistry", "rows": xap_sein_verb_r_rows}, indent=2)

@dataclass
class XapiSecurityInterceptorContextExtRecord:
    """Security Boundary Interceptor record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_sein_stage: str = "RECEIVED"
    ingest_rate_sein: float = 11.2
    xap_sein_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "context_ext"])
    xap_sein_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_sein(self, weight: float = 1.23) -> float:
        """Evaluate sein weighted ingest_rate score for ContextExt."""
        xap_sein_contex_raw = (self.ingest_rate_sein * weight) + 1.2
        xap_sein_contex_clamped = max(10.0, min(181.0, xap_sein_contex_raw))
        return round(xap_sein_contex_clamped, 4)

    def validate_context_ext_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt security_interceptor invariants and ingest_rate bounds [10.0, 181.0]."""
        xap_sein_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_sein_contex_issues.append("XAP-sein-05: missing context_ext_id")
        if self.ingest_rate_sein < 10.0 or self.ingest_rate_sein > 181.0:
            xap_sein_contex_issues.append(f"XAP-sein-05: ingest_rate={self.ingest_rate_sein} outside [10.0, 181.0]")
        if self.xapi_sein_stage not in XAP_SECURITY_INTERCEPTOR_STATES:
            xap_sein_contex_issues.append(f"XAP-sein-05: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_contex_issues) == 0, xap_sein_contex_issues


class XapiSecurityInterceptorContextExtProcessor:
    """Security Boundary Interceptor processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 181
    XAP_CONTEXT_EXT_FACTOR = 1.23

    def __init__(self):
        self._xap_sein_contex_registry: Dict[str, XapiSecurityInterceptorContextExtRecord] = {}
        self._xap_sein_contex_audit: List[str] = []

    def upsert_context_ext_sein(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiSecurityInterceptorContextExtRecord:
        """Create or update ContextExt record with ingest_rate in security_interceptor."""
        xap_sein_contex_rec = XapiSecurityInterceptorContextExtRecord(
            context_ext_id=rec_id,
            xapi_sein_stage=stage,
            ingest_rate_sein=float(value),
        )
        self._xap_sein_contex_registry[rec_id] = xap_sein_contex_rec
        self._xap_sein_contex_audit.append(f"XAP:sein:ContextExt:{rec_id}={value:.2f}")
        return xap_sein_contex_rec

    def audit_context_ext_drift(self, xap_sein_contex_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ContextExt threshold drift and integrity digest."""
        xap_sein_contex_breaches = [x for x in xap_sein_contex_obs if x < 10.0 or x > 181.0]
        xap_sein_contex_digest_src = f"XAP:sein:ContextExt:{len(xap_sein_contex_obs)}:{len(xap_sein_contex_breaches)}"
        xap_sein_contex_digest = hashlib.sha256(xap_sein_contex_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_sein_contex_ratio = round(len(xap_sein_contex_breaches) / float(len(xap_sein_contex_obs)), 4) if xap_sein_contex_obs else 0.0
        return {
            "entity": "ContextExt",
            "total": len(xap_sein_contex_obs),
            "breaches": len(xap_sein_contex_breaches),
            "breach_ratio": xap_sein_contex_ratio,
            "digest": xap_sein_contex_digest,
        }

    def filter_context_ext_above_sein(self, min_ingest_rate: float = 24.0) -> List[XapiSecurityInterceptorContextExtRecord]:
        """Return ContextExt records in security_interceptor where ingest_rate_sein >= threshold."""
        return [r for r in self._xap_sein_contex_registry.values() if r.ingest_rate_sein >= min_ingest_rate]

    def export_context_ext_snapshot_sein(self) -> str:
        """Serialize ContextExt security_interceptor registry state as JSON snapshot."""
        xap_sein_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_sein_stage,
                "ingest_rate": r.ingest_rate_sein,
                "score": r.compute_context_ext_score_sein(),
            }
            for r in self._xap_sein_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "security_interceptor", "entity": "ContextExt", "rows": xap_sein_contex_rows}, indent=2)

@dataclass
class XapiSecurityInterceptorVoidPointerRecord:
    """Security Boundary Interceptor record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_sein_stage: str = "VALIDATED"
    batch_bytes_sein: float = 21.7
    xap_sein_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "void_pointer"])
    xap_sein_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_sein(self, weight: float = 1.4) -> float:
        """Evaluate sein weighted batch_bytes score for VoidPointer."""
        xap_sein_void_p_raw = (self.batch_bytes_sein * weight) + 0.7
        xap_sein_void_p_clamped = max(21.0, min(60.0, xap_sein_void_p_raw))
        return round(xap_sein_void_p_clamped, 4)

    def validate_void_pointer_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer security_interceptor invariants and batch_bytes bounds [21.0, 60.0]."""
        xap_sein_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_sein_void_p_issues.append("XAP-sein-06: missing void_pointer_id")
        if self.batch_bytes_sein < 21.0 or self.batch_bytes_sein > 60.0:
            xap_sein_void_p_issues.append(f"XAP-sein-06: batch_bytes={self.batch_bytes_sein} outside [21.0, 60.0]")
        if self.xapi_sein_stage not in XAP_SECURITY_INTERCEPTOR_STATES:
            xap_sein_void_p_issues.append(f"XAP-sein-06: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_void_p_issues) == 0, xap_sein_void_p_issues


class XapiSecurityInterceptorVoidPointerProcessor:
    """Security Boundary Interceptor processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 60
    XAP_VOID_POINTER_FACTOR = 1.4

    def __init__(self):
        self._xap_sein_void_p_registry: Dict[str, XapiSecurityInterceptorVoidPointerRecord] = {}
        self._xap_sein_void_p_audit: List[str] = []

    def upsert_void_pointer_sein(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiSecurityInterceptorVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in security_interceptor."""
        xap_sein_void_p_rec = XapiSecurityInterceptorVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_sein_stage=stage,
            batch_bytes_sein=float(value),
        )
        self._xap_sein_void_p_registry[rec_id] = xap_sein_void_p_rec
        self._xap_sein_void_p_audit.append(f"XAP:sein:VoidPointer:{rec_id}={value:.2f}")
        return xap_sein_void_p_rec

    def entropy_void_pointer_buckets(self, xap_sein_void_p_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for VoidPointer."""
        if not xap_sein_void_p_points:
            return {"entity": "VoidPointer", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        xap_sein_void_p_lo, xap_sein_void_p_hi = min(xap_sein_void_p_points), max(xap_sein_void_p_points)
        xap_sein_void_p_span = (xap_sein_void_p_hi - xap_sein_void_p_lo) or 1.0
        xap_sein_void_p_hist = [0] * bins
        for xap_sein_void_p_p in xap_sein_void_p_points:
            xap_sein_void_p_bi = min(bins - 1, int(((xap_sein_void_p_p - xap_sein_void_p_lo) / xap_sein_void_p_span) * bins))
            xap_sein_void_p_hist[xap_sein_void_p_bi] += 1
        xap_sein_void_p_tot = float(len(xap_sein_void_p_points))
        xap_sein_void_p_ent = -sum((c / xap_sein_void_p_tot) * math.log2(c / xap_sein_void_p_tot) for c in xap_sein_void_p_hist if c > 0)
        return {
            "entity": "VoidPointer",
            "bins": xap_sein_void_p_hist,
            "entropy": round(xap_sein_void_p_ent, 4),
        }

    def filter_void_pointer_above_sein(self, min_batch_bytes: float = 38.5) -> List[XapiSecurityInterceptorVoidPointerRecord]:
        """Return VoidPointer records in security_interceptor where batch_bytes_sein >= threshold."""
        return [r for r in self._xap_sein_void_p_registry.values() if r.batch_bytes_sein >= min_batch_bytes]

    def export_void_pointer_snapshot_sein(self) -> str:
        """Serialize VoidPointer security_interceptor registry state as JSON snapshot."""
        xap_sein_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_sein_stage,
                "batch_bytes": r.batch_bytes_sein,
                "score": r.compute_void_pointer_score_sein(),
            }
            for r in self._xap_sein_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "security_interceptor", "entity": "VoidPointer", "rows": xap_sein_void_p_rows}, indent=2)
