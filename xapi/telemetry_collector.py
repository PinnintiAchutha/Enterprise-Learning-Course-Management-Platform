"""Enterprise LMS Xapi: Performance Telemetry Collector.

Domain Code: XAP | Module: xapi.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for StatementBody, LrsStore, and ActorProfile.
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

XAP_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
XAP_TELEMETRY_COLLECTOR_SEED = 451
XAP_TELEMETRY_COLLECTOR_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_TELEMETRY_COLLECTOR_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiTelemetryCollectorDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.26
    batch_bytes: float = 1.05
    schema_score: float = 11.0
    query_ms: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_telemetry_collector_451"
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

class XapiTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Xapi (XAP)."""

    def __init__(self, window_limit: int = 351):
        self.window_limit = window_limit
        self._xapi_samples: Dict[str, List[float]] = defaultdict(list)
        self._xapi_counters: Dict[str, int] = defaultdict(int)

    def record_statement_body_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._xapi_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._xapi_counters[operation] += 1

    def percentiles_lrs_store(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for LrsStore."""
        vals = sorted(self._xapi_samples.get(operation, []))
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
class XapiTelemetryCollectorStatementBodyRecord:
    """Performance Telemetry Collector record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_teco_stage: str = "RECEIVED"
    ingest_rate_teco: float = 5.7
    xap_teco_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "teco", "statement_body"])
    xap_teco_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_teco(self, weight: float = 1.26) -> float:
        """Evaluate teco weighted ingest_rate score for StatementBody."""
        xap_teco_statem_raw = (self.ingest_rate_teco * weight) + 3.7
        xap_teco_statem_clamped = max(2.0, min(51.0, xap_teco_statem_raw))
        return round(xap_teco_statem_clamped, 4)

    def validate_statement_body_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody telemetry_collector invariants and ingest_rate bounds [2.0, 51.0]."""
        xap_teco_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_teco_statem_issues.append("XAP-teco-01: missing statement_body_id")
        if self.ingest_rate_teco < 2.0 or self.ingest_rate_teco > 51.0:
            xap_teco_statem_issues.append(f"XAP-teco-01: ingest_rate={self.ingest_rate_teco} outside [2.0, 51.0]")
        if self.xapi_teco_stage not in XAP_TELEMETRY_COLLECTOR_STATES:
            xap_teco_statem_issues.append(f"XAP-teco-01: invalid stage {self.xapi_teco_stage}")
        return len(xap_teco_statem_issues) == 0, xap_teco_statem_issues


class XapiTelemetryCollectorStatementBodyProcessor:
    """Performance Telemetry Collector processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 51
    XAP_STATEMENT_BODY_FACTOR = 1.26

    def __init__(self):
        self._xap_teco_statem_registry: Dict[str, XapiTelemetryCollectorStatementBodyRecord] = {}
        self._xap_teco_statem_audit: List[str] = []

    def upsert_statement_body_teco(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiTelemetryCollectorStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in telemetry_collector."""
        xap_teco_statem_rec = XapiTelemetryCollectorStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_teco_stage=stage,
            ingest_rate_teco=float(value),
        )
        self._xap_teco_statem_registry[rec_id] = xap_teco_statem_rec
        self._xap_teco_statem_audit.append(f"XAP:teco:StatementBody:{rec_id}={value:.2f}")
        return xap_teco_statem_rec

    def quantiles_statement_body_band(self, xap_teco_statem_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StatementBody ingest_rate."""
        if not xap_teco_statem_values:
            return {"entity": "StatementBody", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_teco_statem_sorted = sorted(round(v * self.XAP_STATEMENT_BODY_FACTOR + 3.7, 4) for v in xap_teco_statem_values)
        xap_teco_statem_k = len(xap_teco_statem_sorted) - 1
        xap_teco_statem_p25 = xap_teco_statem_sorted[int(0.25 * xap_teco_statem_k)]
        xap_teco_statem_p50 = xap_teco_statem_sorted[int(0.50 * xap_teco_statem_k)]
        xap_teco_statem_p90 = xap_teco_statem_sorted[int(0.90 * xap_teco_statem_k)]
        return {
            "entity": "StatementBody",
            "metric": "ingest_rate",
            "p25": xap_teco_statem_p25,
            "p50": xap_teco_statem_p50,
            "p90": xap_teco_statem_p90,
        }

    def filter_statement_body_above_teco(self, min_ingest_rate: float = 2.0) -> List[XapiTelemetryCollectorStatementBodyRecord]:
        """Return StatementBody records in telemetry_collector where ingest_rate_teco >= threshold."""
        return [r for r in self._xap_teco_statem_registry.values() if r.ingest_rate_teco >= min_ingest_rate]

    def export_statement_body_snapshot_teco(self) -> str:
        """Serialize StatementBody telemetry_collector registry state as JSON snapshot."""
        xap_teco_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_teco_stage,
                "ingest_rate": r.ingest_rate_teco,
                "score": r.compute_statement_body_score_teco(),
            }
            for r in self._xap_teco_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "telemetry_collector", "entity": "StatementBody", "rows": xap_teco_statem_rows}, indent=2)

@dataclass
class XapiTelemetryCollectorLrsStoreRecord:
    """Performance Telemetry Collector record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_teco_stage: str = "VALIDATED"
    batch_bytes_teco: float = 14.8
    xap_teco_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "teco", "lrs_store"])
    xap_teco_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_teco(self, weight: float = 1.43) -> float:
        """Evaluate teco weighted batch_bytes score for LrsStore."""
        xap_teco_lrs_st_raw = (self.batch_bytes_teco * weight) + 1.8
        xap_teco_lrs_st_clamped = max(13.0, min(80.0, xap_teco_lrs_st_raw))
        return round(xap_teco_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore telemetry_collector invariants and batch_bytes bounds [13.0, 80.0]."""
        xap_teco_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_teco_lrs_st_issues.append("XAP-teco-02: missing lrs_store_id")
        if self.batch_bytes_teco < 13.0 or self.batch_bytes_teco > 80.0:
            xap_teco_lrs_st_issues.append(f"XAP-teco-02: batch_bytes={self.batch_bytes_teco} outside [13.0, 80.0]")
        if self.xapi_teco_stage not in XAP_TELEMETRY_COLLECTOR_STATES:
            xap_teco_lrs_st_issues.append(f"XAP-teco-02: invalid stage {self.xapi_teco_stage}")
        return len(xap_teco_lrs_st_issues) == 0, xap_teco_lrs_st_issues


class XapiTelemetryCollectorLrsStoreProcessor:
    """Performance Telemetry Collector processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 80
    XAP_LRS_STORE_FACTOR = 1.43

    def __init__(self):
        self._xap_teco_lrs_st_registry: Dict[str, XapiTelemetryCollectorLrsStoreRecord] = {}
        self._xap_teco_lrs_st_audit: List[str] = []

    def upsert_lrs_store_teco(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiTelemetryCollectorLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in telemetry_collector."""
        xap_teco_lrs_st_rec = XapiTelemetryCollectorLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_teco_stage=stage,
            batch_bytes_teco=float(value),
        )
        self._xap_teco_lrs_st_registry[rec_id] = xap_teco_lrs_st_rec
        self._xap_teco_lrs_st_audit.append(f"XAP:teco:LrsStore:{rec_id}={value:.2f}")
        return xap_teco_lrs_st_rec

    def audit_lrs_store_drift(self, xap_teco_lrs_st_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LrsStore threshold drift and integrity digest."""
        xap_teco_lrs_st_breaches = [x for x in xap_teco_lrs_st_obs if x < 13.0 or x > 80.0]
        xap_teco_lrs_st_digest_src = f"XAP:teco:LrsStore:{len(xap_teco_lrs_st_obs)}:{len(xap_teco_lrs_st_breaches)}"
        xap_teco_lrs_st_digest = hashlib.sha256(xap_teco_lrs_st_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_teco_lrs_st_ratio = round(len(xap_teco_lrs_st_breaches) / float(len(xap_teco_lrs_st_obs)), 4) if xap_teco_lrs_st_obs else 0.0
        return {
            "entity": "LrsStore",
            "total": len(xap_teco_lrs_st_obs),
            "breaches": len(xap_teco_lrs_st_breaches),
            "breach_ratio": xap_teco_lrs_st_ratio,
            "digest": xap_teco_lrs_st_digest,
        }

    def filter_lrs_store_above_teco(self, min_batch_bytes: float = 16.5) -> List[XapiTelemetryCollectorLrsStoreRecord]:
        """Return LrsStore records in telemetry_collector where batch_bytes_teco >= threshold."""
        return [r for r in self._xap_teco_lrs_st_registry.values() if r.batch_bytes_teco >= min_batch_bytes]

    def export_lrs_store_snapshot_teco(self) -> str:
        """Serialize LrsStore telemetry_collector registry state as JSON snapshot."""
        xap_teco_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_teco_stage,
                "batch_bytes": r.batch_bytes_teco,
                "score": r.compute_lrs_store_score_teco(),
            }
            for r in self._xap_teco_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "telemetry_collector", "entity": "LrsStore", "rows": xap_teco_lrs_st_rows}, indent=2)

@dataclass
class XapiTelemetryCollectorActorProfileRecord:
    """Performance Telemetry Collector record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_teco_stage: str = "STORED"
    schema_score_teco: float = 28.6
    xap_teco_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "teco", "actor_profile"])
    xap_teco_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_teco(self, weight: float = 1.6) -> float:
        """Evaluate teco weighted schema_score score for ActorProfile."""
        xap_teco_actor__raw = (self.schema_score_teco * weight) + 4.6
        xap_teco_actor__clamped = max(24.0, min(109.0, xap_teco_actor__raw))
        return round(xap_teco_actor__clamped, 4)

    def validate_actor_profile_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile telemetry_collector invariants and schema_score bounds [24.0, 109.0]."""
        xap_teco_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_teco_actor__issues.append("XAP-teco-03: missing actor_profile_id")
        if self.schema_score_teco < 24.0 or self.schema_score_teco > 109.0:
            xap_teco_actor__issues.append(f"XAP-teco-03: schema_score={self.schema_score_teco} outside [24.0, 109.0]")
        if self.xapi_teco_stage not in XAP_TELEMETRY_COLLECTOR_STATES:
            xap_teco_actor__issues.append(f"XAP-teco-03: invalid stage {self.xapi_teco_stage}")
        return len(xap_teco_actor__issues) == 0, xap_teco_actor__issues


class XapiTelemetryCollectorActorProfileProcessor:
    """Performance Telemetry Collector processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 109
    XAP_ACTOR_PROFILE_FACTOR = 1.6

    def __init__(self):
        self._xap_teco_actor__registry: Dict[str, XapiTelemetryCollectorActorProfileRecord] = {}
        self._xap_teco_actor__audit: List[str] = []

    def upsert_actor_profile_teco(self, rec_id: str, value: float, stage: str = "STORED") -> XapiTelemetryCollectorActorProfileRecord:
        """Create or update ActorProfile record with schema_score in telemetry_collector."""
        xap_teco_actor__rec = XapiTelemetryCollectorActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_teco_stage=stage,
            schema_score_teco=float(value),
        )
        self._xap_teco_actor__registry[rec_id] = xap_teco_actor__rec
        self._xap_teco_actor__audit.append(f"XAP:teco:ActorProfile:{rec_id}={value:.2f}")
        return xap_teco_actor__rec

    def entropy_actor_profile_buckets(self, xap_teco_actor__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ActorProfile."""
        if not xap_teco_actor__points:
            return {"entity": "ActorProfile", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        xap_teco_actor__lo, xap_teco_actor__hi = min(xap_teco_actor__points), max(xap_teco_actor__points)
        xap_teco_actor__span = (xap_teco_actor__hi - xap_teco_actor__lo) or 1.0
        xap_teco_actor__hist = [0] * bins
        for xap_teco_actor__p in xap_teco_actor__points:
            xap_teco_actor__bi = min(bins - 1, int(((xap_teco_actor__p - xap_teco_actor__lo) / xap_teco_actor__span) * bins))
            xap_teco_actor__hist[xap_teco_actor__bi] += 1
        xap_teco_actor__tot = float(len(xap_teco_actor__points))
        xap_teco_actor__ent = -sum((c / xap_teco_actor__tot) * math.log2(c / xap_teco_actor__tot) for c in xap_teco_actor__hist if c > 0)
        return {
            "entity": "ActorProfile",
            "bins": xap_teco_actor__hist,
            "entropy": round(xap_teco_actor__ent, 4),
        }

    def filter_actor_profile_above_teco(self, min_schema_score: float = 31.0) -> List[XapiTelemetryCollectorActorProfileRecord]:
        """Return ActorProfile records in telemetry_collector where schema_score_teco >= threshold."""
        return [r for r in self._xap_teco_actor__registry.values() if r.schema_score_teco >= min_schema_score]

    def export_actor_profile_snapshot_teco(self) -> str:
        """Serialize ActorProfile telemetry_collector registry state as JSON snapshot."""
        xap_teco_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_teco_stage,
                "schema_score": r.schema_score_teco,
                "score": r.compute_actor_profile_score_teco(),
            }
            for r in self._xap_teco_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "telemetry_collector", "entity": "ActorProfile", "rows": xap_teco_actor__rows}, indent=2)

@dataclass
class XapiTelemetryCollectorVerbRegistryRecord:
    """Performance Telemetry Collector record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_teco_stage: str = "VOIDED"
    query_ms_teco: float = 12.7
    xap_teco_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "teco", "verb_registry"])
    xap_teco_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_teco(self, weight: float = 1.77) -> float:
        """Evaluate teco weighted query_ms score for VerbRegistry."""
        xap_teco_verb_r_raw = (self.query_ms_teco * weight) + 2.7
        xap_teco_verb_r_clamped = max(10.0, min(138.0, xap_teco_verb_r_raw))
        return round(xap_teco_verb_r_clamped, 4)

    def validate_verb_registry_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry telemetry_collector invariants and query_ms bounds [10.0, 138.0]."""
        xap_teco_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_teco_verb_r_issues.append("XAP-teco-04: missing verb_registry_id")
        if self.query_ms_teco < 10.0 or self.query_ms_teco > 138.0:
            xap_teco_verb_r_issues.append(f"XAP-teco-04: query_ms={self.query_ms_teco} outside [10.0, 138.0]")
        if self.xapi_teco_stage not in XAP_TELEMETRY_COLLECTOR_STATES:
            xap_teco_verb_r_issues.append(f"XAP-teco-04: invalid stage {self.xapi_teco_stage}")
        return len(xap_teco_verb_r_issues) == 0, xap_teco_verb_r_issues


class XapiTelemetryCollectorVerbRegistryProcessor:
    """Performance Telemetry Collector processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 138
    XAP_VERB_REGISTRY_FACTOR = 1.77

    def __init__(self):
        self._xap_teco_verb_r_registry: Dict[str, XapiTelemetryCollectorVerbRegistryRecord] = {}
        self._xap_teco_verb_r_audit: List[str] = []

    def upsert_verb_registry_teco(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiTelemetryCollectorVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in telemetry_collector."""
        xap_teco_verb_r_rec = XapiTelemetryCollectorVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_teco_stage=stage,
            query_ms_teco=float(value),
        )
        self._xap_teco_verb_r_registry[rec_id] = xap_teco_verb_r_rec
        self._xap_teco_verb_r_audit.append(f"XAP:teco:VerbRegistry:{rec_id}={value:.2f}")
        return xap_teco_verb_r_rec

    def evaluate_verb_registry_cohort(self, xap_teco_verb_r_samples: List[float]) -> Dict[str, Any]:
        """Compute VerbRegistry cohort dispersion and z-score outlier count."""
        if not xap_teco_verb_r_samples:
            return {"entity": "VerbRegistry", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        xap_teco_verb_r_scaled = [round((v * self.XAP_VERB_REGISTRY_FACTOR) + 2.7, 4) for v in xap_teco_verb_r_samples]
        xap_teco_verb_r_n = len(xap_teco_verb_r_scaled)
        xap_teco_verb_r_mean = sum(xap_teco_verb_r_scaled) / float(xap_teco_verb_r_n)
        xap_teco_verb_r_var = sum((x - xap_teco_verb_r_mean) ** 2 for x in xap_teco_verb_r_scaled) / float(xap_teco_verb_r_n)
        xap_teco_verb_r_std = math.sqrt(xap_teco_verb_r_var) or 1e-6
        xap_teco_verb_r_outliers = sum(1 for x in xap_teco_verb_r_scaled if abs(x - xap_teco_verb_r_mean) > 2.0 * xap_teco_verb_r_std)
        return {
            "entity": "VerbRegistry",
            "metric": "query_ms",
            "count": xap_teco_verb_r_n,
            "mean": round(xap_teco_verb_r_mean, 4),
            "std_dev": round(xap_teco_verb_r_std, 4),
            "outliers": xap_teco_verb_r_outliers,
        }

    def filter_verb_registry_above_teco(self, min_query_ms: float = 20.5) -> List[XapiTelemetryCollectorVerbRegistryRecord]:
        """Return VerbRegistry records in telemetry_collector where query_ms_teco >= threshold."""
        return [r for r in self._xap_teco_verb_r_registry.values() if r.query_ms_teco >= min_query_ms]

    def export_verb_registry_snapshot_teco(self) -> str:
        """Serialize VerbRegistry telemetry_collector registry state as JSON snapshot."""
        xap_teco_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_teco_stage,
                "query_ms": r.query_ms_teco,
                "score": r.compute_verb_registry_score_teco(),
            }
            for r in self._xap_teco_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "telemetry_collector", "entity": "VerbRegistry", "rows": xap_teco_verb_r_rows}, indent=2)

@dataclass
class XapiTelemetryCollectorContextExtRecord:
    """Performance Telemetry Collector record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_teco_stage: str = "RECEIVED"
    ingest_rate_teco: float = 21.8
    xap_teco_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "teco", "context_ext"])
    xap_teco_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_teco(self, weight: float = 1.09) -> float:
        """Evaluate teco weighted ingest_rate score for ContextExt."""
        xap_teco_contex_raw = (self.ingest_rate_teco * weight) + 0.8
        xap_teco_contex_clamped = max(21.0, min(167.0, xap_teco_contex_raw))
        return round(xap_teco_contex_clamped, 4)

    def validate_context_ext_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt telemetry_collector invariants and ingest_rate bounds [21.0, 167.0]."""
        xap_teco_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_teco_contex_issues.append("XAP-teco-05: missing context_ext_id")
        if self.ingest_rate_teco < 21.0 or self.ingest_rate_teco > 167.0:
            xap_teco_contex_issues.append(f"XAP-teco-05: ingest_rate={self.ingest_rate_teco} outside [21.0, 167.0]")
        if self.xapi_teco_stage not in XAP_TELEMETRY_COLLECTOR_STATES:
            xap_teco_contex_issues.append(f"XAP-teco-05: invalid stage {self.xapi_teco_stage}")
        return len(xap_teco_contex_issues) == 0, xap_teco_contex_issues


class XapiTelemetryCollectorContextExtProcessor:
    """Performance Telemetry Collector processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 167
    XAP_CONTEXT_EXT_FACTOR = 1.09

    def __init__(self):
        self._xap_teco_contex_registry: Dict[str, XapiTelemetryCollectorContextExtRecord] = {}
        self._xap_teco_contex_audit: List[str] = []

    def upsert_context_ext_teco(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiTelemetryCollectorContextExtRecord:
        """Create or update ContextExt record with ingest_rate in telemetry_collector."""
        xap_teco_contex_rec = XapiTelemetryCollectorContextExtRecord(
            context_ext_id=rec_id,
            xapi_teco_stage=stage,
            ingest_rate_teco=float(value),
        )
        self._xap_teco_contex_registry[rec_id] = xap_teco_contex_rec
        self._xap_teco_contex_audit.append(f"XAP:teco:ContextExt:{rec_id}={value:.2f}")
        return xap_teco_contex_rec

    def smooth_context_ext_series(self, xap_teco_contex_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over ContextExt ingest_rate time series."""
        if not xap_teco_contex_series:
            return {"entity": "ContextExt", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        xap_teco_contex_ema = xap_teco_contex_series[0] * self.XAP_CONTEXT_EXT_FACTOR
        xap_teco_contex_prev = xap_teco_contex_ema
        for xap_teco_contex_pt in xap_teco_contex_series[1:]:
            xap_teco_contex_prev = xap_teco_contex_ema
            xap_teco_contex_adj = (xap_teco_contex_pt * self.XAP_CONTEXT_EXT_FACTOR) + 0.8
            xap_teco_contex_ema = (alpha * xap_teco_contex_adj) + ((1.0 - alpha) * xap_teco_contex_ema)
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "ema": round(xap_teco_contex_ema, 4),
            "slope": round(xap_teco_contex_ema - xap_teco_contex_prev, 4),
        }

    def filter_context_ext_above_teco(self, min_ingest_rate: float = 35.0) -> List[XapiTelemetryCollectorContextExtRecord]:
        """Return ContextExt records in telemetry_collector where ingest_rate_teco >= threshold."""
        return [r for r in self._xap_teco_contex_registry.values() if r.ingest_rate_teco >= min_ingest_rate]

    def export_context_ext_snapshot_teco(self) -> str:
        """Serialize ContextExt telemetry_collector registry state as JSON snapshot."""
        xap_teco_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_teco_stage,
                "ingest_rate": r.ingest_rate_teco,
                "score": r.compute_context_ext_score_teco(),
            }
            for r in self._xap_teco_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "telemetry_collector", "entity": "ContextExt", "rows": xap_teco_contex_rows}, indent=2)

@dataclass
class XapiTelemetryCollectorVoidPointerRecord:
    """Performance Telemetry Collector record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_teco_stage: str = "VALIDATED"
    batch_bytes_teco: float = 10.6
    xap_teco_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "teco", "void_pointer"])
    xap_teco_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_teco(self, weight: float = 1.26) -> float:
        """Evaluate teco weighted batch_bytes score for VoidPointer."""
        xap_teco_void_p_raw = (self.batch_bytes_teco * weight) + 3.6
        xap_teco_void_p_clamped = max(7.0, min(196.0, xap_teco_void_p_raw))
        return round(xap_teco_void_p_clamped, 4)

    def validate_void_pointer_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer telemetry_collector invariants and batch_bytes bounds [7.0, 196.0]."""
        xap_teco_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_teco_void_p_issues.append("XAP-teco-06: missing void_pointer_id")
        if self.batch_bytes_teco < 7.0 or self.batch_bytes_teco > 196.0:
            xap_teco_void_p_issues.append(f"XAP-teco-06: batch_bytes={self.batch_bytes_teco} outside [7.0, 196.0]")
        if self.xapi_teco_stage not in XAP_TELEMETRY_COLLECTOR_STATES:
            xap_teco_void_p_issues.append(f"XAP-teco-06: invalid stage {self.xapi_teco_stage}")
        return len(xap_teco_void_p_issues) == 0, xap_teco_void_p_issues


class XapiTelemetryCollectorVoidPointerProcessor:
    """Performance Telemetry Collector processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 196
    XAP_VOID_POINTER_FACTOR = 1.26

    def __init__(self):
        self._xap_teco_void_p_registry: Dict[str, XapiTelemetryCollectorVoidPointerRecord] = {}
        self._xap_teco_void_p_audit: List[str] = []

    def upsert_void_pointer_teco(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiTelemetryCollectorVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in telemetry_collector."""
        xap_teco_void_p_rec = XapiTelemetryCollectorVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_teco_stage=stage,
            batch_bytes_teco=float(value),
        )
        self._xap_teco_void_p_registry[rec_id] = xap_teco_void_p_rec
        self._xap_teco_void_p_audit.append(f"XAP:teco:VoidPointer:{rec_id}={value:.2f}")
        return xap_teco_void_p_rec

    def quantiles_void_pointer_band(self, xap_teco_void_p_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VoidPointer batch_bytes."""
        if not xap_teco_void_p_values:
            return {"entity": "VoidPointer", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_teco_void_p_sorted = sorted(round(v * self.XAP_VOID_POINTER_FACTOR + 3.6, 4) for v in xap_teco_void_p_values)
        xap_teco_void_p_k = len(xap_teco_void_p_sorted) - 1
        xap_teco_void_p_p25 = xap_teco_void_p_sorted[int(0.25 * xap_teco_void_p_k)]
        xap_teco_void_p_p50 = xap_teco_void_p_sorted[int(0.50 * xap_teco_void_p_k)]
        xap_teco_void_p_p90 = xap_teco_void_p_sorted[int(0.90 * xap_teco_void_p_k)]
        return {
            "entity": "VoidPointer",
            "metric": "batch_bytes",
            "p25": xap_teco_void_p_p25,
            "p50": xap_teco_void_p_p50,
            "p90": xap_teco_void_p_p90,
        }

    def filter_void_pointer_above_teco(self, min_batch_bytes: float = 24.5) -> List[XapiTelemetryCollectorVoidPointerRecord]:
        """Return VoidPointer records in telemetry_collector where batch_bytes_teco >= threshold."""
        return [r for r in self._xap_teco_void_p_registry.values() if r.batch_bytes_teco >= min_batch_bytes]

    def export_void_pointer_snapshot_teco(self) -> str:
        """Serialize VoidPointer telemetry_collector registry state as JSON snapshot."""
        xap_teco_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_teco_stage,
                "batch_bytes": r.batch_bytes_teco,
                "score": r.compute_void_pointer_score_teco(),
            }
            for r in self._xap_teco_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "telemetry_collector", "entity": "VoidPointer", "rows": xap_teco_void_p_rows}, indent=2)
