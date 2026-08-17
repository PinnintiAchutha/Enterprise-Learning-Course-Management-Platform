"""Enterprise LMS Xapi: Alert & Notification Dispatcher.

Domain Code: XAP | Module: xapi.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for StatementBody, LrsStore, and ActorProfile.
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

XAP_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
XAP_NOTIFICATION_DISPATCHER_SEED = 486
XAP_NOTIFICATION_DISPATCHER_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_NOTIFICATION_DISPATCHER_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiNotificationDispatcherDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.61
    batch_bytes: float = 1.3
    schema_score: float = 46.0
    query_ms: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_notification_dispatcher_486"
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

class XapiNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Xapi (XAP)."""

    def __init__(self, capacity: int = 186):
        self.capacity = capacity
        self._xapi_notification_dispatcher_items: Dict[str, XapiNotificationDispatcherDescriptor] = {}
        self._xapi_notification_dispatcher_events: List[str] = []

    def register_statement_body_xap(self, item: XapiNotificationDispatcherDescriptor) -> XapiNotificationDispatcherDescriptor:
        """Register StatementBody descriptor inside Xapi notification_dispatcher."""
        uid = item.xapi_uid
        self._xapi_notification_dispatcher_items[uid] = item
        self._xapi_notification_dispatcher_events.append(f"XAP:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_lrs_store_xap(self) -> Dict[str, Any]:
        """Summarize ingest_rate and batch_bytes across registered LrsStore records."""
        items = list(self._xapi_notification_dispatcher_items.values())
        if not items:
            return {"domain": "xapi", "archetype": "notification_dispatcher", "count": 0, "ingest_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "ingest_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "batch_bytes", 0.0) for it in items) / len(items)
        return {
            "domain": "xapi",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "ingest_rate_avg": round(avg_m0, 4),
            "batch_bytes_avg": round(avg_m1, 4),
        }

@dataclass
class XapiNotificationDispatcherStatementBodyRecord:
    """Alert & Notification Dispatcher record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_nodi_stage: str = "RECEIVED"
    ingest_rate_nodi: float = 12.1
    xap_nodi_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "nodi", "statement_body"])
    xap_nodi_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_nodi(self, weight: float = 1.61) -> float:
        """Evaluate nodi weighted ingest_rate score for StatementBody."""
        xap_nodi_statem_raw = (self.ingest_rate_nodi * weight) + 0.1
        xap_nodi_statem_clamped = max(12.0, min(86.0, xap_nodi_statem_raw))
        return round(xap_nodi_statem_clamped, 4)

    def validate_statement_body_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody notification_dispatcher invariants and ingest_rate bounds [12.0, 86.0]."""
        xap_nodi_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_nodi_statem_issues.append("XAP-nodi-01: missing statement_body_id")
        if self.ingest_rate_nodi < 12.0 or self.ingest_rate_nodi > 86.0:
            xap_nodi_statem_issues.append(f"XAP-nodi-01: ingest_rate={self.ingest_rate_nodi} outside [12.0, 86.0]")
        if self.xapi_nodi_stage not in XAP_NOTIFICATION_DISPATCHER_STATES:
            xap_nodi_statem_issues.append(f"XAP-nodi-01: invalid stage {self.xapi_nodi_stage}")
        return len(xap_nodi_statem_issues) == 0, xap_nodi_statem_issues


class XapiNotificationDispatcherStatementBodyProcessor:
    """Alert & Notification Dispatcher processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 86
    XAP_STATEMENT_BODY_FACTOR = 1.61

    def __init__(self):
        self._xap_nodi_statem_registry: Dict[str, XapiNotificationDispatcherStatementBodyRecord] = {}
        self._xap_nodi_statem_audit: List[str] = []

    def upsert_statement_body_nodi(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiNotificationDispatcherStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in notification_dispatcher."""
        xap_nodi_statem_rec = XapiNotificationDispatcherStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_nodi_stage=stage,
            ingest_rate_nodi=float(value),
        )
        self._xap_nodi_statem_registry[rec_id] = xap_nodi_statem_rec
        self._xap_nodi_statem_audit.append(f"XAP:nodi:StatementBody:{rec_id}={value:.2f}")
        return xap_nodi_statem_rec

    def quantiles_statement_body_band(self, xap_nodi_statem_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StatementBody ingest_rate."""
        if not xap_nodi_statem_values:
            return {"entity": "StatementBody", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_nodi_statem_sorted = sorted(round(v * self.XAP_STATEMENT_BODY_FACTOR + 0.1, 4) for v in xap_nodi_statem_values)
        xap_nodi_statem_k = len(xap_nodi_statem_sorted) - 1
        xap_nodi_statem_p25 = xap_nodi_statem_sorted[int(0.25 * xap_nodi_statem_k)]
        xap_nodi_statem_p50 = xap_nodi_statem_sorted[int(0.50 * xap_nodi_statem_k)]
        xap_nodi_statem_p90 = xap_nodi_statem_sorted[int(0.90 * xap_nodi_statem_k)]
        return {
            "entity": "StatementBody",
            "metric": "ingest_rate",
            "p25": xap_nodi_statem_p25,
            "p50": xap_nodi_statem_p50,
            "p90": xap_nodi_statem_p90,
        }

    def filter_statement_body_above_nodi(self, min_ingest_rate: float = 12.0) -> List[XapiNotificationDispatcherStatementBodyRecord]:
        """Return StatementBody records in notification_dispatcher where ingest_rate_nodi >= threshold."""
        return [r for r in self._xap_nodi_statem_registry.values() if r.ingest_rate_nodi >= min_ingest_rate]

    def export_statement_body_snapshot_nodi(self) -> str:
        """Serialize StatementBody notification_dispatcher registry state as JSON snapshot."""
        xap_nodi_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_nodi_stage,
                "ingest_rate": r.ingest_rate_nodi,
                "score": r.compute_statement_body_score_nodi(),
            }
            for r in self._xap_nodi_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "notification_dispatcher", "entity": "StatementBody", "rows": xap_nodi_statem_rows}, indent=2)

@dataclass
class XapiNotificationDispatcherLrsStoreRecord:
    """Alert & Notification Dispatcher record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_nodi_stage: str = "VALIDATED"
    batch_bytes_nodi: float = 24.7
    xap_nodi_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "nodi", "lrs_store"])
    xap_nodi_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_nodi(self, weight: float = 1.78) -> float:
        """Evaluate nodi weighted batch_bytes score for LrsStore."""
        xap_nodi_lrs_st_raw = (self.batch_bytes_nodi * weight) + 1.7
        xap_nodi_lrs_st_clamped = max(23.0, min(115.0, xap_nodi_lrs_st_raw))
        return round(xap_nodi_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore notification_dispatcher invariants and batch_bytes bounds [23.0, 115.0]."""
        xap_nodi_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_nodi_lrs_st_issues.append("XAP-nodi-02: missing lrs_store_id")
        if self.batch_bytes_nodi < 23.0 or self.batch_bytes_nodi > 115.0:
            xap_nodi_lrs_st_issues.append(f"XAP-nodi-02: batch_bytes={self.batch_bytes_nodi} outside [23.0, 115.0]")
        if self.xapi_nodi_stage not in XAP_NOTIFICATION_DISPATCHER_STATES:
            xap_nodi_lrs_st_issues.append(f"XAP-nodi-02: invalid stage {self.xapi_nodi_stage}")
        return len(xap_nodi_lrs_st_issues) == 0, xap_nodi_lrs_st_issues


class XapiNotificationDispatcherLrsStoreProcessor:
    """Alert & Notification Dispatcher processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 115
    XAP_LRS_STORE_FACTOR = 1.78

    def __init__(self):
        self._xap_nodi_lrs_st_registry: Dict[str, XapiNotificationDispatcherLrsStoreRecord] = {}
        self._xap_nodi_lrs_st_audit: List[str] = []

    def upsert_lrs_store_nodi(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiNotificationDispatcherLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in notification_dispatcher."""
        xap_nodi_lrs_st_rec = XapiNotificationDispatcherLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_nodi_stage=stage,
            batch_bytes_nodi=float(value),
        )
        self._xap_nodi_lrs_st_registry[rec_id] = xap_nodi_lrs_st_rec
        self._xap_nodi_lrs_st_audit.append(f"XAP:nodi:LrsStore:{rec_id}={value:.2f}")
        return xap_nodi_lrs_st_rec

    def audit_lrs_store_drift(self, xap_nodi_lrs_st_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LrsStore threshold drift and integrity digest."""
        xap_nodi_lrs_st_breaches = [x for x in xap_nodi_lrs_st_obs if x < 23.0 or x > 115.0]
        xap_nodi_lrs_st_digest_src = f"XAP:nodi:LrsStore:{len(xap_nodi_lrs_st_obs)}:{len(xap_nodi_lrs_st_breaches)}"
        xap_nodi_lrs_st_digest = hashlib.sha256(xap_nodi_lrs_st_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_nodi_lrs_st_ratio = round(len(xap_nodi_lrs_st_breaches) / float(len(xap_nodi_lrs_st_obs)), 4) if xap_nodi_lrs_st_obs else 0.0
        return {
            "entity": "LrsStore",
            "total": len(xap_nodi_lrs_st_obs),
            "breaches": len(xap_nodi_lrs_st_breaches),
            "breach_ratio": xap_nodi_lrs_st_ratio,
            "digest": xap_nodi_lrs_st_digest,
        }

    def filter_lrs_store_above_nodi(self, min_batch_bytes: float = 26.5) -> List[XapiNotificationDispatcherLrsStoreRecord]:
        """Return LrsStore records in notification_dispatcher where batch_bytes_nodi >= threshold."""
        return [r for r in self._xap_nodi_lrs_st_registry.values() if r.batch_bytes_nodi >= min_batch_bytes]

    def export_lrs_store_snapshot_nodi(self) -> str:
        """Serialize LrsStore notification_dispatcher registry state as JSON snapshot."""
        xap_nodi_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_nodi_stage,
                "batch_bytes": r.batch_bytes_nodi,
                "score": r.compute_lrs_store_score_nodi(),
            }
            for r in self._xap_nodi_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "notification_dispatcher", "entity": "LrsStore", "rows": xap_nodi_lrs_st_rows}, indent=2)

@dataclass
class XapiNotificationDispatcherActorProfileRecord:
    """Alert & Notification Dispatcher record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_nodi_stage: str = "STORED"
    schema_score_nodi: float = 12.3
    xap_nodi_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "nodi", "actor_profile"])
    xap_nodi_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_nodi(self, weight: float = 1.1) -> float:
        """Evaluate nodi weighted schema_score score for ActorProfile."""
        xap_nodi_actor__raw = (self.schema_score_nodi * weight) + 3.3
        xap_nodi_actor__clamped = max(9.0, min(144.0, xap_nodi_actor__raw))
        return round(xap_nodi_actor__clamped, 4)

    def validate_actor_profile_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile notification_dispatcher invariants and schema_score bounds [9.0, 144.0]."""
        xap_nodi_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_nodi_actor__issues.append("XAP-nodi-03: missing actor_profile_id")
        if self.schema_score_nodi < 9.0 or self.schema_score_nodi > 144.0:
            xap_nodi_actor__issues.append(f"XAP-nodi-03: schema_score={self.schema_score_nodi} outside [9.0, 144.0]")
        if self.xapi_nodi_stage not in XAP_NOTIFICATION_DISPATCHER_STATES:
            xap_nodi_actor__issues.append(f"XAP-nodi-03: invalid stage {self.xapi_nodi_stage}")
        return len(xap_nodi_actor__issues) == 0, xap_nodi_actor__issues


class XapiNotificationDispatcherActorProfileProcessor:
    """Alert & Notification Dispatcher processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 144
    XAP_ACTOR_PROFILE_FACTOR = 1.1

    def __init__(self):
        self._xap_nodi_actor__registry: Dict[str, XapiNotificationDispatcherActorProfileRecord] = {}
        self._xap_nodi_actor__audit: List[str] = []

    def upsert_actor_profile_nodi(self, rec_id: str, value: float, stage: str = "STORED") -> XapiNotificationDispatcherActorProfileRecord:
        """Create or update ActorProfile record with schema_score in notification_dispatcher."""
        xap_nodi_actor__rec = XapiNotificationDispatcherActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_nodi_stage=stage,
            schema_score_nodi=float(value),
        )
        self._xap_nodi_actor__registry[rec_id] = xap_nodi_actor__rec
        self._xap_nodi_actor__audit.append(f"XAP:nodi:ActorProfile:{rec_id}={value:.2f}")
        return xap_nodi_actor__rec

    def entropy_actor_profile_buckets(self, xap_nodi_actor__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ActorProfile."""
        if not xap_nodi_actor__points:
            return {"entity": "ActorProfile", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        xap_nodi_actor__lo, xap_nodi_actor__hi = min(xap_nodi_actor__points), max(xap_nodi_actor__points)
        xap_nodi_actor__span = (xap_nodi_actor__hi - xap_nodi_actor__lo) or 1.0
        xap_nodi_actor__hist = [0] * bins
        for xap_nodi_actor__p in xap_nodi_actor__points:
            xap_nodi_actor__bi = min(bins - 1, int(((xap_nodi_actor__p - xap_nodi_actor__lo) / xap_nodi_actor__span) * bins))
            xap_nodi_actor__hist[xap_nodi_actor__bi] += 1
        xap_nodi_actor__tot = float(len(xap_nodi_actor__points))
        xap_nodi_actor__ent = -sum((c / xap_nodi_actor__tot) * math.log2(c / xap_nodi_actor__tot) for c in xap_nodi_actor__hist if c > 0)
        return {
            "entity": "ActorProfile",
            "bins": xap_nodi_actor__hist,
            "entropy": round(xap_nodi_actor__ent, 4),
        }

    def filter_actor_profile_above_nodi(self, min_schema_score: float = 16.0) -> List[XapiNotificationDispatcherActorProfileRecord]:
        """Return ActorProfile records in notification_dispatcher where schema_score_nodi >= threshold."""
        return [r for r in self._xap_nodi_actor__registry.values() if r.schema_score_nodi >= min_schema_score]

    def export_actor_profile_snapshot_nodi(self) -> str:
        """Serialize ActorProfile notification_dispatcher registry state as JSON snapshot."""
        xap_nodi_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_nodi_stage,
                "schema_score": r.schema_score_nodi,
                "score": r.compute_actor_profile_score_nodi(),
            }
            for r in self._xap_nodi_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "notification_dispatcher", "entity": "ActorProfile", "rows": xap_nodi_actor__rows}, indent=2)

@dataclass
class XapiNotificationDispatcherVerbRegistryRecord:
    """Alert & Notification Dispatcher record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_nodi_stage: str = "VOIDED"
    query_ms_nodi: float = 20.2
    xap_nodi_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "nodi", "verb_registry"])
    xap_nodi_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_nodi(self, weight: float = 1.27) -> float:
        """Evaluate nodi weighted query_ms score for VerbRegistry."""
        xap_nodi_verb_r_raw = (self.query_ms_nodi * weight) + 0.2
        xap_nodi_verb_r_clamped = max(20.0, min(173.0, xap_nodi_verb_r_raw))
        return round(xap_nodi_verb_r_clamped, 4)

    def validate_verb_registry_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry notification_dispatcher invariants and query_ms bounds [20.0, 173.0]."""
        xap_nodi_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_nodi_verb_r_issues.append("XAP-nodi-04: missing verb_registry_id")
        if self.query_ms_nodi < 20.0 or self.query_ms_nodi > 173.0:
            xap_nodi_verb_r_issues.append(f"XAP-nodi-04: query_ms={self.query_ms_nodi} outside [20.0, 173.0]")
        if self.xapi_nodi_stage not in XAP_NOTIFICATION_DISPATCHER_STATES:
            xap_nodi_verb_r_issues.append(f"XAP-nodi-04: invalid stage {self.xapi_nodi_stage}")
        return len(xap_nodi_verb_r_issues) == 0, xap_nodi_verb_r_issues


class XapiNotificationDispatcherVerbRegistryProcessor:
    """Alert & Notification Dispatcher processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 173
    XAP_VERB_REGISTRY_FACTOR = 1.27

    def __init__(self):
        self._xap_nodi_verb_r_registry: Dict[str, XapiNotificationDispatcherVerbRegistryRecord] = {}
        self._xap_nodi_verb_r_audit: List[str] = []

    def upsert_verb_registry_nodi(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiNotificationDispatcherVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in notification_dispatcher."""
        xap_nodi_verb_r_rec = XapiNotificationDispatcherVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_nodi_stage=stage,
            query_ms_nodi=float(value),
        )
        self._xap_nodi_verb_r_registry[rec_id] = xap_nodi_verb_r_rec
        self._xap_nodi_verb_r_audit.append(f"XAP:nodi:VerbRegistry:{rec_id}={value:.2f}")
        return xap_nodi_verb_r_rec

    def evaluate_verb_registry_cohort(self, xap_nodi_verb_r_samples: List[float]) -> Dict[str, Any]:
        """Compute VerbRegistry cohort dispersion and z-score outlier count."""
        if not xap_nodi_verb_r_samples:
            return {"entity": "VerbRegistry", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        xap_nodi_verb_r_scaled = [round((v * self.XAP_VERB_REGISTRY_FACTOR) + 0.2, 4) for v in xap_nodi_verb_r_samples]
        xap_nodi_verb_r_n = len(xap_nodi_verb_r_scaled)
        xap_nodi_verb_r_mean = sum(xap_nodi_verb_r_scaled) / float(xap_nodi_verb_r_n)
        xap_nodi_verb_r_var = sum((x - xap_nodi_verb_r_mean) ** 2 for x in xap_nodi_verb_r_scaled) / float(xap_nodi_verb_r_n)
        xap_nodi_verb_r_std = math.sqrt(xap_nodi_verb_r_var) or 1e-6
        xap_nodi_verb_r_outliers = sum(1 for x in xap_nodi_verb_r_scaled if abs(x - xap_nodi_verb_r_mean) > 2.0 * xap_nodi_verb_r_std)
        return {
            "entity": "VerbRegistry",
            "metric": "query_ms",
            "count": xap_nodi_verb_r_n,
            "mean": round(xap_nodi_verb_r_mean, 4),
            "std_dev": round(xap_nodi_verb_r_std, 4),
            "outliers": xap_nodi_verb_r_outliers,
        }

    def filter_verb_registry_above_nodi(self, min_query_ms: float = 30.5) -> List[XapiNotificationDispatcherVerbRegistryRecord]:
        """Return VerbRegistry records in notification_dispatcher where query_ms_nodi >= threshold."""
        return [r for r in self._xap_nodi_verb_r_registry.values() if r.query_ms_nodi >= min_query_ms]

    def export_verb_registry_snapshot_nodi(self) -> str:
        """Serialize VerbRegistry notification_dispatcher registry state as JSON snapshot."""
        xap_nodi_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_nodi_stage,
                "query_ms": r.query_ms_nodi,
                "score": r.compute_verb_registry_score_nodi(),
            }
            for r in self._xap_nodi_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "notification_dispatcher", "entity": "VerbRegistry", "rows": xap_nodi_verb_r_rows}, indent=2)

@dataclass
class XapiNotificationDispatcherContextExtRecord:
    """Alert & Notification Dispatcher record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_nodi_stage: str = "RECEIVED"
    ingest_rate_nodi: float = 7.8
    xap_nodi_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "nodi", "context_ext"])
    xap_nodi_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_nodi(self, weight: float = 1.44) -> float:
        """Evaluate nodi weighted ingest_rate score for ContextExt."""
        xap_nodi_contex_raw = (self.ingest_rate_nodi * weight) + 1.8
        xap_nodi_contex_clamped = max(6.0, min(52.0, xap_nodi_contex_raw))
        return round(xap_nodi_contex_clamped, 4)

    def validate_context_ext_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt notification_dispatcher invariants and ingest_rate bounds [6.0, 52.0]."""
        xap_nodi_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_nodi_contex_issues.append("XAP-nodi-05: missing context_ext_id")
        if self.ingest_rate_nodi < 6.0 or self.ingest_rate_nodi > 52.0:
            xap_nodi_contex_issues.append(f"XAP-nodi-05: ingest_rate={self.ingest_rate_nodi} outside [6.0, 52.0]")
        if self.xapi_nodi_stage not in XAP_NOTIFICATION_DISPATCHER_STATES:
            xap_nodi_contex_issues.append(f"XAP-nodi-05: invalid stage {self.xapi_nodi_stage}")
        return len(xap_nodi_contex_issues) == 0, xap_nodi_contex_issues


class XapiNotificationDispatcherContextExtProcessor:
    """Alert & Notification Dispatcher processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 52
    XAP_CONTEXT_EXT_FACTOR = 1.44

    def __init__(self):
        self._xap_nodi_contex_registry: Dict[str, XapiNotificationDispatcherContextExtRecord] = {}
        self._xap_nodi_contex_audit: List[str] = []

    def upsert_context_ext_nodi(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiNotificationDispatcherContextExtRecord:
        """Create or update ContextExt record with ingest_rate in notification_dispatcher."""
        xap_nodi_contex_rec = XapiNotificationDispatcherContextExtRecord(
            context_ext_id=rec_id,
            xapi_nodi_stage=stage,
            ingest_rate_nodi=float(value),
        )
        self._xap_nodi_contex_registry[rec_id] = xap_nodi_contex_rec
        self._xap_nodi_contex_audit.append(f"XAP:nodi:ContextExt:{rec_id}={value:.2f}")
        return xap_nodi_contex_rec

    def smooth_context_ext_series(self, xap_nodi_contex_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over ContextExt ingest_rate time series."""
        if not xap_nodi_contex_series:
            return {"entity": "ContextExt", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        xap_nodi_contex_ema = xap_nodi_contex_series[0] * self.XAP_CONTEXT_EXT_FACTOR
        xap_nodi_contex_prev = xap_nodi_contex_ema
        for xap_nodi_contex_pt in xap_nodi_contex_series[1:]:
            xap_nodi_contex_prev = xap_nodi_contex_ema
            xap_nodi_contex_adj = (xap_nodi_contex_pt * self.XAP_CONTEXT_EXT_FACTOR) + 1.8
            xap_nodi_contex_ema = (alpha * xap_nodi_contex_adj) + ((1.0 - alpha) * xap_nodi_contex_ema)
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "ema": round(xap_nodi_contex_ema, 4),
            "slope": round(xap_nodi_contex_ema - xap_nodi_contex_prev, 4),
        }

    def filter_context_ext_above_nodi(self, min_ingest_rate: float = 20.0) -> List[XapiNotificationDispatcherContextExtRecord]:
        """Return ContextExt records in notification_dispatcher where ingest_rate_nodi >= threshold."""
        return [r for r in self._xap_nodi_contex_registry.values() if r.ingest_rate_nodi >= min_ingest_rate]

    def export_context_ext_snapshot_nodi(self) -> str:
        """Serialize ContextExt notification_dispatcher registry state as JSON snapshot."""
        xap_nodi_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_nodi_stage,
                "ingest_rate": r.ingest_rate_nodi,
                "score": r.compute_context_ext_score_nodi(),
            }
            for r in self._xap_nodi_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "notification_dispatcher", "entity": "ContextExt", "rows": xap_nodi_contex_rows}, indent=2)

@dataclass
class XapiNotificationDispatcherVoidPointerRecord:
    """Alert & Notification Dispatcher record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_nodi_stage: str = "VALIDATED"
    batch_bytes_nodi: float = 20.4
    xap_nodi_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "nodi", "void_pointer"])
    xap_nodi_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_nodi(self, weight: float = 1.61) -> float:
        """Evaluate nodi weighted batch_bytes score for VoidPointer."""
        xap_nodi_void_p_raw = (self.batch_bytes_nodi * weight) + 3.4
        xap_nodi_void_p_clamped = max(17.0, min(81.0, xap_nodi_void_p_raw))
        return round(xap_nodi_void_p_clamped, 4)

    def validate_void_pointer_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer notification_dispatcher invariants and batch_bytes bounds [17.0, 81.0]."""
        xap_nodi_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_nodi_void_p_issues.append("XAP-nodi-06: missing void_pointer_id")
        if self.batch_bytes_nodi < 17.0 or self.batch_bytes_nodi > 81.0:
            xap_nodi_void_p_issues.append(f"XAP-nodi-06: batch_bytes={self.batch_bytes_nodi} outside [17.0, 81.0]")
        if self.xapi_nodi_stage not in XAP_NOTIFICATION_DISPATCHER_STATES:
            xap_nodi_void_p_issues.append(f"XAP-nodi-06: invalid stage {self.xapi_nodi_stage}")
        return len(xap_nodi_void_p_issues) == 0, xap_nodi_void_p_issues


class XapiNotificationDispatcherVoidPointerProcessor:
    """Alert & Notification Dispatcher processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 81
    XAP_VOID_POINTER_FACTOR = 1.61

    def __init__(self):
        self._xap_nodi_void_p_registry: Dict[str, XapiNotificationDispatcherVoidPointerRecord] = {}
        self._xap_nodi_void_p_audit: List[str] = []

    def upsert_void_pointer_nodi(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiNotificationDispatcherVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in notification_dispatcher."""
        xap_nodi_void_p_rec = XapiNotificationDispatcherVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_nodi_stage=stage,
            batch_bytes_nodi=float(value),
        )
        self._xap_nodi_void_p_registry[rec_id] = xap_nodi_void_p_rec
        self._xap_nodi_void_p_audit.append(f"XAP:nodi:VoidPointer:{rec_id}={value:.2f}")
        return xap_nodi_void_p_rec

    def quantiles_void_pointer_band(self, xap_nodi_void_p_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VoidPointer batch_bytes."""
        if not xap_nodi_void_p_values:
            return {"entity": "VoidPointer", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_nodi_void_p_sorted = sorted(round(v * self.XAP_VOID_POINTER_FACTOR + 3.4, 4) for v in xap_nodi_void_p_values)
        xap_nodi_void_p_k = len(xap_nodi_void_p_sorted) - 1
        xap_nodi_void_p_p25 = xap_nodi_void_p_sorted[int(0.25 * xap_nodi_void_p_k)]
        xap_nodi_void_p_p50 = xap_nodi_void_p_sorted[int(0.50 * xap_nodi_void_p_k)]
        xap_nodi_void_p_p90 = xap_nodi_void_p_sorted[int(0.90 * xap_nodi_void_p_k)]
        return {
            "entity": "VoidPointer",
            "metric": "batch_bytes",
            "p25": xap_nodi_void_p_p25,
            "p50": xap_nodi_void_p_p50,
            "p90": xap_nodi_void_p_p90,
        }

    def filter_void_pointer_above_nodi(self, min_batch_bytes: float = 34.5) -> List[XapiNotificationDispatcherVoidPointerRecord]:
        """Return VoidPointer records in notification_dispatcher where batch_bytes_nodi >= threshold."""
        return [r for r in self._xap_nodi_void_p_registry.values() if r.batch_bytes_nodi >= min_batch_bytes]

    def export_void_pointer_snapshot_nodi(self) -> str:
        """Serialize VoidPointer notification_dispatcher registry state as JSON snapshot."""
        xap_nodi_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_nodi_stage,
                "batch_bytes": r.batch_bytes_nodi,
                "score": r.compute_void_pointer_score_nodi(),
            }
            for r in self._xap_nodi_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "notification_dispatcher", "entity": "VoidPointer", "rows": xap_nodi_void_p_rows}, indent=2)
