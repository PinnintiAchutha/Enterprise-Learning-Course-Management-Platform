"""Enterprise LMS Xapi: Domain Event Bus Subscriber.

Domain Code: XAP | Module: xapi.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for StatementBody, LrsStore, and ActorProfile.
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

XAP_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
XAP_EVENT_BUS_SUBSCRIBER_SEED = 388
XAP_EVENT_BUS_SUBSCRIBER_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_EVENT_BUS_SUBSCRIBER_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiEventBusSubscriberDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.63
    batch_bytes: float = 2.4
    schema_score: float = 38.0
    query_ms: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_event_bus_subscriber_388"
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

class XapiEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Xapi (XAP)."""

    def __init__(self, capacity: int = 488):
        self.capacity = capacity
        self._xapi_event_bus_subscriber_items: Dict[str, XapiEventBusSubscriberDescriptor] = {}
        self._xapi_event_bus_subscriber_events: List[str] = []

    def register_statement_body_xap(self, item: XapiEventBusSubscriberDescriptor) -> XapiEventBusSubscriberDescriptor:
        """Register StatementBody descriptor inside Xapi event_bus_subscriber."""
        uid = item.xapi_uid
        self._xapi_event_bus_subscriber_items[uid] = item
        self._xapi_event_bus_subscriber_events.append(f"XAP:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_lrs_store_xap(self) -> Dict[str, Any]:
        """Summarize ingest_rate and batch_bytes across registered LrsStore records."""
        items = list(self._xapi_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "xapi", "archetype": "event_bus_subscriber", "count": 0, "ingest_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "ingest_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "batch_bytes", 0.0) for it in items) / len(items)
        return {
            "domain": "xapi",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "ingest_rate_avg": round(avg_m0, 4),
            "batch_bytes_avg": round(avg_m1, 4),
        }

@dataclass
class XapiEventBusSubscriberStatementBodyRecord:
    """Domain Event Bus Subscriber record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_evbusu_stage: str = "RECEIVED"
    ingest_rate_evbusu: float = 17.6
    xap_evbusu_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "evbusu", "statement_body"])
    xap_evbusu_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_evbusu(self, weight: float = 1.48) -> float:
        """Evaluate evbusu weighted ingest_rate score for StatementBody."""
        xap_evbusu_statem_raw = (self.ingest_rate_evbusu * weight) + 3.6
        xap_evbusu_statem_clamped = max(14.0, min(138.0, xap_evbusu_statem_raw))
        return round(xap_evbusu_statem_clamped, 4)

    def validate_statement_body_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody event_bus_subscriber invariants and ingest_rate bounds [14.0, 138.0]."""
        xap_evbusu_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_evbusu_statem_issues.append("XAP-evbusu-01: missing statement_body_id")
        if self.ingest_rate_evbusu < 14.0 or self.ingest_rate_evbusu > 138.0:
            xap_evbusu_statem_issues.append(f"XAP-evbusu-01: ingest_rate={self.ingest_rate_evbusu} outside [14.0, 138.0]")
        if self.xapi_evbusu_stage not in XAP_EVENT_BUS_SUBSCRIBER_STATES:
            xap_evbusu_statem_issues.append(f"XAP-evbusu-01: invalid stage {self.xapi_evbusu_stage}")
        return len(xap_evbusu_statem_issues) == 0, xap_evbusu_statem_issues


class XapiEventBusSubscriberStatementBodyProcessor:
    """Domain Event Bus Subscriber processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 138
    XAP_STATEMENT_BODY_FACTOR = 1.48

    def __init__(self):
        self._xap_evbusu_statem_registry: Dict[str, XapiEventBusSubscriberStatementBodyRecord] = {}
        self._xap_evbusu_statem_audit: List[str] = []

    def upsert_statement_body_evbusu(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiEventBusSubscriberStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in event_bus_subscriber."""
        xap_evbusu_statem_rec = XapiEventBusSubscriberStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_evbusu_stage=stage,
            ingest_rate_evbusu=float(value),
        )
        self._xap_evbusu_statem_registry[rec_id] = xap_evbusu_statem_rec
        self._xap_evbusu_statem_audit.append(f"XAP:evbusu:StatementBody:{rec_id}={value:.2f}")
        return xap_evbusu_statem_rec

    def audit_statement_body_drift(self, xap_evbusu_statem_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StatementBody threshold drift and integrity digest."""
        xap_evbusu_statem_breaches = [x for x in xap_evbusu_statem_obs if x < 14.0 or x > 138.0]
        xap_evbusu_statem_digest_src = f"XAP:evbusu:StatementBody:{len(xap_evbusu_statem_obs)}:{len(xap_evbusu_statem_breaches)}"
        xap_evbusu_statem_digest = hashlib.sha256(xap_evbusu_statem_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_evbusu_statem_ratio = round(len(xap_evbusu_statem_breaches) / float(len(xap_evbusu_statem_obs)), 4) if xap_evbusu_statem_obs else 0.0
        return {
            "entity": "StatementBody",
            "total": len(xap_evbusu_statem_obs),
            "breaches": len(xap_evbusu_statem_breaches),
            "breach_ratio": xap_evbusu_statem_ratio,
            "digest": xap_evbusu_statem_digest,
        }

    def filter_statement_body_above_evbusu(self, min_ingest_rate: float = 14.0) -> List[XapiEventBusSubscriberStatementBodyRecord]:
        """Return StatementBody records in event_bus_subscriber where ingest_rate_evbusu >= threshold."""
        return [r for r in self._xap_evbusu_statem_registry.values() if r.ingest_rate_evbusu >= min_ingest_rate]

    def export_statement_body_snapshot_evbusu(self) -> str:
        """Serialize StatementBody event_bus_subscriber registry state as JSON snapshot."""
        xap_evbusu_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_evbusu_stage,
                "ingest_rate": r.ingest_rate_evbusu,
                "score": r.compute_statement_body_score_evbusu(),
            }
            for r in self._xap_evbusu_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "event_bus_subscriber", "entity": "StatementBody", "rows": xap_evbusu_statem_rows}, indent=2)

@dataclass
class XapiEventBusSubscriberLrsStoreRecord:
    """Domain Event Bus Subscriber record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_evbusu_stage: str = "VALIDATED"
    batch_bytes_evbusu: float = 25.1
    xap_evbusu_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "evbusu", "lrs_store"])
    xap_evbusu_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_evbusu(self, weight: float = 1.65) -> float:
        """Evaluate evbusu weighted batch_bytes score for LrsStore."""
        xap_evbusu_lrs_st_raw = (self.batch_bytes_evbusu * weight) + 0.1
        xap_evbusu_lrs_st_clamped = max(25.0, min(167.0, xap_evbusu_lrs_st_raw))
        return round(xap_evbusu_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore event_bus_subscriber invariants and batch_bytes bounds [25.0, 167.0]."""
        xap_evbusu_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_evbusu_lrs_st_issues.append("XAP-evbusu-02: missing lrs_store_id")
        if self.batch_bytes_evbusu < 25.0 or self.batch_bytes_evbusu > 167.0:
            xap_evbusu_lrs_st_issues.append(f"XAP-evbusu-02: batch_bytes={self.batch_bytes_evbusu} outside [25.0, 167.0]")
        if self.xapi_evbusu_stage not in XAP_EVENT_BUS_SUBSCRIBER_STATES:
            xap_evbusu_lrs_st_issues.append(f"XAP-evbusu-02: invalid stage {self.xapi_evbusu_stage}")
        return len(xap_evbusu_lrs_st_issues) == 0, xap_evbusu_lrs_st_issues


class XapiEventBusSubscriberLrsStoreProcessor:
    """Domain Event Bus Subscriber processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 167
    XAP_LRS_STORE_FACTOR = 1.65

    def __init__(self):
        self._xap_evbusu_lrs_st_registry: Dict[str, XapiEventBusSubscriberLrsStoreRecord] = {}
        self._xap_evbusu_lrs_st_audit: List[str] = []

    def upsert_lrs_store_evbusu(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiEventBusSubscriberLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in event_bus_subscriber."""
        xap_evbusu_lrs_st_rec = XapiEventBusSubscriberLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_evbusu_stage=stage,
            batch_bytes_evbusu=float(value),
        )
        self._xap_evbusu_lrs_st_registry[rec_id] = xap_evbusu_lrs_st_rec
        self._xap_evbusu_lrs_st_audit.append(f"XAP:evbusu:LrsStore:{rec_id}={value:.2f}")
        return xap_evbusu_lrs_st_rec

    def entropy_lrs_store_buckets(self, xap_evbusu_lrs_st_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LrsStore."""
        if not xap_evbusu_lrs_st_points:
            return {"entity": "LrsStore", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        xap_evbusu_lrs_st_lo, xap_evbusu_lrs_st_hi = min(xap_evbusu_lrs_st_points), max(xap_evbusu_lrs_st_points)
        xap_evbusu_lrs_st_span = (xap_evbusu_lrs_st_hi - xap_evbusu_lrs_st_lo) or 1.0
        xap_evbusu_lrs_st_hist = [0] * bins
        for xap_evbusu_lrs_st_p in xap_evbusu_lrs_st_points:
            xap_evbusu_lrs_st_bi = min(bins - 1, int(((xap_evbusu_lrs_st_p - xap_evbusu_lrs_st_lo) / xap_evbusu_lrs_st_span) * bins))
            xap_evbusu_lrs_st_hist[xap_evbusu_lrs_st_bi] += 1
        xap_evbusu_lrs_st_tot = float(len(xap_evbusu_lrs_st_points))
        xap_evbusu_lrs_st_ent = -sum((c / xap_evbusu_lrs_st_tot) * math.log2(c / xap_evbusu_lrs_st_tot) for c in xap_evbusu_lrs_st_hist if c > 0)
        return {
            "entity": "LrsStore",
            "bins": xap_evbusu_lrs_st_hist,
            "entropy": round(xap_evbusu_lrs_st_ent, 4),
        }

    def filter_lrs_store_above_evbusu(self, min_batch_bytes: float = 28.5) -> List[XapiEventBusSubscriberLrsStoreRecord]:
        """Return LrsStore records in event_bus_subscriber where batch_bytes_evbusu >= threshold."""
        return [r for r in self._xap_evbusu_lrs_st_registry.values() if r.batch_bytes_evbusu >= min_batch_bytes]

    def export_lrs_store_snapshot_evbusu(self) -> str:
        """Serialize LrsStore event_bus_subscriber registry state as JSON snapshot."""
        xap_evbusu_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_evbusu_stage,
                "batch_bytes": r.batch_bytes_evbusu,
                "score": r.compute_lrs_store_score_evbusu(),
            }
            for r in self._xap_evbusu_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "event_bus_subscriber", "entity": "LrsStore", "rows": xap_evbusu_lrs_st_rows}, indent=2)

@dataclass
class XapiEventBusSubscriberActorProfileRecord:
    """Domain Event Bus Subscriber record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_evbusu_stage: str = "STORED"
    schema_score_evbusu: float = 12.3
    xap_evbusu_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "evbusu", "actor_profile"])
    xap_evbusu_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_evbusu(self, weight: float = 1.82) -> float:
        """Evaluate evbusu weighted schema_score score for ActorProfile."""
        xap_evbusu_actor__raw = (self.schema_score_evbusu * weight) + 1.3
        xap_evbusu_actor__clamped = max(11.0, min(196.0, xap_evbusu_actor__raw))
        return round(xap_evbusu_actor__clamped, 4)

    def validate_actor_profile_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile event_bus_subscriber invariants and schema_score bounds [11.0, 196.0]."""
        xap_evbusu_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_evbusu_actor__issues.append("XAP-evbusu-03: missing actor_profile_id")
        if self.schema_score_evbusu < 11.0 or self.schema_score_evbusu > 196.0:
            xap_evbusu_actor__issues.append(f"XAP-evbusu-03: schema_score={self.schema_score_evbusu} outside [11.0, 196.0]")
        if self.xapi_evbusu_stage not in XAP_EVENT_BUS_SUBSCRIBER_STATES:
            xap_evbusu_actor__issues.append(f"XAP-evbusu-03: invalid stage {self.xapi_evbusu_stage}")
        return len(xap_evbusu_actor__issues) == 0, xap_evbusu_actor__issues


class XapiEventBusSubscriberActorProfileProcessor:
    """Domain Event Bus Subscriber processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 196
    XAP_ACTOR_PROFILE_FACTOR = 1.82

    def __init__(self):
        self._xap_evbusu_actor__registry: Dict[str, XapiEventBusSubscriberActorProfileRecord] = {}
        self._xap_evbusu_actor__audit: List[str] = []

    def upsert_actor_profile_evbusu(self, rec_id: str, value: float, stage: str = "STORED") -> XapiEventBusSubscriberActorProfileRecord:
        """Create or update ActorProfile record with schema_score in event_bus_subscriber."""
        xap_evbusu_actor__rec = XapiEventBusSubscriberActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_evbusu_stage=stage,
            schema_score_evbusu=float(value),
        )
        self._xap_evbusu_actor__registry[rec_id] = xap_evbusu_actor__rec
        self._xap_evbusu_actor__audit.append(f"XAP:evbusu:ActorProfile:{rec_id}={value:.2f}")
        return xap_evbusu_actor__rec

    def evaluate_actor_profile_cohort(self, xap_evbusu_actor__samples: List[float]) -> Dict[str, Any]:
        """Compute ActorProfile cohort dispersion and z-score outlier count."""
        if not xap_evbusu_actor__samples:
            return {"entity": "ActorProfile", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        xap_evbusu_actor__scaled = [round((v * self.XAP_ACTOR_PROFILE_FACTOR) + 1.3, 4) for v in xap_evbusu_actor__samples]
        xap_evbusu_actor__n = len(xap_evbusu_actor__scaled)
        xap_evbusu_actor__mean = sum(xap_evbusu_actor__scaled) / float(xap_evbusu_actor__n)
        xap_evbusu_actor__var = sum((x - xap_evbusu_actor__mean) ** 2 for x in xap_evbusu_actor__scaled) / float(xap_evbusu_actor__n)
        xap_evbusu_actor__std = math.sqrt(xap_evbusu_actor__var) or 1e-6
        xap_evbusu_actor__outliers = sum(1 for x in xap_evbusu_actor__scaled if abs(x - xap_evbusu_actor__mean) > 2.0 * xap_evbusu_actor__std)
        return {
            "entity": "ActorProfile",
            "metric": "schema_score",
            "count": xap_evbusu_actor__n,
            "mean": round(xap_evbusu_actor__mean, 4),
            "std_dev": round(xap_evbusu_actor__std, 4),
            "outliers": xap_evbusu_actor__outliers,
        }

    def filter_actor_profile_above_evbusu(self, min_schema_score: float = 18.0) -> List[XapiEventBusSubscriberActorProfileRecord]:
        """Return ActorProfile records in event_bus_subscriber where schema_score_evbusu >= threshold."""
        return [r for r in self._xap_evbusu_actor__registry.values() if r.schema_score_evbusu >= min_schema_score]

    def export_actor_profile_snapshot_evbusu(self) -> str:
        """Serialize ActorProfile event_bus_subscriber registry state as JSON snapshot."""
        xap_evbusu_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_evbusu_stage,
                "schema_score": r.schema_score_evbusu,
                "score": r.compute_actor_profile_score_evbusu(),
            }
            for r in self._xap_evbusu_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "event_bus_subscriber", "entity": "ActorProfile", "rows": xap_evbusu_actor__rows}, indent=2)

@dataclass
class XapiEventBusSubscriberVerbRegistryRecord:
    """Domain Event Bus Subscriber record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_evbusu_stage: str = "VOIDED"
    query_ms_evbusu: float = 24.5
    xap_evbusu_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "evbusu", "verb_registry"])
    xap_evbusu_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_evbusu(self, weight: float = 1.14) -> float:
        """Evaluate evbusu weighted query_ms score for VerbRegistry."""
        xap_evbusu_verb_r_raw = (self.query_ms_evbusu * weight) + 2.5
        xap_evbusu_verb_r_clamped = max(22.0, min(75.0, xap_evbusu_verb_r_raw))
        return round(xap_evbusu_verb_r_clamped, 4)

    def validate_verb_registry_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry event_bus_subscriber invariants and query_ms bounds [22.0, 75.0]."""
        xap_evbusu_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_evbusu_verb_r_issues.append("XAP-evbusu-04: missing verb_registry_id")
        if self.query_ms_evbusu < 22.0 or self.query_ms_evbusu > 75.0:
            xap_evbusu_verb_r_issues.append(f"XAP-evbusu-04: query_ms={self.query_ms_evbusu} outside [22.0, 75.0]")
        if self.xapi_evbusu_stage not in XAP_EVENT_BUS_SUBSCRIBER_STATES:
            xap_evbusu_verb_r_issues.append(f"XAP-evbusu-04: invalid stage {self.xapi_evbusu_stage}")
        return len(xap_evbusu_verb_r_issues) == 0, xap_evbusu_verb_r_issues


class XapiEventBusSubscriberVerbRegistryProcessor:
    """Domain Event Bus Subscriber processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 75
    XAP_VERB_REGISTRY_FACTOR = 1.14

    def __init__(self):
        self._xap_evbusu_verb_r_registry: Dict[str, XapiEventBusSubscriberVerbRegistryRecord] = {}
        self._xap_evbusu_verb_r_audit: List[str] = []

    def upsert_verb_registry_evbusu(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiEventBusSubscriberVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in event_bus_subscriber."""
        xap_evbusu_verb_r_rec = XapiEventBusSubscriberVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_evbusu_stage=stage,
            query_ms_evbusu=float(value),
        )
        self._xap_evbusu_verb_r_registry[rec_id] = xap_evbusu_verb_r_rec
        self._xap_evbusu_verb_r_audit.append(f"XAP:evbusu:VerbRegistry:{rec_id}={value:.2f}")
        return xap_evbusu_verb_r_rec

    def smooth_verb_registry_series(self, xap_evbusu_verb_r_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over VerbRegistry query_ms time series."""
        if not xap_evbusu_verb_r_series:
            return {"entity": "VerbRegistry", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        xap_evbusu_verb_r_ema = xap_evbusu_verb_r_series[0] * self.XAP_VERB_REGISTRY_FACTOR
        xap_evbusu_verb_r_prev = xap_evbusu_verb_r_ema
        for xap_evbusu_verb_r_pt in xap_evbusu_verb_r_series[1:]:
            xap_evbusu_verb_r_prev = xap_evbusu_verb_r_ema
            xap_evbusu_verb_r_adj = (xap_evbusu_verb_r_pt * self.XAP_VERB_REGISTRY_FACTOR) + 2.5
            xap_evbusu_verb_r_ema = (alpha * xap_evbusu_verb_r_adj) + ((1.0 - alpha) * xap_evbusu_verb_r_ema)
        return {
            "entity": "VerbRegistry",
            "metric": "query_ms",
            "ema": round(xap_evbusu_verb_r_ema, 4),
            "slope": round(xap_evbusu_verb_r_ema - xap_evbusu_verb_r_prev, 4),
        }

    def filter_verb_registry_above_evbusu(self, min_query_ms: float = 32.5) -> List[XapiEventBusSubscriberVerbRegistryRecord]:
        """Return VerbRegistry records in event_bus_subscriber where query_ms_evbusu >= threshold."""
        return [r for r in self._xap_evbusu_verb_r_registry.values() if r.query_ms_evbusu >= min_query_ms]

    def export_verb_registry_snapshot_evbusu(self) -> str:
        """Serialize VerbRegistry event_bus_subscriber registry state as JSON snapshot."""
        xap_evbusu_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_evbusu_stage,
                "query_ms": r.query_ms_evbusu,
                "score": r.compute_verb_registry_score_evbusu(),
            }
            for r in self._xap_evbusu_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "event_bus_subscriber", "entity": "VerbRegistry", "rows": xap_evbusu_verb_r_rows}, indent=2)

@dataclass
class XapiEventBusSubscriberContextExtRecord:
    """Domain Event Bus Subscriber record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_evbusu_stage: str = "RECEIVED"
    ingest_rate_evbusu: float = 11.7
    xap_evbusu_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "evbusu", "context_ext"])
    xap_evbusu_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_evbusu(self, weight: float = 1.31) -> float:
        """Evaluate evbusu weighted ingest_rate score for ContextExt."""
        xap_evbusu_contex_raw = (self.ingest_rate_evbusu * weight) + 3.7
        xap_evbusu_contex_clamped = max(8.0, min(104.0, xap_evbusu_contex_raw))
        return round(xap_evbusu_contex_clamped, 4)

    def validate_context_ext_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt event_bus_subscriber invariants and ingest_rate bounds [8.0, 104.0]."""
        xap_evbusu_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_evbusu_contex_issues.append("XAP-evbusu-05: missing context_ext_id")
        if self.ingest_rate_evbusu < 8.0 or self.ingest_rate_evbusu > 104.0:
            xap_evbusu_contex_issues.append(f"XAP-evbusu-05: ingest_rate={self.ingest_rate_evbusu} outside [8.0, 104.0]")
        if self.xapi_evbusu_stage not in XAP_EVENT_BUS_SUBSCRIBER_STATES:
            xap_evbusu_contex_issues.append(f"XAP-evbusu-05: invalid stage {self.xapi_evbusu_stage}")
        return len(xap_evbusu_contex_issues) == 0, xap_evbusu_contex_issues


class XapiEventBusSubscriberContextExtProcessor:
    """Domain Event Bus Subscriber processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 104
    XAP_CONTEXT_EXT_FACTOR = 1.31

    def __init__(self):
        self._xap_evbusu_contex_registry: Dict[str, XapiEventBusSubscriberContextExtRecord] = {}
        self._xap_evbusu_contex_audit: List[str] = []

    def upsert_context_ext_evbusu(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiEventBusSubscriberContextExtRecord:
        """Create or update ContextExt record with ingest_rate in event_bus_subscriber."""
        xap_evbusu_contex_rec = XapiEventBusSubscriberContextExtRecord(
            context_ext_id=rec_id,
            xapi_evbusu_stage=stage,
            ingest_rate_evbusu=float(value),
        )
        self._xap_evbusu_contex_registry[rec_id] = xap_evbusu_contex_rec
        self._xap_evbusu_contex_audit.append(f"XAP:evbusu:ContextExt:{rec_id}={value:.2f}")
        return xap_evbusu_contex_rec

    def quantiles_context_ext_band(self, xap_evbusu_contex_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ContextExt ingest_rate."""
        if not xap_evbusu_contex_values:
            return {"entity": "ContextExt", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_evbusu_contex_sorted = sorted(round(v * self.XAP_CONTEXT_EXT_FACTOR + 3.7, 4) for v in xap_evbusu_contex_values)
        xap_evbusu_contex_k = len(xap_evbusu_contex_sorted) - 1
        xap_evbusu_contex_p25 = xap_evbusu_contex_sorted[int(0.25 * xap_evbusu_contex_k)]
        xap_evbusu_contex_p50 = xap_evbusu_contex_sorted[int(0.50 * xap_evbusu_contex_k)]
        xap_evbusu_contex_p90 = xap_evbusu_contex_sorted[int(0.90 * xap_evbusu_contex_k)]
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "p25": xap_evbusu_contex_p25,
            "p50": xap_evbusu_contex_p50,
            "p90": xap_evbusu_contex_p90,
        }

    def filter_context_ext_above_evbusu(self, min_ingest_rate: float = 22.0) -> List[XapiEventBusSubscriberContextExtRecord]:
        """Return ContextExt records in event_bus_subscriber where ingest_rate_evbusu >= threshold."""
        return [r for r in self._xap_evbusu_contex_registry.values() if r.ingest_rate_evbusu >= min_ingest_rate]

    def export_context_ext_snapshot_evbusu(self) -> str:
        """Serialize ContextExt event_bus_subscriber registry state as JSON snapshot."""
        xap_evbusu_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_evbusu_stage,
                "ingest_rate": r.ingest_rate_evbusu,
                "score": r.compute_context_ext_score_evbusu(),
            }
            for r in self._xap_evbusu_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "event_bus_subscriber", "entity": "ContextExt", "rows": xap_evbusu_contex_rows}, indent=2)

@dataclass
class XapiEventBusSubscriberVoidPointerRecord:
    """Domain Event Bus Subscriber record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_evbusu_stage: str = "VALIDATED"
    batch_bytes_evbusu: float = 19.2
    xap_evbusu_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "evbusu", "void_pointer"])
    xap_evbusu_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_evbusu(self, weight: float = 1.48) -> float:
        """Evaluate evbusu weighted batch_bytes score for VoidPointer."""
        xap_evbusu_void_p_raw = (self.batch_bytes_evbusu * weight) + 0.2
        xap_evbusu_void_p_clamped = max(19.0, min(133.0, xap_evbusu_void_p_raw))
        return round(xap_evbusu_void_p_clamped, 4)

    def validate_void_pointer_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer event_bus_subscriber invariants and batch_bytes bounds [19.0, 133.0]."""
        xap_evbusu_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_evbusu_void_p_issues.append("XAP-evbusu-06: missing void_pointer_id")
        if self.batch_bytes_evbusu < 19.0 or self.batch_bytes_evbusu > 133.0:
            xap_evbusu_void_p_issues.append(f"XAP-evbusu-06: batch_bytes={self.batch_bytes_evbusu} outside [19.0, 133.0]")
        if self.xapi_evbusu_stage not in XAP_EVENT_BUS_SUBSCRIBER_STATES:
            xap_evbusu_void_p_issues.append(f"XAP-evbusu-06: invalid stage {self.xapi_evbusu_stage}")
        return len(xap_evbusu_void_p_issues) == 0, xap_evbusu_void_p_issues


class XapiEventBusSubscriberVoidPointerProcessor:
    """Domain Event Bus Subscriber processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 133
    XAP_VOID_POINTER_FACTOR = 1.48

    def __init__(self):
        self._xap_evbusu_void_p_registry: Dict[str, XapiEventBusSubscriberVoidPointerRecord] = {}
        self._xap_evbusu_void_p_audit: List[str] = []

    def upsert_void_pointer_evbusu(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiEventBusSubscriberVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in event_bus_subscriber."""
        xap_evbusu_void_p_rec = XapiEventBusSubscriberVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_evbusu_stage=stage,
            batch_bytes_evbusu=float(value),
        )
        self._xap_evbusu_void_p_registry[rec_id] = xap_evbusu_void_p_rec
        self._xap_evbusu_void_p_audit.append(f"XAP:evbusu:VoidPointer:{rec_id}={value:.2f}")
        return xap_evbusu_void_p_rec

    def audit_void_pointer_drift(self, xap_evbusu_void_p_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VoidPointer threshold drift and integrity digest."""
        xap_evbusu_void_p_breaches = [x for x in xap_evbusu_void_p_obs if x < 19.0 or x > 133.0]
        xap_evbusu_void_p_digest_src = f"XAP:evbusu:VoidPointer:{len(xap_evbusu_void_p_obs)}:{len(xap_evbusu_void_p_breaches)}"
        xap_evbusu_void_p_digest = hashlib.sha256(xap_evbusu_void_p_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_evbusu_void_p_ratio = round(len(xap_evbusu_void_p_breaches) / float(len(xap_evbusu_void_p_obs)), 4) if xap_evbusu_void_p_obs else 0.0
        return {
            "entity": "VoidPointer",
            "total": len(xap_evbusu_void_p_obs),
            "breaches": len(xap_evbusu_void_p_breaches),
            "breach_ratio": xap_evbusu_void_p_ratio,
            "digest": xap_evbusu_void_p_digest,
        }

    def filter_void_pointer_above_evbusu(self, min_batch_bytes: float = 36.5) -> List[XapiEventBusSubscriberVoidPointerRecord]:
        """Return VoidPointer records in event_bus_subscriber where batch_bytes_evbusu >= threshold."""
        return [r for r in self._xap_evbusu_void_p_registry.values() if r.batch_bytes_evbusu >= min_batch_bytes]

    def export_void_pointer_snapshot_evbusu(self) -> str:
        """Serialize VoidPointer event_bus_subscriber registry state as JSON snapshot."""
        xap_evbusu_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_evbusu_stage,
                "batch_bytes": r.batch_bytes_evbusu,
                "score": r.compute_void_pointer_score_evbusu(),
            }
            for r in self._xap_evbusu_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "event_bus_subscriber", "entity": "VoidPointer", "rows": xap_evbusu_void_p_rows}, indent=2)
