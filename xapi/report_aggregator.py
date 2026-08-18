"""Enterprise LMS Xapi: Analytical Report Aggregator.

Domain Code: XAP | Module: xapi.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for StatementBody, LrsStore, and ActorProfile.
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

XAP_REPORT_AGGREGATOR_VERSION = "2.6.9"
XAP_REPORT_AGGREGATOR_SEED = 409
XAP_REPORT_AGGREGATOR_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_REPORT_AGGREGATOR_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiReportAggregatorDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.34
    batch_bytes: float = 1.95
    schema_score: float = 59.0
    query_ms: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_report_aggregator_409"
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

class XapiReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Xapi (XAP)."""

    def __init__(self, capacity: int = 109):
        self.capacity = capacity
        self._xapi_report_aggregator_items: Dict[str, XapiReportAggregatorDescriptor] = {}
        self._xapi_report_aggregator_events: List[str] = []

    def register_statement_body_xap(self, item: XapiReportAggregatorDescriptor) -> XapiReportAggregatorDescriptor:
        """Register StatementBody descriptor inside Xapi report_aggregator."""
        uid = item.xapi_uid
        self._xapi_report_aggregator_items[uid] = item
        self._xapi_report_aggregator_events.append(f"XAP:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_lrs_store_xap(self) -> Dict[str, Any]:
        """Summarize ingest_rate and batch_bytes across registered LrsStore records."""
        items = list(self._xapi_report_aggregator_items.values())
        if not items:
            return {"domain": "xapi", "archetype": "report_aggregator", "count": 0, "ingest_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "ingest_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "batch_bytes", 0.0) for it in items) / len(items)
        return {
            "domain": "xapi",
            "archetype": "report_aggregator",
            "count": len(items),
            "ingest_rate_avg": round(avg_m0, 4),
            "batch_bytes_avg": round(avg_m1, 4),
        }

@dataclass
class XapiReportAggregatorStatementBodyRecord:
    """Analytical Report Aggregator record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_reag_stage: str = "RECEIVED"
    ingest_rate_reag: float = 10.5
    xap_reag_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "reag", "statement_body"])
    xap_reag_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_reag(self, weight: float = 1.69) -> float:
        """Evaluate reag weighted ingest_rate score for StatementBody."""
        xap_reag_statem_raw = (self.ingest_rate_reag * weight) + 0.5
        xap_reag_statem_clamped = max(10.0, min(159.0, xap_reag_statem_raw))
        return round(xap_reag_statem_clamped, 4)

    def validate_statement_body_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody report_aggregator invariants and ingest_rate bounds [10.0, 159.0]."""
        xap_reag_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_reag_statem_issues.append("XAP-reag-01: missing statement_body_id")
        if self.ingest_rate_reag < 10.0 or self.ingest_rate_reag > 159.0:
            xap_reag_statem_issues.append(f"XAP-reag-01: ingest_rate={self.ingest_rate_reag} outside [10.0, 159.0]")
        if self.xapi_reag_stage not in XAP_REPORT_AGGREGATOR_STATES:
            xap_reag_statem_issues.append(f"XAP-reag-01: invalid stage {self.xapi_reag_stage}")
        return len(xap_reag_statem_issues) == 0, xap_reag_statem_issues


class XapiReportAggregatorStatementBodyProcessor:
    """Analytical Report Aggregator processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 159
    XAP_STATEMENT_BODY_FACTOR = 1.69

    def __init__(self):
        self._xap_reag_statem_registry: Dict[str, XapiReportAggregatorStatementBodyRecord] = {}
        self._xap_reag_statem_audit: List[str] = []

    def upsert_statement_body_reag(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiReportAggregatorStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in report_aggregator."""
        xap_reag_statem_rec = XapiReportAggregatorStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_reag_stage=stage,
            ingest_rate_reag=float(value),
        )
        self._xap_reag_statem_registry[rec_id] = xap_reag_statem_rec
        self._xap_reag_statem_audit.append(f"XAP:reag:StatementBody:{rec_id}={value:.2f}")
        return xap_reag_statem_rec

    def smooth_statement_body_series(self, xap_reag_statem_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over StatementBody ingest_rate time series."""
        if not xap_reag_statem_series:
            return {"entity": "StatementBody", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        xap_reag_statem_ema = xap_reag_statem_series[0] * self.XAP_STATEMENT_BODY_FACTOR
        xap_reag_statem_prev = xap_reag_statem_ema
        for xap_reag_statem_pt in xap_reag_statem_series[1:]:
            xap_reag_statem_prev = xap_reag_statem_ema
            xap_reag_statem_adj = (xap_reag_statem_pt * self.XAP_STATEMENT_BODY_FACTOR) + 0.5
            xap_reag_statem_ema = (alpha * xap_reag_statem_adj) + ((1.0 - alpha) * xap_reag_statem_ema)
        return {
            "entity": "StatementBody",
            "metric": "ingest_rate",
            "ema": round(xap_reag_statem_ema, 4),
            "slope": round(xap_reag_statem_ema - xap_reag_statem_prev, 4),
        }

    def filter_statement_body_above_reag(self, min_ingest_rate: float = 10.0) -> List[XapiReportAggregatorStatementBodyRecord]:
        """Return StatementBody records in report_aggregator where ingest_rate_reag >= threshold."""
        return [r for r in self._xap_reag_statem_registry.values() if r.ingest_rate_reag >= min_ingest_rate]

    def export_statement_body_snapshot_reag(self) -> str:
        """Serialize StatementBody report_aggregator registry state as JSON snapshot."""
        xap_reag_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_reag_stage,
                "ingest_rate": r.ingest_rate_reag,
                "score": r.compute_statement_body_score_reag(),
            }
            for r in self._xap_reag_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "report_aggregator", "entity": "StatementBody", "rows": xap_reag_statem_rows}, indent=2)

@dataclass
class XapiReportAggregatorLrsStoreRecord:
    """Analytical Report Aggregator record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_reag_stage: str = "VALIDATED"
    batch_bytes_reag: float = 24.8
    xap_reag_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "reag", "lrs_store"])
    xap_reag_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_reag(self, weight: float = 1.01) -> float:
        """Evaluate reag weighted batch_bytes score for LrsStore."""
        xap_reag_lrs_st_raw = (self.batch_bytes_reag * weight) + 3.8
        xap_reag_lrs_st_clamped = max(21.0, min(188.0, xap_reag_lrs_st_raw))
        return round(xap_reag_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore report_aggregator invariants and batch_bytes bounds [21.0, 188.0]."""
        xap_reag_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_reag_lrs_st_issues.append("XAP-reag-02: missing lrs_store_id")
        if self.batch_bytes_reag < 21.0 or self.batch_bytes_reag > 188.0:
            xap_reag_lrs_st_issues.append(f"XAP-reag-02: batch_bytes={self.batch_bytes_reag} outside [21.0, 188.0]")
        if self.xapi_reag_stage not in XAP_REPORT_AGGREGATOR_STATES:
            xap_reag_lrs_st_issues.append(f"XAP-reag-02: invalid stage {self.xapi_reag_stage}")
        return len(xap_reag_lrs_st_issues) == 0, xap_reag_lrs_st_issues


class XapiReportAggregatorLrsStoreProcessor:
    """Analytical Report Aggregator processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 188
    XAP_LRS_STORE_FACTOR = 1.01

    def __init__(self):
        self._xap_reag_lrs_st_registry: Dict[str, XapiReportAggregatorLrsStoreRecord] = {}
        self._xap_reag_lrs_st_audit: List[str] = []

    def upsert_lrs_store_reag(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiReportAggregatorLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in report_aggregator."""
        xap_reag_lrs_st_rec = XapiReportAggregatorLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_reag_stage=stage,
            batch_bytes_reag=float(value),
        )
        self._xap_reag_lrs_st_registry[rec_id] = xap_reag_lrs_st_rec
        self._xap_reag_lrs_st_audit.append(f"XAP:reag:LrsStore:{rec_id}={value:.2f}")
        return xap_reag_lrs_st_rec

    def quantiles_lrs_store_band(self, xap_reag_lrs_st_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LrsStore batch_bytes."""
        if not xap_reag_lrs_st_values:
            return {"entity": "LrsStore", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_reag_lrs_st_sorted = sorted(round(v * self.XAP_LRS_STORE_FACTOR + 3.8, 4) for v in xap_reag_lrs_st_values)
        xap_reag_lrs_st_k = len(xap_reag_lrs_st_sorted) - 1
        xap_reag_lrs_st_p25 = xap_reag_lrs_st_sorted[int(0.25 * xap_reag_lrs_st_k)]
        xap_reag_lrs_st_p50 = xap_reag_lrs_st_sorted[int(0.50 * xap_reag_lrs_st_k)]
        xap_reag_lrs_st_p90 = xap_reag_lrs_st_sorted[int(0.90 * xap_reag_lrs_st_k)]
        return {
            "entity": "LrsStore",
            "metric": "batch_bytes",
            "p25": xap_reag_lrs_st_p25,
            "p50": xap_reag_lrs_st_p50,
            "p90": xap_reag_lrs_st_p90,
        }

    def filter_lrs_store_above_reag(self, min_batch_bytes: float = 24.5) -> List[XapiReportAggregatorLrsStoreRecord]:
        """Return LrsStore records in report_aggregator where batch_bytes_reag >= threshold."""
        return [r for r in self._xap_reag_lrs_st_registry.values() if r.batch_bytes_reag >= min_batch_bytes]

    def export_lrs_store_snapshot_reag(self) -> str:
        """Serialize LrsStore report_aggregator registry state as JSON snapshot."""
        xap_reag_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_reag_stage,
                "batch_bytes": r.batch_bytes_reag,
                "score": r.compute_lrs_store_score_reag(),
            }
            for r in self._xap_reag_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "report_aggregator", "entity": "LrsStore", "rows": xap_reag_lrs_st_rows}, indent=2)

@dataclass
class XapiReportAggregatorActorProfileRecord:
    """Analytical Report Aggregator record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_reag_stage: str = "STORED"
    schema_score_reag: float = 9.4
    xap_reag_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "reag", "actor_profile"])
    xap_reag_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_reag(self, weight: float = 1.18) -> float:
        """Evaluate reag weighted schema_score score for ActorProfile."""
        xap_reag_actor__raw = (self.schema_score_reag * weight) + 2.4
        xap_reag_actor__clamped = max(7.0, min(67.0, xap_reag_actor__raw))
        return round(xap_reag_actor__clamped, 4)

    def validate_actor_profile_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile report_aggregator invariants and schema_score bounds [7.0, 67.0]."""
        xap_reag_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_reag_actor__issues.append("XAP-reag-03: missing actor_profile_id")
        if self.schema_score_reag < 7.0 or self.schema_score_reag > 67.0:
            xap_reag_actor__issues.append(f"XAP-reag-03: schema_score={self.schema_score_reag} outside [7.0, 67.0]")
        if self.xapi_reag_stage not in XAP_REPORT_AGGREGATOR_STATES:
            xap_reag_actor__issues.append(f"XAP-reag-03: invalid stage {self.xapi_reag_stage}")
        return len(xap_reag_actor__issues) == 0, xap_reag_actor__issues


class XapiReportAggregatorActorProfileProcessor:
    """Analytical Report Aggregator processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 67
    XAP_ACTOR_PROFILE_FACTOR = 1.18

    def __init__(self):
        self._xap_reag_actor__registry: Dict[str, XapiReportAggregatorActorProfileRecord] = {}
        self._xap_reag_actor__audit: List[str] = []

    def upsert_actor_profile_reag(self, rec_id: str, value: float, stage: str = "STORED") -> XapiReportAggregatorActorProfileRecord:
        """Create or update ActorProfile record with schema_score in report_aggregator."""
        xap_reag_actor__rec = XapiReportAggregatorActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_reag_stage=stage,
            schema_score_reag=float(value),
        )
        self._xap_reag_actor__registry[rec_id] = xap_reag_actor__rec
        self._xap_reag_actor__audit.append(f"XAP:reag:ActorProfile:{rec_id}={value:.2f}")
        return xap_reag_actor__rec

    def audit_actor_profile_drift(self, xap_reag_actor__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ActorProfile threshold drift and integrity digest."""
        xap_reag_actor__breaches = [x for x in xap_reag_actor__obs if x < 7.0 or x > 67.0]
        xap_reag_actor__digest_src = f"XAP:reag:ActorProfile:{len(xap_reag_actor__obs)}:{len(xap_reag_actor__breaches)}"
        xap_reag_actor__digest = hashlib.sha256(xap_reag_actor__digest_src.encode("utf-8")).hexdigest()[:16]
        xap_reag_actor__ratio = round(len(xap_reag_actor__breaches) / float(len(xap_reag_actor__obs)), 4) if xap_reag_actor__obs else 0.0
        return {
            "entity": "ActorProfile",
            "total": len(xap_reag_actor__obs),
            "breaches": len(xap_reag_actor__breaches),
            "breach_ratio": xap_reag_actor__ratio,
            "digest": xap_reag_actor__digest,
        }

    def filter_actor_profile_above_reag(self, min_schema_score: float = 14.0) -> List[XapiReportAggregatorActorProfileRecord]:
        """Return ActorProfile records in report_aggregator where schema_score_reag >= threshold."""
        return [r for r in self._xap_reag_actor__registry.values() if r.schema_score_reag >= min_schema_score]

    def export_actor_profile_snapshot_reag(self) -> str:
        """Serialize ActorProfile report_aggregator registry state as JSON snapshot."""
        xap_reag_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_reag_stage,
                "schema_score": r.schema_score_reag,
                "score": r.compute_actor_profile_score_reag(),
            }
            for r in self._xap_reag_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "report_aggregator", "entity": "ActorProfile", "rows": xap_reag_actor__rows}, indent=2)

@dataclass
class XapiReportAggregatorVerbRegistryRecord:
    """Analytical Report Aggregator record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_reag_stage: str = "VOIDED"
    query_ms_reag: float = 19.0
    xap_reag_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "reag", "verb_registry"])
    xap_reag_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_reag(self, weight: float = 1.35) -> float:
        """Evaluate reag weighted query_ms score for VerbRegistry."""
        xap_reag_verb_r_raw = (self.query_ms_reag * weight) + 1.0
        xap_reag_verb_r_clamped = max(18.0, min(96.0, xap_reag_verb_r_raw))
        return round(xap_reag_verb_r_clamped, 4)

    def validate_verb_registry_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry report_aggregator invariants and query_ms bounds [18.0, 96.0]."""
        xap_reag_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_reag_verb_r_issues.append("XAP-reag-04: missing verb_registry_id")
        if self.query_ms_reag < 18.0 or self.query_ms_reag > 96.0:
            xap_reag_verb_r_issues.append(f"XAP-reag-04: query_ms={self.query_ms_reag} outside [18.0, 96.0]")
        if self.xapi_reag_stage not in XAP_REPORT_AGGREGATOR_STATES:
            xap_reag_verb_r_issues.append(f"XAP-reag-04: invalid stage {self.xapi_reag_stage}")
        return len(xap_reag_verb_r_issues) == 0, xap_reag_verb_r_issues


class XapiReportAggregatorVerbRegistryProcessor:
    """Analytical Report Aggregator processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 96
    XAP_VERB_REGISTRY_FACTOR = 1.35

    def __init__(self):
        self._xap_reag_verb_r_registry: Dict[str, XapiReportAggregatorVerbRegistryRecord] = {}
        self._xap_reag_verb_r_audit: List[str] = []

    def upsert_verb_registry_reag(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiReportAggregatorVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in report_aggregator."""
        xap_reag_verb_r_rec = XapiReportAggregatorVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_reag_stage=stage,
            query_ms_reag=float(value),
        )
        self._xap_reag_verb_r_registry[rec_id] = xap_reag_verb_r_rec
        self._xap_reag_verb_r_audit.append(f"XAP:reag:VerbRegistry:{rec_id}={value:.2f}")
        return xap_reag_verb_r_rec

    def entropy_verb_registry_buckets(self, xap_reag_verb_r_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for VerbRegistry."""
        if not xap_reag_verb_r_points:
            return {"entity": "VerbRegistry", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        xap_reag_verb_r_lo, xap_reag_verb_r_hi = min(xap_reag_verb_r_points), max(xap_reag_verb_r_points)
        xap_reag_verb_r_span = (xap_reag_verb_r_hi - xap_reag_verb_r_lo) or 1.0
        xap_reag_verb_r_hist = [0] * bins
        for xap_reag_verb_r_p in xap_reag_verb_r_points:
            xap_reag_verb_r_bi = min(bins - 1, int(((xap_reag_verb_r_p - xap_reag_verb_r_lo) / xap_reag_verb_r_span) * bins))
            xap_reag_verb_r_hist[xap_reag_verb_r_bi] += 1
        xap_reag_verb_r_tot = float(len(xap_reag_verb_r_points))
        xap_reag_verb_r_ent = -sum((c / xap_reag_verb_r_tot) * math.log2(c / xap_reag_verb_r_tot) for c in xap_reag_verb_r_hist if c > 0)
        return {
            "entity": "VerbRegistry",
            "bins": xap_reag_verb_r_hist,
            "entropy": round(xap_reag_verb_r_ent, 4),
        }

    def filter_verb_registry_above_reag(self, min_query_ms: float = 28.5) -> List[XapiReportAggregatorVerbRegistryRecord]:
        """Return VerbRegistry records in report_aggregator where query_ms_reag >= threshold."""
        return [r for r in self._xap_reag_verb_r_registry.values() if r.query_ms_reag >= min_query_ms]

    def export_verb_registry_snapshot_reag(self) -> str:
        """Serialize VerbRegistry report_aggregator registry state as JSON snapshot."""
        xap_reag_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_reag_stage,
                "query_ms": r.query_ms_reag,
                "score": r.compute_verb_registry_score_reag(),
            }
            for r in self._xap_reag_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "report_aggregator", "entity": "VerbRegistry", "rows": xap_reag_verb_r_rows}, indent=2)

@dataclass
class XapiReportAggregatorContextExtRecord:
    """Analytical Report Aggregator record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_reag_stage: str = "RECEIVED"
    ingest_rate_reag: float = 8.3
    xap_reag_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "reag", "context_ext"])
    xap_reag_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_reag(self, weight: float = 1.52) -> float:
        """Evaluate reag weighted ingest_rate score for ContextExt."""
        xap_reag_contex_raw = (self.ingest_rate_reag * weight) + 4.3
        xap_reag_contex_clamped = max(4.0, min(125.0, xap_reag_contex_raw))
        return round(xap_reag_contex_clamped, 4)

    def validate_context_ext_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt report_aggregator invariants and ingest_rate bounds [4.0, 125.0]."""
        xap_reag_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_reag_contex_issues.append("XAP-reag-05: missing context_ext_id")
        if self.ingest_rate_reag < 4.0 or self.ingest_rate_reag > 125.0:
            xap_reag_contex_issues.append(f"XAP-reag-05: ingest_rate={self.ingest_rate_reag} outside [4.0, 125.0]")
        if self.xapi_reag_stage not in XAP_REPORT_AGGREGATOR_STATES:
            xap_reag_contex_issues.append(f"XAP-reag-05: invalid stage {self.xapi_reag_stage}")
        return len(xap_reag_contex_issues) == 0, xap_reag_contex_issues


class XapiReportAggregatorContextExtProcessor:
    """Analytical Report Aggregator processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 125
    XAP_CONTEXT_EXT_FACTOR = 1.52

    def __init__(self):
        self._xap_reag_contex_registry: Dict[str, XapiReportAggregatorContextExtRecord] = {}
        self._xap_reag_contex_audit: List[str] = []

    def upsert_context_ext_reag(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiReportAggregatorContextExtRecord:
        """Create or update ContextExt record with ingest_rate in report_aggregator."""
        xap_reag_contex_rec = XapiReportAggregatorContextExtRecord(
            context_ext_id=rec_id,
            xapi_reag_stage=stage,
            ingest_rate_reag=float(value),
        )
        self._xap_reag_contex_registry[rec_id] = xap_reag_contex_rec
        self._xap_reag_contex_audit.append(f"XAP:reag:ContextExt:{rec_id}={value:.2f}")
        return xap_reag_contex_rec

    def evaluate_context_ext_cohort(self, xap_reag_contex_samples: List[float]) -> Dict[str, Any]:
        """Compute ContextExt cohort dispersion and z-score outlier count."""
        if not xap_reag_contex_samples:
            return {"entity": "ContextExt", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        xap_reag_contex_scaled = [round((v * self.XAP_CONTEXT_EXT_FACTOR) + 4.3, 4) for v in xap_reag_contex_samples]
        xap_reag_contex_n = len(xap_reag_contex_scaled)
        xap_reag_contex_mean = sum(xap_reag_contex_scaled) / float(xap_reag_contex_n)
        xap_reag_contex_var = sum((x - xap_reag_contex_mean) ** 2 for x in xap_reag_contex_scaled) / float(xap_reag_contex_n)
        xap_reag_contex_std = math.sqrt(xap_reag_contex_var) or 1e-6
        xap_reag_contex_outliers = sum(1 for x in xap_reag_contex_scaled if abs(x - xap_reag_contex_mean) > 2.0 * xap_reag_contex_std)
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "count": xap_reag_contex_n,
            "mean": round(xap_reag_contex_mean, 4),
            "std_dev": round(xap_reag_contex_std, 4),
            "outliers": xap_reag_contex_outliers,
        }

    def filter_context_ext_above_reag(self, min_ingest_rate: float = 18.0) -> List[XapiReportAggregatorContextExtRecord]:
        """Return ContextExt records in report_aggregator where ingest_rate_reag >= threshold."""
        return [r for r in self._xap_reag_contex_registry.values() if r.ingest_rate_reag >= min_ingest_rate]

    def export_context_ext_snapshot_reag(self) -> str:
        """Serialize ContextExt report_aggregator registry state as JSON snapshot."""
        xap_reag_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_reag_stage,
                "ingest_rate": r.ingest_rate_reag,
                "score": r.compute_context_ext_score_reag(),
            }
            for r in self._xap_reag_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "report_aggregator", "entity": "ContextExt", "rows": xap_reag_contex_rows}, indent=2)

@dataclass
class XapiReportAggregatorVoidPointerRecord:
    """Analytical Report Aggregator record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_reag_stage: str = "VALIDATED"
    batch_bytes_reag: float = 17.9
    xap_reag_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "reag", "void_pointer"])
    xap_reag_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_reag(self, weight: float = 1.69) -> float:
        """Evaluate reag weighted batch_bytes score for VoidPointer."""
        xap_reag_void_p_raw = (self.batch_bytes_reag * weight) + 2.9
        xap_reag_void_p_clamped = max(15.0, min(154.0, xap_reag_void_p_raw))
        return round(xap_reag_void_p_clamped, 4)

    def validate_void_pointer_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer report_aggregator invariants and batch_bytes bounds [15.0, 154.0]."""
        xap_reag_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_reag_void_p_issues.append("XAP-reag-06: missing void_pointer_id")
        if self.batch_bytes_reag < 15.0 or self.batch_bytes_reag > 154.0:
            xap_reag_void_p_issues.append(f"XAP-reag-06: batch_bytes={self.batch_bytes_reag} outside [15.0, 154.0]")
        if self.xapi_reag_stage not in XAP_REPORT_AGGREGATOR_STATES:
            xap_reag_void_p_issues.append(f"XAP-reag-06: invalid stage {self.xapi_reag_stage}")
        return len(xap_reag_void_p_issues) == 0, xap_reag_void_p_issues


class XapiReportAggregatorVoidPointerProcessor:
    """Analytical Report Aggregator processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 154
    XAP_VOID_POINTER_FACTOR = 1.69

    def __init__(self):
        self._xap_reag_void_p_registry: Dict[str, XapiReportAggregatorVoidPointerRecord] = {}
        self._xap_reag_void_p_audit: List[str] = []

    def upsert_void_pointer_reag(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiReportAggregatorVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in report_aggregator."""
        xap_reag_void_p_rec = XapiReportAggregatorVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_reag_stage=stage,
            batch_bytes_reag=float(value),
        )
        self._xap_reag_void_p_registry[rec_id] = xap_reag_void_p_rec
        self._xap_reag_void_p_audit.append(f"XAP:reag:VoidPointer:{rec_id}={value:.2f}")
        return xap_reag_void_p_rec

    def smooth_void_pointer_series(self, xap_reag_void_p_series: List[float], alpha: float = 0.69) -> Dict[str, Any]:
        """Apply exponential smoothing over VoidPointer batch_bytes time series."""
        if not xap_reag_void_p_series:
            return {"entity": "VoidPointer", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        xap_reag_void_p_ema = xap_reag_void_p_series[0] * self.XAP_VOID_POINTER_FACTOR
        xap_reag_void_p_prev = xap_reag_void_p_ema
        for xap_reag_void_p_pt in xap_reag_void_p_series[1:]:
            xap_reag_void_p_prev = xap_reag_void_p_ema
            xap_reag_void_p_adj = (xap_reag_void_p_pt * self.XAP_VOID_POINTER_FACTOR) + 2.9
            xap_reag_void_p_ema = (alpha * xap_reag_void_p_adj) + ((1.0 - alpha) * xap_reag_void_p_ema)
        return {
            "entity": "VoidPointer",
            "metric": "batch_bytes",
            "ema": round(xap_reag_void_p_ema, 4),
            "slope": round(xap_reag_void_p_ema - xap_reag_void_p_prev, 4),
        }

    def filter_void_pointer_above_reag(self, min_batch_bytes: float = 32.5) -> List[XapiReportAggregatorVoidPointerRecord]:
        """Return VoidPointer records in report_aggregator where batch_bytes_reag >= threshold."""
        return [r for r in self._xap_reag_void_p_registry.values() if r.batch_bytes_reag >= min_batch_bytes]

    def export_void_pointer_snapshot_reag(self) -> str:
        """Serialize VoidPointer report_aggregator registry state as JSON snapshot."""
        xap_reag_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_reag_stage,
                "batch_bytes": r.batch_bytes_reag,
                "score": r.compute_void_pointer_score_reag(),
            }
            for r in self._xap_reag_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "report_aggregator", "entity": "VoidPointer", "rows": xap_reag_void_p_rows}, indent=2)
