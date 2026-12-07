"""Enterprise LMS Xapi: REST API Endpoint Controller.

Domain Code: XAP | Module: xapi.rest_controller
Implements request validation, route dispatch, and structured response envelopes for StatementBody, LrsStore, and ActorProfile.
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

XAP_REST_CONTROLLER_VERSION = "2.6.0"
XAP_REST_CONTROLLER_SEED = 430
XAP_REST_CONTROLLER_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_REST_CONTROLLER_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiRestControllerDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.55
    batch_bytes: float = 1.5
    schema_score: float = 80.0
    query_ms: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_rest_controller_430"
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

class XapiRestControllerService:
    """Specialized REST API Endpoint Controller controller for Xapi (XAP)."""

    def __init__(self, capacity: int = 130):
        self.capacity = capacity
        self._xapi_rest_controller_items: Dict[str, XapiRestControllerDescriptor] = {}
        self._xapi_rest_controller_events: List[str] = []

    def register_statement_body_xap(self, item: XapiRestControllerDescriptor) -> XapiRestControllerDescriptor:
        """Register StatementBody descriptor inside Xapi rest_controller."""
        uid = item.xapi_uid
        self._xapi_rest_controller_items[uid] = item
        self._xapi_rest_controller_events.append(f"XAP:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_lrs_store_xap(self) -> Dict[str, Any]:
        """Summarize ingest_rate and batch_bytes across registered LrsStore records."""
        items = list(self._xapi_rest_controller_items.values())
        if not items:
            return {"domain": "xapi", "archetype": "rest_controller", "count": 0, "ingest_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "ingest_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "batch_bytes", 0.0) for it in items) / len(items)
        return {
            "domain": "xapi",
            "archetype": "rest_controller",
            "count": len(items),
            "ingest_rate_avg": round(avg_m0, 4),
            "batch_bytes_avg": round(avg_m1, 4),
        }

@dataclass
class XapiRestControllerStatementBodyRecord:
    """REST API Endpoint Controller record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_reco_stage: str = "RECEIVED"
    ingest_rate_reco: float = 8.1
    xap_reco_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "reco", "statement_body"])
    xap_reco_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_reco(self, weight: float = 1.05) -> float:
        """Evaluate reco weighted ingest_rate score for StatementBody."""
        xap_reco_statem_raw = (self.ingest_rate_reco * weight) + 2.1
        xap_reco_statem_clamped = max(6.0, min(180.0, xap_reco_statem_raw))
        return round(xap_reco_statem_clamped, 4)

    def validate_statement_body_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody rest_controller invariants and ingest_rate bounds [6.0, 180.0]."""
        xap_reco_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_reco_statem_issues.append("XAP-reco-01: missing statement_body_id")
        if self.ingest_rate_reco < 6.0 or self.ingest_rate_reco > 180.0:
            xap_reco_statem_issues.append(f"XAP-reco-01: ingest_rate={self.ingest_rate_reco} outside [6.0, 180.0]")
        if self.xapi_reco_stage not in XAP_REST_CONTROLLER_STATES:
            xap_reco_statem_issues.append(f"XAP-reco-01: invalid stage {self.xapi_reco_stage}")
        return len(xap_reco_statem_issues) == 0, xap_reco_statem_issues


class XapiRestControllerStatementBodyProcessor:
    """REST API Endpoint Controller processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 180
    XAP_STATEMENT_BODY_FACTOR = 1.05

    def __init__(self):
        self._xap_reco_statem_registry: Dict[str, XapiRestControllerStatementBodyRecord] = {}
        self._xap_reco_statem_audit: List[str] = []

    def upsert_statement_body_reco(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiRestControllerStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in rest_controller."""
        xap_reco_statem_rec = XapiRestControllerStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_reco_stage=stage,
            ingest_rate_reco=float(value),
        )
        self._xap_reco_statem_registry[rec_id] = xap_reco_statem_rec
        self._xap_reco_statem_audit.append(f"XAP:reco:StatementBody:{rec_id}={value:.2f}")
        return xap_reco_statem_rec

    def entropy_statement_body_buckets(self, xap_reco_statem_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for StatementBody."""
        if not xap_reco_statem_points:
            return {"entity": "StatementBody", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        xap_reco_statem_lo, xap_reco_statem_hi = min(xap_reco_statem_points), max(xap_reco_statem_points)
        xap_reco_statem_span = (xap_reco_statem_hi - xap_reco_statem_lo) or 1.0
        xap_reco_statem_hist = [0] * bins
        for xap_reco_statem_p in xap_reco_statem_points:
            xap_reco_statem_bi = min(bins - 1, int(((xap_reco_statem_p - xap_reco_statem_lo) / xap_reco_statem_span) * bins))
            xap_reco_statem_hist[xap_reco_statem_bi] += 1
        xap_reco_statem_tot = float(len(xap_reco_statem_points))
        xap_reco_statem_ent = -sum((c / xap_reco_statem_tot) * math.log2(c / xap_reco_statem_tot) for c in xap_reco_statem_hist if c > 0)
        return {
            "entity": "StatementBody",
            "bins": xap_reco_statem_hist,
            "entropy": round(xap_reco_statem_ent, 4),
        }

    def filter_statement_body_above_reco(self, min_ingest_rate: float = 6.0) -> List[XapiRestControllerStatementBodyRecord]:
        """Return StatementBody records in rest_controller where ingest_rate_reco >= threshold."""
        return [r for r in self._xap_reco_statem_registry.values() if r.ingest_rate_reco >= min_ingest_rate]

    def export_statement_body_snapshot_reco(self) -> str:
        """Serialize StatementBody rest_controller registry state as JSON snapshot."""
        xap_reco_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_reco_stage,
                "ingest_rate": r.ingest_rate_reco,
                "score": r.compute_statement_body_score_reco(),
            }
            for r in self._xap_reco_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "rest_controller", "entity": "StatementBody", "rows": xap_reco_statem_rows}, indent=2)

@dataclass
class XapiRestControllerLrsStoreRecord:
    """REST API Endpoint Controller record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_reco_stage: str = "VALIDATED"
    batch_bytes_reco: float = 19.8
    xap_reco_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "reco", "lrs_store"])
    xap_reco_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_reco(self, weight: float = 1.22) -> float:
        """Evaluate reco weighted batch_bytes score for LrsStore."""
        xap_reco_lrs_st_raw = (self.batch_bytes_reco * weight) + 2.8
        xap_reco_lrs_st_clamped = max(17.0, min(59.0, xap_reco_lrs_st_raw))
        return round(xap_reco_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore rest_controller invariants and batch_bytes bounds [17.0, 59.0]."""
        xap_reco_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_reco_lrs_st_issues.append("XAP-reco-02: missing lrs_store_id")
        if self.batch_bytes_reco < 17.0 or self.batch_bytes_reco > 59.0:
            xap_reco_lrs_st_issues.append(f"XAP-reco-02: batch_bytes={self.batch_bytes_reco} outside [17.0, 59.0]")
        if self.xapi_reco_stage not in XAP_REST_CONTROLLER_STATES:
            xap_reco_lrs_st_issues.append(f"XAP-reco-02: invalid stage {self.xapi_reco_stage}")
        return len(xap_reco_lrs_st_issues) == 0, xap_reco_lrs_st_issues


class XapiRestControllerLrsStoreProcessor:
    """REST API Endpoint Controller processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 59
    XAP_LRS_STORE_FACTOR = 1.22

    def __init__(self):
        self._xap_reco_lrs_st_registry: Dict[str, XapiRestControllerLrsStoreRecord] = {}
        self._xap_reco_lrs_st_audit: List[str] = []

    def upsert_lrs_store_reco(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiRestControllerLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in rest_controller."""
        xap_reco_lrs_st_rec = XapiRestControllerLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_reco_stage=stage,
            batch_bytes_reco=float(value),
        )
        self._xap_reco_lrs_st_registry[rec_id] = xap_reco_lrs_st_rec
        self._xap_reco_lrs_st_audit.append(f"XAP:reco:LrsStore:{rec_id}={value:.2f}")
        return xap_reco_lrs_st_rec

    def evaluate_lrs_store_cohort(self, xap_reco_lrs_st_samples: List[float]) -> Dict[str, Any]:
        """Compute LrsStore cohort dispersion and z-score outlier count."""
        if not xap_reco_lrs_st_samples:
            return {"entity": "LrsStore", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        xap_reco_lrs_st_scaled = [round((v * self.XAP_LRS_STORE_FACTOR) + 2.8, 4) for v in xap_reco_lrs_st_samples]
        xap_reco_lrs_st_n = len(xap_reco_lrs_st_scaled)
        xap_reco_lrs_st_mean = sum(xap_reco_lrs_st_scaled) / float(xap_reco_lrs_st_n)
        xap_reco_lrs_st_var = sum((x - xap_reco_lrs_st_mean) ** 2 for x in xap_reco_lrs_st_scaled) / float(xap_reco_lrs_st_n)
        xap_reco_lrs_st_std = math.sqrt(xap_reco_lrs_st_var) or 1e-6
        xap_reco_lrs_st_outliers = sum(1 for x in xap_reco_lrs_st_scaled if abs(x - xap_reco_lrs_st_mean) > 2.0 * xap_reco_lrs_st_std)
        return {
            "entity": "LrsStore",
            "metric": "batch_bytes",
            "count": xap_reco_lrs_st_n,
            "mean": round(xap_reco_lrs_st_mean, 4),
            "std_dev": round(xap_reco_lrs_st_std, 4),
            "outliers": xap_reco_lrs_st_outliers,
        }

    def filter_lrs_store_above_reco(self, min_batch_bytes: float = 20.5) -> List[XapiRestControllerLrsStoreRecord]:
        """Return LrsStore records in rest_controller where batch_bytes_reco >= threshold."""
        return [r for r in self._xap_reco_lrs_st_registry.values() if r.batch_bytes_reco >= min_batch_bytes]

    def export_lrs_store_snapshot_reco(self) -> str:
        """Serialize LrsStore rest_controller registry state as JSON snapshot."""
        xap_reco_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_reco_stage,
                "batch_bytes": r.batch_bytes_reco,
                "score": r.compute_lrs_store_score_reco(),
            }
            for r in self._xap_reco_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "rest_controller", "entity": "LrsStore", "rows": xap_reco_lrs_st_rows}, indent=2)

@dataclass
class XapiRestControllerActorProfileRecord:
    """REST API Endpoint Controller record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_reco_stage: str = "STORED"
    schema_score_reco: float = 6.5
    xap_reco_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "reco", "actor_profile"])
    xap_reco_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_reco(self, weight: float = 1.39) -> float:
        """Evaluate reco weighted schema_score score for ActorProfile."""
        xap_reco_actor__raw = (self.schema_score_reco * weight) + 3.5
        xap_reco_actor__clamped = max(3.0, min(88.0, xap_reco_actor__raw))
        return round(xap_reco_actor__clamped, 4)

    def validate_actor_profile_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile rest_controller invariants and schema_score bounds [3.0, 88.0]."""
        xap_reco_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_reco_actor__issues.append("XAP-reco-03: missing actor_profile_id")
        if self.schema_score_reco < 3.0 or self.schema_score_reco > 88.0:
            xap_reco_actor__issues.append(f"XAP-reco-03: schema_score={self.schema_score_reco} outside [3.0, 88.0]")
        if self.xapi_reco_stage not in XAP_REST_CONTROLLER_STATES:
            xap_reco_actor__issues.append(f"XAP-reco-03: invalid stage {self.xapi_reco_stage}")
        return len(xap_reco_actor__issues) == 0, xap_reco_actor__issues


class XapiRestControllerActorProfileProcessor:
    """REST API Endpoint Controller processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 88
    XAP_ACTOR_PROFILE_FACTOR = 1.39

    def __init__(self):
        self._xap_reco_actor__registry: Dict[str, XapiRestControllerActorProfileRecord] = {}
        self._xap_reco_actor__audit: List[str] = []

    def upsert_actor_profile_reco(self, rec_id: str, value: float, stage: str = "STORED") -> XapiRestControllerActorProfileRecord:
        """Create or update ActorProfile record with schema_score in rest_controller."""
        xap_reco_actor__rec = XapiRestControllerActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_reco_stage=stage,
            schema_score_reco=float(value),
        )
        self._xap_reco_actor__registry[rec_id] = xap_reco_actor__rec
        self._xap_reco_actor__audit.append(f"XAP:reco:ActorProfile:{rec_id}={value:.2f}")
        return xap_reco_actor__rec

    def smooth_actor_profile_series(self, xap_reco_actor__series: List[float], alpha: float = 0.27) -> Dict[str, Any]:
        """Apply exponential smoothing over ActorProfile schema_score time series."""
        if not xap_reco_actor__series:
            return {"entity": "ActorProfile", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        xap_reco_actor__ema = xap_reco_actor__series[0] * self.XAP_ACTOR_PROFILE_FACTOR
        xap_reco_actor__prev = xap_reco_actor__ema
        for xap_reco_actor__pt in xap_reco_actor__series[1:]:
            xap_reco_actor__prev = xap_reco_actor__ema
            xap_reco_actor__adj = (xap_reco_actor__pt * self.XAP_ACTOR_PROFILE_FACTOR) + 3.5
            xap_reco_actor__ema = (alpha * xap_reco_actor__adj) + ((1.0 - alpha) * xap_reco_actor__ema)
        return {
            "entity": "ActorProfile",
            "metric": "schema_score",
            "ema": round(xap_reco_actor__ema, 4),
            "slope": round(xap_reco_actor__ema - xap_reco_actor__prev, 4),
        }

    def filter_actor_profile_above_reco(self, min_schema_score: float = 10.0) -> List[XapiRestControllerActorProfileRecord]:
        """Return ActorProfile records in rest_controller where schema_score_reco >= threshold."""
        return [r for r in self._xap_reco_actor__registry.values() if r.schema_score_reco >= min_schema_score]

    def export_actor_profile_snapshot_reco(self) -> str:
        """Serialize ActorProfile rest_controller registry state as JSON snapshot."""
        xap_reco_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_reco_stage,
                "schema_score": r.schema_score_reco,
                "score": r.compute_actor_profile_score_reco(),
            }
            for r in self._xap_reco_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "rest_controller", "entity": "ActorProfile", "rows": xap_reco_actor__rows}, indent=2)

@dataclass
class XapiRestControllerVerbRegistryRecord:
    """REST API Endpoint Controller record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_reco_stage: str = "VOIDED"
    query_ms_reco: float = 18.2
    xap_reco_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "reco", "verb_registry"])
    xap_reco_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_reco(self, weight: float = 1.56) -> float:
        """Evaluate reco weighted query_ms score for VerbRegistry."""
        xap_reco_verb_r_raw = (self.query_ms_reco * weight) + 4.2
        xap_reco_verb_r_clamped = max(14.0, min(117.0, xap_reco_verb_r_raw))
        return round(xap_reco_verb_r_clamped, 4)

    def validate_verb_registry_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry rest_controller invariants and query_ms bounds [14.0, 117.0]."""
        xap_reco_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_reco_verb_r_issues.append("XAP-reco-04: missing verb_registry_id")
        if self.query_ms_reco < 14.0 or self.query_ms_reco > 117.0:
            xap_reco_verb_r_issues.append(f"XAP-reco-04: query_ms={self.query_ms_reco} outside [14.0, 117.0]")
        if self.xapi_reco_stage not in XAP_REST_CONTROLLER_STATES:
            xap_reco_verb_r_issues.append(f"XAP-reco-04: invalid stage {self.xapi_reco_stage}")
        return len(xap_reco_verb_r_issues) == 0, xap_reco_verb_r_issues


class XapiRestControllerVerbRegistryProcessor:
    """REST API Endpoint Controller processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 117
    XAP_VERB_REGISTRY_FACTOR = 1.56

    def __init__(self):
        self._xap_reco_verb_r_registry: Dict[str, XapiRestControllerVerbRegistryRecord] = {}
        self._xap_reco_verb_r_audit: List[str] = []

    def upsert_verb_registry_reco(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiRestControllerVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in rest_controller."""
        xap_reco_verb_r_rec = XapiRestControllerVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_reco_stage=stage,
            query_ms_reco=float(value),
        )
        self._xap_reco_verb_r_registry[rec_id] = xap_reco_verb_r_rec
        self._xap_reco_verb_r_audit.append(f"XAP:reco:VerbRegistry:{rec_id}={value:.2f}")
        return xap_reco_verb_r_rec

    def quantiles_verb_registry_band(self, xap_reco_verb_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VerbRegistry query_ms."""
        if not xap_reco_verb_r_values:
            return {"entity": "VerbRegistry", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_reco_verb_r_sorted = sorted(round(v * self.XAP_VERB_REGISTRY_FACTOR + 4.2, 4) for v in xap_reco_verb_r_values)
        xap_reco_verb_r_k = len(xap_reco_verb_r_sorted) - 1
        xap_reco_verb_r_p25 = xap_reco_verb_r_sorted[int(0.25 * xap_reco_verb_r_k)]
        xap_reco_verb_r_p50 = xap_reco_verb_r_sorted[int(0.50 * xap_reco_verb_r_k)]
        xap_reco_verb_r_p90 = xap_reco_verb_r_sorted[int(0.90 * xap_reco_verb_r_k)]
        return {
            "entity": "VerbRegistry",
            "metric": "query_ms",
            "p25": xap_reco_verb_r_p25,
            "p50": xap_reco_verb_r_p50,
            "p90": xap_reco_verb_r_p90,
        }

    def filter_verb_registry_above_reco(self, min_query_ms: float = 24.5) -> List[XapiRestControllerVerbRegistryRecord]:
        """Return VerbRegistry records in rest_controller where query_ms_reco >= threshold."""
        return [r for r in self._xap_reco_verb_r_registry.values() if r.query_ms_reco >= min_query_ms]

    def export_verb_registry_snapshot_reco(self) -> str:
        """Serialize VerbRegistry rest_controller registry state as JSON snapshot."""
        xap_reco_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_reco_stage,
                "query_ms": r.query_ms_reco,
                "score": r.compute_verb_registry_score_reco(),
            }
            for r in self._xap_reco_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "rest_controller", "entity": "VerbRegistry", "rows": xap_reco_verb_r_rows}, indent=2)

@dataclass
class XapiRestControllerContextExtRecord:
    """REST API Endpoint Controller record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_reco_stage: str = "RECEIVED"
    ingest_rate_reco: float = 25.2
    xap_reco_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "reco", "context_ext"])
    xap_reco_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_reco(self, weight: float = 1.73) -> float:
        """Evaluate reco weighted ingest_rate score for ContextExt."""
        xap_reco_contex_raw = (self.ingest_rate_reco * weight) + 0.2
        xap_reco_contex_clamped = max(25.0, min(146.0, xap_reco_contex_raw))
        return round(xap_reco_contex_clamped, 4)

    def validate_context_ext_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt rest_controller invariants and ingest_rate bounds [25.0, 146.0]."""
        xap_reco_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_reco_contex_issues.append("XAP-reco-05: missing context_ext_id")
        if self.ingest_rate_reco < 25.0 or self.ingest_rate_reco > 146.0:
            xap_reco_contex_issues.append(f"XAP-reco-05: ingest_rate={self.ingest_rate_reco} outside [25.0, 146.0]")
        if self.xapi_reco_stage not in XAP_REST_CONTROLLER_STATES:
            xap_reco_contex_issues.append(f"XAP-reco-05: invalid stage {self.xapi_reco_stage}")
        return len(xap_reco_contex_issues) == 0, xap_reco_contex_issues


class XapiRestControllerContextExtProcessor:
    """REST API Endpoint Controller processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 146
    XAP_CONTEXT_EXT_FACTOR = 1.73

    def __init__(self):
        self._xap_reco_contex_registry: Dict[str, XapiRestControllerContextExtRecord] = {}
        self._xap_reco_contex_audit: List[str] = []

    def upsert_context_ext_reco(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiRestControllerContextExtRecord:
        """Create or update ContextExt record with ingest_rate in rest_controller."""
        xap_reco_contex_rec = XapiRestControllerContextExtRecord(
            context_ext_id=rec_id,
            xapi_reco_stage=stage,
            ingest_rate_reco=float(value),
        )
        self._xap_reco_contex_registry[rec_id] = xap_reco_contex_rec
        self._xap_reco_contex_audit.append(f"XAP:reco:ContextExt:{rec_id}={value:.2f}")
        return xap_reco_contex_rec

    def audit_context_ext_drift(self, xap_reco_contex_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ContextExt threshold drift and integrity digest."""
        xap_reco_contex_breaches = [x for x in xap_reco_contex_obs if x < 25.0 or x > 146.0]
        xap_reco_contex_digest_src = f"XAP:reco:ContextExt:{len(xap_reco_contex_obs)}:{len(xap_reco_contex_breaches)}"
        xap_reco_contex_digest = hashlib.sha256(xap_reco_contex_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_reco_contex_ratio = round(len(xap_reco_contex_breaches) / float(len(xap_reco_contex_obs)), 4) if xap_reco_contex_obs else 0.0
        return {
            "entity": "ContextExt",
            "total": len(xap_reco_contex_obs),
            "breaches": len(xap_reco_contex_breaches),
            "breach_ratio": xap_reco_contex_ratio,
            "digest": xap_reco_contex_digest,
        }

    def filter_context_ext_above_reco(self, min_ingest_rate: float = 39.0) -> List[XapiRestControllerContextExtRecord]:
        """Return ContextExt records in rest_controller where ingest_rate_reco >= threshold."""
        return [r for r in self._xap_reco_contex_registry.values() if r.ingest_rate_reco >= min_ingest_rate]

    def export_context_ext_snapshot_reco(self) -> str:
        """Serialize ContextExt rest_controller registry state as JSON snapshot."""
        xap_reco_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_reco_stage,
                "ingest_rate": r.ingest_rate_reco,
                "score": r.compute_context_ext_score_reco(),
            }
            for r in self._xap_reco_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "rest_controller", "entity": "ContextExt", "rows": xap_reco_contex_rows}, indent=2)

@dataclass
class XapiRestControllerVoidPointerRecord:
    """REST API Endpoint Controller record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_reco_stage: str = "VALIDATED"
    batch_bytes_reco: float = 11.9
    xap_reco_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "reco", "void_pointer"])
    xap_reco_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_reco(self, weight: float = 1.05) -> float:
        """Evaluate reco weighted batch_bytes score for VoidPointer."""
        xap_reco_void_p_raw = (self.batch_bytes_reco * weight) + 0.9
        xap_reco_void_p_clamped = max(11.0, min(175.0, xap_reco_void_p_raw))
        return round(xap_reco_void_p_clamped, 4)

    def validate_void_pointer_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer rest_controller invariants and batch_bytes bounds [11.0, 175.0]."""
        xap_reco_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_reco_void_p_issues.append("XAP-reco-06: missing void_pointer_id")
        if self.batch_bytes_reco < 11.0 or self.batch_bytes_reco > 175.0:
            xap_reco_void_p_issues.append(f"XAP-reco-06: batch_bytes={self.batch_bytes_reco} outside [11.0, 175.0]")
        if self.xapi_reco_stage not in XAP_REST_CONTROLLER_STATES:
            xap_reco_void_p_issues.append(f"XAP-reco-06: invalid stage {self.xapi_reco_stage}")
        return len(xap_reco_void_p_issues) == 0, xap_reco_void_p_issues


class XapiRestControllerVoidPointerProcessor:
    """REST API Endpoint Controller processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 175
    XAP_VOID_POINTER_FACTOR = 1.05

    def __init__(self):
        self._xap_reco_void_p_registry: Dict[str, XapiRestControllerVoidPointerRecord] = {}
        self._xap_reco_void_p_audit: List[str] = []

    def upsert_void_pointer_reco(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiRestControllerVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in rest_controller."""
        xap_reco_void_p_rec = XapiRestControllerVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_reco_stage=stage,
            batch_bytes_reco=float(value),
        )
        self._xap_reco_void_p_registry[rec_id] = xap_reco_void_p_rec
        self._xap_reco_void_p_audit.append(f"XAP:reco:VoidPointer:{rec_id}={value:.2f}")
        return xap_reco_void_p_rec

    def entropy_void_pointer_buckets(self, xap_reco_void_p_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for VoidPointer."""
        if not xap_reco_void_p_points:
            return {"entity": "VoidPointer", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        xap_reco_void_p_lo, xap_reco_void_p_hi = min(xap_reco_void_p_points), max(xap_reco_void_p_points)
        xap_reco_void_p_span = (xap_reco_void_p_hi - xap_reco_void_p_lo) or 1.0
        xap_reco_void_p_hist = [0] * bins
        for xap_reco_void_p_p in xap_reco_void_p_points:
            xap_reco_void_p_bi = min(bins - 1, int(((xap_reco_void_p_p - xap_reco_void_p_lo) / xap_reco_void_p_span) * bins))
            xap_reco_void_p_hist[xap_reco_void_p_bi] += 1
        xap_reco_void_p_tot = float(len(xap_reco_void_p_points))
        xap_reco_void_p_ent = -sum((c / xap_reco_void_p_tot) * math.log2(c / xap_reco_void_p_tot) for c in xap_reco_void_p_hist if c > 0)
        return {
            "entity": "VoidPointer",
            "bins": xap_reco_void_p_hist,
            "entropy": round(xap_reco_void_p_ent, 4),
        }

    def filter_void_pointer_above_reco(self, min_batch_bytes: float = 28.5) -> List[XapiRestControllerVoidPointerRecord]:
        """Return VoidPointer records in rest_controller where batch_bytes_reco >= threshold."""
        return [r for r in self._xap_reco_void_p_registry.values() if r.batch_bytes_reco >= min_batch_bytes]

    def export_void_pointer_snapshot_reco(self) -> str:
        """Serialize VoidPointer rest_controller registry state as JSON snapshot."""
        xap_reco_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_reco_stage,
                "batch_bytes": r.batch_bytes_reco,
                "score": r.compute_void_pointer_score_reco(),
            }
            for r in self._xap_reco_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "rest_controller", "entity": "VoidPointer", "rows": xap_reco_void_p_rows}, indent=2)
