"""Enterprise LMS Xapi: Institutional Policy Evaluator.

Domain Code: XAP | Module: xapi.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for StatementBody, LrsStore, and ActorProfile.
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

XAP_POLICY_EVALUATOR_VERSION = "2.6.4"
XAP_POLICY_EVALUATOR_SEED = 444
XAP_POLICY_EVALUATOR_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_POLICY_EVALUATOR_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiPolicyEvaluatorDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.69
    batch_bytes: float = 2.2
    schema_score: float = 94.0
    query_ms: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_policy_evaluator_444"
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

class XapiPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Xapi (XAP)."""

    def __init__(self, capacity: int = 144):
        self.capacity = capacity
        self._xapi_policy_evaluator_items: Dict[str, XapiPolicyEvaluatorDescriptor] = {}
        self._xapi_policy_evaluator_events: List[str] = []

    def register_statement_body_xap(self, item: XapiPolicyEvaluatorDescriptor) -> XapiPolicyEvaluatorDescriptor:
        """Register StatementBody descriptor inside Xapi policy_evaluator."""
        uid = item.xapi_uid
        self._xapi_policy_evaluator_items[uid] = item
        self._xapi_policy_evaluator_events.append(f"XAP:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_lrs_store_xap(self) -> Dict[str, Any]:
        """Summarize ingest_rate and batch_bytes across registered LrsStore records."""
        items = list(self._xapi_policy_evaluator_items.values())
        if not items:
            return {"domain": "xapi", "archetype": "policy_evaluator", "count": 0, "ingest_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "ingest_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "batch_bytes", 0.0) for it in items) / len(items)
        return {
            "domain": "xapi",
            "archetype": "policy_evaluator",
            "count": len(items),
            "ingest_rate_avg": round(avg_m0, 4),
            "batch_bytes_avg": round(avg_m1, 4),
        }

@dataclass
class XapiPolicyEvaluatorStatementBodyRecord:
    """Institutional Policy Evaluator record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_poev_stage: str = "RECEIVED"
    ingest_rate_poev: float = 21.6
    xap_poev_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "poev", "statement_body"])
    xap_poev_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_poev(self, weight: float = 1.19) -> float:
        """Evaluate poev weighted ingest_rate score for StatementBody."""
        xap_poev_statem_raw = (self.ingest_rate_poev * weight) + 1.6
        xap_poev_statem_clamped = max(20.0, min(194.0, xap_poev_statem_raw))
        return round(xap_poev_statem_clamped, 4)

    def validate_statement_body_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody policy_evaluator invariants and ingest_rate bounds [20.0, 194.0]."""
        xap_poev_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_poev_statem_issues.append("XAP-poev-01: missing statement_body_id")
        if self.ingest_rate_poev < 20.0 or self.ingest_rate_poev > 194.0:
            xap_poev_statem_issues.append(f"XAP-poev-01: ingest_rate={self.ingest_rate_poev} outside [20.0, 194.0]")
        if self.xapi_poev_stage not in XAP_POLICY_EVALUATOR_STATES:
            xap_poev_statem_issues.append(f"XAP-poev-01: invalid stage {self.xapi_poev_stage}")
        return len(xap_poev_statem_issues) == 0, xap_poev_statem_issues


class XapiPolicyEvaluatorStatementBodyProcessor:
    """Institutional Policy Evaluator processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 194
    XAP_STATEMENT_BODY_FACTOR = 1.19

    def __init__(self):
        self._xap_poev_statem_registry: Dict[str, XapiPolicyEvaluatorStatementBodyRecord] = {}
        self._xap_poev_statem_audit: List[str] = []

    def upsert_statement_body_poev(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiPolicyEvaluatorStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in policy_evaluator."""
        xap_poev_statem_rec = XapiPolicyEvaluatorStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_poev_stage=stage,
            ingest_rate_poev=float(value),
        )
        self._xap_poev_statem_registry[rec_id] = xap_poev_statem_rec
        self._xap_poev_statem_audit.append(f"XAP:poev:StatementBody:{rec_id}={value:.2f}")
        return xap_poev_statem_rec

    def smooth_statement_body_series(self, xap_poev_statem_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over StatementBody ingest_rate time series."""
        if not xap_poev_statem_series:
            return {"entity": "StatementBody", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        xap_poev_statem_ema = xap_poev_statem_series[0] * self.XAP_STATEMENT_BODY_FACTOR
        xap_poev_statem_prev = xap_poev_statem_ema
        for xap_poev_statem_pt in xap_poev_statem_series[1:]:
            xap_poev_statem_prev = xap_poev_statem_ema
            xap_poev_statem_adj = (xap_poev_statem_pt * self.XAP_STATEMENT_BODY_FACTOR) + 1.6
            xap_poev_statem_ema = (alpha * xap_poev_statem_adj) + ((1.0 - alpha) * xap_poev_statem_ema)
        return {
            "entity": "StatementBody",
            "metric": "ingest_rate",
            "ema": round(xap_poev_statem_ema, 4),
            "slope": round(xap_poev_statem_ema - xap_poev_statem_prev, 4),
        }

    def filter_statement_body_above_poev(self, min_ingest_rate: float = 20.0) -> List[XapiPolicyEvaluatorStatementBodyRecord]:
        """Return StatementBody records in policy_evaluator where ingest_rate_poev >= threshold."""
        return [r for r in self._xap_poev_statem_registry.values() if r.ingest_rate_poev >= min_ingest_rate]

    def export_statement_body_snapshot_poev(self) -> str:
        """Serialize StatementBody policy_evaluator registry state as JSON snapshot."""
        xap_poev_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_poev_stage,
                "ingest_rate": r.ingest_rate_poev,
                "score": r.compute_statement_body_score_poev(),
            }
            for r in self._xap_poev_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "policy_evaluator", "entity": "StatementBody", "rows": xap_poev_statem_rows}, indent=2)

@dataclass
class XapiPolicyEvaluatorLrsStoreRecord:
    """Institutional Policy Evaluator record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_poev_stage: str = "VALIDATED"
    batch_bytes_poev: float = 9.7
    xap_poev_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "poev", "lrs_store"])
    xap_poev_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_poev(self, weight: float = 1.36) -> float:
        """Evaluate poev weighted batch_bytes score for LrsStore."""
        xap_poev_lrs_st_raw = (self.batch_bytes_poev * weight) + 3.7
        xap_poev_lrs_st_clamped = max(6.0, min(73.0, xap_poev_lrs_st_raw))
        return round(xap_poev_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore policy_evaluator invariants and batch_bytes bounds [6.0, 73.0]."""
        xap_poev_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_poev_lrs_st_issues.append("XAP-poev-02: missing lrs_store_id")
        if self.batch_bytes_poev < 6.0 or self.batch_bytes_poev > 73.0:
            xap_poev_lrs_st_issues.append(f"XAP-poev-02: batch_bytes={self.batch_bytes_poev} outside [6.0, 73.0]")
        if self.xapi_poev_stage not in XAP_POLICY_EVALUATOR_STATES:
            xap_poev_lrs_st_issues.append(f"XAP-poev-02: invalid stage {self.xapi_poev_stage}")
        return len(xap_poev_lrs_st_issues) == 0, xap_poev_lrs_st_issues


class XapiPolicyEvaluatorLrsStoreProcessor:
    """Institutional Policy Evaluator processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 73
    XAP_LRS_STORE_FACTOR = 1.36

    def __init__(self):
        self._xap_poev_lrs_st_registry: Dict[str, XapiPolicyEvaluatorLrsStoreRecord] = {}
        self._xap_poev_lrs_st_audit: List[str] = []

    def upsert_lrs_store_poev(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiPolicyEvaluatorLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in policy_evaluator."""
        xap_poev_lrs_st_rec = XapiPolicyEvaluatorLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_poev_stage=stage,
            batch_bytes_poev=float(value),
        )
        self._xap_poev_lrs_st_registry[rec_id] = xap_poev_lrs_st_rec
        self._xap_poev_lrs_st_audit.append(f"XAP:poev:LrsStore:{rec_id}={value:.2f}")
        return xap_poev_lrs_st_rec

    def quantiles_lrs_store_band(self, xap_poev_lrs_st_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LrsStore batch_bytes."""
        if not xap_poev_lrs_st_values:
            return {"entity": "LrsStore", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_poev_lrs_st_sorted = sorted(round(v * self.XAP_LRS_STORE_FACTOR + 3.7, 4) for v in xap_poev_lrs_st_values)
        xap_poev_lrs_st_k = len(xap_poev_lrs_st_sorted) - 1
        xap_poev_lrs_st_p25 = xap_poev_lrs_st_sorted[int(0.25 * xap_poev_lrs_st_k)]
        xap_poev_lrs_st_p50 = xap_poev_lrs_st_sorted[int(0.50 * xap_poev_lrs_st_k)]
        xap_poev_lrs_st_p90 = xap_poev_lrs_st_sorted[int(0.90 * xap_poev_lrs_st_k)]
        return {
            "entity": "LrsStore",
            "metric": "batch_bytes",
            "p25": xap_poev_lrs_st_p25,
            "p50": xap_poev_lrs_st_p50,
            "p90": xap_poev_lrs_st_p90,
        }

    def filter_lrs_store_above_poev(self, min_batch_bytes: float = 9.5) -> List[XapiPolicyEvaluatorLrsStoreRecord]:
        """Return LrsStore records in policy_evaluator where batch_bytes_poev >= threshold."""
        return [r for r in self._xap_poev_lrs_st_registry.values() if r.batch_bytes_poev >= min_batch_bytes]

    def export_lrs_store_snapshot_poev(self) -> str:
        """Serialize LrsStore policy_evaluator registry state as JSON snapshot."""
        xap_poev_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_poev_stage,
                "batch_bytes": r.batch_bytes_poev,
                "score": r.compute_lrs_store_score_poev(),
            }
            for r in self._xap_poev_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "policy_evaluator", "entity": "LrsStore", "rows": xap_poev_lrs_st_rows}, indent=2)

@dataclass
class XapiPolicyEvaluatorActorProfileRecord:
    """Institutional Policy Evaluator record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_poev_stage: str = "STORED"
    schema_score_poev: float = 18.1
    xap_poev_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "poev", "actor_profile"])
    xap_poev_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_poev(self, weight: float = 1.53) -> float:
        """Evaluate poev weighted schema_score score for ActorProfile."""
        xap_poev_actor__raw = (self.schema_score_poev * weight) + 1.1
        xap_poev_actor__clamped = max(17.0, min(102.0, xap_poev_actor__raw))
        return round(xap_poev_actor__clamped, 4)

    def validate_actor_profile_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile policy_evaluator invariants and schema_score bounds [17.0, 102.0]."""
        xap_poev_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_poev_actor__issues.append("XAP-poev-03: missing actor_profile_id")
        if self.schema_score_poev < 17.0 or self.schema_score_poev > 102.0:
            xap_poev_actor__issues.append(f"XAP-poev-03: schema_score={self.schema_score_poev} outside [17.0, 102.0]")
        if self.xapi_poev_stage not in XAP_POLICY_EVALUATOR_STATES:
            xap_poev_actor__issues.append(f"XAP-poev-03: invalid stage {self.xapi_poev_stage}")
        return len(xap_poev_actor__issues) == 0, xap_poev_actor__issues


class XapiPolicyEvaluatorActorProfileProcessor:
    """Institutional Policy Evaluator processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 102
    XAP_ACTOR_PROFILE_FACTOR = 1.53

    def __init__(self):
        self._xap_poev_actor__registry: Dict[str, XapiPolicyEvaluatorActorProfileRecord] = {}
        self._xap_poev_actor__audit: List[str] = []

    def upsert_actor_profile_poev(self, rec_id: str, value: float, stage: str = "STORED") -> XapiPolicyEvaluatorActorProfileRecord:
        """Create or update ActorProfile record with schema_score in policy_evaluator."""
        xap_poev_actor__rec = XapiPolicyEvaluatorActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_poev_stage=stage,
            schema_score_poev=float(value),
        )
        self._xap_poev_actor__registry[rec_id] = xap_poev_actor__rec
        self._xap_poev_actor__audit.append(f"XAP:poev:ActorProfile:{rec_id}={value:.2f}")
        return xap_poev_actor__rec

    def audit_actor_profile_drift(self, xap_poev_actor__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ActorProfile threshold drift and integrity digest."""
        xap_poev_actor__breaches = [x for x in xap_poev_actor__obs if x < 17.0 or x > 102.0]
        xap_poev_actor__digest_src = f"XAP:poev:ActorProfile:{len(xap_poev_actor__obs)}:{len(xap_poev_actor__breaches)}"
        xap_poev_actor__digest = hashlib.sha256(xap_poev_actor__digest_src.encode("utf-8")).hexdigest()[:16]
        xap_poev_actor__ratio = round(len(xap_poev_actor__breaches) / float(len(xap_poev_actor__obs)), 4) if xap_poev_actor__obs else 0.0
        return {
            "entity": "ActorProfile",
            "total": len(xap_poev_actor__obs),
            "breaches": len(xap_poev_actor__breaches),
            "breach_ratio": xap_poev_actor__ratio,
            "digest": xap_poev_actor__digest,
        }

    def filter_actor_profile_above_poev(self, min_schema_score: float = 24.0) -> List[XapiPolicyEvaluatorActorProfileRecord]:
        """Return ActorProfile records in policy_evaluator where schema_score_poev >= threshold."""
        return [r for r in self._xap_poev_actor__registry.values() if r.schema_score_poev >= min_schema_score]

    def export_actor_profile_snapshot_poev(self) -> str:
        """Serialize ActorProfile policy_evaluator registry state as JSON snapshot."""
        xap_poev_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_poev_stage,
                "schema_score": r.schema_score_poev,
                "score": r.compute_actor_profile_score_poev(),
            }
            for r in self._xap_poev_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "policy_evaluator", "entity": "ActorProfile", "rows": xap_poev_actor__rows}, indent=2)

@dataclass
class XapiPolicyEvaluatorVerbRegistryRecord:
    """Institutional Policy Evaluator record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_poev_stage: str = "VOIDED"
    query_ms_poev: float = 6.2
    xap_poev_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "poev", "verb_registry"])
    xap_poev_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_poev(self, weight: float = 1.7) -> float:
        """Evaluate poev weighted query_ms score for VerbRegistry."""
        xap_poev_verb_r_raw = (self.query_ms_poev * weight) + 3.2
        xap_poev_verb_r_clamped = max(3.0, min(131.0, xap_poev_verb_r_raw))
        return round(xap_poev_verb_r_clamped, 4)

    def validate_verb_registry_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry policy_evaluator invariants and query_ms bounds [3.0, 131.0]."""
        xap_poev_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_poev_verb_r_issues.append("XAP-poev-04: missing verb_registry_id")
        if self.query_ms_poev < 3.0 or self.query_ms_poev > 131.0:
            xap_poev_verb_r_issues.append(f"XAP-poev-04: query_ms={self.query_ms_poev} outside [3.0, 131.0]")
        if self.xapi_poev_stage not in XAP_POLICY_EVALUATOR_STATES:
            xap_poev_verb_r_issues.append(f"XAP-poev-04: invalid stage {self.xapi_poev_stage}")
        return len(xap_poev_verb_r_issues) == 0, xap_poev_verb_r_issues


class XapiPolicyEvaluatorVerbRegistryProcessor:
    """Institutional Policy Evaluator processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 131
    XAP_VERB_REGISTRY_FACTOR = 1.7

    def __init__(self):
        self._xap_poev_verb_r_registry: Dict[str, XapiPolicyEvaluatorVerbRegistryRecord] = {}
        self._xap_poev_verb_r_audit: List[str] = []

    def upsert_verb_registry_poev(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiPolicyEvaluatorVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in policy_evaluator."""
        xap_poev_verb_r_rec = XapiPolicyEvaluatorVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_poev_stage=stage,
            query_ms_poev=float(value),
        )
        self._xap_poev_verb_r_registry[rec_id] = xap_poev_verb_r_rec
        self._xap_poev_verb_r_audit.append(f"XAP:poev:VerbRegistry:{rec_id}={value:.2f}")
        return xap_poev_verb_r_rec

    def entropy_verb_registry_buckets(self, xap_poev_verb_r_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for VerbRegistry."""
        if not xap_poev_verb_r_points:
            return {"entity": "VerbRegistry", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        xap_poev_verb_r_lo, xap_poev_verb_r_hi = min(xap_poev_verb_r_points), max(xap_poev_verb_r_points)
        xap_poev_verb_r_span = (xap_poev_verb_r_hi - xap_poev_verb_r_lo) or 1.0
        xap_poev_verb_r_hist = [0] * bins
        for xap_poev_verb_r_p in xap_poev_verb_r_points:
            xap_poev_verb_r_bi = min(bins - 1, int(((xap_poev_verb_r_p - xap_poev_verb_r_lo) / xap_poev_verb_r_span) * bins))
            xap_poev_verb_r_hist[xap_poev_verb_r_bi] += 1
        xap_poev_verb_r_tot = float(len(xap_poev_verb_r_points))
        xap_poev_verb_r_ent = -sum((c / xap_poev_verb_r_tot) * math.log2(c / xap_poev_verb_r_tot) for c in xap_poev_verb_r_hist if c > 0)
        return {
            "entity": "VerbRegistry",
            "bins": xap_poev_verb_r_hist,
            "entropy": round(xap_poev_verb_r_ent, 4),
        }

    def filter_verb_registry_above_poev(self, min_query_ms: float = 13.5) -> List[XapiPolicyEvaluatorVerbRegistryRecord]:
        """Return VerbRegistry records in policy_evaluator where query_ms_poev >= threshold."""
        return [r for r in self._xap_poev_verb_r_registry.values() if r.query_ms_poev >= min_query_ms]

    def export_verb_registry_snapshot_poev(self) -> str:
        """Serialize VerbRegistry policy_evaluator registry state as JSON snapshot."""
        xap_poev_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_poev_stage,
                "query_ms": r.query_ms_poev,
                "score": r.compute_verb_registry_score_poev(),
            }
            for r in self._xap_poev_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "policy_evaluator", "entity": "VerbRegistry", "rows": xap_poev_verb_r_rows}, indent=2)

@dataclass
class XapiPolicyEvaluatorContextExtRecord:
    """Institutional Policy Evaluator record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_poev_stage: str = "RECEIVED"
    ingest_rate_poev: float = 14.6
    xap_poev_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "poev", "context_ext"])
    xap_poev_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_poev(self, weight: float = 1.02) -> float:
        """Evaluate poev weighted ingest_rate score for ContextExt."""
        xap_poev_contex_raw = (self.ingest_rate_poev * weight) + 0.6
        xap_poev_contex_clamped = max(14.0, min(160.0, xap_poev_contex_raw))
        return round(xap_poev_contex_clamped, 4)

    def validate_context_ext_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt policy_evaluator invariants and ingest_rate bounds [14.0, 160.0]."""
        xap_poev_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_poev_contex_issues.append("XAP-poev-05: missing context_ext_id")
        if self.ingest_rate_poev < 14.0 or self.ingest_rate_poev > 160.0:
            xap_poev_contex_issues.append(f"XAP-poev-05: ingest_rate={self.ingest_rate_poev} outside [14.0, 160.0]")
        if self.xapi_poev_stage not in XAP_POLICY_EVALUATOR_STATES:
            xap_poev_contex_issues.append(f"XAP-poev-05: invalid stage {self.xapi_poev_stage}")
        return len(xap_poev_contex_issues) == 0, xap_poev_contex_issues


class XapiPolicyEvaluatorContextExtProcessor:
    """Institutional Policy Evaluator processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 160
    XAP_CONTEXT_EXT_FACTOR = 1.02

    def __init__(self):
        self._xap_poev_contex_registry: Dict[str, XapiPolicyEvaluatorContextExtRecord] = {}
        self._xap_poev_contex_audit: List[str] = []

    def upsert_context_ext_poev(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiPolicyEvaluatorContextExtRecord:
        """Create or update ContextExt record with ingest_rate in policy_evaluator."""
        xap_poev_contex_rec = XapiPolicyEvaluatorContextExtRecord(
            context_ext_id=rec_id,
            xapi_poev_stage=stage,
            ingest_rate_poev=float(value),
        )
        self._xap_poev_contex_registry[rec_id] = xap_poev_contex_rec
        self._xap_poev_contex_audit.append(f"XAP:poev:ContextExt:{rec_id}={value:.2f}")
        return xap_poev_contex_rec

    def evaluate_context_ext_cohort(self, xap_poev_contex_samples: List[float]) -> Dict[str, Any]:
        """Compute ContextExt cohort dispersion and z-score outlier count."""
        if not xap_poev_contex_samples:
            return {"entity": "ContextExt", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        xap_poev_contex_scaled = [round((v * self.XAP_CONTEXT_EXT_FACTOR) + 0.6, 4) for v in xap_poev_contex_samples]
        xap_poev_contex_n = len(xap_poev_contex_scaled)
        xap_poev_contex_mean = sum(xap_poev_contex_scaled) / float(xap_poev_contex_n)
        xap_poev_contex_var = sum((x - xap_poev_contex_mean) ** 2 for x in xap_poev_contex_scaled) / float(xap_poev_contex_n)
        xap_poev_contex_std = math.sqrt(xap_poev_contex_var) or 1e-6
        xap_poev_contex_outliers = sum(1 for x in xap_poev_contex_scaled if abs(x - xap_poev_contex_mean) > 2.0 * xap_poev_contex_std)
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "count": xap_poev_contex_n,
            "mean": round(xap_poev_contex_mean, 4),
            "std_dev": round(xap_poev_contex_std, 4),
            "outliers": xap_poev_contex_outliers,
        }

    def filter_context_ext_above_poev(self, min_ingest_rate: float = 28.0) -> List[XapiPolicyEvaluatorContextExtRecord]:
        """Return ContextExt records in policy_evaluator where ingest_rate_poev >= threshold."""
        return [r for r in self._xap_poev_contex_registry.values() if r.ingest_rate_poev >= min_ingest_rate]

    def export_context_ext_snapshot_poev(self) -> str:
        """Serialize ContextExt policy_evaluator registry state as JSON snapshot."""
        xap_poev_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_poev_stage,
                "ingest_rate": r.ingest_rate_poev,
                "score": r.compute_context_ext_score_poev(),
            }
            for r in self._xap_poev_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "policy_evaluator", "entity": "ContextExt", "rows": xap_poev_contex_rows}, indent=2)

@dataclass
class XapiPolicyEvaluatorVoidPointerRecord:
    """Institutional Policy Evaluator record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_poev_stage: str = "VALIDATED"
    batch_bytes_poev: float = 27.7
    xap_poev_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "poev", "void_pointer"])
    xap_poev_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_poev(self, weight: float = 1.19) -> float:
        """Evaluate poev weighted batch_bytes score for VoidPointer."""
        xap_poev_void_p_raw = (self.batch_bytes_poev * weight) + 2.7
        xap_poev_void_p_clamped = max(25.0, min(189.0, xap_poev_void_p_raw))
        return round(xap_poev_void_p_clamped, 4)

    def validate_void_pointer_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer policy_evaluator invariants and batch_bytes bounds [25.0, 189.0]."""
        xap_poev_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_poev_void_p_issues.append("XAP-poev-06: missing void_pointer_id")
        if self.batch_bytes_poev < 25.0 or self.batch_bytes_poev > 189.0:
            xap_poev_void_p_issues.append(f"XAP-poev-06: batch_bytes={self.batch_bytes_poev} outside [25.0, 189.0]")
        if self.xapi_poev_stage not in XAP_POLICY_EVALUATOR_STATES:
            xap_poev_void_p_issues.append(f"XAP-poev-06: invalid stage {self.xapi_poev_stage}")
        return len(xap_poev_void_p_issues) == 0, xap_poev_void_p_issues


class XapiPolicyEvaluatorVoidPointerProcessor:
    """Institutional Policy Evaluator processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 189
    XAP_VOID_POINTER_FACTOR = 1.19

    def __init__(self):
        self._xap_poev_void_p_registry: Dict[str, XapiPolicyEvaluatorVoidPointerRecord] = {}
        self._xap_poev_void_p_audit: List[str] = []

    def upsert_void_pointer_poev(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiPolicyEvaluatorVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in policy_evaluator."""
        xap_poev_void_p_rec = XapiPolicyEvaluatorVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_poev_stage=stage,
            batch_bytes_poev=float(value),
        )
        self._xap_poev_void_p_registry[rec_id] = xap_poev_void_p_rec
        self._xap_poev_void_p_audit.append(f"XAP:poev:VoidPointer:{rec_id}={value:.2f}")
        return xap_poev_void_p_rec

    def smooth_void_pointer_series(self, xap_poev_void_p_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over VoidPointer batch_bytes time series."""
        if not xap_poev_void_p_series:
            return {"entity": "VoidPointer", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        xap_poev_void_p_ema = xap_poev_void_p_series[0] * self.XAP_VOID_POINTER_FACTOR
        xap_poev_void_p_prev = xap_poev_void_p_ema
        for xap_poev_void_p_pt in xap_poev_void_p_series[1:]:
            xap_poev_void_p_prev = xap_poev_void_p_ema
            xap_poev_void_p_adj = (xap_poev_void_p_pt * self.XAP_VOID_POINTER_FACTOR) + 2.7
            xap_poev_void_p_ema = (alpha * xap_poev_void_p_adj) + ((1.0 - alpha) * xap_poev_void_p_ema)
        return {
            "entity": "VoidPointer",
            "metric": "batch_bytes",
            "ema": round(xap_poev_void_p_ema, 4),
            "slope": round(xap_poev_void_p_ema - xap_poev_void_p_prev, 4),
        }

    def filter_void_pointer_above_poev(self, min_batch_bytes: float = 42.5) -> List[XapiPolicyEvaluatorVoidPointerRecord]:
        """Return VoidPointer records in policy_evaluator where batch_bytes_poev >= threshold."""
        return [r for r in self._xap_poev_void_p_registry.values() if r.batch_bytes_poev >= min_batch_bytes]

    def export_void_pointer_snapshot_poev(self) -> str:
        """Serialize VoidPointer policy_evaluator registry state as JSON snapshot."""
        xap_poev_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_poev_stage,
                "batch_bytes": r.batch_bytes_poev,
                "score": r.compute_void_pointer_score_poev(),
            }
            for r in self._xap_poev_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "policy_evaluator", "entity": "VoidPointer", "rows": xap_poev_void_p_rows}, indent=2)
