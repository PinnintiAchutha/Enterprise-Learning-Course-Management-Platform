"""Enterprise LMS Xapi: Finite State Machine Engine.

Domain Code: XAP | Module: xapi.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for StatementBody, LrsStore, and ActorProfile.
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

XAP_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
XAP_WORKFLOW_STATE_MACHINE_SEED = 479
XAP_WORKFLOW_STATE_MACHINE_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_WORKFLOW_STATE_MACHINE_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiWorkflowStateMachineDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.54
    batch_bytes: float = 2.45
    schema_score: float = 39.0
    query_ms: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_workflow_state_machine_479"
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

class XapiWorkflowStateMachineMachine:
    """Deterministic finite state machine for Xapi (XAP)."""

    TRANSITIONS_XAP: Dict[str, Set[str]] = {
        "RECEIVED": {"VALIDATED", "VOIDED"},
        "VALIDATED": {"STORED", "VOIDED"},
        "STORED": {"VOIDED", "VALIDATED"},
        "VOIDED": set(),
    }

    def __init__(self):
        self._xapi_states: Dict[str, str] = {}
        self._xapi_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_statement_body_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_lrs_store(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for LrsStore to target_state."""
        current = self._xapi_states.get(entity_id, "RECEIVED")
        allowed = self.TRANSITIONS_XAP.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed xapi transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked xapi transition {current} -> {target_state}"
        self._xapi_states[entity_id] = target_state
        self._xapi_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class XapiWorkflowStateMachineStatementBodyRecord:
    """Finite State Machine Engine record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_wostma_stage: str = "RECEIVED"
    ingest_rate_wostma: float = 7.7
    xap_wostma_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "wostma", "statement_body"])
    xap_wostma_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_wostma(self, weight: float = 1.54) -> float:
        """Evaluate wostma weighted ingest_rate score for StatementBody."""
        xap_wostma_statem_raw = (self.ingest_rate_wostma * weight) + 2.7
        xap_wostma_statem_clamped = max(5.0, min(79.0, xap_wostma_statem_raw))
        return round(xap_wostma_statem_clamped, 4)

    def validate_statement_body_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody workflow_state_machine invariants and ingest_rate bounds [5.0, 79.0]."""
        xap_wostma_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_wostma_statem_issues.append("XAP-wostma-01: missing statement_body_id")
        if self.ingest_rate_wostma < 5.0 or self.ingest_rate_wostma > 79.0:
            xap_wostma_statem_issues.append(f"XAP-wostma-01: ingest_rate={self.ingest_rate_wostma} outside [5.0, 79.0]")
        if self.xapi_wostma_stage not in XAP_WORKFLOW_STATE_MACHINE_STATES:
            xap_wostma_statem_issues.append(f"XAP-wostma-01: invalid stage {self.xapi_wostma_stage}")
        return len(xap_wostma_statem_issues) == 0, xap_wostma_statem_issues


class XapiWorkflowStateMachineStatementBodyProcessor:
    """Finite State Machine Engine processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 79
    XAP_STATEMENT_BODY_FACTOR = 1.54

    def __init__(self):
        self._xap_wostma_statem_registry: Dict[str, XapiWorkflowStateMachineStatementBodyRecord] = {}
        self._xap_wostma_statem_audit: List[str] = []

    def upsert_statement_body_wostma(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiWorkflowStateMachineStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in workflow_state_machine."""
        xap_wostma_statem_rec = XapiWorkflowStateMachineStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_wostma_stage=stage,
            ingest_rate_wostma=float(value),
        )
        self._xap_wostma_statem_registry[rec_id] = xap_wostma_statem_rec
        self._xap_wostma_statem_audit.append(f"XAP:wostma:StatementBody:{rec_id}={value:.2f}")
        return xap_wostma_statem_rec

    def smooth_statement_body_series(self, xap_wostma_statem_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over StatementBody ingest_rate time series."""
        if not xap_wostma_statem_series:
            return {"entity": "StatementBody", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        xap_wostma_statem_ema = xap_wostma_statem_series[0] * self.XAP_STATEMENT_BODY_FACTOR
        xap_wostma_statem_prev = xap_wostma_statem_ema
        for xap_wostma_statem_pt in xap_wostma_statem_series[1:]:
            xap_wostma_statem_prev = xap_wostma_statem_ema
            xap_wostma_statem_adj = (xap_wostma_statem_pt * self.XAP_STATEMENT_BODY_FACTOR) + 2.7
            xap_wostma_statem_ema = (alpha * xap_wostma_statem_adj) + ((1.0 - alpha) * xap_wostma_statem_ema)
        return {
            "entity": "StatementBody",
            "metric": "ingest_rate",
            "ema": round(xap_wostma_statem_ema, 4),
            "slope": round(xap_wostma_statem_ema - xap_wostma_statem_prev, 4),
        }

    def filter_statement_body_above_wostma(self, min_ingest_rate: float = 5.0) -> List[XapiWorkflowStateMachineStatementBodyRecord]:
        """Return StatementBody records in workflow_state_machine where ingest_rate_wostma >= threshold."""
        return [r for r in self._xap_wostma_statem_registry.values() if r.ingest_rate_wostma >= min_ingest_rate]

    def export_statement_body_snapshot_wostma(self) -> str:
        """Serialize StatementBody workflow_state_machine registry state as JSON snapshot."""
        xap_wostma_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_wostma_stage,
                "ingest_rate": r.ingest_rate_wostma,
                "score": r.compute_statement_body_score_wostma(),
            }
            for r in self._xap_wostma_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "workflow_state_machine", "entity": "StatementBody", "rows": xap_wostma_statem_rows}, indent=2)

@dataclass
class XapiWorkflowStateMachineLrsStoreRecord:
    """Finite State Machine Engine record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_wostma_stage: str = "VALIDATED"
    batch_bytes_wostma: float = 19.6
    xap_wostma_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "wostma", "lrs_store"])
    xap_wostma_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_wostma(self, weight: float = 1.71) -> float:
        """Evaluate wostma weighted batch_bytes score for LrsStore."""
        xap_wostma_lrs_st_raw = (self.batch_bytes_wostma * weight) + 3.6
        xap_wostma_lrs_st_clamped = max(16.0, min(108.0, xap_wostma_lrs_st_raw))
        return round(xap_wostma_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore workflow_state_machine invariants and batch_bytes bounds [16.0, 108.0]."""
        xap_wostma_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_wostma_lrs_st_issues.append("XAP-wostma-02: missing lrs_store_id")
        if self.batch_bytes_wostma < 16.0 or self.batch_bytes_wostma > 108.0:
            xap_wostma_lrs_st_issues.append(f"XAP-wostma-02: batch_bytes={self.batch_bytes_wostma} outside [16.0, 108.0]")
        if self.xapi_wostma_stage not in XAP_WORKFLOW_STATE_MACHINE_STATES:
            xap_wostma_lrs_st_issues.append(f"XAP-wostma-02: invalid stage {self.xapi_wostma_stage}")
        return len(xap_wostma_lrs_st_issues) == 0, xap_wostma_lrs_st_issues


class XapiWorkflowStateMachineLrsStoreProcessor:
    """Finite State Machine Engine processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 108
    XAP_LRS_STORE_FACTOR = 1.71

    def __init__(self):
        self._xap_wostma_lrs_st_registry: Dict[str, XapiWorkflowStateMachineLrsStoreRecord] = {}
        self._xap_wostma_lrs_st_audit: List[str] = []

    def upsert_lrs_store_wostma(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiWorkflowStateMachineLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in workflow_state_machine."""
        xap_wostma_lrs_st_rec = XapiWorkflowStateMachineLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_wostma_stage=stage,
            batch_bytes_wostma=float(value),
        )
        self._xap_wostma_lrs_st_registry[rec_id] = xap_wostma_lrs_st_rec
        self._xap_wostma_lrs_st_audit.append(f"XAP:wostma:LrsStore:{rec_id}={value:.2f}")
        return xap_wostma_lrs_st_rec

    def quantiles_lrs_store_band(self, xap_wostma_lrs_st_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LrsStore batch_bytes."""
        if not xap_wostma_lrs_st_values:
            return {"entity": "LrsStore", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_wostma_lrs_st_sorted = sorted(round(v * self.XAP_LRS_STORE_FACTOR + 3.6, 4) for v in xap_wostma_lrs_st_values)
        xap_wostma_lrs_st_k = len(xap_wostma_lrs_st_sorted) - 1
        xap_wostma_lrs_st_p25 = xap_wostma_lrs_st_sorted[int(0.25 * xap_wostma_lrs_st_k)]
        xap_wostma_lrs_st_p50 = xap_wostma_lrs_st_sorted[int(0.50 * xap_wostma_lrs_st_k)]
        xap_wostma_lrs_st_p90 = xap_wostma_lrs_st_sorted[int(0.90 * xap_wostma_lrs_st_k)]
        return {
            "entity": "LrsStore",
            "metric": "batch_bytes",
            "p25": xap_wostma_lrs_st_p25,
            "p50": xap_wostma_lrs_st_p50,
            "p90": xap_wostma_lrs_st_p90,
        }

    def filter_lrs_store_above_wostma(self, min_batch_bytes: float = 19.5) -> List[XapiWorkflowStateMachineLrsStoreRecord]:
        """Return LrsStore records in workflow_state_machine where batch_bytes_wostma >= threshold."""
        return [r for r in self._xap_wostma_lrs_st_registry.values() if r.batch_bytes_wostma >= min_batch_bytes]

    def export_lrs_store_snapshot_wostma(self) -> str:
        """Serialize LrsStore workflow_state_machine registry state as JSON snapshot."""
        xap_wostma_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_wostma_stage,
                "batch_bytes": r.batch_bytes_wostma,
                "score": r.compute_lrs_store_score_wostma(),
            }
            for r in self._xap_wostma_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "workflow_state_machine", "entity": "LrsStore", "rows": xap_wostma_lrs_st_rows}, indent=2)

@dataclass
class XapiWorkflowStateMachineActorProfileRecord:
    """Finite State Machine Engine record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_wostma_stage: str = "STORED"
    schema_score_wostma: float = 6.5
    xap_wostma_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "wostma", "actor_profile"])
    xap_wostma_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_wostma(self, weight: float = 1.03) -> float:
        """Evaluate wostma weighted schema_score score for ActorProfile."""
        xap_wostma_actor__raw = (self.schema_score_wostma * weight) + 4.5
        xap_wostma_actor__clamped = max(2.0, min(137.0, xap_wostma_actor__raw))
        return round(xap_wostma_actor__clamped, 4)

    def validate_actor_profile_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile workflow_state_machine invariants and schema_score bounds [2.0, 137.0]."""
        xap_wostma_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_wostma_actor__issues.append("XAP-wostma-03: missing actor_profile_id")
        if self.schema_score_wostma < 2.0 or self.schema_score_wostma > 137.0:
            xap_wostma_actor__issues.append(f"XAP-wostma-03: schema_score={self.schema_score_wostma} outside [2.0, 137.0]")
        if self.xapi_wostma_stage not in XAP_WORKFLOW_STATE_MACHINE_STATES:
            xap_wostma_actor__issues.append(f"XAP-wostma-03: invalid stage {self.xapi_wostma_stage}")
        return len(xap_wostma_actor__issues) == 0, xap_wostma_actor__issues


class XapiWorkflowStateMachineActorProfileProcessor:
    """Finite State Machine Engine processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 137
    XAP_ACTOR_PROFILE_FACTOR = 1.03

    def __init__(self):
        self._xap_wostma_actor__registry: Dict[str, XapiWorkflowStateMachineActorProfileRecord] = {}
        self._xap_wostma_actor__audit: List[str] = []

    def upsert_actor_profile_wostma(self, rec_id: str, value: float, stage: str = "STORED") -> XapiWorkflowStateMachineActorProfileRecord:
        """Create or update ActorProfile record with schema_score in workflow_state_machine."""
        xap_wostma_actor__rec = XapiWorkflowStateMachineActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_wostma_stage=stage,
            schema_score_wostma=float(value),
        )
        self._xap_wostma_actor__registry[rec_id] = xap_wostma_actor__rec
        self._xap_wostma_actor__audit.append(f"XAP:wostma:ActorProfile:{rec_id}={value:.2f}")
        return xap_wostma_actor__rec

    def audit_actor_profile_drift(self, xap_wostma_actor__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ActorProfile threshold drift and integrity digest."""
        xap_wostma_actor__breaches = [x for x in xap_wostma_actor__obs if x < 2.0 or x > 137.0]
        xap_wostma_actor__digest_src = f"XAP:wostma:ActorProfile:{len(xap_wostma_actor__obs)}:{len(xap_wostma_actor__breaches)}"
        xap_wostma_actor__digest = hashlib.sha256(xap_wostma_actor__digest_src.encode("utf-8")).hexdigest()[:16]
        xap_wostma_actor__ratio = round(len(xap_wostma_actor__breaches) / float(len(xap_wostma_actor__obs)), 4) if xap_wostma_actor__obs else 0.0
        return {
            "entity": "ActorProfile",
            "total": len(xap_wostma_actor__obs),
            "breaches": len(xap_wostma_actor__breaches),
            "breach_ratio": xap_wostma_actor__ratio,
            "digest": xap_wostma_actor__digest,
        }

    def filter_actor_profile_above_wostma(self, min_schema_score: float = 9.0) -> List[XapiWorkflowStateMachineActorProfileRecord]:
        """Return ActorProfile records in workflow_state_machine where schema_score_wostma >= threshold."""
        return [r for r in self._xap_wostma_actor__registry.values() if r.schema_score_wostma >= min_schema_score]

    def export_actor_profile_snapshot_wostma(self) -> str:
        """Serialize ActorProfile workflow_state_machine registry state as JSON snapshot."""
        xap_wostma_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_wostma_stage,
                "schema_score": r.schema_score_wostma,
                "score": r.compute_actor_profile_score_wostma(),
            }
            for r in self._xap_wostma_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "workflow_state_machine", "entity": "ActorProfile", "rows": xap_wostma_actor__rows}, indent=2)

@dataclass
class XapiWorkflowStateMachineVerbRegistryRecord:
    """Finite State Machine Engine record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_wostma_stage: str = "VOIDED"
    query_ms_wostma: float = 13.7
    xap_wostma_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "wostma", "verb_registry"])
    xap_wostma_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_wostma(self, weight: float = 1.2) -> float:
        """Evaluate wostma weighted query_ms score for VerbRegistry."""
        xap_wostma_verb_r_raw = (self.query_ms_wostma * weight) + 0.7
        xap_wostma_verb_r_clamped = max(13.0, min(166.0, xap_wostma_verb_r_raw))
        return round(xap_wostma_verb_r_clamped, 4)

    def validate_verb_registry_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry workflow_state_machine invariants and query_ms bounds [13.0, 166.0]."""
        xap_wostma_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_wostma_verb_r_issues.append("XAP-wostma-04: missing verb_registry_id")
        if self.query_ms_wostma < 13.0 or self.query_ms_wostma > 166.0:
            xap_wostma_verb_r_issues.append(f"XAP-wostma-04: query_ms={self.query_ms_wostma} outside [13.0, 166.0]")
        if self.xapi_wostma_stage not in XAP_WORKFLOW_STATE_MACHINE_STATES:
            xap_wostma_verb_r_issues.append(f"XAP-wostma-04: invalid stage {self.xapi_wostma_stage}")
        return len(xap_wostma_verb_r_issues) == 0, xap_wostma_verb_r_issues


class XapiWorkflowStateMachineVerbRegistryProcessor:
    """Finite State Machine Engine processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 166
    XAP_VERB_REGISTRY_FACTOR = 1.2

    def __init__(self):
        self._xap_wostma_verb_r_registry: Dict[str, XapiWorkflowStateMachineVerbRegistryRecord] = {}
        self._xap_wostma_verb_r_audit: List[str] = []

    def upsert_verb_registry_wostma(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiWorkflowStateMachineVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in workflow_state_machine."""
        xap_wostma_verb_r_rec = XapiWorkflowStateMachineVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_wostma_stage=stage,
            query_ms_wostma=float(value),
        )
        self._xap_wostma_verb_r_registry[rec_id] = xap_wostma_verb_r_rec
        self._xap_wostma_verb_r_audit.append(f"XAP:wostma:VerbRegistry:{rec_id}={value:.2f}")
        return xap_wostma_verb_r_rec

    def entropy_verb_registry_buckets(self, xap_wostma_verb_r_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for VerbRegistry."""
        if not xap_wostma_verb_r_points:
            return {"entity": "VerbRegistry", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        xap_wostma_verb_r_lo, xap_wostma_verb_r_hi = min(xap_wostma_verb_r_points), max(xap_wostma_verb_r_points)
        xap_wostma_verb_r_span = (xap_wostma_verb_r_hi - xap_wostma_verb_r_lo) or 1.0
        xap_wostma_verb_r_hist = [0] * bins
        for xap_wostma_verb_r_p in xap_wostma_verb_r_points:
            xap_wostma_verb_r_bi = min(bins - 1, int(((xap_wostma_verb_r_p - xap_wostma_verb_r_lo) / xap_wostma_verb_r_span) * bins))
            xap_wostma_verb_r_hist[xap_wostma_verb_r_bi] += 1
        xap_wostma_verb_r_tot = float(len(xap_wostma_verb_r_points))
        xap_wostma_verb_r_ent = -sum((c / xap_wostma_verb_r_tot) * math.log2(c / xap_wostma_verb_r_tot) for c in xap_wostma_verb_r_hist if c > 0)
        return {
            "entity": "VerbRegistry",
            "bins": xap_wostma_verb_r_hist,
            "entropy": round(xap_wostma_verb_r_ent, 4),
        }

    def filter_verb_registry_above_wostma(self, min_query_ms: float = 23.5) -> List[XapiWorkflowStateMachineVerbRegistryRecord]:
        """Return VerbRegistry records in workflow_state_machine where query_ms_wostma >= threshold."""
        return [r for r in self._xap_wostma_verb_r_registry.values() if r.query_ms_wostma >= min_query_ms]

    def export_verb_registry_snapshot_wostma(self) -> str:
        """Serialize VerbRegistry workflow_state_machine registry state as JSON snapshot."""
        xap_wostma_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_wostma_stage,
                "query_ms": r.query_ms_wostma,
                "score": r.compute_verb_registry_score_wostma(),
            }
            for r in self._xap_wostma_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "workflow_state_machine", "entity": "VerbRegistry", "rows": xap_wostma_verb_r_rows}, indent=2)

@dataclass
class XapiWorkflowStateMachineContextExtRecord:
    """Finite State Machine Engine record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_wostma_stage: str = "RECEIVED"
    ingest_rate_wostma: float = 25.6
    xap_wostma_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "wostma", "context_ext"])
    xap_wostma_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_wostma(self, weight: float = 1.37) -> float:
        """Evaluate wostma weighted ingest_rate score for ContextExt."""
        xap_wostma_contex_raw = (self.ingest_rate_wostma * weight) + 1.6
        xap_wostma_contex_clamped = max(24.0, min(195.0, xap_wostma_contex_raw))
        return round(xap_wostma_contex_clamped, 4)

    def validate_context_ext_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt workflow_state_machine invariants and ingest_rate bounds [24.0, 195.0]."""
        xap_wostma_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_wostma_contex_issues.append("XAP-wostma-05: missing context_ext_id")
        if self.ingest_rate_wostma < 24.0 or self.ingest_rate_wostma > 195.0:
            xap_wostma_contex_issues.append(f"XAP-wostma-05: ingest_rate={self.ingest_rate_wostma} outside [24.0, 195.0]")
        if self.xapi_wostma_stage not in XAP_WORKFLOW_STATE_MACHINE_STATES:
            xap_wostma_contex_issues.append(f"XAP-wostma-05: invalid stage {self.xapi_wostma_stage}")
        return len(xap_wostma_contex_issues) == 0, xap_wostma_contex_issues


class XapiWorkflowStateMachineContextExtProcessor:
    """Finite State Machine Engine processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 195
    XAP_CONTEXT_EXT_FACTOR = 1.37

    def __init__(self):
        self._xap_wostma_contex_registry: Dict[str, XapiWorkflowStateMachineContextExtRecord] = {}
        self._xap_wostma_contex_audit: List[str] = []

    def upsert_context_ext_wostma(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiWorkflowStateMachineContextExtRecord:
        """Create or update ContextExt record with ingest_rate in workflow_state_machine."""
        xap_wostma_contex_rec = XapiWorkflowStateMachineContextExtRecord(
            context_ext_id=rec_id,
            xapi_wostma_stage=stage,
            ingest_rate_wostma=float(value),
        )
        self._xap_wostma_contex_registry[rec_id] = xap_wostma_contex_rec
        self._xap_wostma_contex_audit.append(f"XAP:wostma:ContextExt:{rec_id}={value:.2f}")
        return xap_wostma_contex_rec

    def evaluate_context_ext_cohort(self, xap_wostma_contex_samples: List[float]) -> Dict[str, Any]:
        """Compute ContextExt cohort dispersion and z-score outlier count."""
        if not xap_wostma_contex_samples:
            return {"entity": "ContextExt", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        xap_wostma_contex_scaled = [round((v * self.XAP_CONTEXT_EXT_FACTOR) + 1.6, 4) for v in xap_wostma_contex_samples]
        xap_wostma_contex_n = len(xap_wostma_contex_scaled)
        xap_wostma_contex_mean = sum(xap_wostma_contex_scaled) / float(xap_wostma_contex_n)
        xap_wostma_contex_var = sum((x - xap_wostma_contex_mean) ** 2 for x in xap_wostma_contex_scaled) / float(xap_wostma_contex_n)
        xap_wostma_contex_std = math.sqrt(xap_wostma_contex_var) or 1e-6
        xap_wostma_contex_outliers = sum(1 for x in xap_wostma_contex_scaled if abs(x - xap_wostma_contex_mean) > 2.0 * xap_wostma_contex_std)
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "count": xap_wostma_contex_n,
            "mean": round(xap_wostma_contex_mean, 4),
            "std_dev": round(xap_wostma_contex_std, 4),
            "outliers": xap_wostma_contex_outliers,
        }

    def filter_context_ext_above_wostma(self, min_ingest_rate: float = 38.0) -> List[XapiWorkflowStateMachineContextExtRecord]:
        """Return ContextExt records in workflow_state_machine where ingest_rate_wostma >= threshold."""
        return [r for r in self._xap_wostma_contex_registry.values() if r.ingest_rate_wostma >= min_ingest_rate]

    def export_context_ext_snapshot_wostma(self) -> str:
        """Serialize ContextExt workflow_state_machine registry state as JSON snapshot."""
        xap_wostma_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_wostma_stage,
                "ingest_rate": r.ingest_rate_wostma,
                "score": r.compute_context_ext_score_wostma(),
            }
            for r in self._xap_wostma_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "workflow_state_machine", "entity": "ContextExt", "rows": xap_wostma_contex_rows}, indent=2)

@dataclass
class XapiWorkflowStateMachineVoidPointerRecord:
    """Finite State Machine Engine record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_wostma_stage: str = "VALIDATED"
    batch_bytes_wostma: float = 12.5
    xap_wostma_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "wostma", "void_pointer"])
    xap_wostma_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_wostma(self, weight: float = 1.54) -> float:
        """Evaluate wostma weighted batch_bytes score for VoidPointer."""
        xap_wostma_void_p_raw = (self.batch_bytes_wostma * weight) + 2.5
        xap_wostma_void_p_clamped = max(10.0, min(74.0, xap_wostma_void_p_raw))
        return round(xap_wostma_void_p_clamped, 4)

    def validate_void_pointer_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer workflow_state_machine invariants and batch_bytes bounds [10.0, 74.0]."""
        xap_wostma_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_wostma_void_p_issues.append("XAP-wostma-06: missing void_pointer_id")
        if self.batch_bytes_wostma < 10.0 or self.batch_bytes_wostma > 74.0:
            xap_wostma_void_p_issues.append(f"XAP-wostma-06: batch_bytes={self.batch_bytes_wostma} outside [10.0, 74.0]")
        if self.xapi_wostma_stage not in XAP_WORKFLOW_STATE_MACHINE_STATES:
            xap_wostma_void_p_issues.append(f"XAP-wostma-06: invalid stage {self.xapi_wostma_stage}")
        return len(xap_wostma_void_p_issues) == 0, xap_wostma_void_p_issues


class XapiWorkflowStateMachineVoidPointerProcessor:
    """Finite State Machine Engine processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 74
    XAP_VOID_POINTER_FACTOR = 1.54

    def __init__(self):
        self._xap_wostma_void_p_registry: Dict[str, XapiWorkflowStateMachineVoidPointerRecord] = {}
        self._xap_wostma_void_p_audit: List[str] = []

    def upsert_void_pointer_wostma(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiWorkflowStateMachineVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in workflow_state_machine."""
        xap_wostma_void_p_rec = XapiWorkflowStateMachineVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_wostma_stage=stage,
            batch_bytes_wostma=float(value),
        )
        self._xap_wostma_void_p_registry[rec_id] = xap_wostma_void_p_rec
        self._xap_wostma_void_p_audit.append(f"XAP:wostma:VoidPointer:{rec_id}={value:.2f}")
        return xap_wostma_void_p_rec

    def smooth_void_pointer_series(self, xap_wostma_void_p_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over VoidPointer batch_bytes time series."""
        if not xap_wostma_void_p_series:
            return {"entity": "VoidPointer", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        xap_wostma_void_p_ema = xap_wostma_void_p_series[0] * self.XAP_VOID_POINTER_FACTOR
        xap_wostma_void_p_prev = xap_wostma_void_p_ema
        for xap_wostma_void_p_pt in xap_wostma_void_p_series[1:]:
            xap_wostma_void_p_prev = xap_wostma_void_p_ema
            xap_wostma_void_p_adj = (xap_wostma_void_p_pt * self.XAP_VOID_POINTER_FACTOR) + 2.5
            xap_wostma_void_p_ema = (alpha * xap_wostma_void_p_adj) + ((1.0 - alpha) * xap_wostma_void_p_ema)
        return {
            "entity": "VoidPointer",
            "metric": "batch_bytes",
            "ema": round(xap_wostma_void_p_ema, 4),
            "slope": round(xap_wostma_void_p_ema - xap_wostma_void_p_prev, 4),
        }

    def filter_void_pointer_above_wostma(self, min_batch_bytes: float = 27.5) -> List[XapiWorkflowStateMachineVoidPointerRecord]:
        """Return VoidPointer records in workflow_state_machine where batch_bytes_wostma >= threshold."""
        return [r for r in self._xap_wostma_void_p_registry.values() if r.batch_bytes_wostma >= min_batch_bytes]

    def export_void_pointer_snapshot_wostma(self) -> str:
        """Serialize VoidPointer workflow_state_machine registry state as JSON snapshot."""
        xap_wostma_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_wostma_stage,
                "batch_bytes": r.batch_bytes_wostma,
                "score": r.compute_void_pointer_score_wostma(),
            }
            for r in self._xap_wostma_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "workflow_state_machine", "entity": "VoidPointer", "rows": xap_wostma_void_p_rows}, indent=2)
