"""Enterprise LMS Xapi: Transaction & Rollback Manager.

Domain Code: XAP | Module: xapi.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for StatementBody, LrsStore, and ActorProfile.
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

XAP_TRANSACTION_MANAGER_VERSION = "2.6.1"
XAP_TRANSACTION_MANAGER_SEED = 381
XAP_TRANSACTION_MANAGER_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_TRANSACTION_MANAGER_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiTransactionManagerDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.56
    batch_bytes: float = 2.05
    schema_score: float = 31.0
    query_ms: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_transaction_manager_381"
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

class XapiTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Xapi (XAP)."""

    def __init__(self):
        self._xapi_locks: Dict[str, str] = {}
        self._xapi_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_statement_body_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on StatementBody resource_key for tx_id."""
        holder = self._xapi_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._xapi_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._xapi_journal)
        return True

    def record_lrs_store_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._xapi_journal.append((tx_id, key, dict(previous_state)))

    def rollback_lrs_store(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo LrsStore mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._xapi_journal) > mark:
            j_tx, j_key, prev = self._xapi_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._xapi_locks.items() if v == tx_id]:
            del self._xapi_locks[rk]
        return reverted

@dataclass
class XapiTransactionManagerStatementBodyRecord:
    """Transaction & Rollback Manager record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_trma_stage: str = "RECEIVED"
    ingest_rate_trma: float = 8.5
    xap_trma_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "trma", "statement_body"])
    xap_trma_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_trma(self, weight: float = 1.41) -> float:
        """Evaluate trma weighted ingest_rate score for StatementBody."""
        xap_trma_statem_raw = (self.ingest_rate_trma * weight) + 1.5
        xap_trma_statem_clamped = max(7.0, min(131.0, xap_trma_statem_raw))
        return round(xap_trma_statem_clamped, 4)

    def validate_statement_body_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody transaction_manager invariants and ingest_rate bounds [7.0, 131.0]."""
        xap_trma_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_trma_statem_issues.append("XAP-trma-01: missing statement_body_id")
        if self.ingest_rate_trma < 7.0 or self.ingest_rate_trma > 131.0:
            xap_trma_statem_issues.append(f"XAP-trma-01: ingest_rate={self.ingest_rate_trma} outside [7.0, 131.0]")
        if self.xapi_trma_stage not in XAP_TRANSACTION_MANAGER_STATES:
            xap_trma_statem_issues.append(f"XAP-trma-01: invalid stage {self.xapi_trma_stage}")
        return len(xap_trma_statem_issues) == 0, xap_trma_statem_issues


class XapiTransactionManagerStatementBodyProcessor:
    """Transaction & Rollback Manager processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 131
    XAP_STATEMENT_BODY_FACTOR = 1.41

    def __init__(self):
        self._xap_trma_statem_registry: Dict[str, XapiTransactionManagerStatementBodyRecord] = {}
        self._xap_trma_statem_audit: List[str] = []

    def upsert_statement_body_trma(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiTransactionManagerStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in transaction_manager."""
        xap_trma_statem_rec = XapiTransactionManagerStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_trma_stage=stage,
            ingest_rate_trma=float(value),
        )
        self._xap_trma_statem_registry[rec_id] = xap_trma_statem_rec
        self._xap_trma_statem_audit.append(f"XAP:trma:StatementBody:{rec_id}={value:.2f}")
        return xap_trma_statem_rec

    def quantiles_statement_body_band(self, xap_trma_statem_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StatementBody ingest_rate."""
        if not xap_trma_statem_values:
            return {"entity": "StatementBody", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_trma_statem_sorted = sorted(round(v * self.XAP_STATEMENT_BODY_FACTOR + 1.5, 4) for v in xap_trma_statem_values)
        xap_trma_statem_k = len(xap_trma_statem_sorted) - 1
        xap_trma_statem_p25 = xap_trma_statem_sorted[int(0.25 * xap_trma_statem_k)]
        xap_trma_statem_p50 = xap_trma_statem_sorted[int(0.50 * xap_trma_statem_k)]
        xap_trma_statem_p90 = xap_trma_statem_sorted[int(0.90 * xap_trma_statem_k)]
        return {
            "entity": "StatementBody",
            "metric": "ingest_rate",
            "p25": xap_trma_statem_p25,
            "p50": xap_trma_statem_p50,
            "p90": xap_trma_statem_p90,
        }

    def filter_statement_body_above_trma(self, min_ingest_rate: float = 7.0) -> List[XapiTransactionManagerStatementBodyRecord]:
        """Return StatementBody records in transaction_manager where ingest_rate_trma >= threshold."""
        return [r for r in self._xap_trma_statem_registry.values() if r.ingest_rate_trma >= min_ingest_rate]

    def export_statement_body_snapshot_trma(self) -> str:
        """Serialize StatementBody transaction_manager registry state as JSON snapshot."""
        xap_trma_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_trma_stage,
                "ingest_rate": r.ingest_rate_trma,
                "score": r.compute_statement_body_score_trma(),
            }
            for r in self._xap_trma_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "transaction_manager", "entity": "StatementBody", "rows": xap_trma_statem_rows}, indent=2)

@dataclass
class XapiTransactionManagerLrsStoreRecord:
    """Transaction & Rollback Manager record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_trma_stage: str = "VALIDATED"
    batch_bytes_trma: float = 20.0
    xap_trma_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "trma", "lrs_store"])
    xap_trma_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_trma(self, weight: float = 1.58) -> float:
        """Evaluate trma weighted batch_bytes score for LrsStore."""
        xap_trma_lrs_st_raw = (self.batch_bytes_trma * weight) + 2.0
        xap_trma_lrs_st_clamped = max(18.0, min(160.0, xap_trma_lrs_st_raw))
        return round(xap_trma_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore transaction_manager invariants and batch_bytes bounds [18.0, 160.0]."""
        xap_trma_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_trma_lrs_st_issues.append("XAP-trma-02: missing lrs_store_id")
        if self.batch_bytes_trma < 18.0 or self.batch_bytes_trma > 160.0:
            xap_trma_lrs_st_issues.append(f"XAP-trma-02: batch_bytes={self.batch_bytes_trma} outside [18.0, 160.0]")
        if self.xapi_trma_stage not in XAP_TRANSACTION_MANAGER_STATES:
            xap_trma_lrs_st_issues.append(f"XAP-trma-02: invalid stage {self.xapi_trma_stage}")
        return len(xap_trma_lrs_st_issues) == 0, xap_trma_lrs_st_issues


class XapiTransactionManagerLrsStoreProcessor:
    """Transaction & Rollback Manager processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 160
    XAP_LRS_STORE_FACTOR = 1.58

    def __init__(self):
        self._xap_trma_lrs_st_registry: Dict[str, XapiTransactionManagerLrsStoreRecord] = {}
        self._xap_trma_lrs_st_audit: List[str] = []

    def upsert_lrs_store_trma(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiTransactionManagerLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in transaction_manager."""
        xap_trma_lrs_st_rec = XapiTransactionManagerLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_trma_stage=stage,
            batch_bytes_trma=float(value),
        )
        self._xap_trma_lrs_st_registry[rec_id] = xap_trma_lrs_st_rec
        self._xap_trma_lrs_st_audit.append(f"XAP:trma:LrsStore:{rec_id}={value:.2f}")
        return xap_trma_lrs_st_rec

    def audit_lrs_store_drift(self, xap_trma_lrs_st_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LrsStore threshold drift and integrity digest."""
        xap_trma_lrs_st_breaches = [x for x in xap_trma_lrs_st_obs if x < 18.0 or x > 160.0]
        xap_trma_lrs_st_digest_src = f"XAP:trma:LrsStore:{len(xap_trma_lrs_st_obs)}:{len(xap_trma_lrs_st_breaches)}"
        xap_trma_lrs_st_digest = hashlib.sha256(xap_trma_lrs_st_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_trma_lrs_st_ratio = round(len(xap_trma_lrs_st_breaches) / float(len(xap_trma_lrs_st_obs)), 4) if xap_trma_lrs_st_obs else 0.0
        return {
            "entity": "LrsStore",
            "total": len(xap_trma_lrs_st_obs),
            "breaches": len(xap_trma_lrs_st_breaches),
            "breach_ratio": xap_trma_lrs_st_ratio,
            "digest": xap_trma_lrs_st_digest,
        }

    def filter_lrs_store_above_trma(self, min_batch_bytes: float = 21.5) -> List[XapiTransactionManagerLrsStoreRecord]:
        """Return LrsStore records in transaction_manager where batch_bytes_trma >= threshold."""
        return [r for r in self._xap_trma_lrs_st_registry.values() if r.batch_bytes_trma >= min_batch_bytes]

    def export_lrs_store_snapshot_trma(self) -> str:
        """Serialize LrsStore transaction_manager registry state as JSON snapshot."""
        xap_trma_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_trma_stage,
                "batch_bytes": r.batch_bytes_trma,
                "score": r.compute_lrs_store_score_trma(),
            }
            for r in self._xap_trma_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "transaction_manager", "entity": "LrsStore", "rows": xap_trma_lrs_st_rows}, indent=2)

@dataclass
class XapiTransactionManagerActorProfileRecord:
    """Transaction & Rollback Manager record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_trma_stage: str = "STORED"
    schema_score_trma: float = 6.5
    xap_trma_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "trma", "actor_profile"])
    xap_trma_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_trma(self, weight: float = 1.75) -> float:
        """Evaluate trma weighted schema_score score for ActorProfile."""
        xap_trma_actor__raw = (self.schema_score_trma * weight) + 2.5
        xap_trma_actor__clamped = max(4.0, min(189.0, xap_trma_actor__raw))
        return round(xap_trma_actor__clamped, 4)

    def validate_actor_profile_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile transaction_manager invariants and schema_score bounds [4.0, 189.0]."""
        xap_trma_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_trma_actor__issues.append("XAP-trma-03: missing actor_profile_id")
        if self.schema_score_trma < 4.0 or self.schema_score_trma > 189.0:
            xap_trma_actor__issues.append(f"XAP-trma-03: schema_score={self.schema_score_trma} outside [4.0, 189.0]")
        if self.xapi_trma_stage not in XAP_TRANSACTION_MANAGER_STATES:
            xap_trma_actor__issues.append(f"XAP-trma-03: invalid stage {self.xapi_trma_stage}")
        return len(xap_trma_actor__issues) == 0, xap_trma_actor__issues


class XapiTransactionManagerActorProfileProcessor:
    """Transaction & Rollback Manager processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 189
    XAP_ACTOR_PROFILE_FACTOR = 1.75

    def __init__(self):
        self._xap_trma_actor__registry: Dict[str, XapiTransactionManagerActorProfileRecord] = {}
        self._xap_trma_actor__audit: List[str] = []

    def upsert_actor_profile_trma(self, rec_id: str, value: float, stage: str = "STORED") -> XapiTransactionManagerActorProfileRecord:
        """Create or update ActorProfile record with schema_score in transaction_manager."""
        xap_trma_actor__rec = XapiTransactionManagerActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_trma_stage=stage,
            schema_score_trma=float(value),
        )
        self._xap_trma_actor__registry[rec_id] = xap_trma_actor__rec
        self._xap_trma_actor__audit.append(f"XAP:trma:ActorProfile:{rec_id}={value:.2f}")
        return xap_trma_actor__rec

    def entropy_actor_profile_buckets(self, xap_trma_actor__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ActorProfile."""
        if not xap_trma_actor__points:
            return {"entity": "ActorProfile", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        xap_trma_actor__lo, xap_trma_actor__hi = min(xap_trma_actor__points), max(xap_trma_actor__points)
        xap_trma_actor__span = (xap_trma_actor__hi - xap_trma_actor__lo) or 1.0
        xap_trma_actor__hist = [0] * bins
        for xap_trma_actor__p in xap_trma_actor__points:
            xap_trma_actor__bi = min(bins - 1, int(((xap_trma_actor__p - xap_trma_actor__lo) / xap_trma_actor__span) * bins))
            xap_trma_actor__hist[xap_trma_actor__bi] += 1
        xap_trma_actor__tot = float(len(xap_trma_actor__points))
        xap_trma_actor__ent = -sum((c / xap_trma_actor__tot) * math.log2(c / xap_trma_actor__tot) for c in xap_trma_actor__hist if c > 0)
        return {
            "entity": "ActorProfile",
            "bins": xap_trma_actor__hist,
            "entropy": round(xap_trma_actor__ent, 4),
        }

    def filter_actor_profile_above_trma(self, min_schema_score: float = 11.0) -> List[XapiTransactionManagerActorProfileRecord]:
        """Return ActorProfile records in transaction_manager where schema_score_trma >= threshold."""
        return [r for r in self._xap_trma_actor__registry.values() if r.schema_score_trma >= min_schema_score]

    def export_actor_profile_snapshot_trma(self) -> str:
        """Serialize ActorProfile transaction_manager registry state as JSON snapshot."""
        xap_trma_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_trma_stage,
                "schema_score": r.schema_score_trma,
                "score": r.compute_actor_profile_score_trma(),
            }
            for r in self._xap_trma_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "transaction_manager", "entity": "ActorProfile", "rows": xap_trma_actor__rows}, indent=2)

@dataclass
class XapiTransactionManagerVerbRegistryRecord:
    """Transaction & Rollback Manager record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_trma_stage: str = "VOIDED"
    query_ms_trma: float = 18.0
    xap_trma_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "trma", "verb_registry"])
    xap_trma_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_trma(self, weight: float = 1.07) -> float:
        """Evaluate trma weighted query_ms score for VerbRegistry."""
        xap_trma_verb_r_raw = (self.query_ms_trma * weight) + 3.0
        xap_trma_verb_r_clamped = max(15.0, min(68.0, xap_trma_verb_r_raw))
        return round(xap_trma_verb_r_clamped, 4)

    def validate_verb_registry_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry transaction_manager invariants and query_ms bounds [15.0, 68.0]."""
        xap_trma_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_trma_verb_r_issues.append("XAP-trma-04: missing verb_registry_id")
        if self.query_ms_trma < 15.0 or self.query_ms_trma > 68.0:
            xap_trma_verb_r_issues.append(f"XAP-trma-04: query_ms={self.query_ms_trma} outside [15.0, 68.0]")
        if self.xapi_trma_stage not in XAP_TRANSACTION_MANAGER_STATES:
            xap_trma_verb_r_issues.append(f"XAP-trma-04: invalid stage {self.xapi_trma_stage}")
        return len(xap_trma_verb_r_issues) == 0, xap_trma_verb_r_issues


class XapiTransactionManagerVerbRegistryProcessor:
    """Transaction & Rollback Manager processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 68
    XAP_VERB_REGISTRY_FACTOR = 1.07

    def __init__(self):
        self._xap_trma_verb_r_registry: Dict[str, XapiTransactionManagerVerbRegistryRecord] = {}
        self._xap_trma_verb_r_audit: List[str] = []

    def upsert_verb_registry_trma(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiTransactionManagerVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in transaction_manager."""
        xap_trma_verb_r_rec = XapiTransactionManagerVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_trma_stage=stage,
            query_ms_trma=float(value),
        )
        self._xap_trma_verb_r_registry[rec_id] = xap_trma_verb_r_rec
        self._xap_trma_verb_r_audit.append(f"XAP:trma:VerbRegistry:{rec_id}={value:.2f}")
        return xap_trma_verb_r_rec

    def evaluate_verb_registry_cohort(self, xap_trma_verb_r_samples: List[float]) -> Dict[str, Any]:
        """Compute VerbRegistry cohort dispersion and z-score outlier count."""
        if not xap_trma_verb_r_samples:
            return {"entity": "VerbRegistry", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        xap_trma_verb_r_scaled = [round((v * self.XAP_VERB_REGISTRY_FACTOR) + 3.0, 4) for v in xap_trma_verb_r_samples]
        xap_trma_verb_r_n = len(xap_trma_verb_r_scaled)
        xap_trma_verb_r_mean = sum(xap_trma_verb_r_scaled) / float(xap_trma_verb_r_n)
        xap_trma_verb_r_var = sum((x - xap_trma_verb_r_mean) ** 2 for x in xap_trma_verb_r_scaled) / float(xap_trma_verb_r_n)
        xap_trma_verb_r_std = math.sqrt(xap_trma_verb_r_var) or 1e-6
        xap_trma_verb_r_outliers = sum(1 for x in xap_trma_verb_r_scaled if abs(x - xap_trma_verb_r_mean) > 2.0 * xap_trma_verb_r_std)
        return {
            "entity": "VerbRegistry",
            "metric": "query_ms",
            "count": xap_trma_verb_r_n,
            "mean": round(xap_trma_verb_r_mean, 4),
            "std_dev": round(xap_trma_verb_r_std, 4),
            "outliers": xap_trma_verb_r_outliers,
        }

    def filter_verb_registry_above_trma(self, min_query_ms: float = 25.5) -> List[XapiTransactionManagerVerbRegistryRecord]:
        """Return VerbRegistry records in transaction_manager where query_ms_trma >= threshold."""
        return [r for r in self._xap_trma_verb_r_registry.values() if r.query_ms_trma >= min_query_ms]

    def export_verb_registry_snapshot_trma(self) -> str:
        """Serialize VerbRegistry transaction_manager registry state as JSON snapshot."""
        xap_trma_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_trma_stage,
                "query_ms": r.query_ms_trma,
                "score": r.compute_verb_registry_score_trma(),
            }
            for r in self._xap_trma_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "transaction_manager", "entity": "VerbRegistry", "rows": xap_trma_verb_r_rows}, indent=2)

@dataclass
class XapiTransactionManagerContextExtRecord:
    """Transaction & Rollback Manager record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_trma_stage: str = "RECEIVED"
    ingest_rate_trma: float = 4.5
    xap_trma_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "trma", "context_ext"])
    xap_trma_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_trma(self, weight: float = 1.24) -> float:
        """Evaluate trma weighted ingest_rate score for ContextExt."""
        xap_trma_contex_raw = (self.ingest_rate_trma * weight) + 3.5
        xap_trma_contex_clamped = max(1.0, min(97.0, xap_trma_contex_raw))
        return round(xap_trma_contex_clamped, 4)

    def validate_context_ext_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt transaction_manager invariants and ingest_rate bounds [1.0, 97.0]."""
        xap_trma_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_trma_contex_issues.append("XAP-trma-05: missing context_ext_id")
        if self.ingest_rate_trma < 1.0 or self.ingest_rate_trma > 97.0:
            xap_trma_contex_issues.append(f"XAP-trma-05: ingest_rate={self.ingest_rate_trma} outside [1.0, 97.0]")
        if self.xapi_trma_stage not in XAP_TRANSACTION_MANAGER_STATES:
            xap_trma_contex_issues.append(f"XAP-trma-05: invalid stage {self.xapi_trma_stage}")
        return len(xap_trma_contex_issues) == 0, xap_trma_contex_issues


class XapiTransactionManagerContextExtProcessor:
    """Transaction & Rollback Manager processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 97
    XAP_CONTEXT_EXT_FACTOR = 1.24

    def __init__(self):
        self._xap_trma_contex_registry: Dict[str, XapiTransactionManagerContextExtRecord] = {}
        self._xap_trma_contex_audit: List[str] = []

    def upsert_context_ext_trma(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiTransactionManagerContextExtRecord:
        """Create or update ContextExt record with ingest_rate in transaction_manager."""
        xap_trma_contex_rec = XapiTransactionManagerContextExtRecord(
            context_ext_id=rec_id,
            xapi_trma_stage=stage,
            ingest_rate_trma=float(value),
        )
        self._xap_trma_contex_registry[rec_id] = xap_trma_contex_rec
        self._xap_trma_contex_audit.append(f"XAP:trma:ContextExt:{rec_id}={value:.2f}")
        return xap_trma_contex_rec

    def smooth_context_ext_series(self, xap_trma_contex_series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over ContextExt ingest_rate time series."""
        if not xap_trma_contex_series:
            return {"entity": "ContextExt", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        xap_trma_contex_ema = xap_trma_contex_series[0] * self.XAP_CONTEXT_EXT_FACTOR
        xap_trma_contex_prev = xap_trma_contex_ema
        for xap_trma_contex_pt in xap_trma_contex_series[1:]:
            xap_trma_contex_prev = xap_trma_contex_ema
            xap_trma_contex_adj = (xap_trma_contex_pt * self.XAP_CONTEXT_EXT_FACTOR) + 3.5
            xap_trma_contex_ema = (alpha * xap_trma_contex_adj) + ((1.0 - alpha) * xap_trma_contex_ema)
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "ema": round(xap_trma_contex_ema, 4),
            "slope": round(xap_trma_contex_ema - xap_trma_contex_prev, 4),
        }

    def filter_context_ext_above_trma(self, min_ingest_rate: float = 15.0) -> List[XapiTransactionManagerContextExtRecord]:
        """Return ContextExt records in transaction_manager where ingest_rate_trma >= threshold."""
        return [r for r in self._xap_trma_contex_registry.values() if r.ingest_rate_trma >= min_ingest_rate]

    def export_context_ext_snapshot_trma(self) -> str:
        """Serialize ContextExt transaction_manager registry state as JSON snapshot."""
        xap_trma_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_trma_stage,
                "ingest_rate": r.ingest_rate_trma,
                "score": r.compute_context_ext_score_trma(),
            }
            for r in self._xap_trma_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "transaction_manager", "entity": "ContextExt", "rows": xap_trma_contex_rows}, indent=2)

@dataclass
class XapiTransactionManagerVoidPointerRecord:
    """Transaction & Rollback Manager record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_trma_stage: str = "VALIDATED"
    batch_bytes_trma: float = 16.0
    xap_trma_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "trma", "void_pointer"])
    xap_trma_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_trma(self, weight: float = 1.41) -> float:
        """Evaluate trma weighted batch_bytes score for VoidPointer."""
        xap_trma_void_p_raw = (self.batch_bytes_trma * weight) + 4.0
        xap_trma_void_p_clamped = max(12.0, min(126.0, xap_trma_void_p_raw))
        return round(xap_trma_void_p_clamped, 4)

    def validate_void_pointer_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer transaction_manager invariants and batch_bytes bounds [12.0, 126.0]."""
        xap_trma_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_trma_void_p_issues.append("XAP-trma-06: missing void_pointer_id")
        if self.batch_bytes_trma < 12.0 or self.batch_bytes_trma > 126.0:
            xap_trma_void_p_issues.append(f"XAP-trma-06: batch_bytes={self.batch_bytes_trma} outside [12.0, 126.0]")
        if self.xapi_trma_stage not in XAP_TRANSACTION_MANAGER_STATES:
            xap_trma_void_p_issues.append(f"XAP-trma-06: invalid stage {self.xapi_trma_stage}")
        return len(xap_trma_void_p_issues) == 0, xap_trma_void_p_issues


class XapiTransactionManagerVoidPointerProcessor:
    """Transaction & Rollback Manager processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 126
    XAP_VOID_POINTER_FACTOR = 1.41

    def __init__(self):
        self._xap_trma_void_p_registry: Dict[str, XapiTransactionManagerVoidPointerRecord] = {}
        self._xap_trma_void_p_audit: List[str] = []

    def upsert_void_pointer_trma(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiTransactionManagerVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in transaction_manager."""
        xap_trma_void_p_rec = XapiTransactionManagerVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_trma_stage=stage,
            batch_bytes_trma=float(value),
        )
        self._xap_trma_void_p_registry[rec_id] = xap_trma_void_p_rec
        self._xap_trma_void_p_audit.append(f"XAP:trma:VoidPointer:{rec_id}={value:.2f}")
        return xap_trma_void_p_rec

    def quantiles_void_pointer_band(self, xap_trma_void_p_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VoidPointer batch_bytes."""
        if not xap_trma_void_p_values:
            return {"entity": "VoidPointer", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_trma_void_p_sorted = sorted(round(v * self.XAP_VOID_POINTER_FACTOR + 4.0, 4) for v in xap_trma_void_p_values)
        xap_trma_void_p_k = len(xap_trma_void_p_sorted) - 1
        xap_trma_void_p_p25 = xap_trma_void_p_sorted[int(0.25 * xap_trma_void_p_k)]
        xap_trma_void_p_p50 = xap_trma_void_p_sorted[int(0.50 * xap_trma_void_p_k)]
        xap_trma_void_p_p90 = xap_trma_void_p_sorted[int(0.90 * xap_trma_void_p_k)]
        return {
            "entity": "VoidPointer",
            "metric": "batch_bytes",
            "p25": xap_trma_void_p_p25,
            "p50": xap_trma_void_p_p50,
            "p90": xap_trma_void_p_p90,
        }

    def filter_void_pointer_above_trma(self, min_batch_bytes: float = 29.5) -> List[XapiTransactionManagerVoidPointerRecord]:
        """Return VoidPointer records in transaction_manager where batch_bytes_trma >= threshold."""
        return [r for r in self._xap_trma_void_p_registry.values() if r.batch_bytes_trma >= min_batch_bytes]

    def export_void_pointer_snapshot_trma(self) -> str:
        """Serialize VoidPointer transaction_manager registry state as JSON snapshot."""
        xap_trma_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_trma_stage,
                "batch_bytes": r.batch_bytes_trma,
                "score": r.compute_void_pointer_score_trma(),
            }
            for r in self._xap_trma_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "transaction_manager", "entity": "VoidPointer", "rows": xap_trma_void_p_rows}, indent=2)
