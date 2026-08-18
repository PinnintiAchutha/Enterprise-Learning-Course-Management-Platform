"""Enterprise LMS Xapi: Cryptographic Audit Recorder.

Domain Code: XAP | Module: xapi.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for StatementBody, LrsStore, and ActorProfile.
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

XAP_AUDIT_RECORDER_VERSION = "2.6.3"
XAP_AUDIT_RECORDER_SEED = 423
XAP_AUDIT_RECORDER_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_AUDIT_RECORDER_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiAuditRecorderDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.48
    batch_bytes: float = 1.15
    schema_score: float = 73.0
    query_ms: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_audit_recorder_423"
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

class XapiAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Xapi (XAP)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"xap_audit_recorder_423_genesis").hexdigest()
        self._xapi_blocks: List[Dict[str, Any]] = []

    def append_statement_body_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable StatementBody audit block linked to previous SHA-256 digest."""
        prev = self._xapi_blocks[-1]["block_hash"] if self._xapi_blocks else self._genesis
        seq = len(self._xapi_blocks) + 1
        body = {
            "seq": seq,
            "domain": "xapi",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._xapi_blocks.append(body)
        return body

    def verify_lrs_store_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full LrsStore ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._xapi_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class XapiAuditRecorderStatementBodyRecord:
    """Cryptographic Audit Recorder record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_aure_stage: str = "RECEIVED"
    ingest_rate_aure: float = 24.0
    xap_aure_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "aure", "statement_body"])
    xap_aure_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_aure(self, weight: float = 1.83) -> float:
        """Evaluate aure weighted ingest_rate score for StatementBody."""
        xap_aure_statem_raw = (self.ingest_rate_aure * weight) + 0.0
        xap_aure_statem_clamped = max(24.0, min(173.0, xap_aure_statem_raw))
        return round(xap_aure_statem_clamped, 4)

    def validate_statement_body_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody audit_recorder invariants and ingest_rate bounds [24.0, 173.0]."""
        xap_aure_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_aure_statem_issues.append("XAP-aure-01: missing statement_body_id")
        if self.ingest_rate_aure < 24.0 or self.ingest_rate_aure > 173.0:
            xap_aure_statem_issues.append(f"XAP-aure-01: ingest_rate={self.ingest_rate_aure} outside [24.0, 173.0]")
        if self.xapi_aure_stage not in XAP_AUDIT_RECORDER_STATES:
            xap_aure_statem_issues.append(f"XAP-aure-01: invalid stage {self.xapi_aure_stage}")
        return len(xap_aure_statem_issues) == 0, xap_aure_statem_issues


class XapiAuditRecorderStatementBodyProcessor:
    """Cryptographic Audit Recorder processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 173
    XAP_STATEMENT_BODY_FACTOR = 1.83

    def __init__(self):
        self._xap_aure_statem_registry: Dict[str, XapiAuditRecorderStatementBodyRecord] = {}
        self._xap_aure_statem_audit: List[str] = []

    def upsert_statement_body_aure(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiAuditRecorderStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in audit_recorder."""
        xap_aure_statem_rec = XapiAuditRecorderStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_aure_stage=stage,
            ingest_rate_aure=float(value),
        )
        self._xap_aure_statem_registry[rec_id] = xap_aure_statem_rec
        self._xap_aure_statem_audit.append(f"XAP:aure:StatementBody:{rec_id}={value:.2f}")
        return xap_aure_statem_rec

    def audit_statement_body_drift(self, xap_aure_statem_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StatementBody threshold drift and integrity digest."""
        xap_aure_statem_breaches = [x for x in xap_aure_statem_obs if x < 24.0 or x > 173.0]
        xap_aure_statem_digest_src = f"XAP:aure:StatementBody:{len(xap_aure_statem_obs)}:{len(xap_aure_statem_breaches)}"
        xap_aure_statem_digest = hashlib.sha256(xap_aure_statem_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_aure_statem_ratio = round(len(xap_aure_statem_breaches) / float(len(xap_aure_statem_obs)), 4) if xap_aure_statem_obs else 0.0
        return {
            "entity": "StatementBody",
            "total": len(xap_aure_statem_obs),
            "breaches": len(xap_aure_statem_breaches),
            "breach_ratio": xap_aure_statem_ratio,
            "digest": xap_aure_statem_digest,
        }

    def filter_statement_body_above_aure(self, min_ingest_rate: float = 24.0) -> List[XapiAuditRecorderStatementBodyRecord]:
        """Return StatementBody records in audit_recorder where ingest_rate_aure >= threshold."""
        return [r for r in self._xap_aure_statem_registry.values() if r.ingest_rate_aure >= min_ingest_rate]

    def export_statement_body_snapshot_aure(self) -> str:
        """Serialize StatementBody audit_recorder registry state as JSON snapshot."""
        xap_aure_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_aure_stage,
                "ingest_rate": r.ingest_rate_aure,
                "score": r.compute_statement_body_score_aure(),
            }
            for r in self._xap_aure_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "audit_recorder", "entity": "StatementBody", "rows": xap_aure_statem_rows}, indent=2)

@dataclass
class XapiAuditRecorderLrsStoreRecord:
    """Cryptographic Audit Recorder record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_aure_stage: str = "VALIDATED"
    batch_bytes_aure: float = 10.0
    xap_aure_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "aure", "lrs_store"])
    xap_aure_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_aure(self, weight: float = 1.15) -> float:
        """Evaluate aure weighted batch_bytes score for LrsStore."""
        xap_aure_lrs_st_raw = (self.batch_bytes_aure * weight) + 0.0
        xap_aure_lrs_st_clamped = max(10.0, min(52.0, xap_aure_lrs_st_raw))
        return round(xap_aure_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore audit_recorder invariants and batch_bytes bounds [10.0, 52.0]."""
        xap_aure_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_aure_lrs_st_issues.append("XAP-aure-02: missing lrs_store_id")
        if self.batch_bytes_aure < 10.0 or self.batch_bytes_aure > 52.0:
            xap_aure_lrs_st_issues.append(f"XAP-aure-02: batch_bytes={self.batch_bytes_aure} outside [10.0, 52.0]")
        if self.xapi_aure_stage not in XAP_AUDIT_RECORDER_STATES:
            xap_aure_lrs_st_issues.append(f"XAP-aure-02: invalid stage {self.xapi_aure_stage}")
        return len(xap_aure_lrs_st_issues) == 0, xap_aure_lrs_st_issues


class XapiAuditRecorderLrsStoreProcessor:
    """Cryptographic Audit Recorder processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 52
    XAP_LRS_STORE_FACTOR = 1.15

    def __init__(self):
        self._xap_aure_lrs_st_registry: Dict[str, XapiAuditRecorderLrsStoreRecord] = {}
        self._xap_aure_lrs_st_audit: List[str] = []

    def upsert_lrs_store_aure(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiAuditRecorderLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in audit_recorder."""
        xap_aure_lrs_st_rec = XapiAuditRecorderLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_aure_stage=stage,
            batch_bytes_aure=float(value),
        )
        self._xap_aure_lrs_st_registry[rec_id] = xap_aure_lrs_st_rec
        self._xap_aure_lrs_st_audit.append(f"XAP:aure:LrsStore:{rec_id}={value:.2f}")
        return xap_aure_lrs_st_rec

    def entropy_lrs_store_buckets(self, xap_aure_lrs_st_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LrsStore."""
        if not xap_aure_lrs_st_points:
            return {"entity": "LrsStore", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        xap_aure_lrs_st_lo, xap_aure_lrs_st_hi = min(xap_aure_lrs_st_points), max(xap_aure_lrs_st_points)
        xap_aure_lrs_st_span = (xap_aure_lrs_st_hi - xap_aure_lrs_st_lo) or 1.0
        xap_aure_lrs_st_hist = [0] * bins
        for xap_aure_lrs_st_p in xap_aure_lrs_st_points:
            xap_aure_lrs_st_bi = min(bins - 1, int(((xap_aure_lrs_st_p - xap_aure_lrs_st_lo) / xap_aure_lrs_st_span) * bins))
            xap_aure_lrs_st_hist[xap_aure_lrs_st_bi] += 1
        xap_aure_lrs_st_tot = float(len(xap_aure_lrs_st_points))
        xap_aure_lrs_st_ent = -sum((c / xap_aure_lrs_st_tot) * math.log2(c / xap_aure_lrs_st_tot) for c in xap_aure_lrs_st_hist if c > 0)
        return {
            "entity": "LrsStore",
            "bins": xap_aure_lrs_st_hist,
            "entropy": round(xap_aure_lrs_st_ent, 4),
        }

    def filter_lrs_store_above_aure(self, min_batch_bytes: float = 13.5) -> List[XapiAuditRecorderLrsStoreRecord]:
        """Return LrsStore records in audit_recorder where batch_bytes_aure >= threshold."""
        return [r for r in self._xap_aure_lrs_st_registry.values() if r.batch_bytes_aure >= min_batch_bytes]

    def export_lrs_store_snapshot_aure(self) -> str:
        """Serialize LrsStore audit_recorder registry state as JSON snapshot."""
        xap_aure_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_aure_stage,
                "batch_bytes": r.batch_bytes_aure,
                "score": r.compute_lrs_store_score_aure(),
            }
            for r in self._xap_aure_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "audit_recorder", "entity": "LrsStore", "rows": xap_aure_lrs_st_rows}, indent=2)

@dataclass
class XapiAuditRecorderActorProfileRecord:
    """Cryptographic Audit Recorder record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_aure_stage: str = "STORED"
    schema_score_aure: float = 21.0
    xap_aure_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "aure", "actor_profile"])
    xap_aure_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_aure(self, weight: float = 1.32) -> float:
        """Evaluate aure weighted schema_score score for ActorProfile."""
        xap_aure_actor__raw = (self.schema_score_aure * weight) + 0.0
        xap_aure_actor__clamped = max(21.0, min(81.0, xap_aure_actor__raw))
        return round(xap_aure_actor__clamped, 4)

    def validate_actor_profile_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile audit_recorder invariants and schema_score bounds [21.0, 81.0]."""
        xap_aure_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_aure_actor__issues.append("XAP-aure-03: missing actor_profile_id")
        if self.schema_score_aure < 21.0 or self.schema_score_aure > 81.0:
            xap_aure_actor__issues.append(f"XAP-aure-03: schema_score={self.schema_score_aure} outside [21.0, 81.0]")
        if self.xapi_aure_stage not in XAP_AUDIT_RECORDER_STATES:
            xap_aure_actor__issues.append(f"XAP-aure-03: invalid stage {self.xapi_aure_stage}")
        return len(xap_aure_actor__issues) == 0, xap_aure_actor__issues


class XapiAuditRecorderActorProfileProcessor:
    """Cryptographic Audit Recorder processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 81
    XAP_ACTOR_PROFILE_FACTOR = 1.32

    def __init__(self):
        self._xap_aure_actor__registry: Dict[str, XapiAuditRecorderActorProfileRecord] = {}
        self._xap_aure_actor__audit: List[str] = []

    def upsert_actor_profile_aure(self, rec_id: str, value: float, stage: str = "STORED") -> XapiAuditRecorderActorProfileRecord:
        """Create or update ActorProfile record with schema_score in audit_recorder."""
        xap_aure_actor__rec = XapiAuditRecorderActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_aure_stage=stage,
            schema_score_aure=float(value),
        )
        self._xap_aure_actor__registry[rec_id] = xap_aure_actor__rec
        self._xap_aure_actor__audit.append(f"XAP:aure:ActorProfile:{rec_id}={value:.2f}")
        return xap_aure_actor__rec

    def evaluate_actor_profile_cohort(self, xap_aure_actor__samples: List[float]) -> Dict[str, Any]:
        """Compute ActorProfile cohort dispersion and z-score outlier count."""
        if not xap_aure_actor__samples:
            return {"entity": "ActorProfile", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        xap_aure_actor__scaled = [round((v * self.XAP_ACTOR_PROFILE_FACTOR) + 0.0, 4) for v in xap_aure_actor__samples]
        xap_aure_actor__n = len(xap_aure_actor__scaled)
        xap_aure_actor__mean = sum(xap_aure_actor__scaled) / float(xap_aure_actor__n)
        xap_aure_actor__var = sum((x - xap_aure_actor__mean) ** 2 for x in xap_aure_actor__scaled) / float(xap_aure_actor__n)
        xap_aure_actor__std = math.sqrt(xap_aure_actor__var) or 1e-6
        xap_aure_actor__outliers = sum(1 for x in xap_aure_actor__scaled if abs(x - xap_aure_actor__mean) > 2.0 * xap_aure_actor__std)
        return {
            "entity": "ActorProfile",
            "metric": "schema_score",
            "count": xap_aure_actor__n,
            "mean": round(xap_aure_actor__mean, 4),
            "std_dev": round(xap_aure_actor__std, 4),
            "outliers": xap_aure_actor__outliers,
        }

    def filter_actor_profile_above_aure(self, min_schema_score: float = 28.0) -> List[XapiAuditRecorderActorProfileRecord]:
        """Return ActorProfile records in audit_recorder where schema_score_aure >= threshold."""
        return [r for r in self._xap_aure_actor__registry.values() if r.schema_score_aure >= min_schema_score]

    def export_actor_profile_snapshot_aure(self) -> str:
        """Serialize ActorProfile audit_recorder registry state as JSON snapshot."""
        xap_aure_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_aure_stage,
                "schema_score": r.schema_score_aure,
                "score": r.compute_actor_profile_score_aure(),
            }
            for r in self._xap_aure_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "audit_recorder", "entity": "ActorProfile", "rows": xap_aure_actor__rows}, indent=2)

@dataclass
class XapiAuditRecorderVerbRegistryRecord:
    """Cryptographic Audit Recorder record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_aure_stage: str = "VOIDED"
    query_ms_aure: float = 7.0
    xap_aure_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "aure", "verb_registry"])
    xap_aure_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_aure(self, weight: float = 1.49) -> float:
        """Evaluate aure weighted query_ms score for VerbRegistry."""
        xap_aure_verb_r_raw = (self.query_ms_aure * weight) + 0.0
        xap_aure_verb_r_clamped = max(7.0, min(110.0, xap_aure_verb_r_raw))
        return round(xap_aure_verb_r_clamped, 4)

    def validate_verb_registry_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry audit_recorder invariants and query_ms bounds [7.0, 110.0]."""
        xap_aure_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_aure_verb_r_issues.append("XAP-aure-04: missing verb_registry_id")
        if self.query_ms_aure < 7.0 or self.query_ms_aure > 110.0:
            xap_aure_verb_r_issues.append(f"XAP-aure-04: query_ms={self.query_ms_aure} outside [7.0, 110.0]")
        if self.xapi_aure_stage not in XAP_AUDIT_RECORDER_STATES:
            xap_aure_verb_r_issues.append(f"XAP-aure-04: invalid stage {self.xapi_aure_stage}")
        return len(xap_aure_verb_r_issues) == 0, xap_aure_verb_r_issues


class XapiAuditRecorderVerbRegistryProcessor:
    """Cryptographic Audit Recorder processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 110
    XAP_VERB_REGISTRY_FACTOR = 1.49

    def __init__(self):
        self._xap_aure_verb_r_registry: Dict[str, XapiAuditRecorderVerbRegistryRecord] = {}
        self._xap_aure_verb_r_audit: List[str] = []

    def upsert_verb_registry_aure(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiAuditRecorderVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in audit_recorder."""
        xap_aure_verb_r_rec = XapiAuditRecorderVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_aure_stage=stage,
            query_ms_aure=float(value),
        )
        self._xap_aure_verb_r_registry[rec_id] = xap_aure_verb_r_rec
        self._xap_aure_verb_r_audit.append(f"XAP:aure:VerbRegistry:{rec_id}={value:.2f}")
        return xap_aure_verb_r_rec

    def smooth_verb_registry_series(self, xap_aure_verb_r_series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over VerbRegistry query_ms time series."""
        if not xap_aure_verb_r_series:
            return {"entity": "VerbRegistry", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        xap_aure_verb_r_ema = xap_aure_verb_r_series[0] * self.XAP_VERB_REGISTRY_FACTOR
        xap_aure_verb_r_prev = xap_aure_verb_r_ema
        for xap_aure_verb_r_pt in xap_aure_verb_r_series[1:]:
            xap_aure_verb_r_prev = xap_aure_verb_r_ema
            xap_aure_verb_r_adj = (xap_aure_verb_r_pt * self.XAP_VERB_REGISTRY_FACTOR) + 0.0
            xap_aure_verb_r_ema = (alpha * xap_aure_verb_r_adj) + ((1.0 - alpha) * xap_aure_verb_r_ema)
        return {
            "entity": "VerbRegistry",
            "metric": "query_ms",
            "ema": round(xap_aure_verb_r_ema, 4),
            "slope": round(xap_aure_verb_r_ema - xap_aure_verb_r_prev, 4),
        }

    def filter_verb_registry_above_aure(self, min_query_ms: float = 17.5) -> List[XapiAuditRecorderVerbRegistryRecord]:
        """Return VerbRegistry records in audit_recorder where query_ms_aure >= threshold."""
        return [r for r in self._xap_aure_verb_r_registry.values() if r.query_ms_aure >= min_query_ms]

    def export_verb_registry_snapshot_aure(self) -> str:
        """Serialize VerbRegistry audit_recorder registry state as JSON snapshot."""
        xap_aure_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_aure_stage,
                "query_ms": r.query_ms_aure,
                "score": r.compute_verb_registry_score_aure(),
            }
            for r in self._xap_aure_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "audit_recorder", "entity": "VerbRegistry", "rows": xap_aure_verb_r_rows}, indent=2)

@dataclass
class XapiAuditRecorderContextExtRecord:
    """Cryptographic Audit Recorder record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_aure_stage: str = "RECEIVED"
    ingest_rate_aure: float = 18.0
    xap_aure_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "aure", "context_ext"])
    xap_aure_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_aure(self, weight: float = 1.66) -> float:
        """Evaluate aure weighted ingest_rate score for ContextExt."""
        xap_aure_contex_raw = (self.ingest_rate_aure * weight) + 0.0
        xap_aure_contex_clamped = max(18.0, min(139.0, xap_aure_contex_raw))
        return round(xap_aure_contex_clamped, 4)

    def validate_context_ext_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt audit_recorder invariants and ingest_rate bounds [18.0, 139.0]."""
        xap_aure_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_aure_contex_issues.append("XAP-aure-05: missing context_ext_id")
        if self.ingest_rate_aure < 18.0 or self.ingest_rate_aure > 139.0:
            xap_aure_contex_issues.append(f"XAP-aure-05: ingest_rate={self.ingest_rate_aure} outside [18.0, 139.0]")
        if self.xapi_aure_stage not in XAP_AUDIT_RECORDER_STATES:
            xap_aure_contex_issues.append(f"XAP-aure-05: invalid stage {self.xapi_aure_stage}")
        return len(xap_aure_contex_issues) == 0, xap_aure_contex_issues


class XapiAuditRecorderContextExtProcessor:
    """Cryptographic Audit Recorder processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 139
    XAP_CONTEXT_EXT_FACTOR = 1.66

    def __init__(self):
        self._xap_aure_contex_registry: Dict[str, XapiAuditRecorderContextExtRecord] = {}
        self._xap_aure_contex_audit: List[str] = []

    def upsert_context_ext_aure(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiAuditRecorderContextExtRecord:
        """Create or update ContextExt record with ingest_rate in audit_recorder."""
        xap_aure_contex_rec = XapiAuditRecorderContextExtRecord(
            context_ext_id=rec_id,
            xapi_aure_stage=stage,
            ingest_rate_aure=float(value),
        )
        self._xap_aure_contex_registry[rec_id] = xap_aure_contex_rec
        self._xap_aure_contex_audit.append(f"XAP:aure:ContextExt:{rec_id}={value:.2f}")
        return xap_aure_contex_rec

    def quantiles_context_ext_band(self, xap_aure_contex_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ContextExt ingest_rate."""
        if not xap_aure_contex_values:
            return {"entity": "ContextExt", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_aure_contex_sorted = sorted(round(v * self.XAP_CONTEXT_EXT_FACTOR + 0.0, 4) for v in xap_aure_contex_values)
        xap_aure_contex_k = len(xap_aure_contex_sorted) - 1
        xap_aure_contex_p25 = xap_aure_contex_sorted[int(0.25 * xap_aure_contex_k)]
        xap_aure_contex_p50 = xap_aure_contex_sorted[int(0.50 * xap_aure_contex_k)]
        xap_aure_contex_p90 = xap_aure_contex_sorted[int(0.90 * xap_aure_contex_k)]
        return {
            "entity": "ContextExt",
            "metric": "ingest_rate",
            "p25": xap_aure_contex_p25,
            "p50": xap_aure_contex_p50,
            "p90": xap_aure_contex_p90,
        }

    def filter_context_ext_above_aure(self, min_ingest_rate: float = 32.0) -> List[XapiAuditRecorderContextExtRecord]:
        """Return ContextExt records in audit_recorder where ingest_rate_aure >= threshold."""
        return [r for r in self._xap_aure_contex_registry.values() if r.ingest_rate_aure >= min_ingest_rate]

    def export_context_ext_snapshot_aure(self) -> str:
        """Serialize ContextExt audit_recorder registry state as JSON snapshot."""
        xap_aure_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_aure_stage,
                "ingest_rate": r.ingest_rate_aure,
                "score": r.compute_context_ext_score_aure(),
            }
            for r in self._xap_aure_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "audit_recorder", "entity": "ContextExt", "rows": xap_aure_contex_rows}, indent=2)

@dataclass
class XapiAuditRecorderVoidPointerRecord:
    """Cryptographic Audit Recorder record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_aure_stage: str = "VALIDATED"
    batch_bytes_aure: float = 4.0
    xap_aure_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "aure", "void_pointer"])
    xap_aure_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_aure(self, weight: float = 1.83) -> float:
        """Evaluate aure weighted batch_bytes score for VoidPointer."""
        xap_aure_void_p_raw = (self.batch_bytes_aure * weight) + 0.0
        xap_aure_void_p_clamped = max(4.0, min(168.0, xap_aure_void_p_raw))
        return round(xap_aure_void_p_clamped, 4)

    def validate_void_pointer_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer audit_recorder invariants and batch_bytes bounds [4.0, 168.0]."""
        xap_aure_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_aure_void_p_issues.append("XAP-aure-06: missing void_pointer_id")
        if self.batch_bytes_aure < 4.0 or self.batch_bytes_aure > 168.0:
            xap_aure_void_p_issues.append(f"XAP-aure-06: batch_bytes={self.batch_bytes_aure} outside [4.0, 168.0]")
        if self.xapi_aure_stage not in XAP_AUDIT_RECORDER_STATES:
            xap_aure_void_p_issues.append(f"XAP-aure-06: invalid stage {self.xapi_aure_stage}")
        return len(xap_aure_void_p_issues) == 0, xap_aure_void_p_issues


class XapiAuditRecorderVoidPointerProcessor:
    """Cryptographic Audit Recorder processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 168
    XAP_VOID_POINTER_FACTOR = 1.83

    def __init__(self):
        self._xap_aure_void_p_registry: Dict[str, XapiAuditRecorderVoidPointerRecord] = {}
        self._xap_aure_void_p_audit: List[str] = []

    def upsert_void_pointer_aure(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiAuditRecorderVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in audit_recorder."""
        xap_aure_void_p_rec = XapiAuditRecorderVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_aure_stage=stage,
            batch_bytes_aure=float(value),
        )
        self._xap_aure_void_p_registry[rec_id] = xap_aure_void_p_rec
        self._xap_aure_void_p_audit.append(f"XAP:aure:VoidPointer:{rec_id}={value:.2f}")
        return xap_aure_void_p_rec

    def audit_void_pointer_drift(self, xap_aure_void_p_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VoidPointer threshold drift and integrity digest."""
        xap_aure_void_p_breaches = [x for x in xap_aure_void_p_obs if x < 4.0 or x > 168.0]
        xap_aure_void_p_digest_src = f"XAP:aure:VoidPointer:{len(xap_aure_void_p_obs)}:{len(xap_aure_void_p_breaches)}"
        xap_aure_void_p_digest = hashlib.sha256(xap_aure_void_p_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_aure_void_p_ratio = round(len(xap_aure_void_p_breaches) / float(len(xap_aure_void_p_obs)), 4) if xap_aure_void_p_obs else 0.0
        return {
            "entity": "VoidPointer",
            "total": len(xap_aure_void_p_obs),
            "breaches": len(xap_aure_void_p_breaches),
            "breach_ratio": xap_aure_void_p_ratio,
            "digest": xap_aure_void_p_digest,
        }

    def filter_void_pointer_above_aure(self, min_batch_bytes: float = 21.5) -> List[XapiAuditRecorderVoidPointerRecord]:
        """Return VoidPointer records in audit_recorder where batch_bytes_aure >= threshold."""
        return [r for r in self._xap_aure_void_p_registry.values() if r.batch_bytes_aure >= min_batch_bytes]

    def export_void_pointer_snapshot_aure(self) -> str:
        """Serialize VoidPointer audit_recorder registry state as JSON snapshot."""
        xap_aure_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_aure_stage,
                "batch_bytes": r.batch_bytes_aure,
                "score": r.compute_void_pointer_score_aure(),
            }
            for r in self._xap_aure_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "audit_recorder", "entity": "VoidPointer", "rows": xap_aure_void_p_rows}, indent=2)
