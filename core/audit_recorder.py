"""Enterprise LMS Core: Cryptographic Audit Recorder.

Domain Code: COR | Module: core.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for SessionScope, TenantContext, and BaseEntity.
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

COR_AUDIT_RECORDER_VERSION = "2.6.9"
COR_AUDIT_RECORDER_SEED = 429
COR_AUDIT_RECORDER_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_AUDIT_RECORDER_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreAuditRecorderDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.54
    latency_ms: float = 1.45
    uptime_pct: float = 79.0
    error_rate: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_audit_recorder_429"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cor_map(self) -> Dict[str, Any]:
        """Convert SessionScope descriptor to canonical dictionary."""
        return {
            "core_uid": self.core_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "pool_util": self.pool_util,
            "latency_ms": self.latency_ms,
            "uptime_pct": self.uptime_pct,
            "error_rate": self.error_rate,
            "signature": self.signature_cor(),
        }

class CoreAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Core (COR)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"cor_audit_recorder_429_genesis").hexdigest()
        self._core_blocks: List[Dict[str, Any]] = []

    def append_session_scope_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable SessionScope audit block linked to previous SHA-256 digest."""
        prev = self._core_blocks[-1]["block_hash"] if self._core_blocks else self._genesis
        seq = len(self._core_blocks) + 1
        body = {
            "seq": seq,
            "domain": "core",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._core_blocks.append(body)
        return body

    def verify_tenant_context_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full TenantContext ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._core_blocks):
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
class CoreAuditRecorderSessionScopeRecord:
    """Cryptographic Audit Recorder record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_aure_stage: str = "BOOTED"
    pool_util_aure: float = 6.8
    cor_aure_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "aure", "session_scope"])
    cor_aure_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_aure(self, weight: float = 1.04) -> float:
        """Evaluate aure weighted pool_util score for SessionScope."""
        cor_aure_sessio_raw = (self.pool_util_aure * weight) + 1.8
        cor_aure_sessio_clamped = max(5.0, min(179.0, cor_aure_sessio_raw))
        return round(cor_aure_sessio_clamped, 4)

    def validate_session_scope_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope audit_recorder invariants and pool_util bounds [5.0, 179.0]."""
        cor_aure_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_aure_sessio_issues.append("COR-aure-01: missing session_scope_id")
        if self.pool_util_aure < 5.0 or self.pool_util_aure > 179.0:
            cor_aure_sessio_issues.append(f"COR-aure-01: pool_util={self.pool_util_aure} outside [5.0, 179.0]")
        if self.core_aure_stage not in COR_AUDIT_RECORDER_STATES:
            cor_aure_sessio_issues.append(f"COR-aure-01: invalid stage {self.core_aure_stage}")
        return len(cor_aure_sessio_issues) == 0, cor_aure_sessio_issues


class CoreAuditRecorderSessionScopeProcessor:
    """Cryptographic Audit Recorder processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 179
    COR_SESSION_SCOPE_FACTOR = 1.04

    def __init__(self):
        self._cor_aure_sessio_registry: Dict[str, CoreAuditRecorderSessionScopeRecord] = {}
        self._cor_aure_sessio_audit: List[str] = []

    def upsert_session_scope_aure(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreAuditRecorderSessionScopeRecord:
        """Create or update SessionScope record with pool_util in audit_recorder."""
        cor_aure_sessio_rec = CoreAuditRecorderSessionScopeRecord(
            session_scope_id=rec_id,
            core_aure_stage=stage,
            pool_util_aure=float(value),
        )
        self._cor_aure_sessio_registry[rec_id] = cor_aure_sessio_rec
        self._cor_aure_sessio_audit.append(f"COR:aure:SessionScope:{rec_id}={value:.2f}")
        return cor_aure_sessio_rec

    def audit_session_scope_drift(self, cor_aure_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionScope threshold drift and integrity digest."""
        cor_aure_sessio_breaches = [x for x in cor_aure_sessio_obs if x < 5.0 or x > 179.0]
        cor_aure_sessio_digest_src = f"COR:aure:SessionScope:{len(cor_aure_sessio_obs)}:{len(cor_aure_sessio_breaches)}"
        cor_aure_sessio_digest = hashlib.sha256(cor_aure_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_aure_sessio_ratio = round(len(cor_aure_sessio_breaches) / float(len(cor_aure_sessio_obs)), 4) if cor_aure_sessio_obs else 0.0
        return {
            "entity": "SessionScope",
            "total": len(cor_aure_sessio_obs),
            "breaches": len(cor_aure_sessio_breaches),
            "breach_ratio": cor_aure_sessio_ratio,
            "digest": cor_aure_sessio_digest,
        }

    def filter_session_scope_above_aure(self, min_pool_util: float = 5.0) -> List[CoreAuditRecorderSessionScopeRecord]:
        """Return SessionScope records in audit_recorder where pool_util_aure >= threshold."""
        return [r for r in self._cor_aure_sessio_registry.values() if r.pool_util_aure >= min_pool_util]

    def export_session_scope_snapshot_aure(self) -> str:
        """Serialize SessionScope audit_recorder registry state as JSON snapshot."""
        cor_aure_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_aure_stage,
                "pool_util": r.pool_util_aure,
                "score": r.compute_session_scope_score_aure(),
            }
            for r in self._cor_aure_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "audit_recorder", "entity": "SessionScope", "rows": cor_aure_sessio_rows}, indent=2)

@dataclass
class CoreAuditRecorderTenantContextRecord:
    """Cryptographic Audit Recorder record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_aure_stage: str = "READY"
    latency_ms_aure: float = 18.4
    cor_aure_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "aure", "tenant_context"])
    cor_aure_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_aure(self, weight: float = 1.21) -> float:
        """Evaluate aure weighted latency_ms score for TenantContext."""
        cor_aure_tenant_raw = (self.latency_ms_aure * weight) + 2.4
        cor_aure_tenant_clamped = max(16.0, min(58.0, cor_aure_tenant_raw))
        return round(cor_aure_tenant_clamped, 4)

    def validate_tenant_context_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext audit_recorder invariants and latency_ms bounds [16.0, 58.0]."""
        cor_aure_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_aure_tenant_issues.append("COR-aure-02: missing tenant_context_id")
        if self.latency_ms_aure < 16.0 or self.latency_ms_aure > 58.0:
            cor_aure_tenant_issues.append(f"COR-aure-02: latency_ms={self.latency_ms_aure} outside [16.0, 58.0]")
        if self.core_aure_stage not in COR_AUDIT_RECORDER_STATES:
            cor_aure_tenant_issues.append(f"COR-aure-02: invalid stage {self.core_aure_stage}")
        return len(cor_aure_tenant_issues) == 0, cor_aure_tenant_issues


class CoreAuditRecorderTenantContextProcessor:
    """Cryptographic Audit Recorder processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 58
    COR_TENANT_CONTEXT_FACTOR = 1.21

    def __init__(self):
        self._cor_aure_tenant_registry: Dict[str, CoreAuditRecorderTenantContextRecord] = {}
        self._cor_aure_tenant_audit: List[str] = []

    def upsert_tenant_context_aure(self, rec_id: str, value: float, stage: str = "READY") -> CoreAuditRecorderTenantContextRecord:
        """Create or update TenantContext record with latency_ms in audit_recorder."""
        cor_aure_tenant_rec = CoreAuditRecorderTenantContextRecord(
            tenant_context_id=rec_id,
            core_aure_stage=stage,
            latency_ms_aure=float(value),
        )
        self._cor_aure_tenant_registry[rec_id] = cor_aure_tenant_rec
        self._cor_aure_tenant_audit.append(f"COR:aure:TenantContext:{rec_id}={value:.2f}")
        return cor_aure_tenant_rec

    def entropy_tenant_context_buckets(self, cor_aure_tenant_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TenantContext."""
        if not cor_aure_tenant_points:
            return {"entity": "TenantContext", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        cor_aure_tenant_lo, cor_aure_tenant_hi = min(cor_aure_tenant_points), max(cor_aure_tenant_points)
        cor_aure_tenant_span = (cor_aure_tenant_hi - cor_aure_tenant_lo) or 1.0
        cor_aure_tenant_hist = [0] * bins
        for cor_aure_tenant_p in cor_aure_tenant_points:
            cor_aure_tenant_bi = min(bins - 1, int(((cor_aure_tenant_p - cor_aure_tenant_lo) / cor_aure_tenant_span) * bins))
            cor_aure_tenant_hist[cor_aure_tenant_bi] += 1
        cor_aure_tenant_tot = float(len(cor_aure_tenant_points))
        cor_aure_tenant_ent = -sum((c / cor_aure_tenant_tot) * math.log2(c / cor_aure_tenant_tot) for c in cor_aure_tenant_hist if c > 0)
        return {
            "entity": "TenantContext",
            "bins": cor_aure_tenant_hist,
            "entropy": round(cor_aure_tenant_ent, 4),
        }

    def filter_tenant_context_above_aure(self, min_latency_ms: float = 19.5) -> List[CoreAuditRecorderTenantContextRecord]:
        """Return TenantContext records in audit_recorder where latency_ms_aure >= threshold."""
        return [r for r in self._cor_aure_tenant_registry.values() if r.latency_ms_aure >= min_latency_ms]

    def export_tenant_context_snapshot_aure(self) -> str:
        """Serialize TenantContext audit_recorder registry state as JSON snapshot."""
        cor_aure_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_aure_stage,
                "latency_ms": r.latency_ms_aure,
                "score": r.compute_tenant_context_score_aure(),
            }
            for r in self._cor_aure_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "audit_recorder", "entity": "TenantContext", "rows": cor_aure_tenant_rows}, indent=2)

@dataclass
class CoreAuditRecorderBaseEntityRecord:
    """Cryptographic Audit Recorder record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_aure_stage: str = "DEGRADED"
    uptime_pct_aure: float = 5.0
    cor_aure_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "aure", "base_entity"])
    cor_aure_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_aure(self, weight: float = 1.38) -> float:
        """Evaluate aure weighted uptime_pct score for BaseEntity."""
        cor_aure_base_e_raw = (self.uptime_pct_aure * weight) + 3.0
        cor_aure_base_e_clamped = max(2.0, min(87.0, cor_aure_base_e_raw))
        return round(cor_aure_base_e_clamped, 4)

    def validate_base_entity_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity audit_recorder invariants and uptime_pct bounds [2.0, 87.0]."""
        cor_aure_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_aure_base_e_issues.append("COR-aure-03: missing base_entity_id")
        if self.uptime_pct_aure < 2.0 or self.uptime_pct_aure > 87.0:
            cor_aure_base_e_issues.append(f"COR-aure-03: uptime_pct={self.uptime_pct_aure} outside [2.0, 87.0]")
        if self.core_aure_stage not in COR_AUDIT_RECORDER_STATES:
            cor_aure_base_e_issues.append(f"COR-aure-03: invalid stage {self.core_aure_stage}")
        return len(cor_aure_base_e_issues) == 0, cor_aure_base_e_issues


class CoreAuditRecorderBaseEntityProcessor:
    """Cryptographic Audit Recorder processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 87
    COR_BASE_ENTITY_FACTOR = 1.38

    def __init__(self):
        self._cor_aure_base_e_registry: Dict[str, CoreAuditRecorderBaseEntityRecord] = {}
        self._cor_aure_base_e_audit: List[str] = []

    def upsert_base_entity_aure(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreAuditRecorderBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in audit_recorder."""
        cor_aure_base_e_rec = CoreAuditRecorderBaseEntityRecord(
            base_entity_id=rec_id,
            core_aure_stage=stage,
            uptime_pct_aure=float(value),
        )
        self._cor_aure_base_e_registry[rec_id] = cor_aure_base_e_rec
        self._cor_aure_base_e_audit.append(f"COR:aure:BaseEntity:{rec_id}={value:.2f}")
        return cor_aure_base_e_rec

    def evaluate_base_entity_cohort(self, cor_aure_base_e_samples: List[float]) -> Dict[str, Any]:
        """Compute BaseEntity cohort dispersion and z-score outlier count."""
        if not cor_aure_base_e_samples:
            return {"entity": "BaseEntity", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        cor_aure_base_e_scaled = [round((v * self.COR_BASE_ENTITY_FACTOR) + 3.0, 4) for v in cor_aure_base_e_samples]
        cor_aure_base_e_n = len(cor_aure_base_e_scaled)
        cor_aure_base_e_mean = sum(cor_aure_base_e_scaled) / float(cor_aure_base_e_n)
        cor_aure_base_e_var = sum((x - cor_aure_base_e_mean) ** 2 for x in cor_aure_base_e_scaled) / float(cor_aure_base_e_n)
        cor_aure_base_e_std = math.sqrt(cor_aure_base_e_var) or 1e-6
        cor_aure_base_e_outliers = sum(1 for x in cor_aure_base_e_scaled if abs(x - cor_aure_base_e_mean) > 2.0 * cor_aure_base_e_std)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "count": cor_aure_base_e_n,
            "mean": round(cor_aure_base_e_mean, 4),
            "std_dev": round(cor_aure_base_e_std, 4),
            "outliers": cor_aure_base_e_outliers,
        }

    def filter_base_entity_above_aure(self, min_uptime_pct: float = 9.0) -> List[CoreAuditRecorderBaseEntityRecord]:
        """Return BaseEntity records in audit_recorder where uptime_pct_aure >= threshold."""
        return [r for r in self._cor_aure_base_e_registry.values() if r.uptime_pct_aure >= min_uptime_pct]

    def export_base_entity_snapshot_aure(self) -> str:
        """Serialize BaseEntity audit_recorder registry state as JSON snapshot."""
        cor_aure_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_aure_stage,
                "uptime_pct": r.uptime_pct_aure,
                "score": r.compute_base_entity_score_aure(),
            }
            for r in self._cor_aure_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "audit_recorder", "entity": "BaseEntity", "rows": cor_aure_base_e_rows}, indent=2)

@dataclass
class CoreAuditRecorderMiddlewareHookRecord:
    """Cryptographic Audit Recorder record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_aure_stage: str = "DRAINING"
    error_rate_aure: float = 16.6
    cor_aure_middle_tags: List[str] = field(default_factory=lambda: ["COR", "aure", "middleware_hook"])
    cor_aure_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_aure(self, weight: float = 1.55) -> float:
        """Evaluate aure weighted error_rate score for MiddlewareHook."""
        cor_aure_middle_raw = (self.error_rate_aure * weight) + 3.6
        cor_aure_middle_clamped = max(13.0, min(116.0, cor_aure_middle_raw))
        return round(cor_aure_middle_clamped, 4)

    def validate_middleware_hook_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook audit_recorder invariants and error_rate bounds [13.0, 116.0]."""
        cor_aure_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_aure_middle_issues.append("COR-aure-04: missing middleware_hook_id")
        if self.error_rate_aure < 13.0 or self.error_rate_aure > 116.0:
            cor_aure_middle_issues.append(f"COR-aure-04: error_rate={self.error_rate_aure} outside [13.0, 116.0]")
        if self.core_aure_stage not in COR_AUDIT_RECORDER_STATES:
            cor_aure_middle_issues.append(f"COR-aure-04: invalid stage {self.core_aure_stage}")
        return len(cor_aure_middle_issues) == 0, cor_aure_middle_issues


class CoreAuditRecorderMiddlewareHookProcessor:
    """Cryptographic Audit Recorder processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 116
    COR_MIDDLEWARE_HOOK_FACTOR = 1.55

    def __init__(self):
        self._cor_aure_middle_registry: Dict[str, CoreAuditRecorderMiddlewareHookRecord] = {}
        self._cor_aure_middle_audit: List[str] = []

    def upsert_middleware_hook_aure(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreAuditRecorderMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in audit_recorder."""
        cor_aure_middle_rec = CoreAuditRecorderMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_aure_stage=stage,
            error_rate_aure=float(value),
        )
        self._cor_aure_middle_registry[rec_id] = cor_aure_middle_rec
        self._cor_aure_middle_audit.append(f"COR:aure:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_aure_middle_rec

    def smooth_middleware_hook_series(self, cor_aure_middle_series: List[float], alpha: float = 0.27) -> Dict[str, Any]:
        """Apply exponential smoothing over MiddlewareHook error_rate time series."""
        if not cor_aure_middle_series:
            return {"entity": "MiddlewareHook", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        cor_aure_middle_ema = cor_aure_middle_series[0] * self.COR_MIDDLEWARE_HOOK_FACTOR
        cor_aure_middle_prev = cor_aure_middle_ema
        for cor_aure_middle_pt in cor_aure_middle_series[1:]:
            cor_aure_middle_prev = cor_aure_middle_ema
            cor_aure_middle_adj = (cor_aure_middle_pt * self.COR_MIDDLEWARE_HOOK_FACTOR) + 3.6
            cor_aure_middle_ema = (alpha * cor_aure_middle_adj) + ((1.0 - alpha) * cor_aure_middle_ema)
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "ema": round(cor_aure_middle_ema, 4),
            "slope": round(cor_aure_middle_ema - cor_aure_middle_prev, 4),
        }

    def filter_middleware_hook_above_aure(self, min_error_rate: float = 23.5) -> List[CoreAuditRecorderMiddlewareHookRecord]:
        """Return MiddlewareHook records in audit_recorder where error_rate_aure >= threshold."""
        return [r for r in self._cor_aure_middle_registry.values() if r.error_rate_aure >= min_error_rate]

    def export_middleware_hook_snapshot_aure(self) -> str:
        """Serialize MiddlewareHook audit_recorder registry state as JSON snapshot."""
        cor_aure_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_aure_stage,
                "error_rate": r.error_rate_aure,
                "score": r.compute_middleware_hook_score_aure(),
            }
            for r in self._cor_aure_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "audit_recorder", "entity": "MiddlewareHook", "rows": cor_aure_middle_rows}, indent=2)

@dataclass
class CoreAuditRecorderSecurityTokenRecord:
    """Cryptographic Audit Recorder record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_aure_stage: str = "BOOTED"
    pool_util_aure: float = 28.2
    cor_aure_securi_tags: List[str] = field(default_factory=lambda: ["COR", "aure", "security_token"])
    cor_aure_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_aure(self, weight: float = 1.72) -> float:
        """Evaluate aure weighted pool_util score for SecurityToken."""
        cor_aure_securi_raw = (self.pool_util_aure * weight) + 4.2
        cor_aure_securi_clamped = max(24.0, min(145.0, cor_aure_securi_raw))
        return round(cor_aure_securi_clamped, 4)

    def validate_security_token_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken audit_recorder invariants and pool_util bounds [24.0, 145.0]."""
        cor_aure_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_aure_securi_issues.append("COR-aure-05: missing security_token_id")
        if self.pool_util_aure < 24.0 or self.pool_util_aure > 145.0:
            cor_aure_securi_issues.append(f"COR-aure-05: pool_util={self.pool_util_aure} outside [24.0, 145.0]")
        if self.core_aure_stage not in COR_AUDIT_RECORDER_STATES:
            cor_aure_securi_issues.append(f"COR-aure-05: invalid stage {self.core_aure_stage}")
        return len(cor_aure_securi_issues) == 0, cor_aure_securi_issues


class CoreAuditRecorderSecurityTokenProcessor:
    """Cryptographic Audit Recorder processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 145
    COR_SECURITY_TOKEN_FACTOR = 1.72

    def __init__(self):
        self._cor_aure_securi_registry: Dict[str, CoreAuditRecorderSecurityTokenRecord] = {}
        self._cor_aure_securi_audit: List[str] = []

    def upsert_security_token_aure(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreAuditRecorderSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in audit_recorder."""
        cor_aure_securi_rec = CoreAuditRecorderSecurityTokenRecord(
            security_token_id=rec_id,
            core_aure_stage=stage,
            pool_util_aure=float(value),
        )
        self._cor_aure_securi_registry[rec_id] = cor_aure_securi_rec
        self._cor_aure_securi_audit.append(f"COR:aure:SecurityToken:{rec_id}={value:.2f}")
        return cor_aure_securi_rec

    def quantiles_security_token_band(self, cor_aure_securi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SecurityToken pool_util."""
        if not cor_aure_securi_values:
            return {"entity": "SecurityToken", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_aure_securi_sorted = sorted(round(v * self.COR_SECURITY_TOKEN_FACTOR + 4.2, 4) for v in cor_aure_securi_values)
        cor_aure_securi_k = len(cor_aure_securi_sorted) - 1
        cor_aure_securi_p25 = cor_aure_securi_sorted[int(0.25 * cor_aure_securi_k)]
        cor_aure_securi_p50 = cor_aure_securi_sorted[int(0.50 * cor_aure_securi_k)]
        cor_aure_securi_p90 = cor_aure_securi_sorted[int(0.90 * cor_aure_securi_k)]
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "p25": cor_aure_securi_p25,
            "p50": cor_aure_securi_p50,
            "p90": cor_aure_securi_p90,
        }

    def filter_security_token_above_aure(self, min_pool_util: float = 38.0) -> List[CoreAuditRecorderSecurityTokenRecord]:
        """Return SecurityToken records in audit_recorder where pool_util_aure >= threshold."""
        return [r for r in self._cor_aure_securi_registry.values() if r.pool_util_aure >= min_pool_util]

    def export_security_token_snapshot_aure(self) -> str:
        """Serialize SecurityToken audit_recorder registry state as JSON snapshot."""
        cor_aure_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_aure_stage,
                "pool_util": r.pool_util_aure,
                "score": r.compute_security_token_score_aure(),
            }
            for r in self._cor_aure_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "audit_recorder", "entity": "SecurityToken", "rows": cor_aure_securi_rows}, indent=2)

@dataclass
class CoreAuditRecorderHealthProbeRecord:
    """Cryptographic Audit Recorder record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_aure_stage: str = "READY"
    latency_ms_aure: float = 10.1
    cor_aure_health_tags: List[str] = field(default_factory=lambda: ["COR", "aure", "health_probe"])
    cor_aure_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_aure(self, weight: float = 1.04) -> float:
        """Evaluate aure weighted latency_ms score for HealthProbe."""
        cor_aure_health_raw = (self.latency_ms_aure * weight) + 0.1
        cor_aure_health_clamped = max(10.0, min(174.0, cor_aure_health_raw))
        return round(cor_aure_health_clamped, 4)

    def validate_health_probe_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe audit_recorder invariants and latency_ms bounds [10.0, 174.0]."""
        cor_aure_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_aure_health_issues.append("COR-aure-06: missing health_probe_id")
        if self.latency_ms_aure < 10.0 or self.latency_ms_aure > 174.0:
            cor_aure_health_issues.append(f"COR-aure-06: latency_ms={self.latency_ms_aure} outside [10.0, 174.0]")
        if self.core_aure_stage not in COR_AUDIT_RECORDER_STATES:
            cor_aure_health_issues.append(f"COR-aure-06: invalid stage {self.core_aure_stage}")
        return len(cor_aure_health_issues) == 0, cor_aure_health_issues


class CoreAuditRecorderHealthProbeProcessor:
    """Cryptographic Audit Recorder processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 174
    COR_HEALTH_PROBE_FACTOR = 1.04

    def __init__(self):
        self._cor_aure_health_registry: Dict[str, CoreAuditRecorderHealthProbeRecord] = {}
        self._cor_aure_health_audit: List[str] = []

    def upsert_health_probe_aure(self, rec_id: str, value: float, stage: str = "READY") -> CoreAuditRecorderHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in audit_recorder."""
        cor_aure_health_rec = CoreAuditRecorderHealthProbeRecord(
            health_probe_id=rec_id,
            core_aure_stage=stage,
            latency_ms_aure=float(value),
        )
        self._cor_aure_health_registry[rec_id] = cor_aure_health_rec
        self._cor_aure_health_audit.append(f"COR:aure:HealthProbe:{rec_id}={value:.2f}")
        return cor_aure_health_rec

    def audit_health_probe_drift(self, cor_aure_health_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HealthProbe threshold drift and integrity digest."""
        cor_aure_health_breaches = [x for x in cor_aure_health_obs if x < 10.0 or x > 174.0]
        cor_aure_health_digest_src = f"COR:aure:HealthProbe:{len(cor_aure_health_obs)}:{len(cor_aure_health_breaches)}"
        cor_aure_health_digest = hashlib.sha256(cor_aure_health_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_aure_health_ratio = round(len(cor_aure_health_breaches) / float(len(cor_aure_health_obs)), 4) if cor_aure_health_obs else 0.0
        return {
            "entity": "HealthProbe",
            "total": len(cor_aure_health_obs),
            "breaches": len(cor_aure_health_breaches),
            "breach_ratio": cor_aure_health_ratio,
            "digest": cor_aure_health_digest,
        }

    def filter_health_probe_above_aure(self, min_latency_ms: float = 27.5) -> List[CoreAuditRecorderHealthProbeRecord]:
        """Return HealthProbe records in audit_recorder where latency_ms_aure >= threshold."""
        return [r for r in self._cor_aure_health_registry.values() if r.latency_ms_aure >= min_latency_ms]

    def export_health_probe_snapshot_aure(self) -> str:
        """Serialize HealthProbe audit_recorder registry state as JSON snapshot."""
        cor_aure_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_aure_stage,
                "latency_ms": r.latency_ms_aure,
                "score": r.compute_health_probe_score_aure(),
            }
            for r in self._cor_aure_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "audit_recorder", "entity": "HealthProbe", "rows": cor_aure_health_rows}, indent=2)
