"""Enterprise LMS Lti: Cryptographic Audit Recorder.

Domain Code: LTI | Module: lti.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_AUDIT_RECORDER_VERSION = "2.6.5"
LTI_AUDIT_RECORDER_SEED = 285
LTI_AUDIT_RECORDER_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_AUDIT_RECORDER_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiAuditRecorderDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.6
    lineitem_max: float = 1.75
    launch_latency: float = 25.0
    key_age_days: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_audit_recorder_285"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_lti_map(self) -> Dict[str, Any]:
        """Convert ToolDeployment descriptor to canonical dictionary."""
        return {
            "lti_uid": self.lti_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "token_skew": self.token_skew,
            "lineitem_max": self.lineitem_max,
            "launch_latency": self.launch_latency,
            "key_age_days": self.key_age_days,
            "signature": self.signature_lti(),
        }

class LtiAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Lti (LTI)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"lti_audit_recorder_285_genesis").hexdigest()
        self._lti_blocks: List[Dict[str, Any]] = []

    def append_tool_deployment_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable ToolDeployment audit block linked to previous SHA-256 digest."""
        prev = self._lti_blocks[-1]["block_hash"] if self._lti_blocks else self._genesis
        seq = len(self._lti_blocks) + 1
        body = {
            "seq": seq,
            "domain": "lti",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._lti_blocks.append(body)
        return body

    def verify_jwks_keyring_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full JwksKeyring ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._lti_blocks):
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
class LtiAuditRecorderToolDeploymentRecord:
    """Cryptographic Audit Recorder record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_aure_stage: str = "REGISTERED"
    token_skew_aure: float = 11.9
    lti_aure_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "aure", "tool_deployment"])
    lti_aure_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_aure(self, weight: float = 1.3) -> float:
        """Evaluate aure weighted token_skew score for ToolDeployment."""
        lti_aure_tool_d_raw = (self.token_skew_aure * weight) + 0.9
        lti_aure_tool_d_clamped = max(11.0, min(185.0, lti_aure_tool_d_raw))
        return round(lti_aure_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment audit_recorder invariants and token_skew bounds [11.0, 185.0]."""
        lti_aure_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_aure_tool_d_issues.append("LTI-aure-01: missing tool_deployment_id")
        if self.token_skew_aure < 11.0 or self.token_skew_aure > 185.0:
            lti_aure_tool_d_issues.append(f"LTI-aure-01: token_skew={self.token_skew_aure} outside [11.0, 185.0]")
        if self.lti_aure_stage not in LTI_AUDIT_RECORDER_STATES:
            lti_aure_tool_d_issues.append(f"LTI-aure-01: invalid stage {self.lti_aure_stage}")
        return len(lti_aure_tool_d_issues) == 0, lti_aure_tool_d_issues


class LtiAuditRecorderToolDeploymentProcessor:
    """Cryptographic Audit Recorder processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 185
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.3

    def __init__(self):
        self._lti_aure_tool_d_registry: Dict[str, LtiAuditRecorderToolDeploymentRecord] = {}
        self._lti_aure_tool_d_audit: List[str] = []

    def upsert_tool_deployment_aure(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiAuditRecorderToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in audit_recorder."""
        lti_aure_tool_d_rec = LtiAuditRecorderToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_aure_stage=stage,
            token_skew_aure=float(value),
        )
        self._lti_aure_tool_d_registry[rec_id] = lti_aure_tool_d_rec
        self._lti_aure_tool_d_audit.append(f"LTI:aure:ToolDeployment:{rec_id}={value:.2f}")
        return lti_aure_tool_d_rec

    def audit_tool_deployment_drift(self, lti_aure_tool_d_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ToolDeployment threshold drift and integrity digest."""
        lti_aure_tool_d_breaches = [x for x in lti_aure_tool_d_obs if x < 11.0 or x > 185.0]
        lti_aure_tool_d_digest_src = f"LTI:aure:ToolDeployment:{len(lti_aure_tool_d_obs)}:{len(lti_aure_tool_d_breaches)}"
        lti_aure_tool_d_digest = hashlib.sha256(lti_aure_tool_d_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_aure_tool_d_ratio = round(len(lti_aure_tool_d_breaches) / float(len(lti_aure_tool_d_obs)), 4) if lti_aure_tool_d_obs else 0.0
        return {
            "entity": "ToolDeployment",
            "total": len(lti_aure_tool_d_obs),
            "breaches": len(lti_aure_tool_d_breaches),
            "breach_ratio": lti_aure_tool_d_ratio,
            "digest": lti_aure_tool_d_digest,
        }

    def filter_tool_deployment_above_aure(self, min_token_skew: float = 11.0) -> List[LtiAuditRecorderToolDeploymentRecord]:
        """Return ToolDeployment records in audit_recorder where token_skew_aure >= threshold."""
        return [r for r in self._lti_aure_tool_d_registry.values() if r.token_skew_aure >= min_token_skew]

    def export_tool_deployment_snapshot_aure(self) -> str:
        """Serialize ToolDeployment audit_recorder registry state as JSON snapshot."""
        lti_aure_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_aure_stage,
                "token_skew": r.token_skew_aure,
                "score": r.compute_tool_deployment_score_aure(),
            }
            for r in self._lti_aure_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "audit_recorder", "entity": "ToolDeployment", "rows": lti_aure_tool_d_rows}, indent=2)

@dataclass
class LtiAuditRecorderJwksKeyringRecord:
    """Cryptographic Audit Recorder record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_aure_stage: str = "LAUNCHED"
    lineitem_max_aure: float = 23.2
    lti_aure_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "aure", "jwks_keyring"])
    lti_aure_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_aure(self, weight: float = 1.47) -> float:
        """Evaluate aure weighted lineitem_max score for JwksKeyring."""
        lti_aure_jwks_k_raw = (self.lineitem_max_aure * weight) + 1.2
        lti_aure_jwks_k_clamped = max(22.0, min(64.0, lti_aure_jwks_k_raw))
        return round(lti_aure_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring audit_recorder invariants and lineitem_max bounds [22.0, 64.0]."""
        lti_aure_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_aure_jwks_k_issues.append("LTI-aure-02: missing jwks_keyring_id")
        if self.lineitem_max_aure < 22.0 or self.lineitem_max_aure > 64.0:
            lti_aure_jwks_k_issues.append(f"LTI-aure-02: lineitem_max={self.lineitem_max_aure} outside [22.0, 64.0]")
        if self.lti_aure_stage not in LTI_AUDIT_RECORDER_STATES:
            lti_aure_jwks_k_issues.append(f"LTI-aure-02: invalid stage {self.lti_aure_stage}")
        return len(lti_aure_jwks_k_issues) == 0, lti_aure_jwks_k_issues


class LtiAuditRecorderJwksKeyringProcessor:
    """Cryptographic Audit Recorder processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 64
    LTI_JWKS_KEYRING_FACTOR = 1.47

    def __init__(self):
        self._lti_aure_jwks_k_registry: Dict[str, LtiAuditRecorderJwksKeyringRecord] = {}
        self._lti_aure_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_aure(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiAuditRecorderJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in audit_recorder."""
        lti_aure_jwks_k_rec = LtiAuditRecorderJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_aure_stage=stage,
            lineitem_max_aure=float(value),
        )
        self._lti_aure_jwks_k_registry[rec_id] = lti_aure_jwks_k_rec
        self._lti_aure_jwks_k_audit.append(f"LTI:aure:JwksKeyring:{rec_id}={value:.2f}")
        return lti_aure_jwks_k_rec

    def entropy_jwks_keyring_buckets(self, lti_aure_jwks_k_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for JwksKeyring."""
        if not lti_aure_jwks_k_points:
            return {"entity": "JwksKeyring", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        lti_aure_jwks_k_lo, lti_aure_jwks_k_hi = min(lti_aure_jwks_k_points), max(lti_aure_jwks_k_points)
        lti_aure_jwks_k_span = (lti_aure_jwks_k_hi - lti_aure_jwks_k_lo) or 1.0
        lti_aure_jwks_k_hist = [0] * bins
        for lti_aure_jwks_k_p in lti_aure_jwks_k_points:
            lti_aure_jwks_k_bi = min(bins - 1, int(((lti_aure_jwks_k_p - lti_aure_jwks_k_lo) / lti_aure_jwks_k_span) * bins))
            lti_aure_jwks_k_hist[lti_aure_jwks_k_bi] += 1
        lti_aure_jwks_k_tot = float(len(lti_aure_jwks_k_points))
        lti_aure_jwks_k_ent = -sum((c / lti_aure_jwks_k_tot) * math.log2(c / lti_aure_jwks_k_tot) for c in lti_aure_jwks_k_hist if c > 0)
        return {
            "entity": "JwksKeyring",
            "bins": lti_aure_jwks_k_hist,
            "entropy": round(lti_aure_jwks_k_ent, 4),
        }

    def filter_jwks_keyring_above_aure(self, min_lineitem_max: float = 25.5) -> List[LtiAuditRecorderJwksKeyringRecord]:
        """Return JwksKeyring records in audit_recorder where lineitem_max_aure >= threshold."""
        return [r for r in self._lti_aure_jwks_k_registry.values() if r.lineitem_max_aure >= min_lineitem_max]

    def export_jwks_keyring_snapshot_aure(self) -> str:
        """Serialize JwksKeyring audit_recorder registry state as JSON snapshot."""
        lti_aure_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_aure_stage,
                "lineitem_max": r.lineitem_max_aure,
                "score": r.compute_jwks_keyring_score_aure(),
            }
            for r in self._lti_aure_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "audit_recorder", "entity": "JwksKeyring", "rows": lti_aure_jwks_k_rows}, indent=2)

@dataclass
class LtiAuditRecorderDeepLinkItemRecord:
    """Cryptographic Audit Recorder record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_aure_stage: str = "LINKED"
    launch_latency_aure: float = 9.5
    lti_aure_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "aure", "deep_link_item"])
    lti_aure_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_aure(self, weight: float = 1.64) -> float:
        """Evaluate aure weighted launch_latency score for DeepLinkItem."""
        lti_aure_deep_l_raw = (self.launch_latency_aure * weight) + 1.5
        lti_aure_deep_l_clamped = max(8.0, min(93.0, lti_aure_deep_l_raw))
        return round(lti_aure_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem audit_recorder invariants and launch_latency bounds [8.0, 93.0]."""
        lti_aure_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_aure_deep_l_issues.append("LTI-aure-03: missing deep_link_item_id")
        if self.launch_latency_aure < 8.0 or self.launch_latency_aure > 93.0:
            lti_aure_deep_l_issues.append(f"LTI-aure-03: launch_latency={self.launch_latency_aure} outside [8.0, 93.0]")
        if self.lti_aure_stage not in LTI_AUDIT_RECORDER_STATES:
            lti_aure_deep_l_issues.append(f"LTI-aure-03: invalid stage {self.lti_aure_stage}")
        return len(lti_aure_deep_l_issues) == 0, lti_aure_deep_l_issues


class LtiAuditRecorderDeepLinkItemProcessor:
    """Cryptographic Audit Recorder processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 93
    LTI_DEEP_LINK_ITEM_FACTOR = 1.64

    def __init__(self):
        self._lti_aure_deep_l_registry: Dict[str, LtiAuditRecorderDeepLinkItemRecord] = {}
        self._lti_aure_deep_l_audit: List[str] = []

    def upsert_deep_link_item_aure(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiAuditRecorderDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in audit_recorder."""
        lti_aure_deep_l_rec = LtiAuditRecorderDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_aure_stage=stage,
            launch_latency_aure=float(value),
        )
        self._lti_aure_deep_l_registry[rec_id] = lti_aure_deep_l_rec
        self._lti_aure_deep_l_audit.append(f"LTI:aure:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_aure_deep_l_rec

    def evaluate_deep_link_item_cohort(self, lti_aure_deep_l_samples: List[float]) -> Dict[str, Any]:
        """Compute DeepLinkItem cohort dispersion and z-score outlier count."""
        if not lti_aure_deep_l_samples:
            return {"entity": "DeepLinkItem", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        lti_aure_deep_l_scaled = [round((v * self.LTI_DEEP_LINK_ITEM_FACTOR) + 1.5, 4) for v in lti_aure_deep_l_samples]
        lti_aure_deep_l_n = len(lti_aure_deep_l_scaled)
        lti_aure_deep_l_mean = sum(lti_aure_deep_l_scaled) / float(lti_aure_deep_l_n)
        lti_aure_deep_l_var = sum((x - lti_aure_deep_l_mean) ** 2 for x in lti_aure_deep_l_scaled) / float(lti_aure_deep_l_n)
        lti_aure_deep_l_std = math.sqrt(lti_aure_deep_l_var) or 1e-6
        lti_aure_deep_l_outliers = sum(1 for x in lti_aure_deep_l_scaled if abs(x - lti_aure_deep_l_mean) > 2.0 * lti_aure_deep_l_std)
        return {
            "entity": "DeepLinkItem",
            "metric": "launch_latency",
            "count": lti_aure_deep_l_n,
            "mean": round(lti_aure_deep_l_mean, 4),
            "std_dev": round(lti_aure_deep_l_std, 4),
            "outliers": lti_aure_deep_l_outliers,
        }

    def filter_deep_link_item_above_aure(self, min_launch_latency: float = 15.0) -> List[LtiAuditRecorderDeepLinkItemRecord]:
        """Return DeepLinkItem records in audit_recorder where launch_latency_aure >= threshold."""
        return [r for r in self._lti_aure_deep_l_registry.values() if r.launch_latency_aure >= min_launch_latency]

    def export_deep_link_item_snapshot_aure(self) -> str:
        """Serialize DeepLinkItem audit_recorder registry state as JSON snapshot."""
        lti_aure_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_aure_stage,
                "launch_latency": r.launch_latency_aure,
                "score": r.compute_deep_link_item_score_aure(),
            }
            for r in self._lti_aure_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "audit_recorder", "entity": "DeepLinkItem", "rows": lti_aure_deep_l_rows}, indent=2)

@dataclass
class LtiAuditRecorderAgsLineItemRecord:
    """Cryptographic Audit Recorder record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_aure_stage: str = "SYNCED"
    key_age_days_aure: float = 20.8
    lti_aure_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "aure", "ags_line_item"])
    lti_aure_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_aure(self, weight: float = 1.81) -> float:
        """Evaluate aure weighted key_age_days score for AgsLineItem."""
        lti_aure_ags_li_raw = (self.key_age_days_aure * weight) + 1.8
        lti_aure_ags_li_clamped = max(19.0, min(122.0, lti_aure_ags_li_raw))
        return round(lti_aure_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem audit_recorder invariants and key_age_days bounds [19.0, 122.0]."""
        lti_aure_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_aure_ags_li_issues.append("LTI-aure-04: missing ags_line_item_id")
        if self.key_age_days_aure < 19.0 or self.key_age_days_aure > 122.0:
            lti_aure_ags_li_issues.append(f"LTI-aure-04: key_age_days={self.key_age_days_aure} outside [19.0, 122.0]")
        if self.lti_aure_stage not in LTI_AUDIT_RECORDER_STATES:
            lti_aure_ags_li_issues.append(f"LTI-aure-04: invalid stage {self.lti_aure_stage}")
        return len(lti_aure_ags_li_issues) == 0, lti_aure_ags_li_issues


class LtiAuditRecorderAgsLineItemProcessor:
    """Cryptographic Audit Recorder processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 122
    LTI_AGS_LINE_ITEM_FACTOR = 1.81

    def __init__(self):
        self._lti_aure_ags_li_registry: Dict[str, LtiAuditRecorderAgsLineItemRecord] = {}
        self._lti_aure_ags_li_audit: List[str] = []

    def upsert_ags_line_item_aure(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiAuditRecorderAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in audit_recorder."""
        lti_aure_ags_li_rec = LtiAuditRecorderAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_aure_stage=stage,
            key_age_days_aure=float(value),
        )
        self._lti_aure_ags_li_registry[rec_id] = lti_aure_ags_li_rec
        self._lti_aure_ags_li_audit.append(f"LTI:aure:AgsLineItem:{rec_id}={value:.2f}")
        return lti_aure_ags_li_rec

    def smooth_ags_line_item_series(self, lti_aure_ags_li_series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over AgsLineItem key_age_days time series."""
        if not lti_aure_ags_li_series:
            return {"entity": "AgsLineItem", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        lti_aure_ags_li_ema = lti_aure_ags_li_series[0] * self.LTI_AGS_LINE_ITEM_FACTOR
        lti_aure_ags_li_prev = lti_aure_ags_li_ema
        for lti_aure_ags_li_pt in lti_aure_ags_li_series[1:]:
            lti_aure_ags_li_prev = lti_aure_ags_li_ema
            lti_aure_ags_li_adj = (lti_aure_ags_li_pt * self.LTI_AGS_LINE_ITEM_FACTOR) + 1.8
            lti_aure_ags_li_ema = (alpha * lti_aure_ags_li_adj) + ((1.0 - alpha) * lti_aure_ags_li_ema)
        return {
            "entity": "AgsLineItem",
            "metric": "key_age_days",
            "ema": round(lti_aure_ags_li_ema, 4),
            "slope": round(lti_aure_ags_li_ema - lti_aure_ags_li_prev, 4),
        }

    def filter_ags_line_item_above_aure(self, min_key_age_days: float = 29.5) -> List[LtiAuditRecorderAgsLineItemRecord]:
        """Return AgsLineItem records in audit_recorder where key_age_days_aure >= threshold."""
        return [r for r in self._lti_aure_ags_li_registry.values() if r.key_age_days_aure >= min_key_age_days]

    def export_ags_line_item_snapshot_aure(self) -> str:
        """Serialize AgsLineItem audit_recorder registry state as JSON snapshot."""
        lti_aure_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_aure_stage,
                "key_age_days": r.key_age_days_aure,
                "score": r.compute_ags_line_item_score_aure(),
            }
            for r in self._lti_aure_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "audit_recorder", "entity": "AgsLineItem", "rows": lti_aure_ags_li_rows}, indent=2)

@dataclass
class LtiAuditRecorderNonceRegistryRecord:
    """Cryptographic Audit Recorder record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_aure_stage: str = "REGISTERED"
    token_skew_aure: float = 7.1
    lti_aure_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "aure", "nonce_registry"])
    lti_aure_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_aure(self, weight: float = 1.13) -> float:
        """Evaluate aure weighted token_skew score for NonceRegistry."""
        lti_aure_nonce__raw = (self.token_skew_aure * weight) + 2.1
        lti_aure_nonce__clamped = max(5.0, min(151.0, lti_aure_nonce__raw))
        return round(lti_aure_nonce__clamped, 4)

    def validate_nonce_registry_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry audit_recorder invariants and token_skew bounds [5.0, 151.0]."""
        lti_aure_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_aure_nonce__issues.append("LTI-aure-05: missing nonce_registry_id")
        if self.token_skew_aure < 5.0 or self.token_skew_aure > 151.0:
            lti_aure_nonce__issues.append(f"LTI-aure-05: token_skew={self.token_skew_aure} outside [5.0, 151.0]")
        if self.lti_aure_stage not in LTI_AUDIT_RECORDER_STATES:
            lti_aure_nonce__issues.append(f"LTI-aure-05: invalid stage {self.lti_aure_stage}")
        return len(lti_aure_nonce__issues) == 0, lti_aure_nonce__issues


class LtiAuditRecorderNonceRegistryProcessor:
    """Cryptographic Audit Recorder processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 151
    LTI_NONCE_REGISTRY_FACTOR = 1.13

    def __init__(self):
        self._lti_aure_nonce__registry: Dict[str, LtiAuditRecorderNonceRegistryRecord] = {}
        self._lti_aure_nonce__audit: List[str] = []

    def upsert_nonce_registry_aure(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiAuditRecorderNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in audit_recorder."""
        lti_aure_nonce__rec = LtiAuditRecorderNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_aure_stage=stage,
            token_skew_aure=float(value),
        )
        self._lti_aure_nonce__registry[rec_id] = lti_aure_nonce__rec
        self._lti_aure_nonce__audit.append(f"LTI:aure:NonceRegistry:{rec_id}={value:.2f}")
        return lti_aure_nonce__rec

    def quantiles_nonce_registry_band(self, lti_aure_nonce__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for NonceRegistry token_skew."""
        if not lti_aure_nonce__values:
            return {"entity": "NonceRegistry", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_aure_nonce__sorted = sorted(round(v * self.LTI_NONCE_REGISTRY_FACTOR + 2.1, 4) for v in lti_aure_nonce__values)
        lti_aure_nonce__k = len(lti_aure_nonce__sorted) - 1
        lti_aure_nonce__p25 = lti_aure_nonce__sorted[int(0.25 * lti_aure_nonce__k)]
        lti_aure_nonce__p50 = lti_aure_nonce__sorted[int(0.50 * lti_aure_nonce__k)]
        lti_aure_nonce__p90 = lti_aure_nonce__sorted[int(0.90 * lti_aure_nonce__k)]
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "p25": lti_aure_nonce__p25,
            "p50": lti_aure_nonce__p50,
            "p90": lti_aure_nonce__p90,
        }

    def filter_nonce_registry_above_aure(self, min_token_skew: float = 19.0) -> List[LtiAuditRecorderNonceRegistryRecord]:
        """Return NonceRegistry records in audit_recorder where token_skew_aure >= threshold."""
        return [r for r in self._lti_aure_nonce__registry.values() if r.token_skew_aure >= min_token_skew]

    def export_nonce_registry_snapshot_aure(self) -> str:
        """Serialize NonceRegistry audit_recorder registry state as JSON snapshot."""
        lti_aure_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_aure_stage,
                "token_skew": r.token_skew_aure,
                "score": r.compute_nonce_registry_score_aure(),
            }
            for r in self._lti_aure_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "audit_recorder", "entity": "NonceRegistry", "rows": lti_aure_nonce__rows}, indent=2)

@dataclass
class LtiAuditRecorderLaunchClaimRecord:
    """Cryptographic Audit Recorder record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_aure_stage: str = "LAUNCHED"
    lineitem_max_aure: float = 18.4
    lti_aure_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "aure", "launch_claim"])
    lti_aure_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_aure(self, weight: float = 1.3) -> float:
        """Evaluate aure weighted lineitem_max score for LaunchClaim."""
        lti_aure_launch_raw = (self.lineitem_max_aure * weight) + 2.4
        lti_aure_launch_clamped = max(16.0, min(180.0, lti_aure_launch_raw))
        return round(lti_aure_launch_clamped, 4)

    def validate_launch_claim_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim audit_recorder invariants and lineitem_max bounds [16.0, 180.0]."""
        lti_aure_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_aure_launch_issues.append("LTI-aure-06: missing launch_claim_id")
        if self.lineitem_max_aure < 16.0 or self.lineitem_max_aure > 180.0:
            lti_aure_launch_issues.append(f"LTI-aure-06: lineitem_max={self.lineitem_max_aure} outside [16.0, 180.0]")
        if self.lti_aure_stage not in LTI_AUDIT_RECORDER_STATES:
            lti_aure_launch_issues.append(f"LTI-aure-06: invalid stage {self.lti_aure_stage}")
        return len(lti_aure_launch_issues) == 0, lti_aure_launch_issues


class LtiAuditRecorderLaunchClaimProcessor:
    """Cryptographic Audit Recorder processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 180
    LTI_LAUNCH_CLAIM_FACTOR = 1.3

    def __init__(self):
        self._lti_aure_launch_registry: Dict[str, LtiAuditRecorderLaunchClaimRecord] = {}
        self._lti_aure_launch_audit: List[str] = []

    def upsert_launch_claim_aure(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiAuditRecorderLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in audit_recorder."""
        lti_aure_launch_rec = LtiAuditRecorderLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_aure_stage=stage,
            lineitem_max_aure=float(value),
        )
        self._lti_aure_launch_registry[rec_id] = lti_aure_launch_rec
        self._lti_aure_launch_audit.append(f"LTI:aure:LaunchClaim:{rec_id}={value:.2f}")
        return lti_aure_launch_rec

    def audit_launch_claim_drift(self, lti_aure_launch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LaunchClaim threshold drift and integrity digest."""
        lti_aure_launch_breaches = [x for x in lti_aure_launch_obs if x < 16.0 or x > 180.0]
        lti_aure_launch_digest_src = f"LTI:aure:LaunchClaim:{len(lti_aure_launch_obs)}:{len(lti_aure_launch_breaches)}"
        lti_aure_launch_digest = hashlib.sha256(lti_aure_launch_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_aure_launch_ratio = round(len(lti_aure_launch_breaches) / float(len(lti_aure_launch_obs)), 4) if lti_aure_launch_obs else 0.0
        return {
            "entity": "LaunchClaim",
            "total": len(lti_aure_launch_obs),
            "breaches": len(lti_aure_launch_breaches),
            "breach_ratio": lti_aure_launch_ratio,
            "digest": lti_aure_launch_digest,
        }

    def filter_launch_claim_above_aure(self, min_lineitem_max: float = 33.5) -> List[LtiAuditRecorderLaunchClaimRecord]:
        """Return LaunchClaim records in audit_recorder where lineitem_max_aure >= threshold."""
        return [r for r in self._lti_aure_launch_registry.values() if r.lineitem_max_aure >= min_lineitem_max]

    def export_launch_claim_snapshot_aure(self) -> str:
        """Serialize LaunchClaim audit_recorder registry state as JSON snapshot."""
        lti_aure_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_aure_stage,
                "lineitem_max": r.lineitem_max_aure,
                "score": r.compute_launch_claim_score_aure(),
            }
            for r in self._lti_aure_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "audit_recorder", "entity": "LaunchClaim", "rows": lti_aure_launch_rows}, indent=2)
