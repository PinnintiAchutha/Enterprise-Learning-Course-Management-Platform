"""Enterprise LMS Lti: Business Intelligence Data Connector.

Domain Code: LTI | Module: lti.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_BI_CONNECTOR_VERSION = "2.6.5"
LTI_BI_CONNECTOR_SEED = 355
LTI_BI_CONNECTOR_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_BI_CONNECTOR_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiBiConnectorDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.3
    lineitem_max: float = 2.25
    launch_latency: float = 95.0
    key_age_days: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_bi_connector_355"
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

class LtiBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Lti (LTI)."""

    def __init__(self, capacity: int = 455):
        self.capacity = capacity
        self._lti_bi_connector_items: Dict[str, LtiBiConnectorDescriptor] = {}
        self._lti_bi_connector_events: List[str] = []

    def register_tool_deployment_lti(self, item: LtiBiConnectorDescriptor) -> LtiBiConnectorDescriptor:
        """Register ToolDeployment descriptor inside Lti bi_connector."""
        uid = item.lti_uid
        self._lti_bi_connector_items[uid] = item
        self._lti_bi_connector_events.append(f"LTI:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_jwks_keyring_lti(self) -> Dict[str, Any]:
        """Summarize token_skew and lineitem_max across registered JwksKeyring records."""
        items = list(self._lti_bi_connector_items.values())
        if not items:
            return {"domain": "lti", "archetype": "bi_connector", "count": 0, "token_skew_avg": 0.0}
        avg_m0 = sum(getattr(it, "token_skew", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lineitem_max", 0.0) for it in items) / len(items)
        return {
            "domain": "lti",
            "archetype": "bi_connector",
            "count": len(items),
            "token_skew_avg": round(avg_m0, 4),
            "lineitem_max_avg": round(avg_m1, 4),
        }

@dataclass
class LtiBiConnectorToolDeploymentRecord:
    """Business Intelligence Data Connector record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_bico_stage: str = "REGISTERED"
    token_skew_bico: float = 9.1
    lti_bico_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "bico", "tool_deployment"])
    lti_bico_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_bico(self, weight: float = 1.15) -> float:
        """Evaluate bico weighted token_skew score for ToolDeployment."""
        lti_bico_tool_d_raw = (self.token_skew_bico * weight) + 3.1
        lti_bico_tool_d_clamped = max(6.0, min(105.0, lti_bico_tool_d_raw))
        return round(lti_bico_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment bi_connector invariants and token_skew bounds [6.0, 105.0]."""
        lti_bico_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_bico_tool_d_issues.append("LTI-bico-01: missing tool_deployment_id")
        if self.token_skew_bico < 6.0 or self.token_skew_bico > 105.0:
            lti_bico_tool_d_issues.append(f"LTI-bico-01: token_skew={self.token_skew_bico} outside [6.0, 105.0]")
        if self.lti_bico_stage not in LTI_BI_CONNECTOR_STATES:
            lti_bico_tool_d_issues.append(f"LTI-bico-01: invalid stage {self.lti_bico_stage}")
        return len(lti_bico_tool_d_issues) == 0, lti_bico_tool_d_issues


class LtiBiConnectorToolDeploymentProcessor:
    """Business Intelligence Data Connector processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 105
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.15

    def __init__(self):
        self._lti_bico_tool_d_registry: Dict[str, LtiBiConnectorToolDeploymentRecord] = {}
        self._lti_bico_tool_d_audit: List[str] = []

    def upsert_tool_deployment_bico(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiBiConnectorToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in bi_connector."""
        lti_bico_tool_d_rec = LtiBiConnectorToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_bico_stage=stage,
            token_skew_bico=float(value),
        )
        self._lti_bico_tool_d_registry[rec_id] = lti_bico_tool_d_rec
        self._lti_bico_tool_d_audit.append(f"LTI:bico:ToolDeployment:{rec_id}={value:.2f}")
        return lti_bico_tool_d_rec

    def audit_tool_deployment_drift(self, lti_bico_tool_d_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ToolDeployment threshold drift and integrity digest."""
        lti_bico_tool_d_breaches = [x for x in lti_bico_tool_d_obs if x < 6.0 or x > 105.0]
        lti_bico_tool_d_digest_src = f"LTI:bico:ToolDeployment:{len(lti_bico_tool_d_obs)}:{len(lti_bico_tool_d_breaches)}"
        lti_bico_tool_d_digest = hashlib.sha256(lti_bico_tool_d_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_bico_tool_d_ratio = round(len(lti_bico_tool_d_breaches) / float(len(lti_bico_tool_d_obs)), 4) if lti_bico_tool_d_obs else 0.0
        return {
            "entity": "ToolDeployment",
            "total": len(lti_bico_tool_d_obs),
            "breaches": len(lti_bico_tool_d_breaches),
            "breach_ratio": lti_bico_tool_d_ratio,
            "digest": lti_bico_tool_d_digest,
        }

    def filter_tool_deployment_above_bico(self, min_token_skew: float = 6.0) -> List[LtiBiConnectorToolDeploymentRecord]:
        """Return ToolDeployment records in bi_connector where token_skew_bico >= threshold."""
        return [r for r in self._lti_bico_tool_d_registry.values() if r.token_skew_bico >= min_token_skew]

    def export_tool_deployment_snapshot_bico(self) -> str:
        """Serialize ToolDeployment bi_connector registry state as JSON snapshot."""
        lti_bico_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_bico_stage,
                "token_skew": r.token_skew_bico,
                "score": r.compute_tool_deployment_score_bico(),
            }
            for r in self._lti_bico_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "bi_connector", "entity": "ToolDeployment", "rows": lti_bico_tool_d_rows}, indent=2)

@dataclass
class LtiBiConnectorJwksKeyringRecord:
    """Business Intelligence Data Connector record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_bico_stage: str = "LAUNCHED"
    lineitem_max_bico: float = 18.0
    lti_bico_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "bico", "jwks_keyring"])
    lti_bico_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_bico(self, weight: float = 1.32) -> float:
        """Evaluate bico weighted lineitem_max score for JwksKeyring."""
        lti_bico_jwks_k_raw = (self.lineitem_max_bico * weight) + 1.0
        lti_bico_jwks_k_clamped = max(17.0, min(134.0, lti_bico_jwks_k_raw))
        return round(lti_bico_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring bi_connector invariants and lineitem_max bounds [17.0, 134.0]."""
        lti_bico_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_bico_jwks_k_issues.append("LTI-bico-02: missing jwks_keyring_id")
        if self.lineitem_max_bico < 17.0 or self.lineitem_max_bico > 134.0:
            lti_bico_jwks_k_issues.append(f"LTI-bico-02: lineitem_max={self.lineitem_max_bico} outside [17.0, 134.0]")
        if self.lti_bico_stage not in LTI_BI_CONNECTOR_STATES:
            lti_bico_jwks_k_issues.append(f"LTI-bico-02: invalid stage {self.lti_bico_stage}")
        return len(lti_bico_jwks_k_issues) == 0, lti_bico_jwks_k_issues


class LtiBiConnectorJwksKeyringProcessor:
    """Business Intelligence Data Connector processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 134
    LTI_JWKS_KEYRING_FACTOR = 1.32

    def __init__(self):
        self._lti_bico_jwks_k_registry: Dict[str, LtiBiConnectorJwksKeyringRecord] = {}
        self._lti_bico_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_bico(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiBiConnectorJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in bi_connector."""
        lti_bico_jwks_k_rec = LtiBiConnectorJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_bico_stage=stage,
            lineitem_max_bico=float(value),
        )
        self._lti_bico_jwks_k_registry[rec_id] = lti_bico_jwks_k_rec
        self._lti_bico_jwks_k_audit.append(f"LTI:bico:JwksKeyring:{rec_id}={value:.2f}")
        return lti_bico_jwks_k_rec

    def entropy_jwks_keyring_buckets(self, lti_bico_jwks_k_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for JwksKeyring."""
        if not lti_bico_jwks_k_points:
            return {"entity": "JwksKeyring", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        lti_bico_jwks_k_lo, lti_bico_jwks_k_hi = min(lti_bico_jwks_k_points), max(lti_bico_jwks_k_points)
        lti_bico_jwks_k_span = (lti_bico_jwks_k_hi - lti_bico_jwks_k_lo) or 1.0
        lti_bico_jwks_k_hist = [0] * bins
        for lti_bico_jwks_k_p in lti_bico_jwks_k_points:
            lti_bico_jwks_k_bi = min(bins - 1, int(((lti_bico_jwks_k_p - lti_bico_jwks_k_lo) / lti_bico_jwks_k_span) * bins))
            lti_bico_jwks_k_hist[lti_bico_jwks_k_bi] += 1
        lti_bico_jwks_k_tot = float(len(lti_bico_jwks_k_points))
        lti_bico_jwks_k_ent = -sum((c / lti_bico_jwks_k_tot) * math.log2(c / lti_bico_jwks_k_tot) for c in lti_bico_jwks_k_hist if c > 0)
        return {
            "entity": "JwksKeyring",
            "bins": lti_bico_jwks_k_hist,
            "entropy": round(lti_bico_jwks_k_ent, 4),
        }

    def filter_jwks_keyring_above_bico(self, min_lineitem_max: float = 20.5) -> List[LtiBiConnectorJwksKeyringRecord]:
        """Return JwksKeyring records in bi_connector where lineitem_max_bico >= threshold."""
        return [r for r in self._lti_bico_jwks_k_registry.values() if r.lineitem_max_bico >= min_lineitem_max]

    def export_jwks_keyring_snapshot_bico(self) -> str:
        """Serialize JwksKeyring bi_connector registry state as JSON snapshot."""
        lti_bico_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_bico_stage,
                "lineitem_max": r.lineitem_max_bico,
                "score": r.compute_jwks_keyring_score_bico(),
            }
            for r in self._lti_bico_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "bi_connector", "entity": "JwksKeyring", "rows": lti_bico_jwks_k_rows}, indent=2)

@dataclass
class LtiBiConnectorDeepLinkItemRecord:
    """Business Intelligence Data Connector record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_bico_stage: str = "LINKED"
    launch_latency_bico: float = 6.6
    lti_bico_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "bico", "deep_link_item"])
    lti_bico_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_bico(self, weight: float = 1.49) -> float:
        """Evaluate bico weighted launch_latency score for DeepLinkItem."""
        lti_bico_deep_l_raw = (self.launch_latency_bico * weight) + 3.6
        lti_bico_deep_l_clamped = max(3.0, min(163.0, lti_bico_deep_l_raw))
        return round(lti_bico_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem bi_connector invariants and launch_latency bounds [3.0, 163.0]."""
        lti_bico_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_bico_deep_l_issues.append("LTI-bico-03: missing deep_link_item_id")
        if self.launch_latency_bico < 3.0 or self.launch_latency_bico > 163.0:
            lti_bico_deep_l_issues.append(f"LTI-bico-03: launch_latency={self.launch_latency_bico} outside [3.0, 163.0]")
        if self.lti_bico_stage not in LTI_BI_CONNECTOR_STATES:
            lti_bico_deep_l_issues.append(f"LTI-bico-03: invalid stage {self.lti_bico_stage}")
        return len(lti_bico_deep_l_issues) == 0, lti_bico_deep_l_issues


class LtiBiConnectorDeepLinkItemProcessor:
    """Business Intelligence Data Connector processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 163
    LTI_DEEP_LINK_ITEM_FACTOR = 1.49

    def __init__(self):
        self._lti_bico_deep_l_registry: Dict[str, LtiBiConnectorDeepLinkItemRecord] = {}
        self._lti_bico_deep_l_audit: List[str] = []

    def upsert_deep_link_item_bico(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiBiConnectorDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in bi_connector."""
        lti_bico_deep_l_rec = LtiBiConnectorDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_bico_stage=stage,
            launch_latency_bico=float(value),
        )
        self._lti_bico_deep_l_registry[rec_id] = lti_bico_deep_l_rec
        self._lti_bico_deep_l_audit.append(f"LTI:bico:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_bico_deep_l_rec

    def evaluate_deep_link_item_cohort(self, lti_bico_deep_l_samples: List[float]) -> Dict[str, Any]:
        """Compute DeepLinkItem cohort dispersion and z-score outlier count."""
        if not lti_bico_deep_l_samples:
            return {"entity": "DeepLinkItem", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        lti_bico_deep_l_scaled = [round((v * self.LTI_DEEP_LINK_ITEM_FACTOR) + 3.6, 4) for v in lti_bico_deep_l_samples]
        lti_bico_deep_l_n = len(lti_bico_deep_l_scaled)
        lti_bico_deep_l_mean = sum(lti_bico_deep_l_scaled) / float(lti_bico_deep_l_n)
        lti_bico_deep_l_var = sum((x - lti_bico_deep_l_mean) ** 2 for x in lti_bico_deep_l_scaled) / float(lti_bico_deep_l_n)
        lti_bico_deep_l_std = math.sqrt(lti_bico_deep_l_var) or 1e-6
        lti_bico_deep_l_outliers = sum(1 for x in lti_bico_deep_l_scaled if abs(x - lti_bico_deep_l_mean) > 2.0 * lti_bico_deep_l_std)
        return {
            "entity": "DeepLinkItem",
            "metric": "launch_latency",
            "count": lti_bico_deep_l_n,
            "mean": round(lti_bico_deep_l_mean, 4),
            "std_dev": round(lti_bico_deep_l_std, 4),
            "outliers": lti_bico_deep_l_outliers,
        }

    def filter_deep_link_item_above_bico(self, min_launch_latency: float = 10.0) -> List[LtiBiConnectorDeepLinkItemRecord]:
        """Return DeepLinkItem records in bi_connector where launch_latency_bico >= threshold."""
        return [r for r in self._lti_bico_deep_l_registry.values() if r.launch_latency_bico >= min_launch_latency]

    def export_deep_link_item_snapshot_bico(self) -> str:
        """Serialize DeepLinkItem bi_connector registry state as JSON snapshot."""
        lti_bico_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_bico_stage,
                "launch_latency": r.launch_latency_bico,
                "score": r.compute_deep_link_item_score_bico(),
            }
            for r in self._lti_bico_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "bi_connector", "entity": "DeepLinkItem", "rows": lti_bico_deep_l_rows}, indent=2)

@dataclass
class LtiBiConnectorAgsLineItemRecord:
    """Business Intelligence Data Connector record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_bico_stage: str = "SYNCED"
    key_age_days_bico: float = 15.5
    lti_bico_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "bico", "ags_line_item"])
    lti_bico_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_bico(self, weight: float = 1.66) -> float:
        """Evaluate bico weighted key_age_days score for AgsLineItem."""
        lti_bico_ags_li_raw = (self.key_age_days_bico * weight) + 1.5
        lti_bico_ags_li_clamped = max(14.0, min(192.0, lti_bico_ags_li_raw))
        return round(lti_bico_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem bi_connector invariants and key_age_days bounds [14.0, 192.0]."""
        lti_bico_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_bico_ags_li_issues.append("LTI-bico-04: missing ags_line_item_id")
        if self.key_age_days_bico < 14.0 or self.key_age_days_bico > 192.0:
            lti_bico_ags_li_issues.append(f"LTI-bico-04: key_age_days={self.key_age_days_bico} outside [14.0, 192.0]")
        if self.lti_bico_stage not in LTI_BI_CONNECTOR_STATES:
            lti_bico_ags_li_issues.append(f"LTI-bico-04: invalid stage {self.lti_bico_stage}")
        return len(lti_bico_ags_li_issues) == 0, lti_bico_ags_li_issues


class LtiBiConnectorAgsLineItemProcessor:
    """Business Intelligence Data Connector processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 192
    LTI_AGS_LINE_ITEM_FACTOR = 1.66

    def __init__(self):
        self._lti_bico_ags_li_registry: Dict[str, LtiBiConnectorAgsLineItemRecord] = {}
        self._lti_bico_ags_li_audit: List[str] = []

    def upsert_ags_line_item_bico(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiBiConnectorAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in bi_connector."""
        lti_bico_ags_li_rec = LtiBiConnectorAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_bico_stage=stage,
            key_age_days_bico=float(value),
        )
        self._lti_bico_ags_li_registry[rec_id] = lti_bico_ags_li_rec
        self._lti_bico_ags_li_audit.append(f"LTI:bico:AgsLineItem:{rec_id}={value:.2f}")
        return lti_bico_ags_li_rec

    def smooth_ags_line_item_series(self, lti_bico_ags_li_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over AgsLineItem key_age_days time series."""
        if not lti_bico_ags_li_series:
            return {"entity": "AgsLineItem", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        lti_bico_ags_li_ema = lti_bico_ags_li_series[0] * self.LTI_AGS_LINE_ITEM_FACTOR
        lti_bico_ags_li_prev = lti_bico_ags_li_ema
        for lti_bico_ags_li_pt in lti_bico_ags_li_series[1:]:
            lti_bico_ags_li_prev = lti_bico_ags_li_ema
            lti_bico_ags_li_adj = (lti_bico_ags_li_pt * self.LTI_AGS_LINE_ITEM_FACTOR) + 1.5
            lti_bico_ags_li_ema = (alpha * lti_bico_ags_li_adj) + ((1.0 - alpha) * lti_bico_ags_li_ema)
        return {
            "entity": "AgsLineItem",
            "metric": "key_age_days",
            "ema": round(lti_bico_ags_li_ema, 4),
            "slope": round(lti_bico_ags_li_ema - lti_bico_ags_li_prev, 4),
        }

    def filter_ags_line_item_above_bico(self, min_key_age_days: float = 24.5) -> List[LtiBiConnectorAgsLineItemRecord]:
        """Return AgsLineItem records in bi_connector where key_age_days_bico >= threshold."""
        return [r for r in self._lti_bico_ags_li_registry.values() if r.key_age_days_bico >= min_key_age_days]

    def export_ags_line_item_snapshot_bico(self) -> str:
        """Serialize AgsLineItem bi_connector registry state as JSON snapshot."""
        lti_bico_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_bico_stage,
                "key_age_days": r.key_age_days_bico,
                "score": r.compute_ags_line_item_score_bico(),
            }
            for r in self._lti_bico_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "bi_connector", "entity": "AgsLineItem", "rows": lti_bico_ags_li_rows}, indent=2)

@dataclass
class LtiBiConnectorNonceRegistryRecord:
    """Business Intelligence Data Connector record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_bico_stage: str = "REGISTERED"
    token_skew_bico: float = 29.1
    lti_bico_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "bico", "nonce_registry"])
    lti_bico_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_bico(self, weight: float = 1.83) -> float:
        """Evaluate bico weighted token_skew score for NonceRegistry."""
        lti_bico_nonce__raw = (self.token_skew_bico * weight) + 4.1
        lti_bico_nonce__clamped = max(25.0, min(71.0, lti_bico_nonce__raw))
        return round(lti_bico_nonce__clamped, 4)

    def validate_nonce_registry_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry bi_connector invariants and token_skew bounds [25.0, 71.0]."""
        lti_bico_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_bico_nonce__issues.append("LTI-bico-05: missing nonce_registry_id")
        if self.token_skew_bico < 25.0 or self.token_skew_bico > 71.0:
            lti_bico_nonce__issues.append(f"LTI-bico-05: token_skew={self.token_skew_bico} outside [25.0, 71.0]")
        if self.lti_bico_stage not in LTI_BI_CONNECTOR_STATES:
            lti_bico_nonce__issues.append(f"LTI-bico-05: invalid stage {self.lti_bico_stage}")
        return len(lti_bico_nonce__issues) == 0, lti_bico_nonce__issues


class LtiBiConnectorNonceRegistryProcessor:
    """Business Intelligence Data Connector processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 71
    LTI_NONCE_REGISTRY_FACTOR = 1.83

    def __init__(self):
        self._lti_bico_nonce__registry: Dict[str, LtiBiConnectorNonceRegistryRecord] = {}
        self._lti_bico_nonce__audit: List[str] = []

    def upsert_nonce_registry_bico(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiBiConnectorNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in bi_connector."""
        lti_bico_nonce__rec = LtiBiConnectorNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_bico_stage=stage,
            token_skew_bico=float(value),
        )
        self._lti_bico_nonce__registry[rec_id] = lti_bico_nonce__rec
        self._lti_bico_nonce__audit.append(f"LTI:bico:NonceRegistry:{rec_id}={value:.2f}")
        return lti_bico_nonce__rec

    def quantiles_nonce_registry_band(self, lti_bico_nonce__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for NonceRegistry token_skew."""
        if not lti_bico_nonce__values:
            return {"entity": "NonceRegistry", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_bico_nonce__sorted = sorted(round(v * self.LTI_NONCE_REGISTRY_FACTOR + 4.1, 4) for v in lti_bico_nonce__values)
        lti_bico_nonce__k = len(lti_bico_nonce__sorted) - 1
        lti_bico_nonce__p25 = lti_bico_nonce__sorted[int(0.25 * lti_bico_nonce__k)]
        lti_bico_nonce__p50 = lti_bico_nonce__sorted[int(0.50 * lti_bico_nonce__k)]
        lti_bico_nonce__p90 = lti_bico_nonce__sorted[int(0.90 * lti_bico_nonce__k)]
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "p25": lti_bico_nonce__p25,
            "p50": lti_bico_nonce__p50,
            "p90": lti_bico_nonce__p90,
        }

    def filter_nonce_registry_above_bico(self, min_token_skew: float = 39.0) -> List[LtiBiConnectorNonceRegistryRecord]:
        """Return NonceRegistry records in bi_connector where token_skew_bico >= threshold."""
        return [r for r in self._lti_bico_nonce__registry.values() if r.token_skew_bico >= min_token_skew]

    def export_nonce_registry_snapshot_bico(self) -> str:
        """Serialize NonceRegistry bi_connector registry state as JSON snapshot."""
        lti_bico_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_bico_stage,
                "token_skew": r.token_skew_bico,
                "score": r.compute_nonce_registry_score_bico(),
            }
            for r in self._lti_bico_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "bi_connector", "entity": "NonceRegistry", "rows": lti_bico_nonce__rows}, indent=2)

@dataclass
class LtiBiConnectorLaunchClaimRecord:
    """Business Intelligence Data Connector record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_bico_stage: str = "LAUNCHED"
    lineitem_max_bico: float = 13.0
    lti_bico_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "bico", "launch_claim"])
    lti_bico_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_bico(self, weight: float = 1.15) -> float:
        """Evaluate bico weighted lineitem_max score for LaunchClaim."""
        lti_bico_launch_raw = (self.lineitem_max_bico * weight) + 2.0
        lti_bico_launch_clamped = max(11.0, min(100.0, lti_bico_launch_raw))
        return round(lti_bico_launch_clamped, 4)

    def validate_launch_claim_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim bi_connector invariants and lineitem_max bounds [11.0, 100.0]."""
        lti_bico_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_bico_launch_issues.append("LTI-bico-06: missing launch_claim_id")
        if self.lineitem_max_bico < 11.0 or self.lineitem_max_bico > 100.0:
            lti_bico_launch_issues.append(f"LTI-bico-06: lineitem_max={self.lineitem_max_bico} outside [11.0, 100.0]")
        if self.lti_bico_stage not in LTI_BI_CONNECTOR_STATES:
            lti_bico_launch_issues.append(f"LTI-bico-06: invalid stage {self.lti_bico_stage}")
        return len(lti_bico_launch_issues) == 0, lti_bico_launch_issues


class LtiBiConnectorLaunchClaimProcessor:
    """Business Intelligence Data Connector processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 100
    LTI_LAUNCH_CLAIM_FACTOR = 1.15

    def __init__(self):
        self._lti_bico_launch_registry: Dict[str, LtiBiConnectorLaunchClaimRecord] = {}
        self._lti_bico_launch_audit: List[str] = []

    def upsert_launch_claim_bico(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiBiConnectorLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in bi_connector."""
        lti_bico_launch_rec = LtiBiConnectorLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_bico_stage=stage,
            lineitem_max_bico=float(value),
        )
        self._lti_bico_launch_registry[rec_id] = lti_bico_launch_rec
        self._lti_bico_launch_audit.append(f"LTI:bico:LaunchClaim:{rec_id}={value:.2f}")
        return lti_bico_launch_rec

    def audit_launch_claim_drift(self, lti_bico_launch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LaunchClaim threshold drift and integrity digest."""
        lti_bico_launch_breaches = [x for x in lti_bico_launch_obs if x < 11.0 or x > 100.0]
        lti_bico_launch_digest_src = f"LTI:bico:LaunchClaim:{len(lti_bico_launch_obs)}:{len(lti_bico_launch_breaches)}"
        lti_bico_launch_digest = hashlib.sha256(lti_bico_launch_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_bico_launch_ratio = round(len(lti_bico_launch_breaches) / float(len(lti_bico_launch_obs)), 4) if lti_bico_launch_obs else 0.0
        return {
            "entity": "LaunchClaim",
            "total": len(lti_bico_launch_obs),
            "breaches": len(lti_bico_launch_breaches),
            "breach_ratio": lti_bico_launch_ratio,
            "digest": lti_bico_launch_digest,
        }

    def filter_launch_claim_above_bico(self, min_lineitem_max: float = 28.5) -> List[LtiBiConnectorLaunchClaimRecord]:
        """Return LaunchClaim records in bi_connector where lineitem_max_bico >= threshold."""
        return [r for r in self._lti_bico_launch_registry.values() if r.lineitem_max_bico >= min_lineitem_max]

    def export_launch_claim_snapshot_bico(self) -> str:
        """Serialize LaunchClaim bi_connector registry state as JSON snapshot."""
        lti_bico_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_bico_stage,
                "lineitem_max": r.lineitem_max_bico,
                "score": r.compute_launch_claim_score_bico(),
            }
            for r in self._lti_bico_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "bi_connector", "entity": "LaunchClaim", "rows": lti_bico_launch_rows}, indent=2)
