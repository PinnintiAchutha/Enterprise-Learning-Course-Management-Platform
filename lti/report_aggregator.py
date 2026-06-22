"""Enterprise LMS Lti: Analytical Report Aggregator.

Domain Code: LTI | Module: lti.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_REPORT_AGGREGATOR_VERSION = "2.6.1"
LTI_REPORT_AGGREGATOR_SEED = 271
LTI_REPORT_AGGREGATOR_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_REPORT_AGGREGATOR_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiReportAggregatorDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.46
    lineitem_max: float = 1.05
    launch_latency: float = 11.0
    key_age_days: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_report_aggregator_271"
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

class LtiReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Lti (LTI)."""

    def __init__(self, capacity: int = 371):
        self.capacity = capacity
        self._lti_report_aggregator_items: Dict[str, LtiReportAggregatorDescriptor] = {}
        self._lti_report_aggregator_events: List[str] = []

    def register_tool_deployment_lti(self, item: LtiReportAggregatorDescriptor) -> LtiReportAggregatorDescriptor:
        """Register ToolDeployment descriptor inside Lti report_aggregator."""
        uid = item.lti_uid
        self._lti_report_aggregator_items[uid] = item
        self._lti_report_aggregator_events.append(f"LTI:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_jwks_keyring_lti(self) -> Dict[str, Any]:
        """Summarize token_skew and lineitem_max across registered JwksKeyring records."""
        items = list(self._lti_report_aggregator_items.values())
        if not items:
            return {"domain": "lti", "archetype": "report_aggregator", "count": 0, "token_skew_avg": 0.0}
        avg_m0 = sum(getattr(it, "token_skew", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lineitem_max", 0.0) for it in items) / len(items)
        return {
            "domain": "lti",
            "archetype": "report_aggregator",
            "count": len(items),
            "token_skew_avg": round(avg_m0, 4),
            "lineitem_max_avg": round(avg_m1, 4),
        }

@dataclass
class LtiReportAggregatorToolDeploymentRecord:
    """Analytical Report Aggregator record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_reag_stage: str = "REGISTERED"
    token_skew_reag: float = 23.4
    lti_reag_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "reag", "tool_deployment"])
    lti_reag_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_reag(self, weight: float = 1.16) -> float:
        """Evaluate reag weighted token_skew score for ToolDeployment."""
        lti_reag_tool_d_raw = (self.token_skew_reag * weight) + 1.4
        lti_reag_tool_d_clamped = max(22.0, min(171.0, lti_reag_tool_d_raw))
        return round(lti_reag_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment report_aggregator invariants and token_skew bounds [22.0, 171.0]."""
        lti_reag_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_reag_tool_d_issues.append("LTI-reag-01: missing tool_deployment_id")
        if self.token_skew_reag < 22.0 or self.token_skew_reag > 171.0:
            lti_reag_tool_d_issues.append(f"LTI-reag-01: token_skew={self.token_skew_reag} outside [22.0, 171.0]")
        if self.lti_reag_stage not in LTI_REPORT_AGGREGATOR_STATES:
            lti_reag_tool_d_issues.append(f"LTI-reag-01: invalid stage {self.lti_reag_stage}")
        return len(lti_reag_tool_d_issues) == 0, lti_reag_tool_d_issues


class LtiReportAggregatorToolDeploymentProcessor:
    """Analytical Report Aggregator processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 171
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.16

    def __init__(self):
        self._lti_reag_tool_d_registry: Dict[str, LtiReportAggregatorToolDeploymentRecord] = {}
        self._lti_reag_tool_d_audit: List[str] = []

    def upsert_tool_deployment_reag(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiReportAggregatorToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in report_aggregator."""
        lti_reag_tool_d_rec = LtiReportAggregatorToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_reag_stage=stage,
            token_skew_reag=float(value),
        )
        self._lti_reag_tool_d_registry[rec_id] = lti_reag_tool_d_rec
        self._lti_reag_tool_d_audit.append(f"LTI:reag:ToolDeployment:{rec_id}={value:.2f}")
        return lti_reag_tool_d_rec

    def smooth_tool_deployment_series(self, lti_reag_tool_d_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over ToolDeployment token_skew time series."""
        if not lti_reag_tool_d_series:
            return {"entity": "ToolDeployment", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        lti_reag_tool_d_ema = lti_reag_tool_d_series[0] * self.LTI_TOOL_DEPLOYMENT_FACTOR
        lti_reag_tool_d_prev = lti_reag_tool_d_ema
        for lti_reag_tool_d_pt in lti_reag_tool_d_series[1:]:
            lti_reag_tool_d_prev = lti_reag_tool_d_ema
            lti_reag_tool_d_adj = (lti_reag_tool_d_pt * self.LTI_TOOL_DEPLOYMENT_FACTOR) + 1.4
            lti_reag_tool_d_ema = (alpha * lti_reag_tool_d_adj) + ((1.0 - alpha) * lti_reag_tool_d_ema)
        return {
            "entity": "ToolDeployment",
            "metric": "token_skew",
            "ema": round(lti_reag_tool_d_ema, 4),
            "slope": round(lti_reag_tool_d_ema - lti_reag_tool_d_prev, 4),
        }

    def filter_tool_deployment_above_reag(self, min_token_skew: float = 22.0) -> List[LtiReportAggregatorToolDeploymentRecord]:
        """Return ToolDeployment records in report_aggregator where token_skew_reag >= threshold."""
        return [r for r in self._lti_reag_tool_d_registry.values() if r.token_skew_reag >= min_token_skew]

    def export_tool_deployment_snapshot_reag(self) -> str:
        """Serialize ToolDeployment report_aggregator registry state as JSON snapshot."""
        lti_reag_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_reag_stage,
                "token_skew": r.token_skew_reag,
                "score": r.compute_tool_deployment_score_reag(),
            }
            for r in self._lti_reag_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "report_aggregator", "entity": "ToolDeployment", "rows": lti_reag_tool_d_rows}, indent=2)

@dataclass
class LtiReportAggregatorJwksKeyringRecord:
    """Analytical Report Aggregator record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_reag_stage: str = "LAUNCHED"
    lineitem_max_reag: float = 8.3
    lti_reag_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "reag", "jwks_keyring"])
    lti_reag_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_reag(self, weight: float = 1.33) -> float:
        """Evaluate reag weighted lineitem_max score for JwksKeyring."""
        lti_reag_jwks_k_raw = (self.lineitem_max_reag * weight) + 0.3
        lti_reag_jwks_k_clamped = max(8.0, min(50.0, lti_reag_jwks_k_raw))
        return round(lti_reag_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring report_aggregator invariants and lineitem_max bounds [8.0, 50.0]."""
        lti_reag_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_reag_jwks_k_issues.append("LTI-reag-02: missing jwks_keyring_id")
        if self.lineitem_max_reag < 8.0 or self.lineitem_max_reag > 50.0:
            lti_reag_jwks_k_issues.append(f"LTI-reag-02: lineitem_max={self.lineitem_max_reag} outside [8.0, 50.0]")
        if self.lti_reag_stage not in LTI_REPORT_AGGREGATOR_STATES:
            lti_reag_jwks_k_issues.append(f"LTI-reag-02: invalid stage {self.lti_reag_stage}")
        return len(lti_reag_jwks_k_issues) == 0, lti_reag_jwks_k_issues


class LtiReportAggregatorJwksKeyringProcessor:
    """Analytical Report Aggregator processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 50
    LTI_JWKS_KEYRING_FACTOR = 1.33

    def __init__(self):
        self._lti_reag_jwks_k_registry: Dict[str, LtiReportAggregatorJwksKeyringRecord] = {}
        self._lti_reag_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_reag(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiReportAggregatorJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in report_aggregator."""
        lti_reag_jwks_k_rec = LtiReportAggregatorJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_reag_stage=stage,
            lineitem_max_reag=float(value),
        )
        self._lti_reag_jwks_k_registry[rec_id] = lti_reag_jwks_k_rec
        self._lti_reag_jwks_k_audit.append(f"LTI:reag:JwksKeyring:{rec_id}={value:.2f}")
        return lti_reag_jwks_k_rec

    def quantiles_jwks_keyring_band(self, lti_reag_jwks_k_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for JwksKeyring lineitem_max."""
        if not lti_reag_jwks_k_values:
            return {"entity": "JwksKeyring", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_reag_jwks_k_sorted = sorted(round(v * self.LTI_JWKS_KEYRING_FACTOR + 0.3, 4) for v in lti_reag_jwks_k_values)
        lti_reag_jwks_k_k = len(lti_reag_jwks_k_sorted) - 1
        lti_reag_jwks_k_p25 = lti_reag_jwks_k_sorted[int(0.25 * lti_reag_jwks_k_k)]
        lti_reag_jwks_k_p50 = lti_reag_jwks_k_sorted[int(0.50 * lti_reag_jwks_k_k)]
        lti_reag_jwks_k_p90 = lti_reag_jwks_k_sorted[int(0.90 * lti_reag_jwks_k_k)]
        return {
            "entity": "JwksKeyring",
            "metric": "lineitem_max",
            "p25": lti_reag_jwks_k_p25,
            "p50": lti_reag_jwks_k_p50,
            "p90": lti_reag_jwks_k_p90,
        }

    def filter_jwks_keyring_above_reag(self, min_lineitem_max: float = 11.5) -> List[LtiReportAggregatorJwksKeyringRecord]:
        """Return JwksKeyring records in report_aggregator where lineitem_max_reag >= threshold."""
        return [r for r in self._lti_reag_jwks_k_registry.values() if r.lineitem_max_reag >= min_lineitem_max]

    def export_jwks_keyring_snapshot_reag(self) -> str:
        """Serialize JwksKeyring report_aggregator registry state as JSON snapshot."""
        lti_reag_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_reag_stage,
                "lineitem_max": r.lineitem_max_reag,
                "score": r.compute_jwks_keyring_score_reag(),
            }
            for r in self._lti_reag_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "report_aggregator", "entity": "JwksKeyring", "rows": lti_reag_jwks_k_rows}, indent=2)

@dataclass
class LtiReportAggregatorDeepLinkItemRecord:
    """Analytical Report Aggregator record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_reag_stage: str = "LINKED"
    launch_latency_reag: float = 22.9
    lti_reag_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "reag", "deep_link_item"])
    lti_reag_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_reag(self, weight: float = 1.5) -> float:
        """Evaluate reag weighted launch_latency score for DeepLinkItem."""
        lti_reag_deep_l_raw = (self.launch_latency_reag * weight) + 3.9
        lti_reag_deep_l_clamped = max(19.0, min(79.0, lti_reag_deep_l_raw))
        return round(lti_reag_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem report_aggregator invariants and launch_latency bounds [19.0, 79.0]."""
        lti_reag_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_reag_deep_l_issues.append("LTI-reag-03: missing deep_link_item_id")
        if self.launch_latency_reag < 19.0 or self.launch_latency_reag > 79.0:
            lti_reag_deep_l_issues.append(f"LTI-reag-03: launch_latency={self.launch_latency_reag} outside [19.0, 79.0]")
        if self.lti_reag_stage not in LTI_REPORT_AGGREGATOR_STATES:
            lti_reag_deep_l_issues.append(f"LTI-reag-03: invalid stage {self.lti_reag_stage}")
        return len(lti_reag_deep_l_issues) == 0, lti_reag_deep_l_issues


class LtiReportAggregatorDeepLinkItemProcessor:
    """Analytical Report Aggregator processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 79
    LTI_DEEP_LINK_ITEM_FACTOR = 1.5

    def __init__(self):
        self._lti_reag_deep_l_registry: Dict[str, LtiReportAggregatorDeepLinkItemRecord] = {}
        self._lti_reag_deep_l_audit: List[str] = []

    def upsert_deep_link_item_reag(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiReportAggregatorDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in report_aggregator."""
        lti_reag_deep_l_rec = LtiReportAggregatorDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_reag_stage=stage,
            launch_latency_reag=float(value),
        )
        self._lti_reag_deep_l_registry[rec_id] = lti_reag_deep_l_rec
        self._lti_reag_deep_l_audit.append(f"LTI:reag:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_reag_deep_l_rec

    def audit_deep_link_item_drift(self, lti_reag_deep_l_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeepLinkItem threshold drift and integrity digest."""
        lti_reag_deep_l_breaches = [x for x in lti_reag_deep_l_obs if x < 19.0 or x > 79.0]
        lti_reag_deep_l_digest_src = f"LTI:reag:DeepLinkItem:{len(lti_reag_deep_l_obs)}:{len(lti_reag_deep_l_breaches)}"
        lti_reag_deep_l_digest = hashlib.sha256(lti_reag_deep_l_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_reag_deep_l_ratio = round(len(lti_reag_deep_l_breaches) / float(len(lti_reag_deep_l_obs)), 4) if lti_reag_deep_l_obs else 0.0
        return {
            "entity": "DeepLinkItem",
            "total": len(lti_reag_deep_l_obs),
            "breaches": len(lti_reag_deep_l_breaches),
            "breach_ratio": lti_reag_deep_l_ratio,
            "digest": lti_reag_deep_l_digest,
        }

    def filter_deep_link_item_above_reag(self, min_launch_latency: float = 26.0) -> List[LtiReportAggregatorDeepLinkItemRecord]:
        """Return DeepLinkItem records in report_aggregator where launch_latency_reag >= threshold."""
        return [r for r in self._lti_reag_deep_l_registry.values() if r.launch_latency_reag >= min_launch_latency]

    def export_deep_link_item_snapshot_reag(self) -> str:
        """Serialize DeepLinkItem report_aggregator registry state as JSON snapshot."""
        lti_reag_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_reag_stage,
                "launch_latency": r.launch_latency_reag,
                "score": r.compute_deep_link_item_score_reag(),
            }
            for r in self._lti_reag_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "report_aggregator", "entity": "DeepLinkItem", "rows": lti_reag_deep_l_rows}, indent=2)

@dataclass
class LtiReportAggregatorAgsLineItemRecord:
    """Analytical Report Aggregator record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_reag_stage: str = "SYNCED"
    key_age_days_reag: float = 7.8
    lti_reag_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "reag", "ags_line_item"])
    lti_reag_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_reag(self, weight: float = 1.67) -> float:
        """Evaluate reag weighted key_age_days score for AgsLineItem."""
        lti_reag_ags_li_raw = (self.key_age_days_reag * weight) + 2.8
        lti_reag_ags_li_clamped = max(5.0, min(108.0, lti_reag_ags_li_raw))
        return round(lti_reag_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem report_aggregator invariants and key_age_days bounds [5.0, 108.0]."""
        lti_reag_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_reag_ags_li_issues.append("LTI-reag-04: missing ags_line_item_id")
        if self.key_age_days_reag < 5.0 or self.key_age_days_reag > 108.0:
            lti_reag_ags_li_issues.append(f"LTI-reag-04: key_age_days={self.key_age_days_reag} outside [5.0, 108.0]")
        if self.lti_reag_stage not in LTI_REPORT_AGGREGATOR_STATES:
            lti_reag_ags_li_issues.append(f"LTI-reag-04: invalid stage {self.lti_reag_stage}")
        return len(lti_reag_ags_li_issues) == 0, lti_reag_ags_li_issues


class LtiReportAggregatorAgsLineItemProcessor:
    """Analytical Report Aggregator processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 108
    LTI_AGS_LINE_ITEM_FACTOR = 1.67

    def __init__(self):
        self._lti_reag_ags_li_registry: Dict[str, LtiReportAggregatorAgsLineItemRecord] = {}
        self._lti_reag_ags_li_audit: List[str] = []

    def upsert_ags_line_item_reag(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiReportAggregatorAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in report_aggregator."""
        lti_reag_ags_li_rec = LtiReportAggregatorAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_reag_stage=stage,
            key_age_days_reag=float(value),
        )
        self._lti_reag_ags_li_registry[rec_id] = lti_reag_ags_li_rec
        self._lti_reag_ags_li_audit.append(f"LTI:reag:AgsLineItem:{rec_id}={value:.2f}")
        return lti_reag_ags_li_rec

    def entropy_ags_line_item_buckets(self, lti_reag_ags_li_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AgsLineItem."""
        if not lti_reag_ags_li_points:
            return {"entity": "AgsLineItem", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        lti_reag_ags_li_lo, lti_reag_ags_li_hi = min(lti_reag_ags_li_points), max(lti_reag_ags_li_points)
        lti_reag_ags_li_span = (lti_reag_ags_li_hi - lti_reag_ags_li_lo) or 1.0
        lti_reag_ags_li_hist = [0] * bins
        for lti_reag_ags_li_p in lti_reag_ags_li_points:
            lti_reag_ags_li_bi = min(bins - 1, int(((lti_reag_ags_li_p - lti_reag_ags_li_lo) / lti_reag_ags_li_span) * bins))
            lti_reag_ags_li_hist[lti_reag_ags_li_bi] += 1
        lti_reag_ags_li_tot = float(len(lti_reag_ags_li_points))
        lti_reag_ags_li_ent = -sum((c / lti_reag_ags_li_tot) * math.log2(c / lti_reag_ags_li_tot) for c in lti_reag_ags_li_hist if c > 0)
        return {
            "entity": "AgsLineItem",
            "bins": lti_reag_ags_li_hist,
            "entropy": round(lti_reag_ags_li_ent, 4),
        }

    def filter_ags_line_item_above_reag(self, min_key_age_days: float = 15.5) -> List[LtiReportAggregatorAgsLineItemRecord]:
        """Return AgsLineItem records in report_aggregator where key_age_days_reag >= threshold."""
        return [r for r in self._lti_reag_ags_li_registry.values() if r.key_age_days_reag >= min_key_age_days]

    def export_ags_line_item_snapshot_reag(self) -> str:
        """Serialize AgsLineItem report_aggregator registry state as JSON snapshot."""
        lti_reag_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_reag_stage,
                "key_age_days": r.key_age_days_reag,
                "score": r.compute_ags_line_item_score_reag(),
            }
            for r in self._lti_reag_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "report_aggregator", "entity": "AgsLineItem", "rows": lti_reag_ags_li_rows}, indent=2)

@dataclass
class LtiReportAggregatorNonceRegistryRecord:
    """Analytical Report Aggregator record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_reag_stage: str = "REGISTERED"
    token_skew_reag: float = 17.7
    lti_reag_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "reag", "nonce_registry"])
    lti_reag_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_reag(self, weight: float = 1.84) -> float:
        """Evaluate reag weighted token_skew score for NonceRegistry."""
        lti_reag_nonce__raw = (self.token_skew_reag * weight) + 1.7
        lti_reag_nonce__clamped = max(16.0, min(137.0, lti_reag_nonce__raw))
        return round(lti_reag_nonce__clamped, 4)

    def validate_nonce_registry_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry report_aggregator invariants and token_skew bounds [16.0, 137.0]."""
        lti_reag_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_reag_nonce__issues.append("LTI-reag-05: missing nonce_registry_id")
        if self.token_skew_reag < 16.0 or self.token_skew_reag > 137.0:
            lti_reag_nonce__issues.append(f"LTI-reag-05: token_skew={self.token_skew_reag} outside [16.0, 137.0]")
        if self.lti_reag_stage not in LTI_REPORT_AGGREGATOR_STATES:
            lti_reag_nonce__issues.append(f"LTI-reag-05: invalid stage {self.lti_reag_stage}")
        return len(lti_reag_nonce__issues) == 0, lti_reag_nonce__issues


class LtiReportAggregatorNonceRegistryProcessor:
    """Analytical Report Aggregator processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 137
    LTI_NONCE_REGISTRY_FACTOR = 1.84

    def __init__(self):
        self._lti_reag_nonce__registry: Dict[str, LtiReportAggregatorNonceRegistryRecord] = {}
        self._lti_reag_nonce__audit: List[str] = []

    def upsert_nonce_registry_reag(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiReportAggregatorNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in report_aggregator."""
        lti_reag_nonce__rec = LtiReportAggregatorNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_reag_stage=stage,
            token_skew_reag=float(value),
        )
        self._lti_reag_nonce__registry[rec_id] = lti_reag_nonce__rec
        self._lti_reag_nonce__audit.append(f"LTI:reag:NonceRegistry:{rec_id}={value:.2f}")
        return lti_reag_nonce__rec

    def evaluate_nonce_registry_cohort(self, lti_reag_nonce__samples: List[float]) -> Dict[str, Any]:
        """Compute NonceRegistry cohort dispersion and z-score outlier count."""
        if not lti_reag_nonce__samples:
            return {"entity": "NonceRegistry", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        lti_reag_nonce__scaled = [round((v * self.LTI_NONCE_REGISTRY_FACTOR) + 1.7, 4) for v in lti_reag_nonce__samples]
        lti_reag_nonce__n = len(lti_reag_nonce__scaled)
        lti_reag_nonce__mean = sum(lti_reag_nonce__scaled) / float(lti_reag_nonce__n)
        lti_reag_nonce__var = sum((x - lti_reag_nonce__mean) ** 2 for x in lti_reag_nonce__scaled) / float(lti_reag_nonce__n)
        lti_reag_nonce__std = math.sqrt(lti_reag_nonce__var) or 1e-6
        lti_reag_nonce__outliers = sum(1 for x in lti_reag_nonce__scaled if abs(x - lti_reag_nonce__mean) > 2.0 * lti_reag_nonce__std)
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "count": lti_reag_nonce__n,
            "mean": round(lti_reag_nonce__mean, 4),
            "std_dev": round(lti_reag_nonce__std, 4),
            "outliers": lti_reag_nonce__outliers,
        }

    def filter_nonce_registry_above_reag(self, min_token_skew: float = 30.0) -> List[LtiReportAggregatorNonceRegistryRecord]:
        """Return NonceRegistry records in report_aggregator where token_skew_reag >= threshold."""
        return [r for r in self._lti_reag_nonce__registry.values() if r.token_skew_reag >= min_token_skew]

    def export_nonce_registry_snapshot_reag(self) -> str:
        """Serialize NonceRegistry report_aggregator registry state as JSON snapshot."""
        lti_reag_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_reag_stage,
                "token_skew": r.token_skew_reag,
                "score": r.compute_nonce_registry_score_reag(),
            }
            for r in self._lti_reag_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "report_aggregator", "entity": "NonceRegistry", "rows": lti_reag_nonce__rows}, indent=2)

@dataclass
class LtiReportAggregatorLaunchClaimRecord:
    """Analytical Report Aggregator record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_reag_stage: str = "LAUNCHED"
    lineitem_max_reag: float = 2.6
    lti_reag_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "reag", "launch_claim"])
    lti_reag_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_reag(self, weight: float = 1.16) -> float:
        """Evaluate reag weighted lineitem_max score for LaunchClaim."""
        lti_reag_launch_raw = (self.lineitem_max_reag * weight) + 0.6
        lti_reag_launch_clamped = max(2.0, min(166.0, lti_reag_launch_raw))
        return round(lti_reag_launch_clamped, 4)

    def validate_launch_claim_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim report_aggregator invariants and lineitem_max bounds [2.0, 166.0]."""
        lti_reag_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_reag_launch_issues.append("LTI-reag-06: missing launch_claim_id")
        if self.lineitem_max_reag < 2.0 or self.lineitem_max_reag > 166.0:
            lti_reag_launch_issues.append(f"LTI-reag-06: lineitem_max={self.lineitem_max_reag} outside [2.0, 166.0]")
        if self.lti_reag_stage not in LTI_REPORT_AGGREGATOR_STATES:
            lti_reag_launch_issues.append(f"LTI-reag-06: invalid stage {self.lti_reag_stage}")
        return len(lti_reag_launch_issues) == 0, lti_reag_launch_issues


class LtiReportAggregatorLaunchClaimProcessor:
    """Analytical Report Aggregator processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 166
    LTI_LAUNCH_CLAIM_FACTOR = 1.16

    def __init__(self):
        self._lti_reag_launch_registry: Dict[str, LtiReportAggregatorLaunchClaimRecord] = {}
        self._lti_reag_launch_audit: List[str] = []

    def upsert_launch_claim_reag(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiReportAggregatorLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in report_aggregator."""
        lti_reag_launch_rec = LtiReportAggregatorLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_reag_stage=stage,
            lineitem_max_reag=float(value),
        )
        self._lti_reag_launch_registry[rec_id] = lti_reag_launch_rec
        self._lti_reag_launch_audit.append(f"LTI:reag:LaunchClaim:{rec_id}={value:.2f}")
        return lti_reag_launch_rec

    def smooth_launch_claim_series(self, lti_reag_launch_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over LaunchClaim lineitem_max time series."""
        if not lti_reag_launch_series:
            return {"entity": "LaunchClaim", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        lti_reag_launch_ema = lti_reag_launch_series[0] * self.LTI_LAUNCH_CLAIM_FACTOR
        lti_reag_launch_prev = lti_reag_launch_ema
        for lti_reag_launch_pt in lti_reag_launch_series[1:]:
            lti_reag_launch_prev = lti_reag_launch_ema
            lti_reag_launch_adj = (lti_reag_launch_pt * self.LTI_LAUNCH_CLAIM_FACTOR) + 0.6
            lti_reag_launch_ema = (alpha * lti_reag_launch_adj) + ((1.0 - alpha) * lti_reag_launch_ema)
        return {
            "entity": "LaunchClaim",
            "metric": "lineitem_max",
            "ema": round(lti_reag_launch_ema, 4),
            "slope": round(lti_reag_launch_ema - lti_reag_launch_prev, 4),
        }

    def filter_launch_claim_above_reag(self, min_lineitem_max: float = 19.5) -> List[LtiReportAggregatorLaunchClaimRecord]:
        """Return LaunchClaim records in report_aggregator where lineitem_max_reag >= threshold."""
        return [r for r in self._lti_reag_launch_registry.values() if r.lineitem_max_reag >= min_lineitem_max]

    def export_launch_claim_snapshot_reag(self) -> str:
        """Serialize LaunchClaim report_aggregator registry state as JSON snapshot."""
        lti_reag_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_reag_stage,
                "lineitem_max": r.lineitem_max_reag,
                "score": r.compute_launch_claim_score_reag(),
            }
            for r in self._lti_reag_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "report_aggregator", "entity": "LaunchClaim", "rows": lti_reag_launch_rows}, indent=2)
