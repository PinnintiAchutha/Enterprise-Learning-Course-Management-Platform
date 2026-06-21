"""Enterprise LMS Lti: Alert & Notification Dispatcher.

Domain Code: LTI | Module: lti.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
LTI_NOTIFICATION_DISPATCHER_SEED = 348
LTI_NOTIFICATION_DISPATCHER_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_NOTIFICATION_DISPATCHER_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiNotificationDispatcherDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.73
    lineitem_max: float = 1.9
    launch_latency: float = 88.0
    key_age_days: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_notification_dispatcher_348"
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

class LtiNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Lti (LTI)."""

    def __init__(self, capacity: int = 448):
        self.capacity = capacity
        self._lti_notification_dispatcher_items: Dict[str, LtiNotificationDispatcherDescriptor] = {}
        self._lti_notification_dispatcher_events: List[str] = []

    def register_tool_deployment_lti(self, item: LtiNotificationDispatcherDescriptor) -> LtiNotificationDispatcherDescriptor:
        """Register ToolDeployment descriptor inside Lti notification_dispatcher."""
        uid = item.lti_uid
        self._lti_notification_dispatcher_items[uid] = item
        self._lti_notification_dispatcher_events.append(f"LTI:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_jwks_keyring_lti(self) -> Dict[str, Any]:
        """Summarize token_skew and lineitem_max across registered JwksKeyring records."""
        items = list(self._lti_notification_dispatcher_items.values())
        if not items:
            return {"domain": "lti", "archetype": "notification_dispatcher", "count": 0, "token_skew_avg": 0.0}
        avg_m0 = sum(getattr(it, "token_skew", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lineitem_max", 0.0) for it in items) / len(items)
        return {
            "domain": "lti",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "token_skew_avg": round(avg_m0, 4),
            "lineitem_max_avg": round(avg_m1, 4),
        }

@dataclass
class LtiNotificationDispatcherToolDeploymentRecord:
    """Alert & Notification Dispatcher record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_nodi_stage: str = "REGISTERED"
    token_skew_nodi: float = 25.0
    lti_nodi_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "nodi", "tool_deployment"])
    lti_nodi_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_nodi(self, weight: float = 1.08) -> float:
        """Evaluate nodi weighted token_skew score for ToolDeployment."""
        lti_nodi_tool_d_raw = (self.token_skew_nodi * weight) + 1.0
        lti_nodi_tool_d_clamped = max(24.0, min(98.0, lti_nodi_tool_d_raw))
        return round(lti_nodi_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment notification_dispatcher invariants and token_skew bounds [24.0, 98.0]."""
        lti_nodi_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_nodi_tool_d_issues.append("LTI-nodi-01: missing tool_deployment_id")
        if self.token_skew_nodi < 24.0 or self.token_skew_nodi > 98.0:
            lti_nodi_tool_d_issues.append(f"LTI-nodi-01: token_skew={self.token_skew_nodi} outside [24.0, 98.0]")
        if self.lti_nodi_stage not in LTI_NOTIFICATION_DISPATCHER_STATES:
            lti_nodi_tool_d_issues.append(f"LTI-nodi-01: invalid stage {self.lti_nodi_stage}")
        return len(lti_nodi_tool_d_issues) == 0, lti_nodi_tool_d_issues


class LtiNotificationDispatcherToolDeploymentProcessor:
    """Alert & Notification Dispatcher processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 98
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.08

    def __init__(self):
        self._lti_nodi_tool_d_registry: Dict[str, LtiNotificationDispatcherToolDeploymentRecord] = {}
        self._lti_nodi_tool_d_audit: List[str] = []

    def upsert_tool_deployment_nodi(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiNotificationDispatcherToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in notification_dispatcher."""
        lti_nodi_tool_d_rec = LtiNotificationDispatcherToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_nodi_stage=stage,
            token_skew_nodi=float(value),
        )
        self._lti_nodi_tool_d_registry[rec_id] = lti_nodi_tool_d_rec
        self._lti_nodi_tool_d_audit.append(f"LTI:nodi:ToolDeployment:{rec_id}={value:.2f}")
        return lti_nodi_tool_d_rec

    def quantiles_tool_deployment_band(self, lti_nodi_tool_d_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ToolDeployment token_skew."""
        if not lti_nodi_tool_d_values:
            return {"entity": "ToolDeployment", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_nodi_tool_d_sorted = sorted(round(v * self.LTI_TOOL_DEPLOYMENT_FACTOR + 1.0, 4) for v in lti_nodi_tool_d_values)
        lti_nodi_tool_d_k = len(lti_nodi_tool_d_sorted) - 1
        lti_nodi_tool_d_p25 = lti_nodi_tool_d_sorted[int(0.25 * lti_nodi_tool_d_k)]
        lti_nodi_tool_d_p50 = lti_nodi_tool_d_sorted[int(0.50 * lti_nodi_tool_d_k)]
        lti_nodi_tool_d_p90 = lti_nodi_tool_d_sorted[int(0.90 * lti_nodi_tool_d_k)]
        return {
            "entity": "ToolDeployment",
            "metric": "token_skew",
            "p25": lti_nodi_tool_d_p25,
            "p50": lti_nodi_tool_d_p50,
            "p90": lti_nodi_tool_d_p90,
        }

    def filter_tool_deployment_above_nodi(self, min_token_skew: float = 24.0) -> List[LtiNotificationDispatcherToolDeploymentRecord]:
        """Return ToolDeployment records in notification_dispatcher where token_skew_nodi >= threshold."""
        return [r for r in self._lti_nodi_tool_d_registry.values() if r.token_skew_nodi >= min_token_skew]

    def export_tool_deployment_snapshot_nodi(self) -> str:
        """Serialize ToolDeployment notification_dispatcher registry state as JSON snapshot."""
        lti_nodi_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_nodi_stage,
                "token_skew": r.token_skew_nodi,
                "score": r.compute_tool_deployment_score_nodi(),
            }
            for r in self._lti_nodi_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "notification_dispatcher", "entity": "ToolDeployment", "rows": lti_nodi_tool_d_rows}, indent=2)

@dataclass
class LtiNotificationDispatcherJwksKeyringRecord:
    """Alert & Notification Dispatcher record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_nodi_stage: str = "LAUNCHED"
    lineitem_max_nodi: float = 12.9
    lti_nodi_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "nodi", "jwks_keyring"])
    lti_nodi_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_nodi(self, weight: float = 1.25) -> float:
        """Evaluate nodi weighted lineitem_max score for JwksKeyring."""
        lti_nodi_jwks_k_raw = (self.lineitem_max_nodi * weight) + 2.9
        lti_nodi_jwks_k_clamped = max(10.0, min(127.0, lti_nodi_jwks_k_raw))
        return round(lti_nodi_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring notification_dispatcher invariants and lineitem_max bounds [10.0, 127.0]."""
        lti_nodi_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_nodi_jwks_k_issues.append("LTI-nodi-02: missing jwks_keyring_id")
        if self.lineitem_max_nodi < 10.0 or self.lineitem_max_nodi > 127.0:
            lti_nodi_jwks_k_issues.append(f"LTI-nodi-02: lineitem_max={self.lineitem_max_nodi} outside [10.0, 127.0]")
        if self.lti_nodi_stage not in LTI_NOTIFICATION_DISPATCHER_STATES:
            lti_nodi_jwks_k_issues.append(f"LTI-nodi-02: invalid stage {self.lti_nodi_stage}")
        return len(lti_nodi_jwks_k_issues) == 0, lti_nodi_jwks_k_issues


class LtiNotificationDispatcherJwksKeyringProcessor:
    """Alert & Notification Dispatcher processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 127
    LTI_JWKS_KEYRING_FACTOR = 1.25

    def __init__(self):
        self._lti_nodi_jwks_k_registry: Dict[str, LtiNotificationDispatcherJwksKeyringRecord] = {}
        self._lti_nodi_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_nodi(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiNotificationDispatcherJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in notification_dispatcher."""
        lti_nodi_jwks_k_rec = LtiNotificationDispatcherJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_nodi_stage=stage,
            lineitem_max_nodi=float(value),
        )
        self._lti_nodi_jwks_k_registry[rec_id] = lti_nodi_jwks_k_rec
        self._lti_nodi_jwks_k_audit.append(f"LTI:nodi:JwksKeyring:{rec_id}={value:.2f}")
        return lti_nodi_jwks_k_rec

    def audit_jwks_keyring_drift(self, lti_nodi_jwks_k_obs: List[float]) -> Dict[str, Any]:
        """Evaluate JwksKeyring threshold drift and integrity digest."""
        lti_nodi_jwks_k_breaches = [x for x in lti_nodi_jwks_k_obs if x < 10.0 or x > 127.0]
        lti_nodi_jwks_k_digest_src = f"LTI:nodi:JwksKeyring:{len(lti_nodi_jwks_k_obs)}:{len(lti_nodi_jwks_k_breaches)}"
        lti_nodi_jwks_k_digest = hashlib.sha256(lti_nodi_jwks_k_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_nodi_jwks_k_ratio = round(len(lti_nodi_jwks_k_breaches) / float(len(lti_nodi_jwks_k_obs)), 4) if lti_nodi_jwks_k_obs else 0.0
        return {
            "entity": "JwksKeyring",
            "total": len(lti_nodi_jwks_k_obs),
            "breaches": len(lti_nodi_jwks_k_breaches),
            "breach_ratio": lti_nodi_jwks_k_ratio,
            "digest": lti_nodi_jwks_k_digest,
        }

    def filter_jwks_keyring_above_nodi(self, min_lineitem_max: float = 13.5) -> List[LtiNotificationDispatcherJwksKeyringRecord]:
        """Return JwksKeyring records in notification_dispatcher where lineitem_max_nodi >= threshold."""
        return [r for r in self._lti_nodi_jwks_k_registry.values() if r.lineitem_max_nodi >= min_lineitem_max]

    def export_jwks_keyring_snapshot_nodi(self) -> str:
        """Serialize JwksKeyring notification_dispatcher registry state as JSON snapshot."""
        lti_nodi_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_nodi_stage,
                "lineitem_max": r.lineitem_max_nodi,
                "score": r.compute_jwks_keyring_score_nodi(),
            }
            for r in self._lti_nodi_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "notification_dispatcher", "entity": "JwksKeyring", "rows": lti_nodi_jwks_k_rows}, indent=2)

@dataclass
class LtiNotificationDispatcherDeepLinkItemRecord:
    """Alert & Notification Dispatcher record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_nodi_stage: str = "LINKED"
    launch_latency_nodi: float = 21.1
    lti_nodi_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "nodi", "deep_link_item"])
    lti_nodi_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_nodi(self, weight: float = 1.42) -> float:
        """Evaluate nodi weighted launch_latency score for DeepLinkItem."""
        lti_nodi_deep_l_raw = (self.launch_latency_nodi * weight) + 0.1
        lti_nodi_deep_l_clamped = max(21.0, min(156.0, lti_nodi_deep_l_raw))
        return round(lti_nodi_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem notification_dispatcher invariants and launch_latency bounds [21.0, 156.0]."""
        lti_nodi_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_nodi_deep_l_issues.append("LTI-nodi-03: missing deep_link_item_id")
        if self.launch_latency_nodi < 21.0 or self.launch_latency_nodi > 156.0:
            lti_nodi_deep_l_issues.append(f"LTI-nodi-03: launch_latency={self.launch_latency_nodi} outside [21.0, 156.0]")
        if self.lti_nodi_stage not in LTI_NOTIFICATION_DISPATCHER_STATES:
            lti_nodi_deep_l_issues.append(f"LTI-nodi-03: invalid stage {self.lti_nodi_stage}")
        return len(lti_nodi_deep_l_issues) == 0, lti_nodi_deep_l_issues


class LtiNotificationDispatcherDeepLinkItemProcessor:
    """Alert & Notification Dispatcher processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 156
    LTI_DEEP_LINK_ITEM_FACTOR = 1.42

    def __init__(self):
        self._lti_nodi_deep_l_registry: Dict[str, LtiNotificationDispatcherDeepLinkItemRecord] = {}
        self._lti_nodi_deep_l_audit: List[str] = []

    def upsert_deep_link_item_nodi(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiNotificationDispatcherDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in notification_dispatcher."""
        lti_nodi_deep_l_rec = LtiNotificationDispatcherDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_nodi_stage=stage,
            launch_latency_nodi=float(value),
        )
        self._lti_nodi_deep_l_registry[rec_id] = lti_nodi_deep_l_rec
        self._lti_nodi_deep_l_audit.append(f"LTI:nodi:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_nodi_deep_l_rec

    def entropy_deep_link_item_buckets(self, lti_nodi_deep_l_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for DeepLinkItem."""
        if not lti_nodi_deep_l_points:
            return {"entity": "DeepLinkItem", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        lti_nodi_deep_l_lo, lti_nodi_deep_l_hi = min(lti_nodi_deep_l_points), max(lti_nodi_deep_l_points)
        lti_nodi_deep_l_span = (lti_nodi_deep_l_hi - lti_nodi_deep_l_lo) or 1.0
        lti_nodi_deep_l_hist = [0] * bins
        for lti_nodi_deep_l_p in lti_nodi_deep_l_points:
            lti_nodi_deep_l_bi = min(bins - 1, int(((lti_nodi_deep_l_p - lti_nodi_deep_l_lo) / lti_nodi_deep_l_span) * bins))
            lti_nodi_deep_l_hist[lti_nodi_deep_l_bi] += 1
        lti_nodi_deep_l_tot = float(len(lti_nodi_deep_l_points))
        lti_nodi_deep_l_ent = -sum((c / lti_nodi_deep_l_tot) * math.log2(c / lti_nodi_deep_l_tot) for c in lti_nodi_deep_l_hist if c > 0)
        return {
            "entity": "DeepLinkItem",
            "bins": lti_nodi_deep_l_hist,
            "entropy": round(lti_nodi_deep_l_ent, 4),
        }

    def filter_deep_link_item_above_nodi(self, min_launch_latency: float = 28.0) -> List[LtiNotificationDispatcherDeepLinkItemRecord]:
        """Return DeepLinkItem records in notification_dispatcher where launch_latency_nodi >= threshold."""
        return [r for r in self._lti_nodi_deep_l_registry.values() if r.launch_latency_nodi >= min_launch_latency]

    def export_deep_link_item_snapshot_nodi(self) -> str:
        """Serialize DeepLinkItem notification_dispatcher registry state as JSON snapshot."""
        lti_nodi_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_nodi_stage,
                "launch_latency": r.launch_latency_nodi,
                "score": r.compute_deep_link_item_score_nodi(),
            }
            for r in self._lti_nodi_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "notification_dispatcher", "entity": "DeepLinkItem", "rows": lti_nodi_deep_l_rows}, indent=2)

@dataclass
class LtiNotificationDispatcherAgsLineItemRecord:
    """Alert & Notification Dispatcher record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_nodi_stage: str = "SYNCED"
    key_age_days_nodi: float = 9.0
    lti_nodi_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "nodi", "ags_line_item"])
    lti_nodi_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_nodi(self, weight: float = 1.59) -> float:
        """Evaluate nodi weighted key_age_days score for AgsLineItem."""
        lti_nodi_ags_li_raw = (self.key_age_days_nodi * weight) + 2.0
        lti_nodi_ags_li_clamped = max(7.0, min(185.0, lti_nodi_ags_li_raw))
        return round(lti_nodi_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem notification_dispatcher invariants and key_age_days bounds [7.0, 185.0]."""
        lti_nodi_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_nodi_ags_li_issues.append("LTI-nodi-04: missing ags_line_item_id")
        if self.key_age_days_nodi < 7.0 or self.key_age_days_nodi > 185.0:
            lti_nodi_ags_li_issues.append(f"LTI-nodi-04: key_age_days={self.key_age_days_nodi} outside [7.0, 185.0]")
        if self.lti_nodi_stage not in LTI_NOTIFICATION_DISPATCHER_STATES:
            lti_nodi_ags_li_issues.append(f"LTI-nodi-04: invalid stage {self.lti_nodi_stage}")
        return len(lti_nodi_ags_li_issues) == 0, lti_nodi_ags_li_issues


class LtiNotificationDispatcherAgsLineItemProcessor:
    """Alert & Notification Dispatcher processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 185
    LTI_AGS_LINE_ITEM_FACTOR = 1.59

    def __init__(self):
        self._lti_nodi_ags_li_registry: Dict[str, LtiNotificationDispatcherAgsLineItemRecord] = {}
        self._lti_nodi_ags_li_audit: List[str] = []

    def upsert_ags_line_item_nodi(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiNotificationDispatcherAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in notification_dispatcher."""
        lti_nodi_ags_li_rec = LtiNotificationDispatcherAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_nodi_stage=stage,
            key_age_days_nodi=float(value),
        )
        self._lti_nodi_ags_li_registry[rec_id] = lti_nodi_ags_li_rec
        self._lti_nodi_ags_li_audit.append(f"LTI:nodi:AgsLineItem:{rec_id}={value:.2f}")
        return lti_nodi_ags_li_rec

    def evaluate_ags_line_item_cohort(self, lti_nodi_ags_li_samples: List[float]) -> Dict[str, Any]:
        """Compute AgsLineItem cohort dispersion and z-score outlier count."""
        if not lti_nodi_ags_li_samples:
            return {"entity": "AgsLineItem", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        lti_nodi_ags_li_scaled = [round((v * self.LTI_AGS_LINE_ITEM_FACTOR) + 2.0, 4) for v in lti_nodi_ags_li_samples]
        lti_nodi_ags_li_n = len(lti_nodi_ags_li_scaled)
        lti_nodi_ags_li_mean = sum(lti_nodi_ags_li_scaled) / float(lti_nodi_ags_li_n)
        lti_nodi_ags_li_var = sum((x - lti_nodi_ags_li_mean) ** 2 for x in lti_nodi_ags_li_scaled) / float(lti_nodi_ags_li_n)
        lti_nodi_ags_li_std = math.sqrt(lti_nodi_ags_li_var) or 1e-6
        lti_nodi_ags_li_outliers = sum(1 for x in lti_nodi_ags_li_scaled if abs(x - lti_nodi_ags_li_mean) > 2.0 * lti_nodi_ags_li_std)
        return {
            "entity": "AgsLineItem",
            "metric": "key_age_days",
            "count": lti_nodi_ags_li_n,
            "mean": round(lti_nodi_ags_li_mean, 4),
            "std_dev": round(lti_nodi_ags_li_std, 4),
            "outliers": lti_nodi_ags_li_outliers,
        }

    def filter_ags_line_item_above_nodi(self, min_key_age_days: float = 17.5) -> List[LtiNotificationDispatcherAgsLineItemRecord]:
        """Return AgsLineItem records in notification_dispatcher where key_age_days_nodi >= threshold."""
        return [r for r in self._lti_nodi_ags_li_registry.values() if r.key_age_days_nodi >= min_key_age_days]

    def export_ags_line_item_snapshot_nodi(self) -> str:
        """Serialize AgsLineItem notification_dispatcher registry state as JSON snapshot."""
        lti_nodi_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_nodi_stage,
                "key_age_days": r.key_age_days_nodi,
                "score": r.compute_ags_line_item_score_nodi(),
            }
            for r in self._lti_nodi_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "notification_dispatcher", "entity": "AgsLineItem", "rows": lti_nodi_ags_li_rows}, indent=2)

@dataclass
class LtiNotificationDispatcherNonceRegistryRecord:
    """Alert & Notification Dispatcher record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_nodi_stage: str = "REGISTERED"
    token_skew_nodi: float = 21.9
    lti_nodi_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "nodi", "nonce_registry"])
    lti_nodi_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_nodi(self, weight: float = 1.76) -> float:
        """Evaluate nodi weighted token_skew score for NonceRegistry."""
        lti_nodi_nonce__raw = (self.token_skew_nodi * weight) + 3.9
        lti_nodi_nonce__clamped = max(18.0, min(64.0, lti_nodi_nonce__raw))
        return round(lti_nodi_nonce__clamped, 4)

    def validate_nonce_registry_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry notification_dispatcher invariants and token_skew bounds [18.0, 64.0]."""
        lti_nodi_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_nodi_nonce__issues.append("LTI-nodi-05: missing nonce_registry_id")
        if self.token_skew_nodi < 18.0 or self.token_skew_nodi > 64.0:
            lti_nodi_nonce__issues.append(f"LTI-nodi-05: token_skew={self.token_skew_nodi} outside [18.0, 64.0]")
        if self.lti_nodi_stage not in LTI_NOTIFICATION_DISPATCHER_STATES:
            lti_nodi_nonce__issues.append(f"LTI-nodi-05: invalid stage {self.lti_nodi_stage}")
        return len(lti_nodi_nonce__issues) == 0, lti_nodi_nonce__issues


class LtiNotificationDispatcherNonceRegistryProcessor:
    """Alert & Notification Dispatcher processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 64
    LTI_NONCE_REGISTRY_FACTOR = 1.76

    def __init__(self):
        self._lti_nodi_nonce__registry: Dict[str, LtiNotificationDispatcherNonceRegistryRecord] = {}
        self._lti_nodi_nonce__audit: List[str] = []

    def upsert_nonce_registry_nodi(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiNotificationDispatcherNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in notification_dispatcher."""
        lti_nodi_nonce__rec = LtiNotificationDispatcherNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_nodi_stage=stage,
            token_skew_nodi=float(value),
        )
        self._lti_nodi_nonce__registry[rec_id] = lti_nodi_nonce__rec
        self._lti_nodi_nonce__audit.append(f"LTI:nodi:NonceRegistry:{rec_id}={value:.2f}")
        return lti_nodi_nonce__rec

    def smooth_nonce_registry_series(self, lti_nodi_nonce__series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over NonceRegistry token_skew time series."""
        if not lti_nodi_nonce__series:
            return {"entity": "NonceRegistry", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        lti_nodi_nonce__ema = lti_nodi_nonce__series[0] * self.LTI_NONCE_REGISTRY_FACTOR
        lti_nodi_nonce__prev = lti_nodi_nonce__ema
        for lti_nodi_nonce__pt in lti_nodi_nonce__series[1:]:
            lti_nodi_nonce__prev = lti_nodi_nonce__ema
            lti_nodi_nonce__adj = (lti_nodi_nonce__pt * self.LTI_NONCE_REGISTRY_FACTOR) + 3.9
            lti_nodi_nonce__ema = (alpha * lti_nodi_nonce__adj) + ((1.0 - alpha) * lti_nodi_nonce__ema)
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "ema": round(lti_nodi_nonce__ema, 4),
            "slope": round(lti_nodi_nonce__ema - lti_nodi_nonce__prev, 4),
        }

    def filter_nonce_registry_above_nodi(self, min_token_skew: float = 32.0) -> List[LtiNotificationDispatcherNonceRegistryRecord]:
        """Return NonceRegistry records in notification_dispatcher where token_skew_nodi >= threshold."""
        return [r for r in self._lti_nodi_nonce__registry.values() if r.token_skew_nodi >= min_token_skew]

    def export_nonce_registry_snapshot_nodi(self) -> str:
        """Serialize NonceRegistry notification_dispatcher registry state as JSON snapshot."""
        lti_nodi_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_nodi_stage,
                "token_skew": r.token_skew_nodi,
                "score": r.compute_nonce_registry_score_nodi(),
            }
            for r in self._lti_nodi_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "notification_dispatcher", "entity": "NonceRegistry", "rows": lti_nodi_nonce__rows}, indent=2)

@dataclass
class LtiNotificationDispatcherLaunchClaimRecord:
    """Alert & Notification Dispatcher record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_nodi_stage: str = "LAUNCHED"
    lineitem_max_nodi: float = 5.1
    lti_nodi_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "nodi", "launch_claim"])
    lti_nodi_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_nodi(self, weight: float = 1.08) -> float:
        """Evaluate nodi weighted lineitem_max score for LaunchClaim."""
        lti_nodi_launch_raw = (self.lineitem_max_nodi * weight) + 1.1
        lti_nodi_launch_clamped = max(4.0, min(93.0, lti_nodi_launch_raw))
        return round(lti_nodi_launch_clamped, 4)

    def validate_launch_claim_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim notification_dispatcher invariants and lineitem_max bounds [4.0, 93.0]."""
        lti_nodi_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_nodi_launch_issues.append("LTI-nodi-06: missing launch_claim_id")
        if self.lineitem_max_nodi < 4.0 or self.lineitem_max_nodi > 93.0:
            lti_nodi_launch_issues.append(f"LTI-nodi-06: lineitem_max={self.lineitem_max_nodi} outside [4.0, 93.0]")
        if self.lti_nodi_stage not in LTI_NOTIFICATION_DISPATCHER_STATES:
            lti_nodi_launch_issues.append(f"LTI-nodi-06: invalid stage {self.lti_nodi_stage}")
        return len(lti_nodi_launch_issues) == 0, lti_nodi_launch_issues


class LtiNotificationDispatcherLaunchClaimProcessor:
    """Alert & Notification Dispatcher processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 93
    LTI_LAUNCH_CLAIM_FACTOR = 1.08

    def __init__(self):
        self._lti_nodi_launch_registry: Dict[str, LtiNotificationDispatcherLaunchClaimRecord] = {}
        self._lti_nodi_launch_audit: List[str] = []

    def upsert_launch_claim_nodi(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiNotificationDispatcherLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in notification_dispatcher."""
        lti_nodi_launch_rec = LtiNotificationDispatcherLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_nodi_stage=stage,
            lineitem_max_nodi=float(value),
        )
        self._lti_nodi_launch_registry[rec_id] = lti_nodi_launch_rec
        self._lti_nodi_launch_audit.append(f"LTI:nodi:LaunchClaim:{rec_id}={value:.2f}")
        return lti_nodi_launch_rec

    def quantiles_launch_claim_band(self, lti_nodi_launch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LaunchClaim lineitem_max."""
        if not lti_nodi_launch_values:
            return {"entity": "LaunchClaim", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_nodi_launch_sorted = sorted(round(v * self.LTI_LAUNCH_CLAIM_FACTOR + 1.1, 4) for v in lti_nodi_launch_values)
        lti_nodi_launch_k = len(lti_nodi_launch_sorted) - 1
        lti_nodi_launch_p25 = lti_nodi_launch_sorted[int(0.25 * lti_nodi_launch_k)]
        lti_nodi_launch_p50 = lti_nodi_launch_sorted[int(0.50 * lti_nodi_launch_k)]
        lti_nodi_launch_p90 = lti_nodi_launch_sorted[int(0.90 * lti_nodi_launch_k)]
        return {
            "entity": "LaunchClaim",
            "metric": "lineitem_max",
            "p25": lti_nodi_launch_p25,
            "p50": lti_nodi_launch_p50,
            "p90": lti_nodi_launch_p90,
        }

    def filter_launch_claim_above_nodi(self, min_lineitem_max: float = 21.5) -> List[LtiNotificationDispatcherLaunchClaimRecord]:
        """Return LaunchClaim records in notification_dispatcher where lineitem_max_nodi >= threshold."""
        return [r for r in self._lti_nodi_launch_registry.values() if r.lineitem_max_nodi >= min_lineitem_max]

    def export_launch_claim_snapshot_nodi(self) -> str:
        """Serialize LaunchClaim notification_dispatcher registry state as JSON snapshot."""
        lti_nodi_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_nodi_stage,
                "lineitem_max": r.lineitem_max_nodi,
                "score": r.compute_launch_claim_score_nodi(),
            }
            for r in self._lti_nodi_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "notification_dispatcher", "entity": "LaunchClaim", "rows": lti_nodi_launch_rows}, indent=2)
