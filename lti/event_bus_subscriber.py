"""Enterprise LMS Lti: Domain Event Bus Subscriber.

Domain Code: LTI | Module: lti.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
LTI_EVENT_BUS_SUBSCRIBER_SEED = 250
LTI_EVENT_BUS_SUBSCRIBER_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_EVENT_BUS_SUBSCRIBER_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiEventBusSubscriberDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.25
    lineitem_max: float = 1.5
    launch_latency: float = 80.0
    key_age_days: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_event_bus_subscriber_250"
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

class LtiEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Lti (LTI)."""

    def __init__(self, capacity: int = 350):
        self.capacity = capacity
        self._lti_event_bus_subscriber_items: Dict[str, LtiEventBusSubscriberDescriptor] = {}
        self._lti_event_bus_subscriber_events: List[str] = []

    def register_tool_deployment_lti(self, item: LtiEventBusSubscriberDescriptor) -> LtiEventBusSubscriberDescriptor:
        """Register ToolDeployment descriptor inside Lti event_bus_subscriber."""
        uid = item.lti_uid
        self._lti_event_bus_subscriber_items[uid] = item
        self._lti_event_bus_subscriber_events.append(f"LTI:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_jwks_keyring_lti(self) -> Dict[str, Any]:
        """Summarize token_skew and lineitem_max across registered JwksKeyring records."""
        items = list(self._lti_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "lti", "archetype": "event_bus_subscriber", "count": 0, "token_skew_avg": 0.0}
        avg_m0 = sum(getattr(it, "token_skew", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lineitem_max", 0.0) for it in items) / len(items)
        return {
            "domain": "lti",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "token_skew_avg": round(avg_m0, 4),
            "lineitem_max_avg": round(avg_m1, 4),
        }

@dataclass
class LtiEventBusSubscriberToolDeploymentRecord:
    """Domain Event Bus Subscriber record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_evbusu_stage: str = "REGISTERED"
    token_skew_evbusu: float = 5.5
    lti_evbusu_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "evbusu", "tool_deployment"])
    lti_evbusu_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_evbusu(self, weight: float = 1.8) -> float:
        """Evaluate evbusu weighted token_skew score for ToolDeployment."""
        lti_evbusu_tool_d_raw = (self.token_skew_evbusu * weight) + 4.5
        lti_evbusu_tool_d_clamped = max(1.0, min(150.0, lti_evbusu_tool_d_raw))
        return round(lti_evbusu_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment event_bus_subscriber invariants and token_skew bounds [1.0, 150.0]."""
        lti_evbusu_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_evbusu_tool_d_issues.append("LTI-evbusu-01: missing tool_deployment_id")
        if self.token_skew_evbusu < 1.0 or self.token_skew_evbusu > 150.0:
            lti_evbusu_tool_d_issues.append(f"LTI-evbusu-01: token_skew={self.token_skew_evbusu} outside [1.0, 150.0]")
        if self.lti_evbusu_stage not in LTI_EVENT_BUS_SUBSCRIBER_STATES:
            lti_evbusu_tool_d_issues.append(f"LTI-evbusu-01: invalid stage {self.lti_evbusu_stage}")
        return len(lti_evbusu_tool_d_issues) == 0, lti_evbusu_tool_d_issues


class LtiEventBusSubscriberToolDeploymentProcessor:
    """Domain Event Bus Subscriber processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 150
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.8

    def __init__(self):
        self._lti_evbusu_tool_d_registry: Dict[str, LtiEventBusSubscriberToolDeploymentRecord] = {}
        self._lti_evbusu_tool_d_audit: List[str] = []

    def upsert_tool_deployment_evbusu(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiEventBusSubscriberToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in event_bus_subscriber."""
        lti_evbusu_tool_d_rec = LtiEventBusSubscriberToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_evbusu_stage=stage,
            token_skew_evbusu=float(value),
        )
        self._lti_evbusu_tool_d_registry[rec_id] = lti_evbusu_tool_d_rec
        self._lti_evbusu_tool_d_audit.append(f"LTI:evbusu:ToolDeployment:{rec_id}={value:.2f}")
        return lti_evbusu_tool_d_rec

    def audit_tool_deployment_drift(self, lti_evbusu_tool_d_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ToolDeployment threshold drift and integrity digest."""
        lti_evbusu_tool_d_breaches = [x for x in lti_evbusu_tool_d_obs if x < 1.0 or x > 150.0]
        lti_evbusu_tool_d_digest_src = f"LTI:evbusu:ToolDeployment:{len(lti_evbusu_tool_d_obs)}:{len(lti_evbusu_tool_d_breaches)}"
        lti_evbusu_tool_d_digest = hashlib.sha256(lti_evbusu_tool_d_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_evbusu_tool_d_ratio = round(len(lti_evbusu_tool_d_breaches) / float(len(lti_evbusu_tool_d_obs)), 4) if lti_evbusu_tool_d_obs else 0.0
        return {
            "entity": "ToolDeployment",
            "total": len(lti_evbusu_tool_d_obs),
            "breaches": len(lti_evbusu_tool_d_breaches),
            "breach_ratio": lti_evbusu_tool_d_ratio,
            "digest": lti_evbusu_tool_d_digest,
        }

    def filter_tool_deployment_above_evbusu(self, min_token_skew: float = 1.0) -> List[LtiEventBusSubscriberToolDeploymentRecord]:
        """Return ToolDeployment records in event_bus_subscriber where token_skew_evbusu >= threshold."""
        return [r for r in self._lti_evbusu_tool_d_registry.values() if r.token_skew_evbusu >= min_token_skew]

    def export_tool_deployment_snapshot_evbusu(self) -> str:
        """Serialize ToolDeployment event_bus_subscriber registry state as JSON snapshot."""
        lti_evbusu_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_evbusu_stage,
                "token_skew": r.token_skew_evbusu,
                "score": r.compute_tool_deployment_score_evbusu(),
            }
            for r in self._lti_evbusu_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "event_bus_subscriber", "entity": "ToolDeployment", "rows": lti_evbusu_tool_d_rows}, indent=2)

@dataclass
class LtiEventBusSubscriberJwksKeyringRecord:
    """Domain Event Bus Subscriber record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_evbusu_stage: str = "LAUNCHED"
    lineitem_max_evbusu: float = 13.3
    lti_evbusu_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "evbusu", "jwks_keyring"])
    lti_evbusu_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_evbusu(self, weight: float = 1.12) -> float:
        """Evaluate evbusu weighted lineitem_max score for JwksKeyring."""
        lti_evbusu_jwks_k_raw = (self.lineitem_max_evbusu * weight) + 1.3
        lti_evbusu_jwks_k_clamped = max(12.0, min(179.0, lti_evbusu_jwks_k_raw))
        return round(lti_evbusu_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring event_bus_subscriber invariants and lineitem_max bounds [12.0, 179.0]."""
        lti_evbusu_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_evbusu_jwks_k_issues.append("LTI-evbusu-02: missing jwks_keyring_id")
        if self.lineitem_max_evbusu < 12.0 or self.lineitem_max_evbusu > 179.0:
            lti_evbusu_jwks_k_issues.append(f"LTI-evbusu-02: lineitem_max={self.lineitem_max_evbusu} outside [12.0, 179.0]")
        if self.lti_evbusu_stage not in LTI_EVENT_BUS_SUBSCRIBER_STATES:
            lti_evbusu_jwks_k_issues.append(f"LTI-evbusu-02: invalid stage {self.lti_evbusu_stage}")
        return len(lti_evbusu_jwks_k_issues) == 0, lti_evbusu_jwks_k_issues


class LtiEventBusSubscriberJwksKeyringProcessor:
    """Domain Event Bus Subscriber processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 179
    LTI_JWKS_KEYRING_FACTOR = 1.12

    def __init__(self):
        self._lti_evbusu_jwks_k_registry: Dict[str, LtiEventBusSubscriberJwksKeyringRecord] = {}
        self._lti_evbusu_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_evbusu(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiEventBusSubscriberJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in event_bus_subscriber."""
        lti_evbusu_jwks_k_rec = LtiEventBusSubscriberJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_evbusu_stage=stage,
            lineitem_max_evbusu=float(value),
        )
        self._lti_evbusu_jwks_k_registry[rec_id] = lti_evbusu_jwks_k_rec
        self._lti_evbusu_jwks_k_audit.append(f"LTI:evbusu:JwksKeyring:{rec_id}={value:.2f}")
        return lti_evbusu_jwks_k_rec

    def entropy_jwks_keyring_buckets(self, lti_evbusu_jwks_k_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for JwksKeyring."""
        if not lti_evbusu_jwks_k_points:
            return {"entity": "JwksKeyring", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        lti_evbusu_jwks_k_lo, lti_evbusu_jwks_k_hi = min(lti_evbusu_jwks_k_points), max(lti_evbusu_jwks_k_points)
        lti_evbusu_jwks_k_span = (lti_evbusu_jwks_k_hi - lti_evbusu_jwks_k_lo) or 1.0
        lti_evbusu_jwks_k_hist = [0] * bins
        for lti_evbusu_jwks_k_p in lti_evbusu_jwks_k_points:
            lti_evbusu_jwks_k_bi = min(bins - 1, int(((lti_evbusu_jwks_k_p - lti_evbusu_jwks_k_lo) / lti_evbusu_jwks_k_span) * bins))
            lti_evbusu_jwks_k_hist[lti_evbusu_jwks_k_bi] += 1
        lti_evbusu_jwks_k_tot = float(len(lti_evbusu_jwks_k_points))
        lti_evbusu_jwks_k_ent = -sum((c / lti_evbusu_jwks_k_tot) * math.log2(c / lti_evbusu_jwks_k_tot) for c in lti_evbusu_jwks_k_hist if c > 0)
        return {
            "entity": "JwksKeyring",
            "bins": lti_evbusu_jwks_k_hist,
            "entropy": round(lti_evbusu_jwks_k_ent, 4),
        }

    def filter_jwks_keyring_above_evbusu(self, min_lineitem_max: float = 15.5) -> List[LtiEventBusSubscriberJwksKeyringRecord]:
        """Return JwksKeyring records in event_bus_subscriber where lineitem_max_evbusu >= threshold."""
        return [r for r in self._lti_evbusu_jwks_k_registry.values() if r.lineitem_max_evbusu >= min_lineitem_max]

    def export_jwks_keyring_snapshot_evbusu(self) -> str:
        """Serialize JwksKeyring event_bus_subscriber registry state as JSON snapshot."""
        lti_evbusu_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_evbusu_stage,
                "lineitem_max": r.lineitem_max_evbusu,
                "score": r.compute_jwks_keyring_score_evbusu(),
            }
            for r in self._lti_evbusu_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "event_bus_subscriber", "entity": "JwksKeyring", "rows": lti_evbusu_jwks_k_rows}, indent=2)

@dataclass
class LtiEventBusSubscriberDeepLinkItemRecord:
    """Domain Event Bus Subscriber record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_evbusu_stage: str = "LINKED"
    launch_latency_evbusu: float = 25.8
    lti_evbusu_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "evbusu", "deep_link_item"])
    lti_evbusu_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_evbusu(self, weight: float = 1.29) -> float:
        """Evaluate evbusu weighted launch_latency score for DeepLinkItem."""
        lti_evbusu_deep_l_raw = (self.launch_latency_evbusu * weight) + 2.8
        lti_evbusu_deep_l_clamped = max(23.0, min(58.0, lti_evbusu_deep_l_raw))
        return round(lti_evbusu_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem event_bus_subscriber invariants and launch_latency bounds [23.0, 58.0]."""
        lti_evbusu_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_evbusu_deep_l_issues.append("LTI-evbusu-03: missing deep_link_item_id")
        if self.launch_latency_evbusu < 23.0 or self.launch_latency_evbusu > 58.0:
            lti_evbusu_deep_l_issues.append(f"LTI-evbusu-03: launch_latency={self.launch_latency_evbusu} outside [23.0, 58.0]")
        if self.lti_evbusu_stage not in LTI_EVENT_BUS_SUBSCRIBER_STATES:
            lti_evbusu_deep_l_issues.append(f"LTI-evbusu-03: invalid stage {self.lti_evbusu_stage}")
        return len(lti_evbusu_deep_l_issues) == 0, lti_evbusu_deep_l_issues


class LtiEventBusSubscriberDeepLinkItemProcessor:
    """Domain Event Bus Subscriber processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 58
    LTI_DEEP_LINK_ITEM_FACTOR = 1.29

    def __init__(self):
        self._lti_evbusu_deep_l_registry: Dict[str, LtiEventBusSubscriberDeepLinkItemRecord] = {}
        self._lti_evbusu_deep_l_audit: List[str] = []

    def upsert_deep_link_item_evbusu(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiEventBusSubscriberDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in event_bus_subscriber."""
        lti_evbusu_deep_l_rec = LtiEventBusSubscriberDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_evbusu_stage=stage,
            launch_latency_evbusu=float(value),
        )
        self._lti_evbusu_deep_l_registry[rec_id] = lti_evbusu_deep_l_rec
        self._lti_evbusu_deep_l_audit.append(f"LTI:evbusu:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_evbusu_deep_l_rec

    def evaluate_deep_link_item_cohort(self, lti_evbusu_deep_l_samples: List[float]) -> Dict[str, Any]:
        """Compute DeepLinkItem cohort dispersion and z-score outlier count."""
        if not lti_evbusu_deep_l_samples:
            return {"entity": "DeepLinkItem", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        lti_evbusu_deep_l_scaled = [round((v * self.LTI_DEEP_LINK_ITEM_FACTOR) + 2.8, 4) for v in lti_evbusu_deep_l_samples]
        lti_evbusu_deep_l_n = len(lti_evbusu_deep_l_scaled)
        lti_evbusu_deep_l_mean = sum(lti_evbusu_deep_l_scaled) / float(lti_evbusu_deep_l_n)
        lti_evbusu_deep_l_var = sum((x - lti_evbusu_deep_l_mean) ** 2 for x in lti_evbusu_deep_l_scaled) / float(lti_evbusu_deep_l_n)
        lti_evbusu_deep_l_std = math.sqrt(lti_evbusu_deep_l_var) or 1e-6
        lti_evbusu_deep_l_outliers = sum(1 for x in lti_evbusu_deep_l_scaled if abs(x - lti_evbusu_deep_l_mean) > 2.0 * lti_evbusu_deep_l_std)
        return {
            "entity": "DeepLinkItem",
            "metric": "launch_latency",
            "count": lti_evbusu_deep_l_n,
            "mean": round(lti_evbusu_deep_l_mean, 4),
            "std_dev": round(lti_evbusu_deep_l_std, 4),
            "outliers": lti_evbusu_deep_l_outliers,
        }

    def filter_deep_link_item_above_evbusu(self, min_launch_latency: float = 30.0) -> List[LtiEventBusSubscriberDeepLinkItemRecord]:
        """Return DeepLinkItem records in event_bus_subscriber where launch_latency_evbusu >= threshold."""
        return [r for r in self._lti_evbusu_deep_l_registry.values() if r.launch_latency_evbusu >= min_launch_latency]

    def export_deep_link_item_snapshot_evbusu(self) -> str:
        """Serialize DeepLinkItem event_bus_subscriber registry state as JSON snapshot."""
        lti_evbusu_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_evbusu_stage,
                "launch_latency": r.launch_latency_evbusu,
                "score": r.compute_deep_link_item_score_evbusu(),
            }
            for r in self._lti_evbusu_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "event_bus_subscriber", "entity": "DeepLinkItem", "rows": lti_evbusu_deep_l_rows}, indent=2)

@dataclass
class LtiEventBusSubscriberAgsLineItemRecord:
    """Domain Event Bus Subscriber record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_evbusu_stage: str = "SYNCED"
    key_age_days_evbusu: float = 13.3
    lti_evbusu_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "evbusu", "ags_line_item"])
    lti_evbusu_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_evbusu(self, weight: float = 1.46) -> float:
        """Evaluate evbusu weighted key_age_days score for AgsLineItem."""
        lti_evbusu_ags_li_raw = (self.key_age_days_evbusu * weight) + 4.3
        lti_evbusu_ags_li_clamped = max(9.0, min(87.0, lti_evbusu_ags_li_raw))
        return round(lti_evbusu_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem event_bus_subscriber invariants and key_age_days bounds [9.0, 87.0]."""
        lti_evbusu_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_evbusu_ags_li_issues.append("LTI-evbusu-04: missing ags_line_item_id")
        if self.key_age_days_evbusu < 9.0 or self.key_age_days_evbusu > 87.0:
            lti_evbusu_ags_li_issues.append(f"LTI-evbusu-04: key_age_days={self.key_age_days_evbusu} outside [9.0, 87.0]")
        if self.lti_evbusu_stage not in LTI_EVENT_BUS_SUBSCRIBER_STATES:
            lti_evbusu_ags_li_issues.append(f"LTI-evbusu-04: invalid stage {self.lti_evbusu_stage}")
        return len(lti_evbusu_ags_li_issues) == 0, lti_evbusu_ags_li_issues


class LtiEventBusSubscriberAgsLineItemProcessor:
    """Domain Event Bus Subscriber processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 87
    LTI_AGS_LINE_ITEM_FACTOR = 1.46

    def __init__(self):
        self._lti_evbusu_ags_li_registry: Dict[str, LtiEventBusSubscriberAgsLineItemRecord] = {}
        self._lti_evbusu_ags_li_audit: List[str] = []

    def upsert_ags_line_item_evbusu(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiEventBusSubscriberAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in event_bus_subscriber."""
        lti_evbusu_ags_li_rec = LtiEventBusSubscriberAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_evbusu_stage=stage,
            key_age_days_evbusu=float(value),
        )
        self._lti_evbusu_ags_li_registry[rec_id] = lti_evbusu_ags_li_rec
        self._lti_evbusu_ags_li_audit.append(f"LTI:evbusu:AgsLineItem:{rec_id}={value:.2f}")
        return lti_evbusu_ags_li_rec

    def smooth_ags_line_item_series(self, lti_evbusu_ags_li_series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over AgsLineItem key_age_days time series."""
        if not lti_evbusu_ags_li_series:
            return {"entity": "AgsLineItem", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        lti_evbusu_ags_li_ema = lti_evbusu_ags_li_series[0] * self.LTI_AGS_LINE_ITEM_FACTOR
        lti_evbusu_ags_li_prev = lti_evbusu_ags_li_ema
        for lti_evbusu_ags_li_pt in lti_evbusu_ags_li_series[1:]:
            lti_evbusu_ags_li_prev = lti_evbusu_ags_li_ema
            lti_evbusu_ags_li_adj = (lti_evbusu_ags_li_pt * self.LTI_AGS_LINE_ITEM_FACTOR) + 4.3
            lti_evbusu_ags_li_ema = (alpha * lti_evbusu_ags_li_adj) + ((1.0 - alpha) * lti_evbusu_ags_li_ema)
        return {
            "entity": "AgsLineItem",
            "metric": "key_age_days",
            "ema": round(lti_evbusu_ags_li_ema, 4),
            "slope": round(lti_evbusu_ags_li_ema - lti_evbusu_ags_li_prev, 4),
        }

    def filter_ags_line_item_above_evbusu(self, min_key_age_days: float = 19.5) -> List[LtiEventBusSubscriberAgsLineItemRecord]:
        """Return AgsLineItem records in event_bus_subscriber where key_age_days_evbusu >= threshold."""
        return [r for r in self._lti_evbusu_ags_li_registry.values() if r.key_age_days_evbusu >= min_key_age_days]

    def export_ags_line_item_snapshot_evbusu(self) -> str:
        """Serialize AgsLineItem event_bus_subscriber registry state as JSON snapshot."""
        lti_evbusu_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_evbusu_stage,
                "key_age_days": r.key_age_days_evbusu,
                "score": r.compute_ags_line_item_score_evbusu(),
            }
            for r in self._lti_evbusu_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "event_bus_subscriber", "entity": "AgsLineItem", "rows": lti_evbusu_ags_li_rows}, indent=2)

@dataclass
class LtiEventBusSubscriberNonceRegistryRecord:
    """Domain Event Bus Subscriber record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_evbusu_stage: str = "REGISTERED"
    token_skew_evbusu: float = 21.1
    lti_evbusu_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "evbusu", "nonce_registry"])
    lti_evbusu_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_evbusu(self, weight: float = 1.63) -> float:
        """Evaluate evbusu weighted token_skew score for NonceRegistry."""
        lti_evbusu_nonce__raw = (self.token_skew_evbusu * weight) + 1.1
        lti_evbusu_nonce__clamped = max(20.0, min(116.0, lti_evbusu_nonce__raw))
        return round(lti_evbusu_nonce__clamped, 4)

    def validate_nonce_registry_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry event_bus_subscriber invariants and token_skew bounds [20.0, 116.0]."""
        lti_evbusu_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_evbusu_nonce__issues.append("LTI-evbusu-05: missing nonce_registry_id")
        if self.token_skew_evbusu < 20.0 or self.token_skew_evbusu > 116.0:
            lti_evbusu_nonce__issues.append(f"LTI-evbusu-05: token_skew={self.token_skew_evbusu} outside [20.0, 116.0]")
        if self.lti_evbusu_stage not in LTI_EVENT_BUS_SUBSCRIBER_STATES:
            lti_evbusu_nonce__issues.append(f"LTI-evbusu-05: invalid stage {self.lti_evbusu_stage}")
        return len(lti_evbusu_nonce__issues) == 0, lti_evbusu_nonce__issues


class LtiEventBusSubscriberNonceRegistryProcessor:
    """Domain Event Bus Subscriber processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 116
    LTI_NONCE_REGISTRY_FACTOR = 1.63

    def __init__(self):
        self._lti_evbusu_nonce__registry: Dict[str, LtiEventBusSubscriberNonceRegistryRecord] = {}
        self._lti_evbusu_nonce__audit: List[str] = []

    def upsert_nonce_registry_evbusu(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiEventBusSubscriberNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in event_bus_subscriber."""
        lti_evbusu_nonce__rec = LtiEventBusSubscriberNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_evbusu_stage=stage,
            token_skew_evbusu=float(value),
        )
        self._lti_evbusu_nonce__registry[rec_id] = lti_evbusu_nonce__rec
        self._lti_evbusu_nonce__audit.append(f"LTI:evbusu:NonceRegistry:{rec_id}={value:.2f}")
        return lti_evbusu_nonce__rec

    def quantiles_nonce_registry_band(self, lti_evbusu_nonce__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for NonceRegistry token_skew."""
        if not lti_evbusu_nonce__values:
            return {"entity": "NonceRegistry", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_evbusu_nonce__sorted = sorted(round(v * self.LTI_NONCE_REGISTRY_FACTOR + 1.1, 4) for v in lti_evbusu_nonce__values)
        lti_evbusu_nonce__k = len(lti_evbusu_nonce__sorted) - 1
        lti_evbusu_nonce__p25 = lti_evbusu_nonce__sorted[int(0.25 * lti_evbusu_nonce__k)]
        lti_evbusu_nonce__p50 = lti_evbusu_nonce__sorted[int(0.50 * lti_evbusu_nonce__k)]
        lti_evbusu_nonce__p90 = lti_evbusu_nonce__sorted[int(0.90 * lti_evbusu_nonce__k)]
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "p25": lti_evbusu_nonce__p25,
            "p50": lti_evbusu_nonce__p50,
            "p90": lti_evbusu_nonce__p90,
        }

    def filter_nonce_registry_above_evbusu(self, min_token_skew: float = 34.0) -> List[LtiEventBusSubscriberNonceRegistryRecord]:
        """Return NonceRegistry records in event_bus_subscriber where token_skew_evbusu >= threshold."""
        return [r for r in self._lti_evbusu_nonce__registry.values() if r.token_skew_evbusu >= min_token_skew]

    def export_nonce_registry_snapshot_evbusu(self) -> str:
        """Serialize NonceRegistry event_bus_subscriber registry state as JSON snapshot."""
        lti_evbusu_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_evbusu_stage,
                "token_skew": r.token_skew_evbusu,
                "score": r.compute_nonce_registry_score_evbusu(),
            }
            for r in self._lti_evbusu_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "event_bus_subscriber", "entity": "NonceRegistry", "rows": lti_evbusu_nonce__rows}, indent=2)

@dataclass
class LtiEventBusSubscriberLaunchClaimRecord:
    """Domain Event Bus Subscriber record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_evbusu_stage: str = "LAUNCHED"
    lineitem_max_evbusu: float = 8.6
    lti_evbusu_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "evbusu", "launch_claim"])
    lti_evbusu_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_evbusu(self, weight: float = 1.8) -> float:
        """Evaluate evbusu weighted lineitem_max score for LaunchClaim."""
        lti_evbusu_launch_raw = (self.lineitem_max_evbusu * weight) + 2.6
        lti_evbusu_launch_clamped = max(6.0, min(145.0, lti_evbusu_launch_raw))
        return round(lti_evbusu_launch_clamped, 4)

    def validate_launch_claim_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim event_bus_subscriber invariants and lineitem_max bounds [6.0, 145.0]."""
        lti_evbusu_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_evbusu_launch_issues.append("LTI-evbusu-06: missing launch_claim_id")
        if self.lineitem_max_evbusu < 6.0 or self.lineitem_max_evbusu > 145.0:
            lti_evbusu_launch_issues.append(f"LTI-evbusu-06: lineitem_max={self.lineitem_max_evbusu} outside [6.0, 145.0]")
        if self.lti_evbusu_stage not in LTI_EVENT_BUS_SUBSCRIBER_STATES:
            lti_evbusu_launch_issues.append(f"LTI-evbusu-06: invalid stage {self.lti_evbusu_stage}")
        return len(lti_evbusu_launch_issues) == 0, lti_evbusu_launch_issues


class LtiEventBusSubscriberLaunchClaimProcessor:
    """Domain Event Bus Subscriber processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 145
    LTI_LAUNCH_CLAIM_FACTOR = 1.8

    def __init__(self):
        self._lti_evbusu_launch_registry: Dict[str, LtiEventBusSubscriberLaunchClaimRecord] = {}
        self._lti_evbusu_launch_audit: List[str] = []

    def upsert_launch_claim_evbusu(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiEventBusSubscriberLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in event_bus_subscriber."""
        lti_evbusu_launch_rec = LtiEventBusSubscriberLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_evbusu_stage=stage,
            lineitem_max_evbusu=float(value),
        )
        self._lti_evbusu_launch_registry[rec_id] = lti_evbusu_launch_rec
        self._lti_evbusu_launch_audit.append(f"LTI:evbusu:LaunchClaim:{rec_id}={value:.2f}")
        return lti_evbusu_launch_rec

    def audit_launch_claim_drift(self, lti_evbusu_launch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LaunchClaim threshold drift and integrity digest."""
        lti_evbusu_launch_breaches = [x for x in lti_evbusu_launch_obs if x < 6.0 or x > 145.0]
        lti_evbusu_launch_digest_src = f"LTI:evbusu:LaunchClaim:{len(lti_evbusu_launch_obs)}:{len(lti_evbusu_launch_breaches)}"
        lti_evbusu_launch_digest = hashlib.sha256(lti_evbusu_launch_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_evbusu_launch_ratio = round(len(lti_evbusu_launch_breaches) / float(len(lti_evbusu_launch_obs)), 4) if lti_evbusu_launch_obs else 0.0
        return {
            "entity": "LaunchClaim",
            "total": len(lti_evbusu_launch_obs),
            "breaches": len(lti_evbusu_launch_breaches),
            "breach_ratio": lti_evbusu_launch_ratio,
            "digest": lti_evbusu_launch_digest,
        }

    def filter_launch_claim_above_evbusu(self, min_lineitem_max: float = 23.5) -> List[LtiEventBusSubscriberLaunchClaimRecord]:
        """Return LaunchClaim records in event_bus_subscriber where lineitem_max_evbusu >= threshold."""
        return [r for r in self._lti_evbusu_launch_registry.values() if r.lineitem_max_evbusu >= min_lineitem_max]

    def export_launch_claim_snapshot_evbusu(self) -> str:
        """Serialize LaunchClaim event_bus_subscriber registry state as JSON snapshot."""
        lti_evbusu_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_evbusu_stage,
                "lineitem_max": r.lineitem_max_evbusu,
                "score": r.compute_launch_claim_score_evbusu(),
            }
            for r in self._lti_evbusu_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "event_bus_subscriber", "entity": "LaunchClaim", "rows": lti_evbusu_launch_rows}, indent=2)
