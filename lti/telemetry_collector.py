"""Enterprise LMS Lti: Performance Telemetry Collector.

Domain Code: LTI | Module: lti.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
LTI_TELEMETRY_COLLECTOR_SEED = 313
LTI_TELEMETRY_COLLECTOR_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_TELEMETRY_COLLECTOR_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiTelemetryCollectorDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.38
    lineitem_max: float = 1.65
    launch_latency: float = 53.0
    key_age_days: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_telemetry_collector_313"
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

class LtiTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Lti (LTI)."""

    def __init__(self, window_limit: int = 213):
        self.window_limit = window_limit
        self._lti_samples: Dict[str, List[float]] = defaultdict(list)
        self._lti_counters: Dict[str, int] = defaultdict(int)

    def record_tool_deployment_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._lti_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._lti_counters[operation] += 1

    def percentiles_jwks_keyring(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for JwksKeyring."""
        vals = sorted(self._lti_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class LtiTelemetryCollectorToolDeploymentRecord:
    """Performance Telemetry Collector record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_teco_stage: str = "REGISTERED"
    token_skew_teco: float = 18.6
    lti_teco_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "teco", "tool_deployment"])
    lti_teco_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_teco(self, weight: float = 1.58) -> float:
        """Evaluate teco weighted token_skew score for ToolDeployment."""
        lti_teco_tool_d_raw = (self.token_skew_teco * weight) + 4.6
        lti_teco_tool_d_clamped = max(14.0, min(63.0, lti_teco_tool_d_raw))
        return round(lti_teco_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment telemetry_collector invariants and token_skew bounds [14.0, 63.0]."""
        lti_teco_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_teco_tool_d_issues.append("LTI-teco-01: missing tool_deployment_id")
        if self.token_skew_teco < 14.0 or self.token_skew_teco > 63.0:
            lti_teco_tool_d_issues.append(f"LTI-teco-01: token_skew={self.token_skew_teco} outside [14.0, 63.0]")
        if self.lti_teco_stage not in LTI_TELEMETRY_COLLECTOR_STATES:
            lti_teco_tool_d_issues.append(f"LTI-teco-01: invalid stage {self.lti_teco_stage}")
        return len(lti_teco_tool_d_issues) == 0, lti_teco_tool_d_issues


class LtiTelemetryCollectorToolDeploymentProcessor:
    """Performance Telemetry Collector processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 63
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.58

    def __init__(self):
        self._lti_teco_tool_d_registry: Dict[str, LtiTelemetryCollectorToolDeploymentRecord] = {}
        self._lti_teco_tool_d_audit: List[str] = []

    def upsert_tool_deployment_teco(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiTelemetryCollectorToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in telemetry_collector."""
        lti_teco_tool_d_rec = LtiTelemetryCollectorToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_teco_stage=stage,
            token_skew_teco=float(value),
        )
        self._lti_teco_tool_d_registry[rec_id] = lti_teco_tool_d_rec
        self._lti_teco_tool_d_audit.append(f"LTI:teco:ToolDeployment:{rec_id}={value:.2f}")
        return lti_teco_tool_d_rec

    def quantiles_tool_deployment_band(self, lti_teco_tool_d_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ToolDeployment token_skew."""
        if not lti_teco_tool_d_values:
            return {"entity": "ToolDeployment", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_teco_tool_d_sorted = sorted(round(v * self.LTI_TOOL_DEPLOYMENT_FACTOR + 4.6, 4) for v in lti_teco_tool_d_values)
        lti_teco_tool_d_k = len(lti_teco_tool_d_sorted) - 1
        lti_teco_tool_d_p25 = lti_teco_tool_d_sorted[int(0.25 * lti_teco_tool_d_k)]
        lti_teco_tool_d_p50 = lti_teco_tool_d_sorted[int(0.50 * lti_teco_tool_d_k)]
        lti_teco_tool_d_p90 = lti_teco_tool_d_sorted[int(0.90 * lti_teco_tool_d_k)]
        return {
            "entity": "ToolDeployment",
            "metric": "token_skew",
            "p25": lti_teco_tool_d_p25,
            "p50": lti_teco_tool_d_p50,
            "p90": lti_teco_tool_d_p90,
        }

    def filter_tool_deployment_above_teco(self, min_token_skew: float = 14.0) -> List[LtiTelemetryCollectorToolDeploymentRecord]:
        """Return ToolDeployment records in telemetry_collector where token_skew_teco >= threshold."""
        return [r for r in self._lti_teco_tool_d_registry.values() if r.token_skew_teco >= min_token_skew]

    def export_tool_deployment_snapshot_teco(self) -> str:
        """Serialize ToolDeployment telemetry_collector registry state as JSON snapshot."""
        lti_teco_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_teco_stage,
                "token_skew": r.token_skew_teco,
                "score": r.compute_tool_deployment_score_teco(),
            }
            for r in self._lti_teco_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "telemetry_collector", "entity": "ToolDeployment", "rows": lti_teco_tool_d_rows}, indent=2)

@dataclass
class LtiTelemetryCollectorJwksKeyringRecord:
    """Performance Telemetry Collector record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_teco_stage: str = "LAUNCHED"
    lineitem_max_teco: float = 28.0
    lti_teco_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "teco", "jwks_keyring"])
    lti_teco_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_teco(self, weight: float = 1.75) -> float:
        """Evaluate teco weighted lineitem_max score for JwksKeyring."""
        lti_teco_jwks_k_raw = (self.lineitem_max_teco * weight) + 3.0
        lti_teco_jwks_k_clamped = max(25.0, min(92.0, lti_teco_jwks_k_raw))
        return round(lti_teco_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring telemetry_collector invariants and lineitem_max bounds [25.0, 92.0]."""
        lti_teco_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_teco_jwks_k_issues.append("LTI-teco-02: missing jwks_keyring_id")
        if self.lineitem_max_teco < 25.0 or self.lineitem_max_teco > 92.0:
            lti_teco_jwks_k_issues.append(f"LTI-teco-02: lineitem_max={self.lineitem_max_teco} outside [25.0, 92.0]")
        if self.lti_teco_stage not in LTI_TELEMETRY_COLLECTOR_STATES:
            lti_teco_jwks_k_issues.append(f"LTI-teco-02: invalid stage {self.lti_teco_stage}")
        return len(lti_teco_jwks_k_issues) == 0, lti_teco_jwks_k_issues


class LtiTelemetryCollectorJwksKeyringProcessor:
    """Performance Telemetry Collector processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 92
    LTI_JWKS_KEYRING_FACTOR = 1.75

    def __init__(self):
        self._lti_teco_jwks_k_registry: Dict[str, LtiTelemetryCollectorJwksKeyringRecord] = {}
        self._lti_teco_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_teco(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiTelemetryCollectorJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in telemetry_collector."""
        lti_teco_jwks_k_rec = LtiTelemetryCollectorJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_teco_stage=stage,
            lineitem_max_teco=float(value),
        )
        self._lti_teco_jwks_k_registry[rec_id] = lti_teco_jwks_k_rec
        self._lti_teco_jwks_k_audit.append(f"LTI:teco:JwksKeyring:{rec_id}={value:.2f}")
        return lti_teco_jwks_k_rec

    def audit_jwks_keyring_drift(self, lti_teco_jwks_k_obs: List[float]) -> Dict[str, Any]:
        """Evaluate JwksKeyring threshold drift and integrity digest."""
        lti_teco_jwks_k_breaches = [x for x in lti_teco_jwks_k_obs if x < 25.0 or x > 92.0]
        lti_teco_jwks_k_digest_src = f"LTI:teco:JwksKeyring:{len(lti_teco_jwks_k_obs)}:{len(lti_teco_jwks_k_breaches)}"
        lti_teco_jwks_k_digest = hashlib.sha256(lti_teco_jwks_k_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_teco_jwks_k_ratio = round(len(lti_teco_jwks_k_breaches) / float(len(lti_teco_jwks_k_obs)), 4) if lti_teco_jwks_k_obs else 0.0
        return {
            "entity": "JwksKeyring",
            "total": len(lti_teco_jwks_k_obs),
            "breaches": len(lti_teco_jwks_k_breaches),
            "breach_ratio": lti_teco_jwks_k_ratio,
            "digest": lti_teco_jwks_k_digest,
        }

    def filter_jwks_keyring_above_teco(self, min_lineitem_max: float = 28.5) -> List[LtiTelemetryCollectorJwksKeyringRecord]:
        """Return JwksKeyring records in telemetry_collector where lineitem_max_teco >= threshold."""
        return [r for r in self._lti_teco_jwks_k_registry.values() if r.lineitem_max_teco >= min_lineitem_max]

    def export_jwks_keyring_snapshot_teco(self) -> str:
        """Serialize JwksKeyring telemetry_collector registry state as JSON snapshot."""
        lti_teco_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_teco_stage,
                "lineitem_max": r.lineitem_max_teco,
                "score": r.compute_jwks_keyring_score_teco(),
            }
            for r in self._lti_teco_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "telemetry_collector", "entity": "JwksKeyring", "rows": lti_teco_jwks_k_rows}, indent=2)

@dataclass
class LtiTelemetryCollectorDeepLinkItemRecord:
    """Performance Telemetry Collector record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_teco_stage: str = "LINKED"
    launch_latency_teco: float = 12.4
    lti_teco_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "teco", "deep_link_item"])
    lti_teco_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_teco(self, weight: float = 1.07) -> float:
        """Evaluate teco weighted launch_latency score for DeepLinkItem."""
        lti_teco_deep_l_raw = (self.launch_latency_teco * weight) + 1.4
        lti_teco_deep_l_clamped = max(11.0, min(121.0, lti_teco_deep_l_raw))
        return round(lti_teco_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem telemetry_collector invariants and launch_latency bounds [11.0, 121.0]."""
        lti_teco_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_teco_deep_l_issues.append("LTI-teco-03: missing deep_link_item_id")
        if self.launch_latency_teco < 11.0 or self.launch_latency_teco > 121.0:
            lti_teco_deep_l_issues.append(f"LTI-teco-03: launch_latency={self.launch_latency_teco} outside [11.0, 121.0]")
        if self.lti_teco_stage not in LTI_TELEMETRY_COLLECTOR_STATES:
            lti_teco_deep_l_issues.append(f"LTI-teco-03: invalid stage {self.lti_teco_stage}")
        return len(lti_teco_deep_l_issues) == 0, lti_teco_deep_l_issues


class LtiTelemetryCollectorDeepLinkItemProcessor:
    """Performance Telemetry Collector processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 121
    LTI_DEEP_LINK_ITEM_FACTOR = 1.07

    def __init__(self):
        self._lti_teco_deep_l_registry: Dict[str, LtiTelemetryCollectorDeepLinkItemRecord] = {}
        self._lti_teco_deep_l_audit: List[str] = []

    def upsert_deep_link_item_teco(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiTelemetryCollectorDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in telemetry_collector."""
        lti_teco_deep_l_rec = LtiTelemetryCollectorDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_teco_stage=stage,
            launch_latency_teco=float(value),
        )
        self._lti_teco_deep_l_registry[rec_id] = lti_teco_deep_l_rec
        self._lti_teco_deep_l_audit.append(f"LTI:teco:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_teco_deep_l_rec

    def entropy_deep_link_item_buckets(self, lti_teco_deep_l_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for DeepLinkItem."""
        if not lti_teco_deep_l_points:
            return {"entity": "DeepLinkItem", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        lti_teco_deep_l_lo, lti_teco_deep_l_hi = min(lti_teco_deep_l_points), max(lti_teco_deep_l_points)
        lti_teco_deep_l_span = (lti_teco_deep_l_hi - lti_teco_deep_l_lo) or 1.0
        lti_teco_deep_l_hist = [0] * bins
        for lti_teco_deep_l_p in lti_teco_deep_l_points:
            lti_teco_deep_l_bi = min(bins - 1, int(((lti_teco_deep_l_p - lti_teco_deep_l_lo) / lti_teco_deep_l_span) * bins))
            lti_teco_deep_l_hist[lti_teco_deep_l_bi] += 1
        lti_teco_deep_l_tot = float(len(lti_teco_deep_l_points))
        lti_teco_deep_l_ent = -sum((c / lti_teco_deep_l_tot) * math.log2(c / lti_teco_deep_l_tot) for c in lti_teco_deep_l_hist if c > 0)
        return {
            "entity": "DeepLinkItem",
            "bins": lti_teco_deep_l_hist,
            "entropy": round(lti_teco_deep_l_ent, 4),
        }

    def filter_deep_link_item_above_teco(self, min_launch_latency: float = 18.0) -> List[LtiTelemetryCollectorDeepLinkItemRecord]:
        """Return DeepLinkItem records in telemetry_collector where launch_latency_teco >= threshold."""
        return [r for r in self._lti_teco_deep_l_registry.values() if r.launch_latency_teco >= min_launch_latency]

    def export_deep_link_item_snapshot_teco(self) -> str:
        """Serialize DeepLinkItem telemetry_collector registry state as JSON snapshot."""
        lti_teco_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_teco_stage,
                "launch_latency": r.launch_latency_teco,
                "score": r.compute_deep_link_item_score_teco(),
            }
            for r in self._lti_teco_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "telemetry_collector", "entity": "DeepLinkItem", "rows": lti_teco_deep_l_rows}, indent=2)

@dataclass
class LtiTelemetryCollectorAgsLineItemRecord:
    """Performance Telemetry Collector record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_teco_stage: str = "SYNCED"
    key_age_days_teco: float = 26.5
    lti_teco_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "teco", "ags_line_item"])
    lti_teco_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_teco(self, weight: float = 1.24) -> float:
        """Evaluate teco weighted key_age_days score for AgsLineItem."""
        lti_teco_ags_li_raw = (self.key_age_days_teco * weight) + 4.5
        lti_teco_ags_li_clamped = max(22.0, min(150.0, lti_teco_ags_li_raw))
        return round(lti_teco_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem telemetry_collector invariants and key_age_days bounds [22.0, 150.0]."""
        lti_teco_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_teco_ags_li_issues.append("LTI-teco-04: missing ags_line_item_id")
        if self.key_age_days_teco < 22.0 or self.key_age_days_teco > 150.0:
            lti_teco_ags_li_issues.append(f"LTI-teco-04: key_age_days={self.key_age_days_teco} outside [22.0, 150.0]")
        if self.lti_teco_stage not in LTI_TELEMETRY_COLLECTOR_STATES:
            lti_teco_ags_li_issues.append(f"LTI-teco-04: invalid stage {self.lti_teco_stage}")
        return len(lti_teco_ags_li_issues) == 0, lti_teco_ags_li_issues


class LtiTelemetryCollectorAgsLineItemProcessor:
    """Performance Telemetry Collector processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 150
    LTI_AGS_LINE_ITEM_FACTOR = 1.24

    def __init__(self):
        self._lti_teco_ags_li_registry: Dict[str, LtiTelemetryCollectorAgsLineItemRecord] = {}
        self._lti_teco_ags_li_audit: List[str] = []

    def upsert_ags_line_item_teco(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiTelemetryCollectorAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in telemetry_collector."""
        lti_teco_ags_li_rec = LtiTelemetryCollectorAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_teco_stage=stage,
            key_age_days_teco=float(value),
        )
        self._lti_teco_ags_li_registry[rec_id] = lti_teco_ags_li_rec
        self._lti_teco_ags_li_audit.append(f"LTI:teco:AgsLineItem:{rec_id}={value:.2f}")
        return lti_teco_ags_li_rec

    def evaluate_ags_line_item_cohort(self, lti_teco_ags_li_samples: List[float]) -> Dict[str, Any]:
        """Compute AgsLineItem cohort dispersion and z-score outlier count."""
        if not lti_teco_ags_li_samples:
            return {"entity": "AgsLineItem", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        lti_teco_ags_li_scaled = [round((v * self.LTI_AGS_LINE_ITEM_FACTOR) + 4.5, 4) for v in lti_teco_ags_li_samples]
        lti_teco_ags_li_n = len(lti_teco_ags_li_scaled)
        lti_teco_ags_li_mean = sum(lti_teco_ags_li_scaled) / float(lti_teco_ags_li_n)
        lti_teco_ags_li_var = sum((x - lti_teco_ags_li_mean) ** 2 for x in lti_teco_ags_li_scaled) / float(lti_teco_ags_li_n)
        lti_teco_ags_li_std = math.sqrt(lti_teco_ags_li_var) or 1e-6
        lti_teco_ags_li_outliers = sum(1 for x in lti_teco_ags_li_scaled if abs(x - lti_teco_ags_li_mean) > 2.0 * lti_teco_ags_li_std)
        return {
            "entity": "AgsLineItem",
            "metric": "key_age_days",
            "count": lti_teco_ags_li_n,
            "mean": round(lti_teco_ags_li_mean, 4),
            "std_dev": round(lti_teco_ags_li_std, 4),
            "outliers": lti_teco_ags_li_outliers,
        }

    def filter_ags_line_item_above_teco(self, min_key_age_days: float = 32.5) -> List[LtiTelemetryCollectorAgsLineItemRecord]:
        """Return AgsLineItem records in telemetry_collector where key_age_days_teco >= threshold."""
        return [r for r in self._lti_teco_ags_li_registry.values() if r.key_age_days_teco >= min_key_age_days]

    def export_ags_line_item_snapshot_teco(self) -> str:
        """Serialize AgsLineItem telemetry_collector registry state as JSON snapshot."""
        lti_teco_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_teco_stage,
                "key_age_days": r.key_age_days_teco,
                "score": r.compute_ags_line_item_score_teco(),
            }
            for r in self._lti_teco_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "telemetry_collector", "entity": "AgsLineItem", "rows": lti_teco_ags_li_rows}, indent=2)

@dataclass
class LtiTelemetryCollectorNonceRegistryRecord:
    """Performance Telemetry Collector record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_teco_stage: str = "REGISTERED"
    token_skew_teco: float = 10.9
    lti_teco_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "teco", "nonce_registry"])
    lti_teco_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_teco(self, weight: float = 1.41) -> float:
        """Evaluate teco weighted token_skew score for NonceRegistry."""
        lti_teco_nonce__raw = (self.token_skew_teco * weight) + 2.9
        lti_teco_nonce__clamped = max(8.0, min(179.0, lti_teco_nonce__raw))
        return round(lti_teco_nonce__clamped, 4)

    def validate_nonce_registry_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry telemetry_collector invariants and token_skew bounds [8.0, 179.0]."""
        lti_teco_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_teco_nonce__issues.append("LTI-teco-05: missing nonce_registry_id")
        if self.token_skew_teco < 8.0 or self.token_skew_teco > 179.0:
            lti_teco_nonce__issues.append(f"LTI-teco-05: token_skew={self.token_skew_teco} outside [8.0, 179.0]")
        if self.lti_teco_stage not in LTI_TELEMETRY_COLLECTOR_STATES:
            lti_teco_nonce__issues.append(f"LTI-teco-05: invalid stage {self.lti_teco_stage}")
        return len(lti_teco_nonce__issues) == 0, lti_teco_nonce__issues


class LtiTelemetryCollectorNonceRegistryProcessor:
    """Performance Telemetry Collector processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 179
    LTI_NONCE_REGISTRY_FACTOR = 1.41

    def __init__(self):
        self._lti_teco_nonce__registry: Dict[str, LtiTelemetryCollectorNonceRegistryRecord] = {}
        self._lti_teco_nonce__audit: List[str] = []

    def upsert_nonce_registry_teco(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiTelemetryCollectorNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in telemetry_collector."""
        lti_teco_nonce__rec = LtiTelemetryCollectorNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_teco_stage=stage,
            token_skew_teco=float(value),
        )
        self._lti_teco_nonce__registry[rec_id] = lti_teco_nonce__rec
        self._lti_teco_nonce__audit.append(f"LTI:teco:NonceRegistry:{rec_id}={value:.2f}")
        return lti_teco_nonce__rec

    def smooth_nonce_registry_series(self, lti_teco_nonce__series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over NonceRegistry token_skew time series."""
        if not lti_teco_nonce__series:
            return {"entity": "NonceRegistry", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        lti_teco_nonce__ema = lti_teco_nonce__series[0] * self.LTI_NONCE_REGISTRY_FACTOR
        lti_teco_nonce__prev = lti_teco_nonce__ema
        for lti_teco_nonce__pt in lti_teco_nonce__series[1:]:
            lti_teco_nonce__prev = lti_teco_nonce__ema
            lti_teco_nonce__adj = (lti_teco_nonce__pt * self.LTI_NONCE_REGISTRY_FACTOR) + 2.9
            lti_teco_nonce__ema = (alpha * lti_teco_nonce__adj) + ((1.0 - alpha) * lti_teco_nonce__ema)
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "ema": round(lti_teco_nonce__ema, 4),
            "slope": round(lti_teco_nonce__ema - lti_teco_nonce__prev, 4),
        }

    def filter_nonce_registry_above_teco(self, min_token_skew: float = 22.0) -> List[LtiTelemetryCollectorNonceRegistryRecord]:
        """Return NonceRegistry records in telemetry_collector where token_skew_teco >= threshold."""
        return [r for r in self._lti_teco_nonce__registry.values() if r.token_skew_teco >= min_token_skew]

    def export_nonce_registry_snapshot_teco(self) -> str:
        """Serialize NonceRegistry telemetry_collector registry state as JSON snapshot."""
        lti_teco_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_teco_stage,
                "token_skew": r.token_skew_teco,
                "score": r.compute_nonce_registry_score_teco(),
            }
            for r in self._lti_teco_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "telemetry_collector", "entity": "NonceRegistry", "rows": lti_teco_nonce__rows}, indent=2)

@dataclass
class LtiTelemetryCollectorLaunchClaimRecord:
    """Performance Telemetry Collector record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_teco_stage: str = "LAUNCHED"
    lineitem_max_teco: float = 20.3
    lti_teco_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "teco", "launch_claim"])
    lti_teco_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_teco(self, weight: float = 1.58) -> float:
        """Evaluate teco weighted lineitem_max score for LaunchClaim."""
        lti_teco_launch_raw = (self.lineitem_max_teco * weight) + 1.3
        lti_teco_launch_clamped = max(19.0, min(58.0, lti_teco_launch_raw))
        return round(lti_teco_launch_clamped, 4)

    def validate_launch_claim_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim telemetry_collector invariants and lineitem_max bounds [19.0, 58.0]."""
        lti_teco_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_teco_launch_issues.append("LTI-teco-06: missing launch_claim_id")
        if self.lineitem_max_teco < 19.0 or self.lineitem_max_teco > 58.0:
            lti_teco_launch_issues.append(f"LTI-teco-06: lineitem_max={self.lineitem_max_teco} outside [19.0, 58.0]")
        if self.lti_teco_stage not in LTI_TELEMETRY_COLLECTOR_STATES:
            lti_teco_launch_issues.append(f"LTI-teco-06: invalid stage {self.lti_teco_stage}")
        return len(lti_teco_launch_issues) == 0, lti_teco_launch_issues


class LtiTelemetryCollectorLaunchClaimProcessor:
    """Performance Telemetry Collector processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 58
    LTI_LAUNCH_CLAIM_FACTOR = 1.58

    def __init__(self):
        self._lti_teco_launch_registry: Dict[str, LtiTelemetryCollectorLaunchClaimRecord] = {}
        self._lti_teco_launch_audit: List[str] = []

    def upsert_launch_claim_teco(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiTelemetryCollectorLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in telemetry_collector."""
        lti_teco_launch_rec = LtiTelemetryCollectorLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_teco_stage=stage,
            lineitem_max_teco=float(value),
        )
        self._lti_teco_launch_registry[rec_id] = lti_teco_launch_rec
        self._lti_teco_launch_audit.append(f"LTI:teco:LaunchClaim:{rec_id}={value:.2f}")
        return lti_teco_launch_rec

    def quantiles_launch_claim_band(self, lti_teco_launch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LaunchClaim lineitem_max."""
        if not lti_teco_launch_values:
            return {"entity": "LaunchClaim", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_teco_launch_sorted = sorted(round(v * self.LTI_LAUNCH_CLAIM_FACTOR + 1.3, 4) for v in lti_teco_launch_values)
        lti_teco_launch_k = len(lti_teco_launch_sorted) - 1
        lti_teco_launch_p25 = lti_teco_launch_sorted[int(0.25 * lti_teco_launch_k)]
        lti_teco_launch_p50 = lti_teco_launch_sorted[int(0.50 * lti_teco_launch_k)]
        lti_teco_launch_p90 = lti_teco_launch_sorted[int(0.90 * lti_teco_launch_k)]
        return {
            "entity": "LaunchClaim",
            "metric": "lineitem_max",
            "p25": lti_teco_launch_p25,
            "p50": lti_teco_launch_p50,
            "p90": lti_teco_launch_p90,
        }

    def filter_launch_claim_above_teco(self, min_lineitem_max: float = 36.5) -> List[LtiTelemetryCollectorLaunchClaimRecord]:
        """Return LaunchClaim records in telemetry_collector where lineitem_max_teco >= threshold."""
        return [r for r in self._lti_teco_launch_registry.values() if r.lineitem_max_teco >= min_lineitem_max]

    def export_launch_claim_snapshot_teco(self) -> str:
        """Serialize LaunchClaim telemetry_collector registry state as JSON snapshot."""
        lti_teco_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_teco_stage,
                "lineitem_max": r.lineitem_max_teco,
                "score": r.compute_launch_claim_score_teco(),
            }
            for r in self._lti_teco_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "telemetry_collector", "entity": "LaunchClaim", "rows": lti_teco_launch_rows}, indent=2)
