"""Enterprise LMS Lti: Security Boundary Interceptor.

Domain Code: LTI | Module: lti.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_SECURITY_INTERCEPTOR_VERSION = "2.6.7"
LTI_SECURITY_INTERCEPTOR_SEED = 327
LTI_SECURITY_INTERCEPTOR_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_SECURITY_INTERCEPTOR_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiSecurityInterceptorDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.52
    lineitem_max: float = 2.35
    launch_latency: float = 67.0
    key_age_days: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_security_interceptor_327"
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

class LtiSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Lti (LTI)."""

    def __init__(self, capacity: float = 27.0, refill_per_sec: float = 4.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._lti_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_tool_deployment_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ToolDeployment actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._lti_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._lti_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._lti_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_jwks_keyring_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from JwksKeyring input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class LtiSecurityInterceptorToolDeploymentRecord:
    """Security Boundary Interceptor record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_sein_stage: str = "REGISTERED"
    token_skew_sein: float = 7.1
    lti_sein_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "tool_deployment"])
    lti_sein_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted token_skew score for ToolDeployment."""
        lti_sein_tool_d_raw = (self.token_skew_sein * weight) + 4.1
        lti_sein_tool_d_clamped = max(3.0, min(77.0, lti_sein_tool_d_raw))
        return round(lti_sein_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment security_interceptor invariants and token_skew bounds [3.0, 77.0]."""
        lti_sein_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_sein_tool_d_issues.append("LTI-sein-01: missing tool_deployment_id")
        if self.token_skew_sein < 3.0 or self.token_skew_sein > 77.0:
            lti_sein_tool_d_issues.append(f"LTI-sein-01: token_skew={self.token_skew_sein} outside [3.0, 77.0]")
        if self.lti_sein_stage not in LTI_SECURITY_INTERCEPTOR_STATES:
            lti_sein_tool_d_issues.append(f"LTI-sein-01: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_tool_d_issues) == 0, lti_sein_tool_d_issues


class LtiSecurityInterceptorToolDeploymentProcessor:
    """Security Boundary Interceptor processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 77
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.72

    def __init__(self):
        self._lti_sein_tool_d_registry: Dict[str, LtiSecurityInterceptorToolDeploymentRecord] = {}
        self._lti_sein_tool_d_audit: List[str] = []

    def upsert_tool_deployment_sein(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiSecurityInterceptorToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in security_interceptor."""
        lti_sein_tool_d_rec = LtiSecurityInterceptorToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_sein_stage=stage,
            token_skew_sein=float(value),
        )
        self._lti_sein_tool_d_registry[rec_id] = lti_sein_tool_d_rec
        self._lti_sein_tool_d_audit.append(f"LTI:sein:ToolDeployment:{rec_id}={value:.2f}")
        return lti_sein_tool_d_rec

    def entropy_tool_deployment_buckets(self, lti_sein_tool_d_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ToolDeployment."""
        if not lti_sein_tool_d_points:
            return {"entity": "ToolDeployment", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lti_sein_tool_d_lo, lti_sein_tool_d_hi = min(lti_sein_tool_d_points), max(lti_sein_tool_d_points)
        lti_sein_tool_d_span = (lti_sein_tool_d_hi - lti_sein_tool_d_lo) or 1.0
        lti_sein_tool_d_hist = [0] * bins
        for lti_sein_tool_d_p in lti_sein_tool_d_points:
            lti_sein_tool_d_bi = min(bins - 1, int(((lti_sein_tool_d_p - lti_sein_tool_d_lo) / lti_sein_tool_d_span) * bins))
            lti_sein_tool_d_hist[lti_sein_tool_d_bi] += 1
        lti_sein_tool_d_tot = float(len(lti_sein_tool_d_points))
        lti_sein_tool_d_ent = -sum((c / lti_sein_tool_d_tot) * math.log2(c / lti_sein_tool_d_tot) for c in lti_sein_tool_d_hist if c > 0)
        return {
            "entity": "ToolDeployment",
            "bins": lti_sein_tool_d_hist,
            "entropy": round(lti_sein_tool_d_ent, 4),
        }

    def filter_tool_deployment_above_sein(self, min_token_skew: float = 3.0) -> List[LtiSecurityInterceptorToolDeploymentRecord]:
        """Return ToolDeployment records in security_interceptor where token_skew_sein >= threshold."""
        return [r for r in self._lti_sein_tool_d_registry.values() if r.token_skew_sein >= min_token_skew]

    def export_tool_deployment_snapshot_sein(self) -> str:
        """Serialize ToolDeployment security_interceptor registry state as JSON snapshot."""
        lti_sein_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_sein_stage,
                "token_skew": r.token_skew_sein,
                "score": r.compute_tool_deployment_score_sein(),
            }
            for r in self._lti_sein_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "security_interceptor", "entity": "ToolDeployment", "rows": lti_sein_tool_d_rows}, indent=2)

@dataclass
class LtiSecurityInterceptorJwksKeyringRecord:
    """Security Boundary Interceptor record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_sein_stage: str = "LAUNCHED"
    lineitem_max_sein: float = 17.9
    lti_sein_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "jwks_keyring"])
    lti_sein_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_sein(self, weight: float = 1.04) -> float:
        """Evaluate sein weighted lineitem_max score for JwksKeyring."""
        lti_sein_jwks_k_raw = (self.lineitem_max_sein * weight) + 3.9
        lti_sein_jwks_k_clamped = max(14.0, min(106.0, lti_sein_jwks_k_raw))
        return round(lti_sein_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring security_interceptor invariants and lineitem_max bounds [14.0, 106.0]."""
        lti_sein_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_sein_jwks_k_issues.append("LTI-sein-02: missing jwks_keyring_id")
        if self.lineitem_max_sein < 14.0 or self.lineitem_max_sein > 106.0:
            lti_sein_jwks_k_issues.append(f"LTI-sein-02: lineitem_max={self.lineitem_max_sein} outside [14.0, 106.0]")
        if self.lti_sein_stage not in LTI_SECURITY_INTERCEPTOR_STATES:
            lti_sein_jwks_k_issues.append(f"LTI-sein-02: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_jwks_k_issues) == 0, lti_sein_jwks_k_issues


class LtiSecurityInterceptorJwksKeyringProcessor:
    """Security Boundary Interceptor processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 106
    LTI_JWKS_KEYRING_FACTOR = 1.04

    def __init__(self):
        self._lti_sein_jwks_k_registry: Dict[str, LtiSecurityInterceptorJwksKeyringRecord] = {}
        self._lti_sein_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_sein(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiSecurityInterceptorJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in security_interceptor."""
        lti_sein_jwks_k_rec = LtiSecurityInterceptorJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_sein_stage=stage,
            lineitem_max_sein=float(value),
        )
        self._lti_sein_jwks_k_registry[rec_id] = lti_sein_jwks_k_rec
        self._lti_sein_jwks_k_audit.append(f"LTI:sein:JwksKeyring:{rec_id}={value:.2f}")
        return lti_sein_jwks_k_rec

    def evaluate_jwks_keyring_cohort(self, lti_sein_jwks_k_samples: List[float]) -> Dict[str, Any]:
        """Compute JwksKeyring cohort dispersion and z-score outlier count."""
        if not lti_sein_jwks_k_samples:
            return {"entity": "JwksKeyring", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lti_sein_jwks_k_scaled = [round((v * self.LTI_JWKS_KEYRING_FACTOR) + 3.9, 4) for v in lti_sein_jwks_k_samples]
        lti_sein_jwks_k_n = len(lti_sein_jwks_k_scaled)
        lti_sein_jwks_k_mean = sum(lti_sein_jwks_k_scaled) / float(lti_sein_jwks_k_n)
        lti_sein_jwks_k_var = sum((x - lti_sein_jwks_k_mean) ** 2 for x in lti_sein_jwks_k_scaled) / float(lti_sein_jwks_k_n)
        lti_sein_jwks_k_std = math.sqrt(lti_sein_jwks_k_var) or 1e-6
        lti_sein_jwks_k_outliers = sum(1 for x in lti_sein_jwks_k_scaled if abs(x - lti_sein_jwks_k_mean) > 2.0 * lti_sein_jwks_k_std)
        return {
            "entity": "JwksKeyring",
            "metric": "lineitem_max",
            "count": lti_sein_jwks_k_n,
            "mean": round(lti_sein_jwks_k_mean, 4),
            "std_dev": round(lti_sein_jwks_k_std, 4),
            "outliers": lti_sein_jwks_k_outliers,
        }

    def filter_jwks_keyring_above_sein(self, min_lineitem_max: float = 17.5) -> List[LtiSecurityInterceptorJwksKeyringRecord]:
        """Return JwksKeyring records in security_interceptor where lineitem_max_sein >= threshold."""
        return [r for r in self._lti_sein_jwks_k_registry.values() if r.lineitem_max_sein >= min_lineitem_max]

    def export_jwks_keyring_snapshot_sein(self) -> str:
        """Serialize JwksKeyring security_interceptor registry state as JSON snapshot."""
        lti_sein_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_sein_stage,
                "lineitem_max": r.lineitem_max_sein,
                "score": r.compute_jwks_keyring_score_sein(),
            }
            for r in self._lti_sein_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "security_interceptor", "entity": "JwksKeyring", "rows": lti_sein_jwks_k_rows}, indent=2)

@dataclass
class LtiSecurityInterceptorDeepLinkItemRecord:
    """Security Boundary Interceptor record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_sein_stage: str = "LINKED"
    launch_latency_sein: float = 28.7
    lti_sein_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "deep_link_item"])
    lti_sein_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_sein(self, weight: float = 1.21) -> float:
        """Evaluate sein weighted launch_latency score for DeepLinkItem."""
        lti_sein_deep_l_raw = (self.launch_latency_sein * weight) + 3.7
        lti_sein_deep_l_clamped = max(25.0, min(135.0, lti_sein_deep_l_raw))
        return round(lti_sein_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem security_interceptor invariants and launch_latency bounds [25.0, 135.0]."""
        lti_sein_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_sein_deep_l_issues.append("LTI-sein-03: missing deep_link_item_id")
        if self.launch_latency_sein < 25.0 or self.launch_latency_sein > 135.0:
            lti_sein_deep_l_issues.append(f"LTI-sein-03: launch_latency={self.launch_latency_sein} outside [25.0, 135.0]")
        if self.lti_sein_stage not in LTI_SECURITY_INTERCEPTOR_STATES:
            lti_sein_deep_l_issues.append(f"LTI-sein-03: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_deep_l_issues) == 0, lti_sein_deep_l_issues


class LtiSecurityInterceptorDeepLinkItemProcessor:
    """Security Boundary Interceptor processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 135
    LTI_DEEP_LINK_ITEM_FACTOR = 1.21

    def __init__(self):
        self._lti_sein_deep_l_registry: Dict[str, LtiSecurityInterceptorDeepLinkItemRecord] = {}
        self._lti_sein_deep_l_audit: List[str] = []

    def upsert_deep_link_item_sein(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiSecurityInterceptorDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in security_interceptor."""
        lti_sein_deep_l_rec = LtiSecurityInterceptorDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_sein_stage=stage,
            launch_latency_sein=float(value),
        )
        self._lti_sein_deep_l_registry[rec_id] = lti_sein_deep_l_rec
        self._lti_sein_deep_l_audit.append(f"LTI:sein:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_sein_deep_l_rec

    def smooth_deep_link_item_series(self, lti_sein_deep_l_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over DeepLinkItem launch_latency time series."""
        if not lti_sein_deep_l_series:
            return {"entity": "DeepLinkItem", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        lti_sein_deep_l_ema = lti_sein_deep_l_series[0] * self.LTI_DEEP_LINK_ITEM_FACTOR
        lti_sein_deep_l_prev = lti_sein_deep_l_ema
        for lti_sein_deep_l_pt in lti_sein_deep_l_series[1:]:
            lti_sein_deep_l_prev = lti_sein_deep_l_ema
            lti_sein_deep_l_adj = (lti_sein_deep_l_pt * self.LTI_DEEP_LINK_ITEM_FACTOR) + 3.7
            lti_sein_deep_l_ema = (alpha * lti_sein_deep_l_adj) + ((1.0 - alpha) * lti_sein_deep_l_ema)
        return {
            "entity": "DeepLinkItem",
            "metric": "launch_latency",
            "ema": round(lti_sein_deep_l_ema, 4),
            "slope": round(lti_sein_deep_l_ema - lti_sein_deep_l_prev, 4),
        }

    def filter_deep_link_item_above_sein(self, min_launch_latency: float = 32.0) -> List[LtiSecurityInterceptorDeepLinkItemRecord]:
        """Return DeepLinkItem records in security_interceptor where launch_latency_sein >= threshold."""
        return [r for r in self._lti_sein_deep_l_registry.values() if r.launch_latency_sein >= min_launch_latency]

    def export_deep_link_item_snapshot_sein(self) -> str:
        """Serialize DeepLinkItem security_interceptor registry state as JSON snapshot."""
        lti_sein_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_sein_stage,
                "launch_latency": r.launch_latency_sein,
                "score": r.compute_deep_link_item_score_sein(),
            }
            for r in self._lti_sein_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "security_interceptor", "entity": "DeepLinkItem", "rows": lti_sein_deep_l_rows}, indent=2)

@dataclass
class LtiSecurityInterceptorAgsLineItemRecord:
    """Security Boundary Interceptor record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_sein_stage: str = "SYNCED"
    key_age_days_sein: float = 14.5
    lti_sein_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "ags_line_item"])
    lti_sein_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_sein(self, weight: float = 1.38) -> float:
        """Evaluate sein weighted key_age_days score for AgsLineItem."""
        lti_sein_ags_li_raw = (self.key_age_days_sein * weight) + 3.5
        lti_sein_ags_li_clamped = max(11.0, min(164.0, lti_sein_ags_li_raw))
        return round(lti_sein_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem security_interceptor invariants and key_age_days bounds [11.0, 164.0]."""
        lti_sein_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_sein_ags_li_issues.append("LTI-sein-04: missing ags_line_item_id")
        if self.key_age_days_sein < 11.0 or self.key_age_days_sein > 164.0:
            lti_sein_ags_li_issues.append(f"LTI-sein-04: key_age_days={self.key_age_days_sein} outside [11.0, 164.0]")
        if self.lti_sein_stage not in LTI_SECURITY_INTERCEPTOR_STATES:
            lti_sein_ags_li_issues.append(f"LTI-sein-04: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_ags_li_issues) == 0, lti_sein_ags_li_issues


class LtiSecurityInterceptorAgsLineItemProcessor:
    """Security Boundary Interceptor processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 164
    LTI_AGS_LINE_ITEM_FACTOR = 1.38

    def __init__(self):
        self._lti_sein_ags_li_registry: Dict[str, LtiSecurityInterceptorAgsLineItemRecord] = {}
        self._lti_sein_ags_li_audit: List[str] = []

    def upsert_ags_line_item_sein(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiSecurityInterceptorAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in security_interceptor."""
        lti_sein_ags_li_rec = LtiSecurityInterceptorAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_sein_stage=stage,
            key_age_days_sein=float(value),
        )
        self._lti_sein_ags_li_registry[rec_id] = lti_sein_ags_li_rec
        self._lti_sein_ags_li_audit.append(f"LTI:sein:AgsLineItem:{rec_id}={value:.2f}")
        return lti_sein_ags_li_rec

    def quantiles_ags_line_item_band(self, lti_sein_ags_li_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AgsLineItem key_age_days."""
        if not lti_sein_ags_li_values:
            return {"entity": "AgsLineItem", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_sein_ags_li_sorted = sorted(round(v * self.LTI_AGS_LINE_ITEM_FACTOR + 3.5, 4) for v in lti_sein_ags_li_values)
        lti_sein_ags_li_k = len(lti_sein_ags_li_sorted) - 1
        lti_sein_ags_li_p25 = lti_sein_ags_li_sorted[int(0.25 * lti_sein_ags_li_k)]
        lti_sein_ags_li_p50 = lti_sein_ags_li_sorted[int(0.50 * lti_sein_ags_li_k)]
        lti_sein_ags_li_p90 = lti_sein_ags_li_sorted[int(0.90 * lti_sein_ags_li_k)]
        return {
            "entity": "AgsLineItem",
            "metric": "key_age_days",
            "p25": lti_sein_ags_li_p25,
            "p50": lti_sein_ags_li_p50,
            "p90": lti_sein_ags_li_p90,
        }

    def filter_ags_line_item_above_sein(self, min_key_age_days: float = 21.5) -> List[LtiSecurityInterceptorAgsLineItemRecord]:
        """Return AgsLineItem records in security_interceptor where key_age_days_sein >= threshold."""
        return [r for r in self._lti_sein_ags_li_registry.values() if r.key_age_days_sein >= min_key_age_days]

    def export_ags_line_item_snapshot_sein(self) -> str:
        """Serialize AgsLineItem security_interceptor registry state as JSON snapshot."""
        lti_sein_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_sein_stage,
                "key_age_days": r.key_age_days_sein,
                "score": r.compute_ags_line_item_score_sein(),
            }
            for r in self._lti_sein_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "security_interceptor", "entity": "AgsLineItem", "rows": lti_sein_ags_li_rows}, indent=2)

@dataclass
class LtiSecurityInterceptorNonceRegistryRecord:
    """Security Boundary Interceptor record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_sein_stage: str = "REGISTERED"
    token_skew_sein: float = 25.3
    lti_sein_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "nonce_registry"])
    lti_sein_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_sein(self, weight: float = 1.55) -> float:
        """Evaluate sein weighted token_skew score for NonceRegistry."""
        lti_sein_nonce__raw = (self.token_skew_sein * weight) + 3.3
        lti_sein_nonce__clamped = max(22.0, min(193.0, lti_sein_nonce__raw))
        return round(lti_sein_nonce__clamped, 4)

    def validate_nonce_registry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry security_interceptor invariants and token_skew bounds [22.0, 193.0]."""
        lti_sein_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_sein_nonce__issues.append("LTI-sein-05: missing nonce_registry_id")
        if self.token_skew_sein < 22.0 or self.token_skew_sein > 193.0:
            lti_sein_nonce__issues.append(f"LTI-sein-05: token_skew={self.token_skew_sein} outside [22.0, 193.0]")
        if self.lti_sein_stage not in LTI_SECURITY_INTERCEPTOR_STATES:
            lti_sein_nonce__issues.append(f"LTI-sein-05: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_nonce__issues) == 0, lti_sein_nonce__issues


class LtiSecurityInterceptorNonceRegistryProcessor:
    """Security Boundary Interceptor processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 193
    LTI_NONCE_REGISTRY_FACTOR = 1.55

    def __init__(self):
        self._lti_sein_nonce__registry: Dict[str, LtiSecurityInterceptorNonceRegistryRecord] = {}
        self._lti_sein_nonce__audit: List[str] = []

    def upsert_nonce_registry_sein(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiSecurityInterceptorNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in security_interceptor."""
        lti_sein_nonce__rec = LtiSecurityInterceptorNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_sein_stage=stage,
            token_skew_sein=float(value),
        )
        self._lti_sein_nonce__registry[rec_id] = lti_sein_nonce__rec
        self._lti_sein_nonce__audit.append(f"LTI:sein:NonceRegistry:{rec_id}={value:.2f}")
        return lti_sein_nonce__rec

    def audit_nonce_registry_drift(self, lti_sein_nonce__obs: List[float]) -> Dict[str, Any]:
        """Evaluate NonceRegistry threshold drift and integrity digest."""
        lti_sein_nonce__breaches = [x for x in lti_sein_nonce__obs if x < 22.0 or x > 193.0]
        lti_sein_nonce__digest_src = f"LTI:sein:NonceRegistry:{len(lti_sein_nonce__obs)}:{len(lti_sein_nonce__breaches)}"
        lti_sein_nonce__digest = hashlib.sha256(lti_sein_nonce__digest_src.encode("utf-8")).hexdigest()[:16]
        lti_sein_nonce__ratio = round(len(lti_sein_nonce__breaches) / float(len(lti_sein_nonce__obs)), 4) if lti_sein_nonce__obs else 0.0
        return {
            "entity": "NonceRegistry",
            "total": len(lti_sein_nonce__obs),
            "breaches": len(lti_sein_nonce__breaches),
            "breach_ratio": lti_sein_nonce__ratio,
            "digest": lti_sein_nonce__digest,
        }

    def filter_nonce_registry_above_sein(self, min_token_skew: float = 36.0) -> List[LtiSecurityInterceptorNonceRegistryRecord]:
        """Return NonceRegistry records in security_interceptor where token_skew_sein >= threshold."""
        return [r for r in self._lti_sein_nonce__registry.values() if r.token_skew_sein >= min_token_skew]

    def export_nonce_registry_snapshot_sein(self) -> str:
        """Serialize NonceRegistry security_interceptor registry state as JSON snapshot."""
        lti_sein_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_sein_stage,
                "token_skew": r.token_skew_sein,
                "score": r.compute_nonce_registry_score_sein(),
            }
            for r in self._lti_sein_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "security_interceptor", "entity": "NonceRegistry", "rows": lti_sein_nonce__rows}, indent=2)

@dataclass
class LtiSecurityInterceptorLaunchClaimRecord:
    """Security Boundary Interceptor record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_sein_stage: str = "LAUNCHED"
    lineitem_max_sein: float = 11.1
    lti_sein_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "launch_claim"])
    lti_sein_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted lineitem_max score for LaunchClaim."""
        lti_sein_launch_raw = (self.lineitem_max_sein * weight) + 3.1
        lti_sein_launch_clamped = max(8.0, min(72.0, lti_sein_launch_raw))
        return round(lti_sein_launch_clamped, 4)

    def validate_launch_claim_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim security_interceptor invariants and lineitem_max bounds [8.0, 72.0]."""
        lti_sein_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_sein_launch_issues.append("LTI-sein-06: missing launch_claim_id")
        if self.lineitem_max_sein < 8.0 or self.lineitem_max_sein > 72.0:
            lti_sein_launch_issues.append(f"LTI-sein-06: lineitem_max={self.lineitem_max_sein} outside [8.0, 72.0]")
        if self.lti_sein_stage not in LTI_SECURITY_INTERCEPTOR_STATES:
            lti_sein_launch_issues.append(f"LTI-sein-06: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_launch_issues) == 0, lti_sein_launch_issues


class LtiSecurityInterceptorLaunchClaimProcessor:
    """Security Boundary Interceptor processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 72
    LTI_LAUNCH_CLAIM_FACTOR = 1.72

    def __init__(self):
        self._lti_sein_launch_registry: Dict[str, LtiSecurityInterceptorLaunchClaimRecord] = {}
        self._lti_sein_launch_audit: List[str] = []

    def upsert_launch_claim_sein(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiSecurityInterceptorLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in security_interceptor."""
        lti_sein_launch_rec = LtiSecurityInterceptorLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_sein_stage=stage,
            lineitem_max_sein=float(value),
        )
        self._lti_sein_launch_registry[rec_id] = lti_sein_launch_rec
        self._lti_sein_launch_audit.append(f"LTI:sein:LaunchClaim:{rec_id}={value:.2f}")
        return lti_sein_launch_rec

    def entropy_launch_claim_buckets(self, lti_sein_launch_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LaunchClaim."""
        if not lti_sein_launch_points:
            return {"entity": "LaunchClaim", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lti_sein_launch_lo, lti_sein_launch_hi = min(lti_sein_launch_points), max(lti_sein_launch_points)
        lti_sein_launch_span = (lti_sein_launch_hi - lti_sein_launch_lo) or 1.0
        lti_sein_launch_hist = [0] * bins
        for lti_sein_launch_p in lti_sein_launch_points:
            lti_sein_launch_bi = min(bins - 1, int(((lti_sein_launch_p - lti_sein_launch_lo) / lti_sein_launch_span) * bins))
            lti_sein_launch_hist[lti_sein_launch_bi] += 1
        lti_sein_launch_tot = float(len(lti_sein_launch_points))
        lti_sein_launch_ent = -sum((c / lti_sein_launch_tot) * math.log2(c / lti_sein_launch_tot) for c in lti_sein_launch_hist if c > 0)
        return {
            "entity": "LaunchClaim",
            "bins": lti_sein_launch_hist,
            "entropy": round(lti_sein_launch_ent, 4),
        }

    def filter_launch_claim_above_sein(self, min_lineitem_max: float = 25.5) -> List[LtiSecurityInterceptorLaunchClaimRecord]:
        """Return LaunchClaim records in security_interceptor where lineitem_max_sein >= threshold."""
        return [r for r in self._lti_sein_launch_registry.values() if r.lineitem_max_sein >= min_lineitem_max]

    def export_launch_claim_snapshot_sein(self) -> str:
        """Serialize LaunchClaim security_interceptor registry state as JSON snapshot."""
        lti_sein_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_sein_stage,
                "lineitem_max": r.lineitem_max_sein,
                "score": r.compute_launch_claim_score_sein(),
            }
            for r in self._lti_sein_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "security_interceptor", "entity": "LaunchClaim", "rows": lti_sein_launch_rows}, indent=2)
