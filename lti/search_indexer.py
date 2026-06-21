"""Enterprise LMS Lti: Full-Text Search Indexer.

Domain Code: LTI | Module: lti.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_SEARCH_INDEXER_VERSION = "2.6.4"
LTI_SEARCH_INDEXER_SEED = 334
LTI_SEARCH_INDEXER_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_SEARCH_INDEXER_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiSearchIndexerDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.59
    lineitem_max: float = 1.2
    launch_latency: float = 74.0
    key_age_days: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_search_indexer_334"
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

class LtiSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Lti (LTI)."""

    def __init__(self):
        self._lti_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_lti(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_tool_deployment(self, doc_id: str, text: str) -> int:
        """Index ToolDeployment document text into inverted postings."""
        tokens = self._tokenize_lti(text)
        self._lti_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_jwks_keyring(self, query: str, limit: int = 14) -> List[Tuple[str, float]]:
        """Rank matching JwksKeyring documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_lti(query)
        n_docs = len(self._lti_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class LtiSearchIndexerToolDeploymentRecord:
    """Full-Text Search Indexer record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_sein_stage: str = "REGISTERED"
    token_skew_sein: float = 11.5
    lti_sein_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "tool_deployment"])
    lti_sein_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted token_skew score for ToolDeployment."""
        lti_sein_tool_d_raw = (self.token_skew_sein * weight) + 1.5
        lti_sein_tool_d_clamped = max(10.0, min(84.0, lti_sein_tool_d_raw))
        return round(lti_sein_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment search_indexer invariants and token_skew bounds [10.0, 84.0]."""
        lti_sein_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_sein_tool_d_issues.append("LTI-sein-01: missing tool_deployment_id")
        if self.token_skew_sein < 10.0 or self.token_skew_sein > 84.0:
            lti_sein_tool_d_issues.append(f"LTI-sein-01: token_skew={self.token_skew_sein} outside [10.0, 84.0]")
        if self.lti_sein_stage not in LTI_SEARCH_INDEXER_STATES:
            lti_sein_tool_d_issues.append(f"LTI-sein-01: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_tool_d_issues) == 0, lti_sein_tool_d_issues


class LtiSearchIndexerToolDeploymentProcessor:
    """Full-Text Search Indexer processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 84
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.79

    def __init__(self):
        self._lti_sein_tool_d_registry: Dict[str, LtiSearchIndexerToolDeploymentRecord] = {}
        self._lti_sein_tool_d_audit: List[str] = []

    def upsert_tool_deployment_sein(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiSearchIndexerToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in search_indexer."""
        lti_sein_tool_d_rec = LtiSearchIndexerToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_sein_stage=stage,
            token_skew_sein=float(value),
        )
        self._lti_sein_tool_d_registry[rec_id] = lti_sein_tool_d_rec
        self._lti_sein_tool_d_audit.append(f"LTI:sein:ToolDeployment:{rec_id}={value:.2f}")
        return lti_sein_tool_d_rec

    def evaluate_tool_deployment_cohort(self, lti_sein_tool_d_samples: List[float]) -> Dict[str, Any]:
        """Compute ToolDeployment cohort dispersion and z-score outlier count."""
        if not lti_sein_tool_d_samples:
            return {"entity": "ToolDeployment", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lti_sein_tool_d_scaled = [round((v * self.LTI_TOOL_DEPLOYMENT_FACTOR) + 1.5, 4) for v in lti_sein_tool_d_samples]
        lti_sein_tool_d_n = len(lti_sein_tool_d_scaled)
        lti_sein_tool_d_mean = sum(lti_sein_tool_d_scaled) / float(lti_sein_tool_d_n)
        lti_sein_tool_d_var = sum((x - lti_sein_tool_d_mean) ** 2 for x in lti_sein_tool_d_scaled) / float(lti_sein_tool_d_n)
        lti_sein_tool_d_std = math.sqrt(lti_sein_tool_d_var) or 1e-6
        lti_sein_tool_d_outliers = sum(1 for x in lti_sein_tool_d_scaled if abs(x - lti_sein_tool_d_mean) > 2.0 * lti_sein_tool_d_std)
        return {
            "entity": "ToolDeployment",
            "metric": "token_skew",
            "count": lti_sein_tool_d_n,
            "mean": round(lti_sein_tool_d_mean, 4),
            "std_dev": round(lti_sein_tool_d_std, 4),
            "outliers": lti_sein_tool_d_outliers,
        }

    def filter_tool_deployment_above_sein(self, min_token_skew: float = 10.0) -> List[LtiSearchIndexerToolDeploymentRecord]:
        """Return ToolDeployment records in search_indexer where token_skew_sein >= threshold."""
        return [r for r in self._lti_sein_tool_d_registry.values() if r.token_skew_sein >= min_token_skew]

    def export_tool_deployment_snapshot_sein(self) -> str:
        """Serialize ToolDeployment search_indexer registry state as JSON snapshot."""
        lti_sein_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_sein_stage,
                "token_skew": r.token_skew_sein,
                "score": r.compute_tool_deployment_score_sein(),
            }
            for r in self._lti_sein_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "search_indexer", "entity": "ToolDeployment", "rows": lti_sein_tool_d_rows}, indent=2)

@dataclass
class LtiSearchIndexerJwksKeyringRecord:
    """Full-Text Search Indexer record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_sein_stage: str = "LAUNCHED"
    lineitem_max_sein: float = 23.0
    lti_sein_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "jwks_keyring"])
    lti_sein_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_sein(self, weight: float = 1.11) -> float:
        """Evaluate sein weighted lineitem_max score for JwksKeyring."""
        lti_sein_jwks_k_raw = (self.lineitem_max_sein * weight) + 2.0
        lti_sein_jwks_k_clamped = max(21.0, min(113.0, lti_sein_jwks_k_raw))
        return round(lti_sein_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring search_indexer invariants and lineitem_max bounds [21.0, 113.0]."""
        lti_sein_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_sein_jwks_k_issues.append("LTI-sein-02: missing jwks_keyring_id")
        if self.lineitem_max_sein < 21.0 or self.lineitem_max_sein > 113.0:
            lti_sein_jwks_k_issues.append(f"LTI-sein-02: lineitem_max={self.lineitem_max_sein} outside [21.0, 113.0]")
        if self.lti_sein_stage not in LTI_SEARCH_INDEXER_STATES:
            lti_sein_jwks_k_issues.append(f"LTI-sein-02: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_jwks_k_issues) == 0, lti_sein_jwks_k_issues


class LtiSearchIndexerJwksKeyringProcessor:
    """Full-Text Search Indexer processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 113
    LTI_JWKS_KEYRING_FACTOR = 1.11

    def __init__(self):
        self._lti_sein_jwks_k_registry: Dict[str, LtiSearchIndexerJwksKeyringRecord] = {}
        self._lti_sein_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_sein(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiSearchIndexerJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in search_indexer."""
        lti_sein_jwks_k_rec = LtiSearchIndexerJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_sein_stage=stage,
            lineitem_max_sein=float(value),
        )
        self._lti_sein_jwks_k_registry[rec_id] = lti_sein_jwks_k_rec
        self._lti_sein_jwks_k_audit.append(f"LTI:sein:JwksKeyring:{rec_id}={value:.2f}")
        return lti_sein_jwks_k_rec

    def smooth_jwks_keyring_series(self, lti_sein_jwks_k_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over JwksKeyring lineitem_max time series."""
        if not lti_sein_jwks_k_series:
            return {"entity": "JwksKeyring", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        lti_sein_jwks_k_ema = lti_sein_jwks_k_series[0] * self.LTI_JWKS_KEYRING_FACTOR
        lti_sein_jwks_k_prev = lti_sein_jwks_k_ema
        for lti_sein_jwks_k_pt in lti_sein_jwks_k_series[1:]:
            lti_sein_jwks_k_prev = lti_sein_jwks_k_ema
            lti_sein_jwks_k_adj = (lti_sein_jwks_k_pt * self.LTI_JWKS_KEYRING_FACTOR) + 2.0
            lti_sein_jwks_k_ema = (alpha * lti_sein_jwks_k_adj) + ((1.0 - alpha) * lti_sein_jwks_k_ema)
        return {
            "entity": "JwksKeyring",
            "metric": "lineitem_max",
            "ema": round(lti_sein_jwks_k_ema, 4),
            "slope": round(lti_sein_jwks_k_ema - lti_sein_jwks_k_prev, 4),
        }

    def filter_jwks_keyring_above_sein(self, min_lineitem_max: float = 24.5) -> List[LtiSearchIndexerJwksKeyringRecord]:
        """Return JwksKeyring records in search_indexer where lineitem_max_sein >= threshold."""
        return [r for r in self._lti_sein_jwks_k_registry.values() if r.lineitem_max_sein >= min_lineitem_max]

    def export_jwks_keyring_snapshot_sein(self) -> str:
        """Serialize JwksKeyring search_indexer registry state as JSON snapshot."""
        lti_sein_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_sein_stage,
                "lineitem_max": r.lineitem_max_sein,
                "score": r.compute_jwks_keyring_score_sein(),
            }
            for r in self._lti_sein_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "search_indexer", "entity": "JwksKeyring", "rows": lti_sein_jwks_k_rows}, indent=2)

@dataclass
class LtiSearchIndexerDeepLinkItemRecord:
    """Full-Text Search Indexer record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_sein_stage: str = "LINKED"
    launch_latency_sein: float = 9.5
    lti_sein_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "deep_link_item"])
    lti_sein_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_sein(self, weight: float = 1.28) -> float:
        """Evaluate sein weighted launch_latency score for DeepLinkItem."""
        lti_sein_deep_l_raw = (self.launch_latency_sein * weight) + 2.5
        lti_sein_deep_l_clamped = max(7.0, min(142.0, lti_sein_deep_l_raw))
        return round(lti_sein_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem search_indexer invariants and launch_latency bounds [7.0, 142.0]."""
        lti_sein_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_sein_deep_l_issues.append("LTI-sein-03: missing deep_link_item_id")
        if self.launch_latency_sein < 7.0 or self.launch_latency_sein > 142.0:
            lti_sein_deep_l_issues.append(f"LTI-sein-03: launch_latency={self.launch_latency_sein} outside [7.0, 142.0]")
        if self.lti_sein_stage not in LTI_SEARCH_INDEXER_STATES:
            lti_sein_deep_l_issues.append(f"LTI-sein-03: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_deep_l_issues) == 0, lti_sein_deep_l_issues


class LtiSearchIndexerDeepLinkItemProcessor:
    """Full-Text Search Indexer processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 142
    LTI_DEEP_LINK_ITEM_FACTOR = 1.28

    def __init__(self):
        self._lti_sein_deep_l_registry: Dict[str, LtiSearchIndexerDeepLinkItemRecord] = {}
        self._lti_sein_deep_l_audit: List[str] = []

    def upsert_deep_link_item_sein(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiSearchIndexerDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in search_indexer."""
        lti_sein_deep_l_rec = LtiSearchIndexerDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_sein_stage=stage,
            launch_latency_sein=float(value),
        )
        self._lti_sein_deep_l_registry[rec_id] = lti_sein_deep_l_rec
        self._lti_sein_deep_l_audit.append(f"LTI:sein:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_sein_deep_l_rec

    def quantiles_deep_link_item_band(self, lti_sein_deep_l_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeepLinkItem launch_latency."""
        if not lti_sein_deep_l_values:
            return {"entity": "DeepLinkItem", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_sein_deep_l_sorted = sorted(round(v * self.LTI_DEEP_LINK_ITEM_FACTOR + 2.5, 4) for v in lti_sein_deep_l_values)
        lti_sein_deep_l_k = len(lti_sein_deep_l_sorted) - 1
        lti_sein_deep_l_p25 = lti_sein_deep_l_sorted[int(0.25 * lti_sein_deep_l_k)]
        lti_sein_deep_l_p50 = lti_sein_deep_l_sorted[int(0.50 * lti_sein_deep_l_k)]
        lti_sein_deep_l_p90 = lti_sein_deep_l_sorted[int(0.90 * lti_sein_deep_l_k)]
        return {
            "entity": "DeepLinkItem",
            "metric": "launch_latency",
            "p25": lti_sein_deep_l_p25,
            "p50": lti_sein_deep_l_p50,
            "p90": lti_sein_deep_l_p90,
        }

    def filter_deep_link_item_above_sein(self, min_launch_latency: float = 14.0) -> List[LtiSearchIndexerDeepLinkItemRecord]:
        """Return DeepLinkItem records in search_indexer where launch_latency_sein >= threshold."""
        return [r for r in self._lti_sein_deep_l_registry.values() if r.launch_latency_sein >= min_launch_latency]

    def export_deep_link_item_snapshot_sein(self) -> str:
        """Serialize DeepLinkItem search_indexer registry state as JSON snapshot."""
        lti_sein_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_sein_stage,
                "launch_latency": r.launch_latency_sein,
                "score": r.compute_deep_link_item_score_sein(),
            }
            for r in self._lti_sein_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "search_indexer", "entity": "DeepLinkItem", "rows": lti_sein_deep_l_rows}, indent=2)

@dataclass
class LtiSearchIndexerAgsLineItemRecord:
    """Full-Text Search Indexer record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_sein_stage: str = "SYNCED"
    key_age_days_sein: float = 21.0
    lti_sein_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "ags_line_item"])
    lti_sein_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_sein(self, weight: float = 1.45) -> float:
        """Evaluate sein weighted key_age_days score for AgsLineItem."""
        lti_sein_ags_li_raw = (self.key_age_days_sein * weight) + 3.0
        lti_sein_ags_li_clamped = max(18.0, min(171.0, lti_sein_ags_li_raw))
        return round(lti_sein_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem search_indexer invariants and key_age_days bounds [18.0, 171.0]."""
        lti_sein_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_sein_ags_li_issues.append("LTI-sein-04: missing ags_line_item_id")
        if self.key_age_days_sein < 18.0 or self.key_age_days_sein > 171.0:
            lti_sein_ags_li_issues.append(f"LTI-sein-04: key_age_days={self.key_age_days_sein} outside [18.0, 171.0]")
        if self.lti_sein_stage not in LTI_SEARCH_INDEXER_STATES:
            lti_sein_ags_li_issues.append(f"LTI-sein-04: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_ags_li_issues) == 0, lti_sein_ags_li_issues


class LtiSearchIndexerAgsLineItemProcessor:
    """Full-Text Search Indexer processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 171
    LTI_AGS_LINE_ITEM_FACTOR = 1.45

    def __init__(self):
        self._lti_sein_ags_li_registry: Dict[str, LtiSearchIndexerAgsLineItemRecord] = {}
        self._lti_sein_ags_li_audit: List[str] = []

    def upsert_ags_line_item_sein(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiSearchIndexerAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in search_indexer."""
        lti_sein_ags_li_rec = LtiSearchIndexerAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_sein_stage=stage,
            key_age_days_sein=float(value),
        )
        self._lti_sein_ags_li_registry[rec_id] = lti_sein_ags_li_rec
        self._lti_sein_ags_li_audit.append(f"LTI:sein:AgsLineItem:{rec_id}={value:.2f}")
        return lti_sein_ags_li_rec

    def audit_ags_line_item_drift(self, lti_sein_ags_li_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AgsLineItem threshold drift and integrity digest."""
        lti_sein_ags_li_breaches = [x for x in lti_sein_ags_li_obs if x < 18.0 or x > 171.0]
        lti_sein_ags_li_digest_src = f"LTI:sein:AgsLineItem:{len(lti_sein_ags_li_obs)}:{len(lti_sein_ags_li_breaches)}"
        lti_sein_ags_li_digest = hashlib.sha256(lti_sein_ags_li_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_sein_ags_li_ratio = round(len(lti_sein_ags_li_breaches) / float(len(lti_sein_ags_li_obs)), 4) if lti_sein_ags_li_obs else 0.0
        return {
            "entity": "AgsLineItem",
            "total": len(lti_sein_ags_li_obs),
            "breaches": len(lti_sein_ags_li_breaches),
            "breach_ratio": lti_sein_ags_li_ratio,
            "digest": lti_sein_ags_li_digest,
        }

    def filter_ags_line_item_above_sein(self, min_key_age_days: float = 28.5) -> List[LtiSearchIndexerAgsLineItemRecord]:
        """Return AgsLineItem records in search_indexer where key_age_days_sein >= threshold."""
        return [r for r in self._lti_sein_ags_li_registry.values() if r.key_age_days_sein >= min_key_age_days]

    def export_ags_line_item_snapshot_sein(self) -> str:
        """Serialize AgsLineItem search_indexer registry state as JSON snapshot."""
        lti_sein_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_sein_stage,
                "key_age_days": r.key_age_days_sein,
                "score": r.compute_ags_line_item_score_sein(),
            }
            for r in self._lti_sein_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "search_indexer", "entity": "AgsLineItem", "rows": lti_sein_ags_li_rows}, indent=2)

@dataclass
class LtiSearchIndexerNonceRegistryRecord:
    """Full-Text Search Indexer record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_sein_stage: str = "REGISTERED"
    token_skew_sein: float = 7.5
    lti_sein_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "nonce_registry"])
    lti_sein_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted token_skew score for NonceRegistry."""
        lti_sein_nonce__raw = (self.token_skew_sein * weight) + 3.5
        lti_sein_nonce__clamped = max(4.0, min(50.0, lti_sein_nonce__raw))
        return round(lti_sein_nonce__clamped, 4)

    def validate_nonce_registry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry search_indexer invariants and token_skew bounds [4.0, 50.0]."""
        lti_sein_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_sein_nonce__issues.append("LTI-sein-05: missing nonce_registry_id")
        if self.token_skew_sein < 4.0 or self.token_skew_sein > 50.0:
            lti_sein_nonce__issues.append(f"LTI-sein-05: token_skew={self.token_skew_sein} outside [4.0, 50.0]")
        if self.lti_sein_stage not in LTI_SEARCH_INDEXER_STATES:
            lti_sein_nonce__issues.append(f"LTI-sein-05: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_nonce__issues) == 0, lti_sein_nonce__issues


class LtiSearchIndexerNonceRegistryProcessor:
    """Full-Text Search Indexer processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 50
    LTI_NONCE_REGISTRY_FACTOR = 1.62

    def __init__(self):
        self._lti_sein_nonce__registry: Dict[str, LtiSearchIndexerNonceRegistryRecord] = {}
        self._lti_sein_nonce__audit: List[str] = []

    def upsert_nonce_registry_sein(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiSearchIndexerNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in search_indexer."""
        lti_sein_nonce__rec = LtiSearchIndexerNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_sein_stage=stage,
            token_skew_sein=float(value),
        )
        self._lti_sein_nonce__registry[rec_id] = lti_sein_nonce__rec
        self._lti_sein_nonce__audit.append(f"LTI:sein:NonceRegistry:{rec_id}={value:.2f}")
        return lti_sein_nonce__rec

    def entropy_nonce_registry_buckets(self, lti_sein_nonce__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for NonceRegistry."""
        if not lti_sein_nonce__points:
            return {"entity": "NonceRegistry", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lti_sein_nonce__lo, lti_sein_nonce__hi = min(lti_sein_nonce__points), max(lti_sein_nonce__points)
        lti_sein_nonce__span = (lti_sein_nonce__hi - lti_sein_nonce__lo) or 1.0
        lti_sein_nonce__hist = [0] * bins
        for lti_sein_nonce__p in lti_sein_nonce__points:
            lti_sein_nonce__bi = min(bins - 1, int(((lti_sein_nonce__p - lti_sein_nonce__lo) / lti_sein_nonce__span) * bins))
            lti_sein_nonce__hist[lti_sein_nonce__bi] += 1
        lti_sein_nonce__tot = float(len(lti_sein_nonce__points))
        lti_sein_nonce__ent = -sum((c / lti_sein_nonce__tot) * math.log2(c / lti_sein_nonce__tot) for c in lti_sein_nonce__hist if c > 0)
        return {
            "entity": "NonceRegistry",
            "bins": lti_sein_nonce__hist,
            "entropy": round(lti_sein_nonce__ent, 4),
        }

    def filter_nonce_registry_above_sein(self, min_token_skew: float = 18.0) -> List[LtiSearchIndexerNonceRegistryRecord]:
        """Return NonceRegistry records in search_indexer where token_skew_sein >= threshold."""
        return [r for r in self._lti_sein_nonce__registry.values() if r.token_skew_sein >= min_token_skew]

    def export_nonce_registry_snapshot_sein(self) -> str:
        """Serialize NonceRegistry search_indexer registry state as JSON snapshot."""
        lti_sein_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_sein_stage,
                "token_skew": r.token_skew_sein,
                "score": r.compute_nonce_registry_score_sein(),
            }
            for r in self._lti_sein_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "search_indexer", "entity": "NonceRegistry", "rows": lti_sein_nonce__rows}, indent=2)

@dataclass
class LtiSearchIndexerLaunchClaimRecord:
    """Full-Text Search Indexer record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_sein_stage: str = "LAUNCHED"
    lineitem_max_sein: float = 19.0
    lti_sein_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "sein", "launch_claim"])
    lti_sein_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted lineitem_max score for LaunchClaim."""
        lti_sein_launch_raw = (self.lineitem_max_sein * weight) + 4.0
        lti_sein_launch_clamped = max(15.0, min(79.0, lti_sein_launch_raw))
        return round(lti_sein_launch_clamped, 4)

    def validate_launch_claim_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim search_indexer invariants and lineitem_max bounds [15.0, 79.0]."""
        lti_sein_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_sein_launch_issues.append("LTI-sein-06: missing launch_claim_id")
        if self.lineitem_max_sein < 15.0 or self.lineitem_max_sein > 79.0:
            lti_sein_launch_issues.append(f"LTI-sein-06: lineitem_max={self.lineitem_max_sein} outside [15.0, 79.0]")
        if self.lti_sein_stage not in LTI_SEARCH_INDEXER_STATES:
            lti_sein_launch_issues.append(f"LTI-sein-06: invalid stage {self.lti_sein_stage}")
        return len(lti_sein_launch_issues) == 0, lti_sein_launch_issues


class LtiSearchIndexerLaunchClaimProcessor:
    """Full-Text Search Indexer processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 79
    LTI_LAUNCH_CLAIM_FACTOR = 1.79

    def __init__(self):
        self._lti_sein_launch_registry: Dict[str, LtiSearchIndexerLaunchClaimRecord] = {}
        self._lti_sein_launch_audit: List[str] = []

    def upsert_launch_claim_sein(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiSearchIndexerLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in search_indexer."""
        lti_sein_launch_rec = LtiSearchIndexerLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_sein_stage=stage,
            lineitem_max_sein=float(value),
        )
        self._lti_sein_launch_registry[rec_id] = lti_sein_launch_rec
        self._lti_sein_launch_audit.append(f"LTI:sein:LaunchClaim:{rec_id}={value:.2f}")
        return lti_sein_launch_rec

    def evaluate_launch_claim_cohort(self, lti_sein_launch_samples: List[float]) -> Dict[str, Any]:
        """Compute LaunchClaim cohort dispersion and z-score outlier count."""
        if not lti_sein_launch_samples:
            return {"entity": "LaunchClaim", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lti_sein_launch_scaled = [round((v * self.LTI_LAUNCH_CLAIM_FACTOR) + 4.0, 4) for v in lti_sein_launch_samples]
        lti_sein_launch_n = len(lti_sein_launch_scaled)
        lti_sein_launch_mean = sum(lti_sein_launch_scaled) / float(lti_sein_launch_n)
        lti_sein_launch_var = sum((x - lti_sein_launch_mean) ** 2 for x in lti_sein_launch_scaled) / float(lti_sein_launch_n)
        lti_sein_launch_std = math.sqrt(lti_sein_launch_var) or 1e-6
        lti_sein_launch_outliers = sum(1 for x in lti_sein_launch_scaled if abs(x - lti_sein_launch_mean) > 2.0 * lti_sein_launch_std)
        return {
            "entity": "LaunchClaim",
            "metric": "lineitem_max",
            "count": lti_sein_launch_n,
            "mean": round(lti_sein_launch_mean, 4),
            "std_dev": round(lti_sein_launch_std, 4),
            "outliers": lti_sein_launch_outliers,
        }

    def filter_launch_claim_above_sein(self, min_lineitem_max: float = 32.5) -> List[LtiSearchIndexerLaunchClaimRecord]:
        """Return LaunchClaim records in search_indexer where lineitem_max_sein >= threshold."""
        return [r for r in self._lti_sein_launch_registry.values() if r.lineitem_max_sein >= min_lineitem_max]

    def export_launch_claim_snapshot_sein(self) -> str:
        """Serialize LaunchClaim search_indexer registry state as JSON snapshot."""
        lti_sein_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_sein_stage,
                "lineitem_max": r.lineitem_max_sein,
                "score": r.compute_launch_claim_score_sein(),
            }
            for r in self._lti_sein_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "search_indexer", "entity": "LaunchClaim", "rows": lti_sein_launch_rows}, indent=2)
