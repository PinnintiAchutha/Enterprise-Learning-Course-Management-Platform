"""Enterprise LMS Lti: Transaction & Rollback Manager.

Domain Code: LTI | Module: lti.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_TRANSACTION_MANAGER_VERSION = "2.6.3"
LTI_TRANSACTION_MANAGER_SEED = 243
LTI_TRANSACTION_MANAGER_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_TRANSACTION_MANAGER_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiTransactionManagerDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.68
    lineitem_max: float = 1.15
    launch_latency: float = 73.0
    key_age_days: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_transaction_manager_243"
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

class LtiTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Lti (LTI)."""

    def __init__(self):
        self._lti_locks: Dict[str, str] = {}
        self._lti_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_tool_deployment_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on ToolDeployment resource_key for tx_id."""
        holder = self._lti_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._lti_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._lti_journal)
        return True

    def record_jwks_keyring_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._lti_journal.append((tx_id, key, dict(previous_state)))

    def rollback_jwks_keyring(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo JwksKeyring mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._lti_journal) > mark:
            j_tx, j_key, prev = self._lti_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._lti_locks.items() if v == tx_id]:
            del self._lti_locks[rk]
        return reverted

@dataclass
class LtiTransactionManagerToolDeploymentRecord:
    """Transaction & Rollback Manager record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_trma_stage: str = "REGISTERED"
    token_skew_trma: float = 21.4
    lti_trma_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "trma", "tool_deployment"])
    lti_trma_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_trma(self, weight: float = 1.73) -> float:
        """Evaluate trma weighted token_skew score for ToolDeployment."""
        lti_trma_tool_d_raw = (self.token_skew_trma * weight) + 2.4
        lti_trma_tool_d_clamped = max(19.0, min(143.0, lti_trma_tool_d_raw))
        return round(lti_trma_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment transaction_manager invariants and token_skew bounds [19.0, 143.0]."""
        lti_trma_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_trma_tool_d_issues.append("LTI-trma-01: missing tool_deployment_id")
        if self.token_skew_trma < 19.0 or self.token_skew_trma > 143.0:
            lti_trma_tool_d_issues.append(f"LTI-trma-01: token_skew={self.token_skew_trma} outside [19.0, 143.0]")
        if self.lti_trma_stage not in LTI_TRANSACTION_MANAGER_STATES:
            lti_trma_tool_d_issues.append(f"LTI-trma-01: invalid stage {self.lti_trma_stage}")
        return len(lti_trma_tool_d_issues) == 0, lti_trma_tool_d_issues


class LtiTransactionManagerToolDeploymentProcessor:
    """Transaction & Rollback Manager processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 143
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.73

    def __init__(self):
        self._lti_trma_tool_d_registry: Dict[str, LtiTransactionManagerToolDeploymentRecord] = {}
        self._lti_trma_tool_d_audit: List[str] = []

    def upsert_tool_deployment_trma(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiTransactionManagerToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in transaction_manager."""
        lti_trma_tool_d_rec = LtiTransactionManagerToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_trma_stage=stage,
            token_skew_trma=float(value),
        )
        self._lti_trma_tool_d_registry[rec_id] = lti_trma_tool_d_rec
        self._lti_trma_tool_d_audit.append(f"LTI:trma:ToolDeployment:{rec_id}={value:.2f}")
        return lti_trma_tool_d_rec

    def quantiles_tool_deployment_band(self, lti_trma_tool_d_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ToolDeployment token_skew."""
        if not lti_trma_tool_d_values:
            return {"entity": "ToolDeployment", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_trma_tool_d_sorted = sorted(round(v * self.LTI_TOOL_DEPLOYMENT_FACTOR + 2.4, 4) for v in lti_trma_tool_d_values)
        lti_trma_tool_d_k = len(lti_trma_tool_d_sorted) - 1
        lti_trma_tool_d_p25 = lti_trma_tool_d_sorted[int(0.25 * lti_trma_tool_d_k)]
        lti_trma_tool_d_p50 = lti_trma_tool_d_sorted[int(0.50 * lti_trma_tool_d_k)]
        lti_trma_tool_d_p90 = lti_trma_tool_d_sorted[int(0.90 * lti_trma_tool_d_k)]
        return {
            "entity": "ToolDeployment",
            "metric": "token_skew",
            "p25": lti_trma_tool_d_p25,
            "p50": lti_trma_tool_d_p50,
            "p90": lti_trma_tool_d_p90,
        }

    def filter_tool_deployment_above_trma(self, min_token_skew: float = 19.0) -> List[LtiTransactionManagerToolDeploymentRecord]:
        """Return ToolDeployment records in transaction_manager where token_skew_trma >= threshold."""
        return [r for r in self._lti_trma_tool_d_registry.values() if r.token_skew_trma >= min_token_skew]

    def export_tool_deployment_snapshot_trma(self) -> str:
        """Serialize ToolDeployment transaction_manager registry state as JSON snapshot."""
        lti_trma_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_trma_stage,
                "token_skew": r.token_skew_trma,
                "score": r.compute_tool_deployment_score_trma(),
            }
            for r in self._lti_trma_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "transaction_manager", "entity": "ToolDeployment", "rows": lti_trma_tool_d_rows}, indent=2)

@dataclass
class LtiTransactionManagerJwksKeyringRecord:
    """Transaction & Rollback Manager record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_trma_stage: str = "LAUNCHED"
    lineitem_max_trma: float = 8.2
    lti_trma_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "trma", "jwks_keyring"])
    lti_trma_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_trma(self, weight: float = 1.05) -> float:
        """Evaluate trma weighted lineitem_max score for JwksKeyring."""
        lti_trma_jwks_k_raw = (self.lineitem_max_trma * weight) + 3.2
        lti_trma_jwks_k_clamped = max(5.0, min(172.0, lti_trma_jwks_k_raw))
        return round(lti_trma_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring transaction_manager invariants and lineitem_max bounds [5.0, 172.0]."""
        lti_trma_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_trma_jwks_k_issues.append("LTI-trma-02: missing jwks_keyring_id")
        if self.lineitem_max_trma < 5.0 or self.lineitem_max_trma > 172.0:
            lti_trma_jwks_k_issues.append(f"LTI-trma-02: lineitem_max={self.lineitem_max_trma} outside [5.0, 172.0]")
        if self.lti_trma_stage not in LTI_TRANSACTION_MANAGER_STATES:
            lti_trma_jwks_k_issues.append(f"LTI-trma-02: invalid stage {self.lti_trma_stage}")
        return len(lti_trma_jwks_k_issues) == 0, lti_trma_jwks_k_issues


class LtiTransactionManagerJwksKeyringProcessor:
    """Transaction & Rollback Manager processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 172
    LTI_JWKS_KEYRING_FACTOR = 1.05

    def __init__(self):
        self._lti_trma_jwks_k_registry: Dict[str, LtiTransactionManagerJwksKeyringRecord] = {}
        self._lti_trma_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_trma(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiTransactionManagerJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in transaction_manager."""
        lti_trma_jwks_k_rec = LtiTransactionManagerJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_trma_stage=stage,
            lineitem_max_trma=float(value),
        )
        self._lti_trma_jwks_k_registry[rec_id] = lti_trma_jwks_k_rec
        self._lti_trma_jwks_k_audit.append(f"LTI:trma:JwksKeyring:{rec_id}={value:.2f}")
        return lti_trma_jwks_k_rec

    def audit_jwks_keyring_drift(self, lti_trma_jwks_k_obs: List[float]) -> Dict[str, Any]:
        """Evaluate JwksKeyring threshold drift and integrity digest."""
        lti_trma_jwks_k_breaches = [x for x in lti_trma_jwks_k_obs if x < 5.0 or x > 172.0]
        lti_trma_jwks_k_digest_src = f"LTI:trma:JwksKeyring:{len(lti_trma_jwks_k_obs)}:{len(lti_trma_jwks_k_breaches)}"
        lti_trma_jwks_k_digest = hashlib.sha256(lti_trma_jwks_k_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_trma_jwks_k_ratio = round(len(lti_trma_jwks_k_breaches) / float(len(lti_trma_jwks_k_obs)), 4) if lti_trma_jwks_k_obs else 0.0
        return {
            "entity": "JwksKeyring",
            "total": len(lti_trma_jwks_k_obs),
            "breaches": len(lti_trma_jwks_k_breaches),
            "breach_ratio": lti_trma_jwks_k_ratio,
            "digest": lti_trma_jwks_k_digest,
        }

    def filter_jwks_keyring_above_trma(self, min_lineitem_max: float = 8.5) -> List[LtiTransactionManagerJwksKeyringRecord]:
        """Return JwksKeyring records in transaction_manager where lineitem_max_trma >= threshold."""
        return [r for r in self._lti_trma_jwks_k_registry.values() if r.lineitem_max_trma >= min_lineitem_max]

    def export_jwks_keyring_snapshot_trma(self) -> str:
        """Serialize JwksKeyring transaction_manager registry state as JSON snapshot."""
        lti_trma_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_trma_stage,
                "lineitem_max": r.lineitem_max_trma,
                "score": r.compute_jwks_keyring_score_trma(),
            }
            for r in self._lti_trma_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "transaction_manager", "entity": "JwksKeyring", "rows": lti_trma_jwks_k_rows}, indent=2)

@dataclass
class LtiTransactionManagerDeepLinkItemRecord:
    """Transaction & Rollback Manager record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_trma_stage: str = "LINKED"
    launch_latency_trma: float = 20.0
    lti_trma_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "trma", "deep_link_item"])
    lti_trma_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_trma(self, weight: float = 1.22) -> float:
        """Evaluate trma weighted launch_latency score for DeepLinkItem."""
        lti_trma_deep_l_raw = (self.launch_latency_trma * weight) + 4.0
        lti_trma_deep_l_clamped = max(16.0, min(51.0, lti_trma_deep_l_raw))
        return round(lti_trma_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem transaction_manager invariants and launch_latency bounds [16.0, 51.0]."""
        lti_trma_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_trma_deep_l_issues.append("LTI-trma-03: missing deep_link_item_id")
        if self.launch_latency_trma < 16.0 or self.launch_latency_trma > 51.0:
            lti_trma_deep_l_issues.append(f"LTI-trma-03: launch_latency={self.launch_latency_trma} outside [16.0, 51.0]")
        if self.lti_trma_stage not in LTI_TRANSACTION_MANAGER_STATES:
            lti_trma_deep_l_issues.append(f"LTI-trma-03: invalid stage {self.lti_trma_stage}")
        return len(lti_trma_deep_l_issues) == 0, lti_trma_deep_l_issues


class LtiTransactionManagerDeepLinkItemProcessor:
    """Transaction & Rollback Manager processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 51
    LTI_DEEP_LINK_ITEM_FACTOR = 1.22

    def __init__(self):
        self._lti_trma_deep_l_registry: Dict[str, LtiTransactionManagerDeepLinkItemRecord] = {}
        self._lti_trma_deep_l_audit: List[str] = []

    def upsert_deep_link_item_trma(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiTransactionManagerDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in transaction_manager."""
        lti_trma_deep_l_rec = LtiTransactionManagerDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_trma_stage=stage,
            launch_latency_trma=float(value),
        )
        self._lti_trma_deep_l_registry[rec_id] = lti_trma_deep_l_rec
        self._lti_trma_deep_l_audit.append(f"LTI:trma:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_trma_deep_l_rec

    def entropy_deep_link_item_buckets(self, lti_trma_deep_l_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for DeepLinkItem."""
        if not lti_trma_deep_l_points:
            return {"entity": "DeepLinkItem", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        lti_trma_deep_l_lo, lti_trma_deep_l_hi = min(lti_trma_deep_l_points), max(lti_trma_deep_l_points)
        lti_trma_deep_l_span = (lti_trma_deep_l_hi - lti_trma_deep_l_lo) or 1.0
        lti_trma_deep_l_hist = [0] * bins
        for lti_trma_deep_l_p in lti_trma_deep_l_points:
            lti_trma_deep_l_bi = min(bins - 1, int(((lti_trma_deep_l_p - lti_trma_deep_l_lo) / lti_trma_deep_l_span) * bins))
            lti_trma_deep_l_hist[lti_trma_deep_l_bi] += 1
        lti_trma_deep_l_tot = float(len(lti_trma_deep_l_points))
        lti_trma_deep_l_ent = -sum((c / lti_trma_deep_l_tot) * math.log2(c / lti_trma_deep_l_tot) for c in lti_trma_deep_l_hist if c > 0)
        return {
            "entity": "DeepLinkItem",
            "bins": lti_trma_deep_l_hist,
            "entropy": round(lti_trma_deep_l_ent, 4),
        }

    def filter_deep_link_item_above_trma(self, min_launch_latency: float = 23.0) -> List[LtiTransactionManagerDeepLinkItemRecord]:
        """Return DeepLinkItem records in transaction_manager where launch_latency_trma >= threshold."""
        return [r for r in self._lti_trma_deep_l_registry.values() if r.launch_latency_trma >= min_launch_latency]

    def export_deep_link_item_snapshot_trma(self) -> str:
        """Serialize DeepLinkItem transaction_manager registry state as JSON snapshot."""
        lti_trma_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_trma_stage,
                "launch_latency": r.launch_latency_trma,
                "score": r.compute_deep_link_item_score_trma(),
            }
            for r in self._lti_trma_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "transaction_manager", "entity": "DeepLinkItem", "rows": lti_trma_deep_l_rows}, indent=2)

@dataclass
class LtiTransactionManagerAgsLineItemRecord:
    """Transaction & Rollback Manager record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_trma_stage: str = "SYNCED"
    key_age_days_trma: float = 2.1
    lti_trma_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "trma", "ags_line_item"])
    lti_trma_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_trma(self, weight: float = 1.39) -> float:
        """Evaluate trma weighted key_age_days score for AgsLineItem."""
        lti_trma_ags_li_raw = (self.key_age_days_trma * weight) + 0.1
        lti_trma_ags_li_clamped = max(2.0, min(80.0, lti_trma_ags_li_raw))
        return round(lti_trma_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem transaction_manager invariants and key_age_days bounds [2.0, 80.0]."""
        lti_trma_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_trma_ags_li_issues.append("LTI-trma-04: missing ags_line_item_id")
        if self.key_age_days_trma < 2.0 or self.key_age_days_trma > 80.0:
            lti_trma_ags_li_issues.append(f"LTI-trma-04: key_age_days={self.key_age_days_trma} outside [2.0, 80.0]")
        if self.lti_trma_stage not in LTI_TRANSACTION_MANAGER_STATES:
            lti_trma_ags_li_issues.append(f"LTI-trma-04: invalid stage {self.lti_trma_stage}")
        return len(lti_trma_ags_li_issues) == 0, lti_trma_ags_li_issues


class LtiTransactionManagerAgsLineItemProcessor:
    """Transaction & Rollback Manager processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 80
    LTI_AGS_LINE_ITEM_FACTOR = 1.39

    def __init__(self):
        self._lti_trma_ags_li_registry: Dict[str, LtiTransactionManagerAgsLineItemRecord] = {}
        self._lti_trma_ags_li_audit: List[str] = []

    def upsert_ags_line_item_trma(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiTransactionManagerAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in transaction_manager."""
        lti_trma_ags_li_rec = LtiTransactionManagerAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_trma_stage=stage,
            key_age_days_trma=float(value),
        )
        self._lti_trma_ags_li_registry[rec_id] = lti_trma_ags_li_rec
        self._lti_trma_ags_li_audit.append(f"LTI:trma:AgsLineItem:{rec_id}={value:.2f}")
        return lti_trma_ags_li_rec

    def evaluate_ags_line_item_cohort(self, lti_trma_ags_li_samples: List[float]) -> Dict[str, Any]:
        """Compute AgsLineItem cohort dispersion and z-score outlier count."""
        if not lti_trma_ags_li_samples:
            return {"entity": "AgsLineItem", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        lti_trma_ags_li_scaled = [round((v * self.LTI_AGS_LINE_ITEM_FACTOR) + 0.1, 4) for v in lti_trma_ags_li_samples]
        lti_trma_ags_li_n = len(lti_trma_ags_li_scaled)
        lti_trma_ags_li_mean = sum(lti_trma_ags_li_scaled) / float(lti_trma_ags_li_n)
        lti_trma_ags_li_var = sum((x - lti_trma_ags_li_mean) ** 2 for x in lti_trma_ags_li_scaled) / float(lti_trma_ags_li_n)
        lti_trma_ags_li_std = math.sqrt(lti_trma_ags_li_var) or 1e-6
        lti_trma_ags_li_outliers = sum(1 for x in lti_trma_ags_li_scaled if abs(x - lti_trma_ags_li_mean) > 2.0 * lti_trma_ags_li_std)
        return {
            "entity": "AgsLineItem",
            "metric": "key_age_days",
            "count": lti_trma_ags_li_n,
            "mean": round(lti_trma_ags_li_mean, 4),
            "std_dev": round(lti_trma_ags_li_std, 4),
            "outliers": lti_trma_ags_li_outliers,
        }

    def filter_ags_line_item_above_trma(self, min_key_age_days: float = 12.5) -> List[LtiTransactionManagerAgsLineItemRecord]:
        """Return AgsLineItem records in transaction_manager where key_age_days_trma >= threshold."""
        return [r for r in self._lti_trma_ags_li_registry.values() if r.key_age_days_trma >= min_key_age_days]

    def export_ags_line_item_snapshot_trma(self) -> str:
        """Serialize AgsLineItem transaction_manager registry state as JSON snapshot."""
        lti_trma_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_trma_stage,
                "key_age_days": r.key_age_days_trma,
                "score": r.compute_ags_line_item_score_trma(),
            }
            for r in self._lti_trma_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "transaction_manager", "entity": "AgsLineItem", "rows": lti_trma_ags_li_rows}, indent=2)

@dataclass
class LtiTransactionManagerNonceRegistryRecord:
    """Transaction & Rollback Manager record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_trma_stage: str = "REGISTERED"
    token_skew_trma: float = 13.9
    lti_trma_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "trma", "nonce_registry"])
    lti_trma_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_trma(self, weight: float = 1.56) -> float:
        """Evaluate trma weighted token_skew score for NonceRegistry."""
        lti_trma_nonce__raw = (self.token_skew_trma * weight) + 0.9
        lti_trma_nonce__clamped = max(13.0, min(109.0, lti_trma_nonce__raw))
        return round(lti_trma_nonce__clamped, 4)

    def validate_nonce_registry_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry transaction_manager invariants and token_skew bounds [13.0, 109.0]."""
        lti_trma_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_trma_nonce__issues.append("LTI-trma-05: missing nonce_registry_id")
        if self.token_skew_trma < 13.0 or self.token_skew_trma > 109.0:
            lti_trma_nonce__issues.append(f"LTI-trma-05: token_skew={self.token_skew_trma} outside [13.0, 109.0]")
        if self.lti_trma_stage not in LTI_TRANSACTION_MANAGER_STATES:
            lti_trma_nonce__issues.append(f"LTI-trma-05: invalid stage {self.lti_trma_stage}")
        return len(lti_trma_nonce__issues) == 0, lti_trma_nonce__issues


class LtiTransactionManagerNonceRegistryProcessor:
    """Transaction & Rollback Manager processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 109
    LTI_NONCE_REGISTRY_FACTOR = 1.56

    def __init__(self):
        self._lti_trma_nonce__registry: Dict[str, LtiTransactionManagerNonceRegistryRecord] = {}
        self._lti_trma_nonce__audit: List[str] = []

    def upsert_nonce_registry_trma(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiTransactionManagerNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in transaction_manager."""
        lti_trma_nonce__rec = LtiTransactionManagerNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_trma_stage=stage,
            token_skew_trma=float(value),
        )
        self._lti_trma_nonce__registry[rec_id] = lti_trma_nonce__rec
        self._lti_trma_nonce__audit.append(f"LTI:trma:NonceRegistry:{rec_id}={value:.2f}")
        return lti_trma_nonce__rec

    def smooth_nonce_registry_series(self, lti_trma_nonce__series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over NonceRegistry token_skew time series."""
        if not lti_trma_nonce__series:
            return {"entity": "NonceRegistry", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        lti_trma_nonce__ema = lti_trma_nonce__series[0] * self.LTI_NONCE_REGISTRY_FACTOR
        lti_trma_nonce__prev = lti_trma_nonce__ema
        for lti_trma_nonce__pt in lti_trma_nonce__series[1:]:
            lti_trma_nonce__prev = lti_trma_nonce__ema
            lti_trma_nonce__adj = (lti_trma_nonce__pt * self.LTI_NONCE_REGISTRY_FACTOR) + 0.9
            lti_trma_nonce__ema = (alpha * lti_trma_nonce__adj) + ((1.0 - alpha) * lti_trma_nonce__ema)
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "ema": round(lti_trma_nonce__ema, 4),
            "slope": round(lti_trma_nonce__ema - lti_trma_nonce__prev, 4),
        }

    def filter_nonce_registry_above_trma(self, min_token_skew: float = 27.0) -> List[LtiTransactionManagerNonceRegistryRecord]:
        """Return NonceRegistry records in transaction_manager where token_skew_trma >= threshold."""
        return [r for r in self._lti_trma_nonce__registry.values() if r.token_skew_trma >= min_token_skew]

    def export_nonce_registry_snapshot_trma(self) -> str:
        """Serialize NonceRegistry transaction_manager registry state as JSON snapshot."""
        lti_trma_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_trma_stage,
                "token_skew": r.token_skew_trma,
                "score": r.compute_nonce_registry_score_trma(),
            }
            for r in self._lti_trma_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "transaction_manager", "entity": "NonceRegistry", "rows": lti_trma_nonce__rows}, indent=2)

@dataclass
class LtiTransactionManagerLaunchClaimRecord:
    """Transaction & Rollback Manager record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_trma_stage: str = "LAUNCHED"
    lineitem_max_trma: float = 25.7
    lti_trma_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "trma", "launch_claim"])
    lti_trma_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_trma(self, weight: float = 1.73) -> float:
        """Evaluate trma weighted lineitem_max score for LaunchClaim."""
        lti_trma_launch_raw = (self.lineitem_max_trma * weight) + 1.7
        lti_trma_launch_clamped = max(24.0, min(138.0, lti_trma_launch_raw))
        return round(lti_trma_launch_clamped, 4)

    def validate_launch_claim_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim transaction_manager invariants and lineitem_max bounds [24.0, 138.0]."""
        lti_trma_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_trma_launch_issues.append("LTI-trma-06: missing launch_claim_id")
        if self.lineitem_max_trma < 24.0 or self.lineitem_max_trma > 138.0:
            lti_trma_launch_issues.append(f"LTI-trma-06: lineitem_max={self.lineitem_max_trma} outside [24.0, 138.0]")
        if self.lti_trma_stage not in LTI_TRANSACTION_MANAGER_STATES:
            lti_trma_launch_issues.append(f"LTI-trma-06: invalid stage {self.lti_trma_stage}")
        return len(lti_trma_launch_issues) == 0, lti_trma_launch_issues


class LtiTransactionManagerLaunchClaimProcessor:
    """Transaction & Rollback Manager processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 138
    LTI_LAUNCH_CLAIM_FACTOR = 1.73

    def __init__(self):
        self._lti_trma_launch_registry: Dict[str, LtiTransactionManagerLaunchClaimRecord] = {}
        self._lti_trma_launch_audit: List[str] = []

    def upsert_launch_claim_trma(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiTransactionManagerLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in transaction_manager."""
        lti_trma_launch_rec = LtiTransactionManagerLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_trma_stage=stage,
            lineitem_max_trma=float(value),
        )
        self._lti_trma_launch_registry[rec_id] = lti_trma_launch_rec
        self._lti_trma_launch_audit.append(f"LTI:trma:LaunchClaim:{rec_id}={value:.2f}")
        return lti_trma_launch_rec

    def quantiles_launch_claim_band(self, lti_trma_launch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LaunchClaim lineitem_max."""
        if not lti_trma_launch_values:
            return {"entity": "LaunchClaim", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_trma_launch_sorted = sorted(round(v * self.LTI_LAUNCH_CLAIM_FACTOR + 1.7, 4) for v in lti_trma_launch_values)
        lti_trma_launch_k = len(lti_trma_launch_sorted) - 1
        lti_trma_launch_p25 = lti_trma_launch_sorted[int(0.25 * lti_trma_launch_k)]
        lti_trma_launch_p50 = lti_trma_launch_sorted[int(0.50 * lti_trma_launch_k)]
        lti_trma_launch_p90 = lti_trma_launch_sorted[int(0.90 * lti_trma_launch_k)]
        return {
            "entity": "LaunchClaim",
            "metric": "lineitem_max",
            "p25": lti_trma_launch_p25,
            "p50": lti_trma_launch_p50,
            "p90": lti_trma_launch_p90,
        }

    def filter_launch_claim_above_trma(self, min_lineitem_max: float = 41.5) -> List[LtiTransactionManagerLaunchClaimRecord]:
        """Return LaunchClaim records in transaction_manager where lineitem_max_trma >= threshold."""
        return [r for r in self._lti_trma_launch_registry.values() if r.lineitem_max_trma >= min_lineitem_max]

    def export_launch_claim_snapshot_trma(self) -> str:
        """Serialize LaunchClaim transaction_manager registry state as JSON snapshot."""
        lti_trma_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_trma_stage,
                "lineitem_max": r.lineitem_max_trma,
                "score": r.compute_launch_claim_score_trma(),
            }
            for r in self._lti_trma_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "transaction_manager", "entity": "LaunchClaim", "rows": lti_trma_launch_rows}, indent=2)
