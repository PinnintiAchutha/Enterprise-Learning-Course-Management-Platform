"""Enterprise LMS Lti: Finite State Machine Engine.

Domain Code: LTI | Module: lti.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ToolDeployment, JwksKeyring, and DeepLinkItem.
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

LTI_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
LTI_WORKFLOW_STATE_MACHINE_SEED = 341
LTI_WORKFLOW_STATE_MACHINE_STATES = ('REGISTERED', 'LAUNCHED', 'LINKED', 'SYNCED')
LTI_WORKFLOW_STATE_MACHINE_METRICS = ('token_skew', 'lineitem_max', 'launch_latency', 'key_age_days')


@dataclass
class LtiWorkflowStateMachineDescriptor:
    """Typed descriptor for Lti ToolDeployment (LTI)."""
    lti_uid: str = field(default_factory=lambda: f"LTI-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ToolDeployment"
    lifecycle_state: str = "REGISTERED"
    token_skew: float = 0.66
    lineitem_max: float = 1.55
    launch_latency: float = 81.0
    key_age_days: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["lti", "lti", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lti(self) -> str:
        """Generate deterministic SHA-256 signature for ToolDeployment."""
        raw_str = f"{self.lti_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.token_skew:.4f}|lti_workflow_state_machine_341"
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

class LtiWorkflowStateMachineMachine:
    """Deterministic finite state machine for Lti (LTI)."""

    TRANSITIONS_LTI: Dict[str, Set[str]] = {
        "REGISTERED": {"LAUNCHED", "SYNCED"},
        "LAUNCHED": {"LINKED", "SYNCED"},
        "LINKED": {"SYNCED", "LAUNCHED"},
        "SYNCED": set(),
    }

    def __init__(self):
        self._lti_states: Dict[str, str] = {}
        self._lti_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_tool_deployment_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_jwks_keyring(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for JwksKeyring to target_state."""
        current = self._lti_states.get(entity_id, "REGISTERED")
        allowed = self.TRANSITIONS_LTI.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed lti transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked lti transition {current} -> {target_state}"
        self._lti_states[entity_id] = target_state
        self._lti_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class LtiWorkflowStateMachineToolDeploymentRecord:
    """Finite State Machine Engine record for ToolDeployment in Lti (LTI)."""
    tool_deployment_id: str
    lti_wostma_stage: str = "REGISTERED"
    token_skew_wostma: float = 20.6
    lti_wostma_tool_d_tags: List[str] = field(default_factory=lambda: ["LTI", "wostma", "tool_deployment"])
    lti_wostma_tool_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tool_deployment_score_wostma(self, weight: float = 1.01) -> float:
        """Evaluate wostma weighted token_skew score for ToolDeployment."""
        lti_wostma_tool_d_raw = (self.token_skew_wostma * weight) + 3.6
        lti_wostma_tool_d_clamped = max(17.0, min(91.0, lti_wostma_tool_d_raw))
        return round(lti_wostma_tool_d_clamped, 4)

    def validate_tool_deployment_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ToolDeployment workflow_state_machine invariants and token_skew bounds [17.0, 91.0]."""
        lti_wostma_tool_d_issues: List[str] = []
        if not self.tool_deployment_id:
            lti_wostma_tool_d_issues.append("LTI-wostma-01: missing tool_deployment_id")
        if self.token_skew_wostma < 17.0 or self.token_skew_wostma > 91.0:
            lti_wostma_tool_d_issues.append(f"LTI-wostma-01: token_skew={self.token_skew_wostma} outside [17.0, 91.0]")
        if self.lti_wostma_stage not in LTI_WORKFLOW_STATE_MACHINE_STATES:
            lti_wostma_tool_d_issues.append(f"LTI-wostma-01: invalid stage {self.lti_wostma_stage}")
        return len(lti_wostma_tool_d_issues) == 0, lti_wostma_tool_d_issues


class LtiWorkflowStateMachineToolDeploymentProcessor:
    """Finite State Machine Engine processor for ToolDeployment within Lti (LTI)."""

    LTI_TOOL_DEPLOYMENT_LIMIT = 91
    LTI_TOOL_DEPLOYMENT_FACTOR = 1.01

    def __init__(self):
        self._lti_wostma_tool_d_registry: Dict[str, LtiWorkflowStateMachineToolDeploymentRecord] = {}
        self._lti_wostma_tool_d_audit: List[str] = []

    def upsert_tool_deployment_wostma(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiWorkflowStateMachineToolDeploymentRecord:
        """Create or update ToolDeployment record with token_skew in workflow_state_machine."""
        lti_wostma_tool_d_rec = LtiWorkflowStateMachineToolDeploymentRecord(
            tool_deployment_id=rec_id,
            lti_wostma_stage=stage,
            token_skew_wostma=float(value),
        )
        self._lti_wostma_tool_d_registry[rec_id] = lti_wostma_tool_d_rec
        self._lti_wostma_tool_d_audit.append(f"LTI:wostma:ToolDeployment:{rec_id}={value:.2f}")
        return lti_wostma_tool_d_rec

    def smooth_tool_deployment_series(self, lti_wostma_tool_d_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over ToolDeployment token_skew time series."""
        if not lti_wostma_tool_d_series:
            return {"entity": "ToolDeployment", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        lti_wostma_tool_d_ema = lti_wostma_tool_d_series[0] * self.LTI_TOOL_DEPLOYMENT_FACTOR
        lti_wostma_tool_d_prev = lti_wostma_tool_d_ema
        for lti_wostma_tool_d_pt in lti_wostma_tool_d_series[1:]:
            lti_wostma_tool_d_prev = lti_wostma_tool_d_ema
            lti_wostma_tool_d_adj = (lti_wostma_tool_d_pt * self.LTI_TOOL_DEPLOYMENT_FACTOR) + 3.6
            lti_wostma_tool_d_ema = (alpha * lti_wostma_tool_d_adj) + ((1.0 - alpha) * lti_wostma_tool_d_ema)
        return {
            "entity": "ToolDeployment",
            "metric": "token_skew",
            "ema": round(lti_wostma_tool_d_ema, 4),
            "slope": round(lti_wostma_tool_d_ema - lti_wostma_tool_d_prev, 4),
        }

    def filter_tool_deployment_above_wostma(self, min_token_skew: float = 17.0) -> List[LtiWorkflowStateMachineToolDeploymentRecord]:
        """Return ToolDeployment records in workflow_state_machine where token_skew_wostma >= threshold."""
        return [r for r in self._lti_wostma_tool_d_registry.values() if r.token_skew_wostma >= min_token_skew]

    def export_tool_deployment_snapshot_wostma(self) -> str:
        """Serialize ToolDeployment workflow_state_machine registry state as JSON snapshot."""
        lti_wostma_tool_d_rows = [
            {
                "id": r.tool_deployment_id,
                "stage": r.lti_wostma_stage,
                "token_skew": r.token_skew_wostma,
                "score": r.compute_tool_deployment_score_wostma(),
            }
            for r in self._lti_wostma_tool_d_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "workflow_state_machine", "entity": "ToolDeployment", "rows": lti_wostma_tool_d_rows}, indent=2)

@dataclass
class LtiWorkflowStateMachineJwksKeyringRecord:
    """Finite State Machine Engine record for JwksKeyring in Lti (LTI)."""
    jwks_keyring_id: str
    lti_wostma_stage: str = "LAUNCHED"
    lineitem_max_wostma: float = 3.1
    lti_wostma_jwks_k_tags: List[str] = field(default_factory=lambda: ["LTI", "wostma", "jwks_keyring"])
    lti_wostma_jwks_k_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jwks_keyring_score_wostma(self, weight: float = 1.18) -> float:
        """Evaluate wostma weighted lineitem_max score for JwksKeyring."""
        lti_wostma_jwks_k_raw = (self.lineitem_max_wostma * weight) + 0.1
        lti_wostma_jwks_k_clamped = max(3.0, min(120.0, lti_wostma_jwks_k_raw))
        return round(lti_wostma_jwks_k_clamped, 4)

    def validate_jwks_keyring_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify JwksKeyring workflow_state_machine invariants and lineitem_max bounds [3.0, 120.0]."""
        lti_wostma_jwks_k_issues: List[str] = []
        if not self.jwks_keyring_id:
            lti_wostma_jwks_k_issues.append("LTI-wostma-02: missing jwks_keyring_id")
        if self.lineitem_max_wostma < 3.0 or self.lineitem_max_wostma > 120.0:
            lti_wostma_jwks_k_issues.append(f"LTI-wostma-02: lineitem_max={self.lineitem_max_wostma} outside [3.0, 120.0]")
        if self.lti_wostma_stage not in LTI_WORKFLOW_STATE_MACHINE_STATES:
            lti_wostma_jwks_k_issues.append(f"LTI-wostma-02: invalid stage {self.lti_wostma_stage}")
        return len(lti_wostma_jwks_k_issues) == 0, lti_wostma_jwks_k_issues


class LtiWorkflowStateMachineJwksKeyringProcessor:
    """Finite State Machine Engine processor for JwksKeyring within Lti (LTI)."""

    LTI_JWKS_KEYRING_LIMIT = 120
    LTI_JWKS_KEYRING_FACTOR = 1.18

    def __init__(self):
        self._lti_wostma_jwks_k_registry: Dict[str, LtiWorkflowStateMachineJwksKeyringRecord] = {}
        self._lti_wostma_jwks_k_audit: List[str] = []

    def upsert_jwks_keyring_wostma(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiWorkflowStateMachineJwksKeyringRecord:
        """Create or update JwksKeyring record with lineitem_max in workflow_state_machine."""
        lti_wostma_jwks_k_rec = LtiWorkflowStateMachineJwksKeyringRecord(
            jwks_keyring_id=rec_id,
            lti_wostma_stage=stage,
            lineitem_max_wostma=float(value),
        )
        self._lti_wostma_jwks_k_registry[rec_id] = lti_wostma_jwks_k_rec
        self._lti_wostma_jwks_k_audit.append(f"LTI:wostma:JwksKeyring:{rec_id}={value:.2f}")
        return lti_wostma_jwks_k_rec

    def quantiles_jwks_keyring_band(self, lti_wostma_jwks_k_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for JwksKeyring lineitem_max."""
        if not lti_wostma_jwks_k_values:
            return {"entity": "JwksKeyring", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lti_wostma_jwks_k_sorted = sorted(round(v * self.LTI_JWKS_KEYRING_FACTOR + 0.1, 4) for v in lti_wostma_jwks_k_values)
        lti_wostma_jwks_k_k = len(lti_wostma_jwks_k_sorted) - 1
        lti_wostma_jwks_k_p25 = lti_wostma_jwks_k_sorted[int(0.25 * lti_wostma_jwks_k_k)]
        lti_wostma_jwks_k_p50 = lti_wostma_jwks_k_sorted[int(0.50 * lti_wostma_jwks_k_k)]
        lti_wostma_jwks_k_p90 = lti_wostma_jwks_k_sorted[int(0.90 * lti_wostma_jwks_k_k)]
        return {
            "entity": "JwksKeyring",
            "metric": "lineitem_max",
            "p25": lti_wostma_jwks_k_p25,
            "p50": lti_wostma_jwks_k_p50,
            "p90": lti_wostma_jwks_k_p90,
        }

    def filter_jwks_keyring_above_wostma(self, min_lineitem_max: float = 6.5) -> List[LtiWorkflowStateMachineJwksKeyringRecord]:
        """Return JwksKeyring records in workflow_state_machine where lineitem_max_wostma >= threshold."""
        return [r for r in self._lti_wostma_jwks_k_registry.values() if r.lineitem_max_wostma >= min_lineitem_max]

    def export_jwks_keyring_snapshot_wostma(self) -> str:
        """Serialize JwksKeyring workflow_state_machine registry state as JSON snapshot."""
        lti_wostma_jwks_k_rows = [
            {
                "id": r.jwks_keyring_id,
                "stage": r.lti_wostma_stage,
                "lineitem_max": r.lineitem_max_wostma,
                "score": r.compute_jwks_keyring_score_wostma(),
            }
            for r in self._lti_wostma_jwks_k_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "workflow_state_machine", "entity": "JwksKeyring", "rows": lti_wostma_jwks_k_rows}, indent=2)

@dataclass
class LtiWorkflowStateMachineDeepLinkItemRecord:
    """Finite State Machine Engine record for DeepLinkItem in Lti (LTI)."""
    deep_link_item_id: str
    lti_wostma_stage: str = "LINKED"
    launch_latency_wostma: float = 15.3
    lti_wostma_deep_l_tags: List[str] = field(default_factory=lambda: ["LTI", "wostma", "deep_link_item"])
    lti_wostma_deep_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deep_link_item_score_wostma(self, weight: float = 1.35) -> float:
        """Evaluate wostma weighted launch_latency score for DeepLinkItem."""
        lti_wostma_deep_l_raw = (self.launch_latency_wostma * weight) + 1.3
        lti_wostma_deep_l_clamped = max(14.0, min(149.0, lti_wostma_deep_l_raw))
        return round(lti_wostma_deep_l_clamped, 4)

    def validate_deep_link_item_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DeepLinkItem workflow_state_machine invariants and launch_latency bounds [14.0, 149.0]."""
        lti_wostma_deep_l_issues: List[str] = []
        if not self.deep_link_item_id:
            lti_wostma_deep_l_issues.append("LTI-wostma-03: missing deep_link_item_id")
        if self.launch_latency_wostma < 14.0 or self.launch_latency_wostma > 149.0:
            lti_wostma_deep_l_issues.append(f"LTI-wostma-03: launch_latency={self.launch_latency_wostma} outside [14.0, 149.0]")
        if self.lti_wostma_stage not in LTI_WORKFLOW_STATE_MACHINE_STATES:
            lti_wostma_deep_l_issues.append(f"LTI-wostma-03: invalid stage {self.lti_wostma_stage}")
        return len(lti_wostma_deep_l_issues) == 0, lti_wostma_deep_l_issues


class LtiWorkflowStateMachineDeepLinkItemProcessor:
    """Finite State Machine Engine processor for DeepLinkItem within Lti (LTI)."""

    LTI_DEEP_LINK_ITEM_LIMIT = 149
    LTI_DEEP_LINK_ITEM_FACTOR = 1.35

    def __init__(self):
        self._lti_wostma_deep_l_registry: Dict[str, LtiWorkflowStateMachineDeepLinkItemRecord] = {}
        self._lti_wostma_deep_l_audit: List[str] = []

    def upsert_deep_link_item_wostma(self, rec_id: str, value: float, stage: str = "LINKED") -> LtiWorkflowStateMachineDeepLinkItemRecord:
        """Create or update DeepLinkItem record with launch_latency in workflow_state_machine."""
        lti_wostma_deep_l_rec = LtiWorkflowStateMachineDeepLinkItemRecord(
            deep_link_item_id=rec_id,
            lti_wostma_stage=stage,
            launch_latency_wostma=float(value),
        )
        self._lti_wostma_deep_l_registry[rec_id] = lti_wostma_deep_l_rec
        self._lti_wostma_deep_l_audit.append(f"LTI:wostma:DeepLinkItem:{rec_id}={value:.2f}")
        return lti_wostma_deep_l_rec

    def audit_deep_link_item_drift(self, lti_wostma_deep_l_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeepLinkItem threshold drift and integrity digest."""
        lti_wostma_deep_l_breaches = [x for x in lti_wostma_deep_l_obs if x < 14.0 or x > 149.0]
        lti_wostma_deep_l_digest_src = f"LTI:wostma:DeepLinkItem:{len(lti_wostma_deep_l_obs)}:{len(lti_wostma_deep_l_breaches)}"
        lti_wostma_deep_l_digest = hashlib.sha256(lti_wostma_deep_l_digest_src.encode("utf-8")).hexdigest()[:16]
        lti_wostma_deep_l_ratio = round(len(lti_wostma_deep_l_breaches) / float(len(lti_wostma_deep_l_obs)), 4) if lti_wostma_deep_l_obs else 0.0
        return {
            "entity": "DeepLinkItem",
            "total": len(lti_wostma_deep_l_obs),
            "breaches": len(lti_wostma_deep_l_breaches),
            "breach_ratio": lti_wostma_deep_l_ratio,
            "digest": lti_wostma_deep_l_digest,
        }

    def filter_deep_link_item_above_wostma(self, min_launch_latency: float = 21.0) -> List[LtiWorkflowStateMachineDeepLinkItemRecord]:
        """Return DeepLinkItem records in workflow_state_machine where launch_latency_wostma >= threshold."""
        return [r for r in self._lti_wostma_deep_l_registry.values() if r.launch_latency_wostma >= min_launch_latency]

    def export_deep_link_item_snapshot_wostma(self) -> str:
        """Serialize DeepLinkItem workflow_state_machine registry state as JSON snapshot."""
        lti_wostma_deep_l_rows = [
            {
                "id": r.deep_link_item_id,
                "stage": r.lti_wostma_stage,
                "launch_latency": r.launch_latency_wostma,
                "score": r.compute_deep_link_item_score_wostma(),
            }
            for r in self._lti_wostma_deep_l_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "workflow_state_machine", "entity": "DeepLinkItem", "rows": lti_wostma_deep_l_rows}, indent=2)

@dataclass
class LtiWorkflowStateMachineAgsLineItemRecord:
    """Finite State Machine Engine record for AgsLineItem in Lti (LTI)."""
    ags_line_item_id: str
    lti_wostma_stage: str = "SYNCED"
    key_age_days_wostma: float = 27.5
    lti_wostma_ags_li_tags: List[str] = field(default_factory=lambda: ["LTI", "wostma", "ags_line_item"])
    lti_wostma_ags_li_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ags_line_item_score_wostma(self, weight: float = 1.52) -> float:
        """Evaluate wostma weighted key_age_days score for AgsLineItem."""
        lti_wostma_ags_li_raw = (self.key_age_days_wostma * weight) + 2.5
        lti_wostma_ags_li_clamped = max(25.0, min(178.0, lti_wostma_ags_li_raw))
        return round(lti_wostma_ags_li_clamped, 4)

    def validate_ags_line_item_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AgsLineItem workflow_state_machine invariants and key_age_days bounds [25.0, 178.0]."""
        lti_wostma_ags_li_issues: List[str] = []
        if not self.ags_line_item_id:
            lti_wostma_ags_li_issues.append("LTI-wostma-04: missing ags_line_item_id")
        if self.key_age_days_wostma < 25.0 or self.key_age_days_wostma > 178.0:
            lti_wostma_ags_li_issues.append(f"LTI-wostma-04: key_age_days={self.key_age_days_wostma} outside [25.0, 178.0]")
        if self.lti_wostma_stage not in LTI_WORKFLOW_STATE_MACHINE_STATES:
            lti_wostma_ags_li_issues.append(f"LTI-wostma-04: invalid stage {self.lti_wostma_stage}")
        return len(lti_wostma_ags_li_issues) == 0, lti_wostma_ags_li_issues


class LtiWorkflowStateMachineAgsLineItemProcessor:
    """Finite State Machine Engine processor for AgsLineItem within Lti (LTI)."""

    LTI_AGS_LINE_ITEM_LIMIT = 178
    LTI_AGS_LINE_ITEM_FACTOR = 1.52

    def __init__(self):
        self._lti_wostma_ags_li_registry: Dict[str, LtiWorkflowStateMachineAgsLineItemRecord] = {}
        self._lti_wostma_ags_li_audit: List[str] = []

    def upsert_ags_line_item_wostma(self, rec_id: str, value: float, stage: str = "SYNCED") -> LtiWorkflowStateMachineAgsLineItemRecord:
        """Create or update AgsLineItem record with key_age_days in workflow_state_machine."""
        lti_wostma_ags_li_rec = LtiWorkflowStateMachineAgsLineItemRecord(
            ags_line_item_id=rec_id,
            lti_wostma_stage=stage,
            key_age_days_wostma=float(value),
        )
        self._lti_wostma_ags_li_registry[rec_id] = lti_wostma_ags_li_rec
        self._lti_wostma_ags_li_audit.append(f"LTI:wostma:AgsLineItem:{rec_id}={value:.2f}")
        return lti_wostma_ags_li_rec

    def entropy_ags_line_item_buckets(self, lti_wostma_ags_li_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AgsLineItem."""
        if not lti_wostma_ags_li_points:
            return {"entity": "AgsLineItem", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        lti_wostma_ags_li_lo, lti_wostma_ags_li_hi = min(lti_wostma_ags_li_points), max(lti_wostma_ags_li_points)
        lti_wostma_ags_li_span = (lti_wostma_ags_li_hi - lti_wostma_ags_li_lo) or 1.0
        lti_wostma_ags_li_hist = [0] * bins
        for lti_wostma_ags_li_p in lti_wostma_ags_li_points:
            lti_wostma_ags_li_bi = min(bins - 1, int(((lti_wostma_ags_li_p - lti_wostma_ags_li_lo) / lti_wostma_ags_li_span) * bins))
            lti_wostma_ags_li_hist[lti_wostma_ags_li_bi] += 1
        lti_wostma_ags_li_tot = float(len(lti_wostma_ags_li_points))
        lti_wostma_ags_li_ent = -sum((c / lti_wostma_ags_li_tot) * math.log2(c / lti_wostma_ags_li_tot) for c in lti_wostma_ags_li_hist if c > 0)
        return {
            "entity": "AgsLineItem",
            "bins": lti_wostma_ags_li_hist,
            "entropy": round(lti_wostma_ags_li_ent, 4),
        }

    def filter_ags_line_item_above_wostma(self, min_key_age_days: float = 35.5) -> List[LtiWorkflowStateMachineAgsLineItemRecord]:
        """Return AgsLineItem records in workflow_state_machine where key_age_days_wostma >= threshold."""
        return [r for r in self._lti_wostma_ags_li_registry.values() if r.key_age_days_wostma >= min_key_age_days]

    def export_ags_line_item_snapshot_wostma(self) -> str:
        """Serialize AgsLineItem workflow_state_machine registry state as JSON snapshot."""
        lti_wostma_ags_li_rows = [
            {
                "id": r.ags_line_item_id,
                "stage": r.lti_wostma_stage,
                "key_age_days": r.key_age_days_wostma,
                "score": r.compute_ags_line_item_score_wostma(),
            }
            for r in self._lti_wostma_ags_li_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "workflow_state_machine", "entity": "AgsLineItem", "rows": lti_wostma_ags_li_rows}, indent=2)

@dataclass
class LtiWorkflowStateMachineNonceRegistryRecord:
    """Finite State Machine Engine record for NonceRegistry in Lti (LTI)."""
    nonce_registry_id: str
    lti_wostma_stage: str = "REGISTERED"
    token_skew_wostma: float = 14.7
    lti_wostma_nonce__tags: List[str] = field(default_factory=lambda: ["LTI", "wostma", "nonce_registry"])
    lti_wostma_nonce__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_nonce_registry_score_wostma(self, weight: float = 1.69) -> float:
        """Evaluate wostma weighted token_skew score for NonceRegistry."""
        lti_wostma_nonce__raw = (self.token_skew_wostma * weight) + 3.7
        lti_wostma_nonce__clamped = max(11.0, min(57.0, lti_wostma_nonce__raw))
        return round(lti_wostma_nonce__clamped, 4)

    def validate_nonce_registry_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify NonceRegistry workflow_state_machine invariants and token_skew bounds [11.0, 57.0]."""
        lti_wostma_nonce__issues: List[str] = []
        if not self.nonce_registry_id:
            lti_wostma_nonce__issues.append("LTI-wostma-05: missing nonce_registry_id")
        if self.token_skew_wostma < 11.0 or self.token_skew_wostma > 57.0:
            lti_wostma_nonce__issues.append(f"LTI-wostma-05: token_skew={self.token_skew_wostma} outside [11.0, 57.0]")
        if self.lti_wostma_stage not in LTI_WORKFLOW_STATE_MACHINE_STATES:
            lti_wostma_nonce__issues.append(f"LTI-wostma-05: invalid stage {self.lti_wostma_stage}")
        return len(lti_wostma_nonce__issues) == 0, lti_wostma_nonce__issues


class LtiWorkflowStateMachineNonceRegistryProcessor:
    """Finite State Machine Engine processor for NonceRegistry within Lti (LTI)."""

    LTI_NONCE_REGISTRY_LIMIT = 57
    LTI_NONCE_REGISTRY_FACTOR = 1.69

    def __init__(self):
        self._lti_wostma_nonce__registry: Dict[str, LtiWorkflowStateMachineNonceRegistryRecord] = {}
        self._lti_wostma_nonce__audit: List[str] = []

    def upsert_nonce_registry_wostma(self, rec_id: str, value: float, stage: str = "REGISTERED") -> LtiWorkflowStateMachineNonceRegistryRecord:
        """Create or update NonceRegistry record with token_skew in workflow_state_machine."""
        lti_wostma_nonce__rec = LtiWorkflowStateMachineNonceRegistryRecord(
            nonce_registry_id=rec_id,
            lti_wostma_stage=stage,
            token_skew_wostma=float(value),
        )
        self._lti_wostma_nonce__registry[rec_id] = lti_wostma_nonce__rec
        self._lti_wostma_nonce__audit.append(f"LTI:wostma:NonceRegistry:{rec_id}={value:.2f}")
        return lti_wostma_nonce__rec

    def evaluate_nonce_registry_cohort(self, lti_wostma_nonce__samples: List[float]) -> Dict[str, Any]:
        """Compute NonceRegistry cohort dispersion and z-score outlier count."""
        if not lti_wostma_nonce__samples:
            return {"entity": "NonceRegistry", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        lti_wostma_nonce__scaled = [round((v * self.LTI_NONCE_REGISTRY_FACTOR) + 3.7, 4) for v in lti_wostma_nonce__samples]
        lti_wostma_nonce__n = len(lti_wostma_nonce__scaled)
        lti_wostma_nonce__mean = sum(lti_wostma_nonce__scaled) / float(lti_wostma_nonce__n)
        lti_wostma_nonce__var = sum((x - lti_wostma_nonce__mean) ** 2 for x in lti_wostma_nonce__scaled) / float(lti_wostma_nonce__n)
        lti_wostma_nonce__std = math.sqrt(lti_wostma_nonce__var) or 1e-6
        lti_wostma_nonce__outliers = sum(1 for x in lti_wostma_nonce__scaled if abs(x - lti_wostma_nonce__mean) > 2.0 * lti_wostma_nonce__std)
        return {
            "entity": "NonceRegistry",
            "metric": "token_skew",
            "count": lti_wostma_nonce__n,
            "mean": round(lti_wostma_nonce__mean, 4),
            "std_dev": round(lti_wostma_nonce__std, 4),
            "outliers": lti_wostma_nonce__outliers,
        }

    def filter_nonce_registry_above_wostma(self, min_token_skew: float = 25.0) -> List[LtiWorkflowStateMachineNonceRegistryRecord]:
        """Return NonceRegistry records in workflow_state_machine where token_skew_wostma >= threshold."""
        return [r for r in self._lti_wostma_nonce__registry.values() if r.token_skew_wostma >= min_token_skew]

    def export_nonce_registry_snapshot_wostma(self) -> str:
        """Serialize NonceRegistry workflow_state_machine registry state as JSON snapshot."""
        lti_wostma_nonce__rows = [
            {
                "id": r.nonce_registry_id,
                "stage": r.lti_wostma_stage,
                "token_skew": r.token_skew_wostma,
                "score": r.compute_nonce_registry_score_wostma(),
            }
            for r in self._lti_wostma_nonce__registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "workflow_state_machine", "entity": "NonceRegistry", "rows": lti_wostma_nonce__rows}, indent=2)

@dataclass
class LtiWorkflowStateMachineLaunchClaimRecord:
    """Finite State Machine Engine record for LaunchClaim in Lti (LTI)."""
    launch_claim_id: str
    lti_wostma_stage: str = "LAUNCHED"
    lineitem_max_wostma: float = 22.2
    lti_wostma_launch_tags: List[str] = field(default_factory=lambda: ["LTI", "wostma", "launch_claim"])
    lti_wostma_launch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_launch_claim_score_wostma(self, weight: float = 1.01) -> float:
        """Evaluate wostma weighted lineitem_max score for LaunchClaim."""
        lti_wostma_launch_raw = (self.lineitem_max_wostma * weight) + 0.2
        lti_wostma_launch_clamped = max(22.0, min(86.0, lti_wostma_launch_raw))
        return round(lti_wostma_launch_clamped, 4)

    def validate_launch_claim_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LaunchClaim workflow_state_machine invariants and lineitem_max bounds [22.0, 86.0]."""
        lti_wostma_launch_issues: List[str] = []
        if not self.launch_claim_id:
            lti_wostma_launch_issues.append("LTI-wostma-06: missing launch_claim_id")
        if self.lineitem_max_wostma < 22.0 or self.lineitem_max_wostma > 86.0:
            lti_wostma_launch_issues.append(f"LTI-wostma-06: lineitem_max={self.lineitem_max_wostma} outside [22.0, 86.0]")
        if self.lti_wostma_stage not in LTI_WORKFLOW_STATE_MACHINE_STATES:
            lti_wostma_launch_issues.append(f"LTI-wostma-06: invalid stage {self.lti_wostma_stage}")
        return len(lti_wostma_launch_issues) == 0, lti_wostma_launch_issues


class LtiWorkflowStateMachineLaunchClaimProcessor:
    """Finite State Machine Engine processor for LaunchClaim within Lti (LTI)."""

    LTI_LAUNCH_CLAIM_LIMIT = 86
    LTI_LAUNCH_CLAIM_FACTOR = 1.01

    def __init__(self):
        self._lti_wostma_launch_registry: Dict[str, LtiWorkflowStateMachineLaunchClaimRecord] = {}
        self._lti_wostma_launch_audit: List[str] = []

    def upsert_launch_claim_wostma(self, rec_id: str, value: float, stage: str = "LAUNCHED") -> LtiWorkflowStateMachineLaunchClaimRecord:
        """Create or update LaunchClaim record with lineitem_max in workflow_state_machine."""
        lti_wostma_launch_rec = LtiWorkflowStateMachineLaunchClaimRecord(
            launch_claim_id=rec_id,
            lti_wostma_stage=stage,
            lineitem_max_wostma=float(value),
        )
        self._lti_wostma_launch_registry[rec_id] = lti_wostma_launch_rec
        self._lti_wostma_launch_audit.append(f"LTI:wostma:LaunchClaim:{rec_id}={value:.2f}")
        return lti_wostma_launch_rec

    def smooth_launch_claim_series(self, lti_wostma_launch_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over LaunchClaim lineitem_max time series."""
        if not lti_wostma_launch_series:
            return {"entity": "LaunchClaim", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        lti_wostma_launch_ema = lti_wostma_launch_series[0] * self.LTI_LAUNCH_CLAIM_FACTOR
        lti_wostma_launch_prev = lti_wostma_launch_ema
        for lti_wostma_launch_pt in lti_wostma_launch_series[1:]:
            lti_wostma_launch_prev = lti_wostma_launch_ema
            lti_wostma_launch_adj = (lti_wostma_launch_pt * self.LTI_LAUNCH_CLAIM_FACTOR) + 0.2
            lti_wostma_launch_ema = (alpha * lti_wostma_launch_adj) + ((1.0 - alpha) * lti_wostma_launch_ema)
        return {
            "entity": "LaunchClaim",
            "metric": "lineitem_max",
            "ema": round(lti_wostma_launch_ema, 4),
            "slope": round(lti_wostma_launch_ema - lti_wostma_launch_prev, 4),
        }

    def filter_launch_claim_above_wostma(self, min_lineitem_max: float = 39.5) -> List[LtiWorkflowStateMachineLaunchClaimRecord]:
        """Return LaunchClaim records in workflow_state_machine where lineitem_max_wostma >= threshold."""
        return [r for r in self._lti_wostma_launch_registry.values() if r.lineitem_max_wostma >= min_lineitem_max]

    def export_launch_claim_snapshot_wostma(self) -> str:
        """Serialize LaunchClaim workflow_state_machine registry state as JSON snapshot."""
        lti_wostma_launch_rows = [
            {
                "id": r.launch_claim_id,
                "stage": r.lti_wostma_stage,
                "lineitem_max": r.lineitem_max_wostma,
                "score": r.compute_launch_claim_score_wostma(),
            }
            for r in self._lti_wostma_launch_registry.values()
        ]
        return json.dumps({"domain": "lti", "module": "workflow_state_machine", "entity": "LaunchClaim", "rows": lti_wostma_launch_rows}, indent=2)
