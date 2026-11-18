"""Enterprise LMS Governance: Finite State Machine Engine.

Domain Code: GOV | Module: governance.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
GOV_WORKFLOW_STATE_MACHINE_SEED = 501
GOV_WORKFLOW_STATE_MACHINE_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_WORKFLOW_STATE_MACHINE_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceWorkflowStateMachineDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.26
    risk_rating: float = 2.05
    finding_age: float = 61.0
    remediate_sla: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_workflow_state_machine_501"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_gov_map(self) -> Dict[str, Any]:
        """Convert PolicyCharter descriptor to canonical dictionary."""
        return {
            "governance_uid": self.governance_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "control_pct": self.control_pct,
            "risk_rating": self.risk_rating,
            "finding_age": self.finding_age,
            "remediate_sla": self.remediate_sla,
            "signature": self.signature_gov(),
        }

class GovernanceWorkflowStateMachineMachine:
    """Deterministic finite state machine for Governance (GOV)."""

    TRANSITIONS_GOV: Dict[str, Set[str]] = {
        "PROPOSED": {"ENFORCED", "ATTESTED"},
        "ENFORCED": {"AUDITED", "ATTESTED"},
        "AUDITED": {"ATTESTED", "ENFORCED"},
        "ATTESTED": set(),
    }

    def __init__(self):
        self._governance_states: Dict[str, str] = {}
        self._governance_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_policy_charter_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_control_check(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for ControlCheck to target_state."""
        current = self._governance_states.get(entity_id, "PROPOSED")
        allowed = self.TRANSITIONS_GOV.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed governance transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked governance transition {current} -> {target_state}"
        self._governance_states[entity_id] = target_state
        self._governance_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class GovernanceWorkflowStateMachinePolicyCharterRecord:
    """Finite State Machine Engine record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_wostma_stage: str = "PROPOSED"
    control_pct_wostma: float = 6.6
    gov_wostma_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "wostma", "policy_charter"])
    gov_wostma_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_wostma(self, weight: float = 1.76) -> float:
        """Evaluate wostma weighted control_pct score for PolicyCharter."""
        gov_wostma_policy_raw = (self.control_pct_wostma * weight) + 4.6
        gov_wostma_policy_clamped = max(2.0, min(101.0, gov_wostma_policy_raw))
        return round(gov_wostma_policy_clamped, 4)

    def validate_policy_charter_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter workflow_state_machine invariants and control_pct bounds [2.0, 101.0]."""
        gov_wostma_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_wostma_policy_issues.append("GOV-wostma-01: missing policy_charter_id")
        if self.control_pct_wostma < 2.0 or self.control_pct_wostma > 101.0:
            gov_wostma_policy_issues.append(f"GOV-wostma-01: control_pct={self.control_pct_wostma} outside [2.0, 101.0]")
        if self.governance_wostma_stage not in GOV_WORKFLOW_STATE_MACHINE_STATES:
            gov_wostma_policy_issues.append(f"GOV-wostma-01: invalid stage {self.governance_wostma_stage}")
        return len(gov_wostma_policy_issues) == 0, gov_wostma_policy_issues


class GovernanceWorkflowStateMachinePolicyCharterProcessor:
    """Finite State Machine Engine processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 101
    GOV_POLICY_CHARTER_FACTOR = 1.76

    def __init__(self):
        self._gov_wostma_policy_registry: Dict[str, GovernanceWorkflowStateMachinePolicyCharterRecord] = {}
        self._gov_wostma_policy_audit: List[str] = []

    def upsert_policy_charter_wostma(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceWorkflowStateMachinePolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in workflow_state_machine."""
        gov_wostma_policy_rec = GovernanceWorkflowStateMachinePolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_wostma_stage=stage,
            control_pct_wostma=float(value),
        )
        self._gov_wostma_policy_registry[rec_id] = gov_wostma_policy_rec
        self._gov_wostma_policy_audit.append(f"GOV:wostma:PolicyCharter:{rec_id}={value:.2f}")
        return gov_wostma_policy_rec

    def smooth_policy_charter_series(self, gov_wostma_policy_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyCharter control_pct time series."""
        if not gov_wostma_policy_series:
            return {"entity": "PolicyCharter", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        gov_wostma_policy_ema = gov_wostma_policy_series[0] * self.GOV_POLICY_CHARTER_FACTOR
        gov_wostma_policy_prev = gov_wostma_policy_ema
        for gov_wostma_policy_pt in gov_wostma_policy_series[1:]:
            gov_wostma_policy_prev = gov_wostma_policy_ema
            gov_wostma_policy_adj = (gov_wostma_policy_pt * self.GOV_POLICY_CHARTER_FACTOR) + 4.6
            gov_wostma_policy_ema = (alpha * gov_wostma_policy_adj) + ((1.0 - alpha) * gov_wostma_policy_ema)
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "ema": round(gov_wostma_policy_ema, 4),
            "slope": round(gov_wostma_policy_ema - gov_wostma_policy_prev, 4),
        }

    def filter_policy_charter_above_wostma(self, min_control_pct: float = 2.0) -> List[GovernanceWorkflowStateMachinePolicyCharterRecord]:
        """Return PolicyCharter records in workflow_state_machine where control_pct_wostma >= threshold."""
        return [r for r in self._gov_wostma_policy_registry.values() if r.control_pct_wostma >= min_control_pct]

    def export_policy_charter_snapshot_wostma(self) -> str:
        """Serialize PolicyCharter workflow_state_machine registry state as JSON snapshot."""
        gov_wostma_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_wostma_stage,
                "control_pct": r.control_pct_wostma,
                "score": r.compute_policy_charter_score_wostma(),
            }
            for r in self._gov_wostma_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "workflow_state_machine", "entity": "PolicyCharter", "rows": gov_wostma_policy_rows}, indent=2)

@dataclass
class GovernanceWorkflowStateMachineControlCheckRecord:
    """Finite State Machine Engine record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_wostma_stage: str = "ENFORCED"
    risk_rating_wostma: float = 16.0
    gov_wostma_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "wostma", "control_check"])
    gov_wostma_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_wostma(self, weight: float = 1.08) -> float:
        """Evaluate wostma weighted risk_rating score for ControlCheck."""
        gov_wostma_contro_raw = (self.risk_rating_wostma * weight) + 3.0
        gov_wostma_contro_clamped = max(13.0, min(130.0, gov_wostma_contro_raw))
        return round(gov_wostma_contro_clamped, 4)

    def validate_control_check_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck workflow_state_machine invariants and risk_rating bounds [13.0, 130.0]."""
        gov_wostma_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_wostma_contro_issues.append("GOV-wostma-02: missing control_check_id")
        if self.risk_rating_wostma < 13.0 or self.risk_rating_wostma > 130.0:
            gov_wostma_contro_issues.append(f"GOV-wostma-02: risk_rating={self.risk_rating_wostma} outside [13.0, 130.0]")
        if self.governance_wostma_stage not in GOV_WORKFLOW_STATE_MACHINE_STATES:
            gov_wostma_contro_issues.append(f"GOV-wostma-02: invalid stage {self.governance_wostma_stage}")
        return len(gov_wostma_contro_issues) == 0, gov_wostma_contro_issues


class GovernanceWorkflowStateMachineControlCheckProcessor:
    """Finite State Machine Engine processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 130
    GOV_CONTROL_CHECK_FACTOR = 1.08

    def __init__(self):
        self._gov_wostma_contro_registry: Dict[str, GovernanceWorkflowStateMachineControlCheckRecord] = {}
        self._gov_wostma_contro_audit: List[str] = []

    def upsert_control_check_wostma(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceWorkflowStateMachineControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in workflow_state_machine."""
        gov_wostma_contro_rec = GovernanceWorkflowStateMachineControlCheckRecord(
            control_check_id=rec_id,
            governance_wostma_stage=stage,
            risk_rating_wostma=float(value),
        )
        self._gov_wostma_contro_registry[rec_id] = gov_wostma_contro_rec
        self._gov_wostma_contro_audit.append(f"GOV:wostma:ControlCheck:{rec_id}={value:.2f}")
        return gov_wostma_contro_rec

    def quantiles_control_check_band(self, gov_wostma_contro_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ControlCheck risk_rating."""
        if not gov_wostma_contro_values:
            return {"entity": "ControlCheck", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_wostma_contro_sorted = sorted(round(v * self.GOV_CONTROL_CHECK_FACTOR + 3.0, 4) for v in gov_wostma_contro_values)
        gov_wostma_contro_k = len(gov_wostma_contro_sorted) - 1
        gov_wostma_contro_p25 = gov_wostma_contro_sorted[int(0.25 * gov_wostma_contro_k)]
        gov_wostma_contro_p50 = gov_wostma_contro_sorted[int(0.50 * gov_wostma_contro_k)]
        gov_wostma_contro_p90 = gov_wostma_contro_sorted[int(0.90 * gov_wostma_contro_k)]
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "p25": gov_wostma_contro_p25,
            "p50": gov_wostma_contro_p50,
            "p90": gov_wostma_contro_p90,
        }

    def filter_control_check_above_wostma(self, min_risk_rating: float = 16.5) -> List[GovernanceWorkflowStateMachineControlCheckRecord]:
        """Return ControlCheck records in workflow_state_machine where risk_rating_wostma >= threshold."""
        return [r for r in self._gov_wostma_contro_registry.values() if r.risk_rating_wostma >= min_risk_rating]

    def export_control_check_snapshot_wostma(self) -> str:
        """Serialize ControlCheck workflow_state_machine registry state as JSON snapshot."""
        gov_wostma_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_wostma_stage,
                "risk_rating": r.risk_rating_wostma,
                "score": r.compute_control_check_score_wostma(),
            }
            for r in self._gov_wostma_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "workflow_state_machine", "entity": "ControlCheck", "rows": gov_wostma_contro_rows}, indent=2)

@dataclass
class GovernanceWorkflowStateMachineEscalationRuleRecord:
    """Finite State Machine Engine record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_wostma_stage: str = "AUDITED"
    finding_age_wostma: float = 25.4
    gov_wostma_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "wostma", "escalation_rule"])
    gov_wostma_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_wostma(self, weight: float = 1.25) -> float:
        """Evaluate wostma weighted finding_age score for EscalationRule."""
        gov_wostma_escala_raw = (self.finding_age_wostma * weight) + 1.4
        gov_wostma_escala_clamped = max(24.0, min(159.0, gov_wostma_escala_raw))
        return round(gov_wostma_escala_clamped, 4)

    def validate_escalation_rule_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule workflow_state_machine invariants and finding_age bounds [24.0, 159.0]."""
        gov_wostma_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_wostma_escala_issues.append("GOV-wostma-03: missing escalation_rule_id")
        if self.finding_age_wostma < 24.0 or self.finding_age_wostma > 159.0:
            gov_wostma_escala_issues.append(f"GOV-wostma-03: finding_age={self.finding_age_wostma} outside [24.0, 159.0]")
        if self.governance_wostma_stage not in GOV_WORKFLOW_STATE_MACHINE_STATES:
            gov_wostma_escala_issues.append(f"GOV-wostma-03: invalid stage {self.governance_wostma_stage}")
        return len(gov_wostma_escala_issues) == 0, gov_wostma_escala_issues


class GovernanceWorkflowStateMachineEscalationRuleProcessor:
    """Finite State Machine Engine processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 159
    GOV_ESCALATION_RULE_FACTOR = 1.25

    def __init__(self):
        self._gov_wostma_escala_registry: Dict[str, GovernanceWorkflowStateMachineEscalationRuleRecord] = {}
        self._gov_wostma_escala_audit: List[str] = []

    def upsert_escalation_rule_wostma(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceWorkflowStateMachineEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in workflow_state_machine."""
        gov_wostma_escala_rec = GovernanceWorkflowStateMachineEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_wostma_stage=stage,
            finding_age_wostma=float(value),
        )
        self._gov_wostma_escala_registry[rec_id] = gov_wostma_escala_rec
        self._gov_wostma_escala_audit.append(f"GOV:wostma:EscalationRule:{rec_id}={value:.2f}")
        return gov_wostma_escala_rec

    def audit_escalation_rule_drift(self, gov_wostma_escala_obs: List[float]) -> Dict[str, Any]:
        """Evaluate EscalationRule threshold drift and integrity digest."""
        gov_wostma_escala_breaches = [x for x in gov_wostma_escala_obs if x < 24.0 or x > 159.0]
        gov_wostma_escala_digest_src = f"GOV:wostma:EscalationRule:{len(gov_wostma_escala_obs)}:{len(gov_wostma_escala_breaches)}"
        gov_wostma_escala_digest = hashlib.sha256(gov_wostma_escala_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_wostma_escala_ratio = round(len(gov_wostma_escala_breaches) / float(len(gov_wostma_escala_obs)), 4) if gov_wostma_escala_obs else 0.0
        return {
            "entity": "EscalationRule",
            "total": len(gov_wostma_escala_obs),
            "breaches": len(gov_wostma_escala_breaches),
            "breach_ratio": gov_wostma_escala_ratio,
            "digest": gov_wostma_escala_digest,
        }

    def filter_escalation_rule_above_wostma(self, min_finding_age: float = 31.0) -> List[GovernanceWorkflowStateMachineEscalationRuleRecord]:
        """Return EscalationRule records in workflow_state_machine where finding_age_wostma >= threshold."""
        return [r for r in self._gov_wostma_escala_registry.values() if r.finding_age_wostma >= min_finding_age]

    def export_escalation_rule_snapshot_wostma(self) -> str:
        """Serialize EscalationRule workflow_state_machine registry state as JSON snapshot."""
        gov_wostma_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_wostma_stage,
                "finding_age": r.finding_age_wostma,
                "score": r.compute_escalation_rule_score_wostma(),
            }
            for r in self._gov_wostma_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "workflow_state_machine", "entity": "EscalationRule", "rows": gov_wostma_escala_rows}, indent=2)

@dataclass
class GovernanceWorkflowStateMachineAttestCycleRecord:
    """Finite State Machine Engine record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_wostma_stage: str = "ATTESTED"
    remediate_sla_wostma: float = 14.5
    gov_wostma_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "wostma", "attest_cycle"])
    gov_wostma_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_wostma(self, weight: float = 1.42) -> float:
        """Evaluate wostma weighted remediate_sla score for AttestCycle."""
        gov_wostma_attest_raw = (self.remediate_sla_wostma * weight) + 4.5
        gov_wostma_attest_clamped = max(10.0, min(188.0, gov_wostma_attest_raw))
        return round(gov_wostma_attest_clamped, 4)

    def validate_attest_cycle_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle workflow_state_machine invariants and remediate_sla bounds [10.0, 188.0]."""
        gov_wostma_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_wostma_attest_issues.append("GOV-wostma-04: missing attest_cycle_id")
        if self.remediate_sla_wostma < 10.0 or self.remediate_sla_wostma > 188.0:
            gov_wostma_attest_issues.append(f"GOV-wostma-04: remediate_sla={self.remediate_sla_wostma} outside [10.0, 188.0]")
        if self.governance_wostma_stage not in GOV_WORKFLOW_STATE_MACHINE_STATES:
            gov_wostma_attest_issues.append(f"GOV-wostma-04: invalid stage {self.governance_wostma_stage}")
        return len(gov_wostma_attest_issues) == 0, gov_wostma_attest_issues


class GovernanceWorkflowStateMachineAttestCycleProcessor:
    """Finite State Machine Engine processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 188
    GOV_ATTEST_CYCLE_FACTOR = 1.42

    def __init__(self):
        self._gov_wostma_attest_registry: Dict[str, GovernanceWorkflowStateMachineAttestCycleRecord] = {}
        self._gov_wostma_attest_audit: List[str] = []

    def upsert_attest_cycle_wostma(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceWorkflowStateMachineAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in workflow_state_machine."""
        gov_wostma_attest_rec = GovernanceWorkflowStateMachineAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_wostma_stage=stage,
            remediate_sla_wostma=float(value),
        )
        self._gov_wostma_attest_registry[rec_id] = gov_wostma_attest_rec
        self._gov_wostma_attest_audit.append(f"GOV:wostma:AttestCycle:{rec_id}={value:.2f}")
        return gov_wostma_attest_rec

    def entropy_attest_cycle_buckets(self, gov_wostma_attest_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AttestCycle."""
        if not gov_wostma_attest_points:
            return {"entity": "AttestCycle", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        gov_wostma_attest_lo, gov_wostma_attest_hi = min(gov_wostma_attest_points), max(gov_wostma_attest_points)
        gov_wostma_attest_span = (gov_wostma_attest_hi - gov_wostma_attest_lo) or 1.0
        gov_wostma_attest_hist = [0] * bins
        for gov_wostma_attest_p in gov_wostma_attest_points:
            gov_wostma_attest_bi = min(bins - 1, int(((gov_wostma_attest_p - gov_wostma_attest_lo) / gov_wostma_attest_span) * bins))
            gov_wostma_attest_hist[gov_wostma_attest_bi] += 1
        gov_wostma_attest_tot = float(len(gov_wostma_attest_points))
        gov_wostma_attest_ent = -sum((c / gov_wostma_attest_tot) * math.log2(c / gov_wostma_attest_tot) for c in gov_wostma_attest_hist if c > 0)
        return {
            "entity": "AttestCycle",
            "bins": gov_wostma_attest_hist,
            "entropy": round(gov_wostma_attest_ent, 4),
        }

    def filter_attest_cycle_above_wostma(self, min_remediate_sla: float = 20.5) -> List[GovernanceWorkflowStateMachineAttestCycleRecord]:
        """Return AttestCycle records in workflow_state_machine where remediate_sla_wostma >= threshold."""
        return [r for r in self._gov_wostma_attest_registry.values() if r.remediate_sla_wostma >= min_remediate_sla]

    def export_attest_cycle_snapshot_wostma(self) -> str:
        """Serialize AttestCycle workflow_state_machine registry state as JSON snapshot."""
        gov_wostma_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_wostma_stage,
                "remediate_sla": r.remediate_sla_wostma,
                "score": r.compute_attest_cycle_score_wostma(),
            }
            for r in self._gov_wostma_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "workflow_state_machine", "entity": "AttestCycle", "rows": gov_wostma_attest_rows}, indent=2)

@dataclass
class GovernanceWorkflowStateMachineRiskRegisterRecord:
    """Finite State Machine Engine record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_wostma_stage: str = "PROPOSED"
    control_pct_wostma: float = 23.9
    gov_wostma_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "wostma", "risk_register"])
    gov_wostma_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_wostma(self, weight: float = 1.59) -> float:
        """Evaluate wostma weighted control_pct score for RiskRegister."""
        gov_wostma_risk_r_raw = (self.control_pct_wostma * weight) + 2.9
        gov_wostma_risk_r_clamped = max(21.0, min(67.0, gov_wostma_risk_r_raw))
        return round(gov_wostma_risk_r_clamped, 4)

    def validate_risk_register_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister workflow_state_machine invariants and control_pct bounds [21.0, 67.0]."""
        gov_wostma_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_wostma_risk_r_issues.append("GOV-wostma-05: missing risk_register_id")
        if self.control_pct_wostma < 21.0 or self.control_pct_wostma > 67.0:
            gov_wostma_risk_r_issues.append(f"GOV-wostma-05: control_pct={self.control_pct_wostma} outside [21.0, 67.0]")
        if self.governance_wostma_stage not in GOV_WORKFLOW_STATE_MACHINE_STATES:
            gov_wostma_risk_r_issues.append(f"GOV-wostma-05: invalid stage {self.governance_wostma_stage}")
        return len(gov_wostma_risk_r_issues) == 0, gov_wostma_risk_r_issues


class GovernanceWorkflowStateMachineRiskRegisterProcessor:
    """Finite State Machine Engine processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 67
    GOV_RISK_REGISTER_FACTOR = 1.59

    def __init__(self):
        self._gov_wostma_risk_r_registry: Dict[str, GovernanceWorkflowStateMachineRiskRegisterRecord] = {}
        self._gov_wostma_risk_r_audit: List[str] = []

    def upsert_risk_register_wostma(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceWorkflowStateMachineRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in workflow_state_machine."""
        gov_wostma_risk_r_rec = GovernanceWorkflowStateMachineRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_wostma_stage=stage,
            control_pct_wostma=float(value),
        )
        self._gov_wostma_risk_r_registry[rec_id] = gov_wostma_risk_r_rec
        self._gov_wostma_risk_r_audit.append(f"GOV:wostma:RiskRegister:{rec_id}={value:.2f}")
        return gov_wostma_risk_r_rec

    def evaluate_risk_register_cohort(self, gov_wostma_risk_r_samples: List[float]) -> Dict[str, Any]:
        """Compute RiskRegister cohort dispersion and z-score outlier count."""
        if not gov_wostma_risk_r_samples:
            return {"entity": "RiskRegister", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        gov_wostma_risk_r_scaled = [round((v * self.GOV_RISK_REGISTER_FACTOR) + 2.9, 4) for v in gov_wostma_risk_r_samples]
        gov_wostma_risk_r_n = len(gov_wostma_risk_r_scaled)
        gov_wostma_risk_r_mean = sum(gov_wostma_risk_r_scaled) / float(gov_wostma_risk_r_n)
        gov_wostma_risk_r_var = sum((x - gov_wostma_risk_r_mean) ** 2 for x in gov_wostma_risk_r_scaled) / float(gov_wostma_risk_r_n)
        gov_wostma_risk_r_std = math.sqrt(gov_wostma_risk_r_var) or 1e-6
        gov_wostma_risk_r_outliers = sum(1 for x in gov_wostma_risk_r_scaled if abs(x - gov_wostma_risk_r_mean) > 2.0 * gov_wostma_risk_r_std)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "count": gov_wostma_risk_r_n,
            "mean": round(gov_wostma_risk_r_mean, 4),
            "std_dev": round(gov_wostma_risk_r_std, 4),
            "outliers": gov_wostma_risk_r_outliers,
        }

    def filter_risk_register_above_wostma(self, min_control_pct: float = 35.0) -> List[GovernanceWorkflowStateMachineRiskRegisterRecord]:
        """Return RiskRegister records in workflow_state_machine where control_pct_wostma >= threshold."""
        return [r for r in self._gov_wostma_risk_r_registry.values() if r.control_pct_wostma >= min_control_pct]

    def export_risk_register_snapshot_wostma(self) -> str:
        """Serialize RiskRegister workflow_state_machine registry state as JSON snapshot."""
        gov_wostma_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_wostma_stage,
                "control_pct": r.control_pct_wostma,
                "score": r.compute_risk_register_score_wostma(),
            }
            for r in self._gov_wostma_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "workflow_state_machine", "entity": "RiskRegister", "rows": gov_wostma_risk_r_rows}, indent=2)

@dataclass
class GovernanceWorkflowStateMachineBoardBriefRecord:
    """Finite State Machine Engine record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_wostma_stage: str = "ENFORCED"
    risk_rating_wostma: float = 8.3
    gov_wostma_board__tags: List[str] = field(default_factory=lambda: ["GOV", "wostma", "board_brief"])
    gov_wostma_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_wostma(self, weight: float = 1.76) -> float:
        """Evaluate wostma weighted risk_rating score for BoardBrief."""
        gov_wostma_board__raw = (self.risk_rating_wostma * weight) + 1.3
        gov_wostma_board__clamped = max(7.0, min(96.0, gov_wostma_board__raw))
        return round(gov_wostma_board__clamped, 4)

    def validate_board_brief_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief workflow_state_machine invariants and risk_rating bounds [7.0, 96.0]."""
        gov_wostma_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_wostma_board__issues.append("GOV-wostma-06: missing board_brief_id")
        if self.risk_rating_wostma < 7.0 or self.risk_rating_wostma > 96.0:
            gov_wostma_board__issues.append(f"GOV-wostma-06: risk_rating={self.risk_rating_wostma} outside [7.0, 96.0]")
        if self.governance_wostma_stage not in GOV_WORKFLOW_STATE_MACHINE_STATES:
            gov_wostma_board__issues.append(f"GOV-wostma-06: invalid stage {self.governance_wostma_stage}")
        return len(gov_wostma_board__issues) == 0, gov_wostma_board__issues


class GovernanceWorkflowStateMachineBoardBriefProcessor:
    """Finite State Machine Engine processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 96
    GOV_BOARD_BRIEF_FACTOR = 1.76

    def __init__(self):
        self._gov_wostma_board__registry: Dict[str, GovernanceWorkflowStateMachineBoardBriefRecord] = {}
        self._gov_wostma_board__audit: List[str] = []

    def upsert_board_brief_wostma(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceWorkflowStateMachineBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in workflow_state_machine."""
        gov_wostma_board__rec = GovernanceWorkflowStateMachineBoardBriefRecord(
            board_brief_id=rec_id,
            governance_wostma_stage=stage,
            risk_rating_wostma=float(value),
        )
        self._gov_wostma_board__registry[rec_id] = gov_wostma_board__rec
        self._gov_wostma_board__audit.append(f"GOV:wostma:BoardBrief:{rec_id}={value:.2f}")
        return gov_wostma_board__rec

    def smooth_board_brief_series(self, gov_wostma_board__series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over BoardBrief risk_rating time series."""
        if not gov_wostma_board__series:
            return {"entity": "BoardBrief", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        gov_wostma_board__ema = gov_wostma_board__series[0] * self.GOV_BOARD_BRIEF_FACTOR
        gov_wostma_board__prev = gov_wostma_board__ema
        for gov_wostma_board__pt in gov_wostma_board__series[1:]:
            gov_wostma_board__prev = gov_wostma_board__ema
            gov_wostma_board__adj = (gov_wostma_board__pt * self.GOV_BOARD_BRIEF_FACTOR) + 1.3
            gov_wostma_board__ema = (alpha * gov_wostma_board__adj) + ((1.0 - alpha) * gov_wostma_board__ema)
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "ema": round(gov_wostma_board__ema, 4),
            "slope": round(gov_wostma_board__ema - gov_wostma_board__prev, 4),
        }

    def filter_board_brief_above_wostma(self, min_risk_rating: float = 24.5) -> List[GovernanceWorkflowStateMachineBoardBriefRecord]:
        """Return BoardBrief records in workflow_state_machine where risk_rating_wostma >= threshold."""
        return [r for r in self._gov_wostma_board__registry.values() if r.risk_rating_wostma >= min_risk_rating]

    def export_board_brief_snapshot_wostma(self) -> str:
        """Serialize BoardBrief workflow_state_machine registry state as JSON snapshot."""
        gov_wostma_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_wostma_stage,
                "risk_rating": r.risk_rating_wostma,
                "score": r.compute_board_brief_score_wostma(),
            }
            for r in self._gov_wostma_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "workflow_state_machine", "entity": "BoardBrief", "rows": gov_wostma_board__rows}, indent=2)
