"""Enterprise LMS Governance: Institutional Policy Evaluator.

Domain Code: GOV | Module: governance.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_POLICY_EVALUATOR_VERSION = "2.6.6"
GOV_POLICY_EVALUATOR_SEED = 466
GOV_POLICY_EVALUATOR_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_POLICY_EVALUATOR_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernancePolicyEvaluatorDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.41
    risk_rating: float = 1.8
    finding_age: float = 26.0
    remediate_sla: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_policy_evaluator_466"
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

class GovernancePolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Governance (GOV)."""

    def __init__(self, capacity: int = 166):
        self.capacity = capacity
        self._governance_policy_evaluator_items: Dict[str, GovernancePolicyEvaluatorDescriptor] = {}
        self._governance_policy_evaluator_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernancePolicyEvaluatorDescriptor) -> GovernancePolicyEvaluatorDescriptor:
        """Register PolicyCharter descriptor inside Governance policy_evaluator."""
        uid = item.governance_uid
        self._governance_policy_evaluator_items[uid] = item
        self._governance_policy_evaluator_events.append(f"GOV:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_policy_evaluator_items.values())
        if not items:
            return {"domain": "governance", "archetype": "policy_evaluator", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "policy_evaluator",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernancePolicyEvaluatorPolicyCharterRecord:
    """Institutional Policy Evaluator record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_poev_stage: str = "PROPOSED"
    control_pct_poev: float = 20.5
    gov_poev_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "poev", "policy_charter"])
    gov_poev_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_poev(self, weight: float = 1.41) -> float:
        """Evaluate poev weighted control_pct score for PolicyCharter."""
        gov_poev_policy_raw = (self.control_pct_poev * weight) + 3.5
        gov_poev_policy_clamped = max(17.0, min(66.0, gov_poev_policy_raw))
        return round(gov_poev_policy_clamped, 4)

    def validate_policy_charter_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter policy_evaluator invariants and control_pct bounds [17.0, 66.0]."""
        gov_poev_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_poev_policy_issues.append("GOV-poev-01: missing policy_charter_id")
        if self.control_pct_poev < 17.0 or self.control_pct_poev > 66.0:
            gov_poev_policy_issues.append(f"GOV-poev-01: control_pct={self.control_pct_poev} outside [17.0, 66.0]")
        if self.governance_poev_stage not in GOV_POLICY_EVALUATOR_STATES:
            gov_poev_policy_issues.append(f"GOV-poev-01: invalid stage {self.governance_poev_stage}")
        return len(gov_poev_policy_issues) == 0, gov_poev_policy_issues


class GovernancePolicyEvaluatorPolicyCharterProcessor:
    """Institutional Policy Evaluator processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 66
    GOV_POLICY_CHARTER_FACTOR = 1.41

    def __init__(self):
        self._gov_poev_policy_registry: Dict[str, GovernancePolicyEvaluatorPolicyCharterRecord] = {}
        self._gov_poev_policy_audit: List[str] = []

    def upsert_policy_charter_poev(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernancePolicyEvaluatorPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in policy_evaluator."""
        gov_poev_policy_rec = GovernancePolicyEvaluatorPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_poev_stage=stage,
            control_pct_poev=float(value),
        )
        self._gov_poev_policy_registry[rec_id] = gov_poev_policy_rec
        self._gov_poev_policy_audit.append(f"GOV:poev:PolicyCharter:{rec_id}={value:.2f}")
        return gov_poev_policy_rec

    def smooth_policy_charter_series(self, gov_poev_policy_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyCharter control_pct time series."""
        if not gov_poev_policy_series:
            return {"entity": "PolicyCharter", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        gov_poev_policy_ema = gov_poev_policy_series[0] * self.GOV_POLICY_CHARTER_FACTOR
        gov_poev_policy_prev = gov_poev_policy_ema
        for gov_poev_policy_pt in gov_poev_policy_series[1:]:
            gov_poev_policy_prev = gov_poev_policy_ema
            gov_poev_policy_adj = (gov_poev_policy_pt * self.GOV_POLICY_CHARTER_FACTOR) + 3.5
            gov_poev_policy_ema = (alpha * gov_poev_policy_adj) + ((1.0 - alpha) * gov_poev_policy_ema)
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "ema": round(gov_poev_policy_ema, 4),
            "slope": round(gov_poev_policy_ema - gov_poev_policy_prev, 4),
        }

    def filter_policy_charter_above_poev(self, min_control_pct: float = 17.0) -> List[GovernancePolicyEvaluatorPolicyCharterRecord]:
        """Return PolicyCharter records in policy_evaluator where control_pct_poev >= threshold."""
        return [r for r in self._gov_poev_policy_registry.values() if r.control_pct_poev >= min_control_pct]

    def export_policy_charter_snapshot_poev(self) -> str:
        """Serialize PolicyCharter policy_evaluator registry state as JSON snapshot."""
        gov_poev_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_poev_stage,
                "control_pct": r.control_pct_poev,
                "score": r.compute_policy_charter_score_poev(),
            }
            for r in self._gov_poev_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "policy_evaluator", "entity": "PolicyCharter", "rows": gov_poev_policy_rows}, indent=2)

@dataclass
class GovernancePolicyEvaluatorControlCheckRecord:
    """Institutional Policy Evaluator record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_poev_stage: str = "ENFORCED"
    risk_rating_poev: float = 6.1
    gov_poev_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "poev", "control_check"])
    gov_poev_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_poev(self, weight: float = 1.58) -> float:
        """Evaluate poev weighted risk_rating score for ControlCheck."""
        gov_poev_contro_raw = (self.risk_rating_poev * weight) + 3.1
        gov_poev_contro_clamped = max(3.0, min(95.0, gov_poev_contro_raw))
        return round(gov_poev_contro_clamped, 4)

    def validate_control_check_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck policy_evaluator invariants and risk_rating bounds [3.0, 95.0]."""
        gov_poev_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_poev_contro_issues.append("GOV-poev-02: missing control_check_id")
        if self.risk_rating_poev < 3.0 or self.risk_rating_poev > 95.0:
            gov_poev_contro_issues.append(f"GOV-poev-02: risk_rating={self.risk_rating_poev} outside [3.0, 95.0]")
        if self.governance_poev_stage not in GOV_POLICY_EVALUATOR_STATES:
            gov_poev_contro_issues.append(f"GOV-poev-02: invalid stage {self.governance_poev_stage}")
        return len(gov_poev_contro_issues) == 0, gov_poev_contro_issues


class GovernancePolicyEvaluatorControlCheckProcessor:
    """Institutional Policy Evaluator processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 95
    GOV_CONTROL_CHECK_FACTOR = 1.58

    def __init__(self):
        self._gov_poev_contro_registry: Dict[str, GovernancePolicyEvaluatorControlCheckRecord] = {}
        self._gov_poev_contro_audit: List[str] = []

    def upsert_control_check_poev(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernancePolicyEvaluatorControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in policy_evaluator."""
        gov_poev_contro_rec = GovernancePolicyEvaluatorControlCheckRecord(
            control_check_id=rec_id,
            governance_poev_stage=stage,
            risk_rating_poev=float(value),
        )
        self._gov_poev_contro_registry[rec_id] = gov_poev_contro_rec
        self._gov_poev_contro_audit.append(f"GOV:poev:ControlCheck:{rec_id}={value:.2f}")
        return gov_poev_contro_rec

    def quantiles_control_check_band(self, gov_poev_contro_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ControlCheck risk_rating."""
        if not gov_poev_contro_values:
            return {"entity": "ControlCheck", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_poev_contro_sorted = sorted(round(v * self.GOV_CONTROL_CHECK_FACTOR + 3.1, 4) for v in gov_poev_contro_values)
        gov_poev_contro_k = len(gov_poev_contro_sorted) - 1
        gov_poev_contro_p25 = gov_poev_contro_sorted[int(0.25 * gov_poev_contro_k)]
        gov_poev_contro_p50 = gov_poev_contro_sorted[int(0.50 * gov_poev_contro_k)]
        gov_poev_contro_p90 = gov_poev_contro_sorted[int(0.90 * gov_poev_contro_k)]
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "p25": gov_poev_contro_p25,
            "p50": gov_poev_contro_p50,
            "p90": gov_poev_contro_p90,
        }

    def filter_control_check_above_poev(self, min_risk_rating: float = 6.5) -> List[GovernancePolicyEvaluatorControlCheckRecord]:
        """Return ControlCheck records in policy_evaluator where risk_rating_poev >= threshold."""
        return [r for r in self._gov_poev_contro_registry.values() if r.risk_rating_poev >= min_risk_rating]

    def export_control_check_snapshot_poev(self) -> str:
        """Serialize ControlCheck policy_evaluator registry state as JSON snapshot."""
        gov_poev_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_poev_stage,
                "risk_rating": r.risk_rating_poev,
                "score": r.compute_control_check_score_poev(),
            }
            for r in self._gov_poev_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "policy_evaluator", "entity": "ControlCheck", "rows": gov_poev_contro_rows}, indent=2)

@dataclass
class GovernancePolicyEvaluatorEscalationRuleRecord:
    """Institutional Policy Evaluator record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_poev_stage: str = "AUDITED"
    finding_age_poev: float = 16.7
    gov_poev_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "poev", "escalation_rule"])
    gov_poev_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_poev(self, weight: float = 1.75) -> float:
        """Evaluate poev weighted finding_age score for EscalationRule."""
        gov_poev_escala_raw = (self.finding_age_poev * weight) + 2.7
        gov_poev_escala_clamped = max(14.0, min(124.0, gov_poev_escala_raw))
        return round(gov_poev_escala_clamped, 4)

    def validate_escalation_rule_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule policy_evaluator invariants and finding_age bounds [14.0, 124.0]."""
        gov_poev_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_poev_escala_issues.append("GOV-poev-03: missing escalation_rule_id")
        if self.finding_age_poev < 14.0 or self.finding_age_poev > 124.0:
            gov_poev_escala_issues.append(f"GOV-poev-03: finding_age={self.finding_age_poev} outside [14.0, 124.0]")
        if self.governance_poev_stage not in GOV_POLICY_EVALUATOR_STATES:
            gov_poev_escala_issues.append(f"GOV-poev-03: invalid stage {self.governance_poev_stage}")
        return len(gov_poev_escala_issues) == 0, gov_poev_escala_issues


class GovernancePolicyEvaluatorEscalationRuleProcessor:
    """Institutional Policy Evaluator processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 124
    GOV_ESCALATION_RULE_FACTOR = 1.75

    def __init__(self):
        self._gov_poev_escala_registry: Dict[str, GovernancePolicyEvaluatorEscalationRuleRecord] = {}
        self._gov_poev_escala_audit: List[str] = []

    def upsert_escalation_rule_poev(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernancePolicyEvaluatorEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in policy_evaluator."""
        gov_poev_escala_rec = GovernancePolicyEvaluatorEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_poev_stage=stage,
            finding_age_poev=float(value),
        )
        self._gov_poev_escala_registry[rec_id] = gov_poev_escala_rec
        self._gov_poev_escala_audit.append(f"GOV:poev:EscalationRule:{rec_id}={value:.2f}")
        return gov_poev_escala_rec

    def audit_escalation_rule_drift(self, gov_poev_escala_obs: List[float]) -> Dict[str, Any]:
        """Evaluate EscalationRule threshold drift and integrity digest."""
        gov_poev_escala_breaches = [x for x in gov_poev_escala_obs if x < 14.0 or x > 124.0]
        gov_poev_escala_digest_src = f"GOV:poev:EscalationRule:{len(gov_poev_escala_obs)}:{len(gov_poev_escala_breaches)}"
        gov_poev_escala_digest = hashlib.sha256(gov_poev_escala_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_poev_escala_ratio = round(len(gov_poev_escala_breaches) / float(len(gov_poev_escala_obs)), 4) if gov_poev_escala_obs else 0.0
        return {
            "entity": "EscalationRule",
            "total": len(gov_poev_escala_obs),
            "breaches": len(gov_poev_escala_breaches),
            "breach_ratio": gov_poev_escala_ratio,
            "digest": gov_poev_escala_digest,
        }

    def filter_escalation_rule_above_poev(self, min_finding_age: float = 21.0) -> List[GovernancePolicyEvaluatorEscalationRuleRecord]:
        """Return EscalationRule records in policy_evaluator where finding_age_poev >= threshold."""
        return [r for r in self._gov_poev_escala_registry.values() if r.finding_age_poev >= min_finding_age]

    def export_escalation_rule_snapshot_poev(self) -> str:
        """Serialize EscalationRule policy_evaluator registry state as JSON snapshot."""
        gov_poev_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_poev_stage,
                "finding_age": r.finding_age_poev,
                "score": r.compute_escalation_rule_score_poev(),
            }
            for r in self._gov_poev_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "policy_evaluator", "entity": "EscalationRule", "rows": gov_poev_escala_rows}, indent=2)

@dataclass
class GovernancePolicyEvaluatorAttestCycleRecord:
    """Institutional Policy Evaluator record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_poev_stage: str = "ATTESTED"
    remediate_sla_poev: float = 27.3
    gov_poev_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "poev", "attest_cycle"])
    gov_poev_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_poev(self, weight: float = 1.07) -> float:
        """Evaluate poev weighted remediate_sla score for AttestCycle."""
        gov_poev_attest_raw = (self.remediate_sla_poev * weight) + 2.3
        gov_poev_attest_clamped = max(25.0, min(153.0, gov_poev_attest_raw))
        return round(gov_poev_attest_clamped, 4)

    def validate_attest_cycle_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle policy_evaluator invariants and remediate_sla bounds [25.0, 153.0]."""
        gov_poev_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_poev_attest_issues.append("GOV-poev-04: missing attest_cycle_id")
        if self.remediate_sla_poev < 25.0 or self.remediate_sla_poev > 153.0:
            gov_poev_attest_issues.append(f"GOV-poev-04: remediate_sla={self.remediate_sla_poev} outside [25.0, 153.0]")
        if self.governance_poev_stage not in GOV_POLICY_EVALUATOR_STATES:
            gov_poev_attest_issues.append(f"GOV-poev-04: invalid stage {self.governance_poev_stage}")
        return len(gov_poev_attest_issues) == 0, gov_poev_attest_issues


class GovernancePolicyEvaluatorAttestCycleProcessor:
    """Institutional Policy Evaluator processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 153
    GOV_ATTEST_CYCLE_FACTOR = 1.07

    def __init__(self):
        self._gov_poev_attest_registry: Dict[str, GovernancePolicyEvaluatorAttestCycleRecord] = {}
        self._gov_poev_attest_audit: List[str] = []

    def upsert_attest_cycle_poev(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernancePolicyEvaluatorAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in policy_evaluator."""
        gov_poev_attest_rec = GovernancePolicyEvaluatorAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_poev_stage=stage,
            remediate_sla_poev=float(value),
        )
        self._gov_poev_attest_registry[rec_id] = gov_poev_attest_rec
        self._gov_poev_attest_audit.append(f"GOV:poev:AttestCycle:{rec_id}={value:.2f}")
        return gov_poev_attest_rec

    def entropy_attest_cycle_buckets(self, gov_poev_attest_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AttestCycle."""
        if not gov_poev_attest_points:
            return {"entity": "AttestCycle", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        gov_poev_attest_lo, gov_poev_attest_hi = min(gov_poev_attest_points), max(gov_poev_attest_points)
        gov_poev_attest_span = (gov_poev_attest_hi - gov_poev_attest_lo) or 1.0
        gov_poev_attest_hist = [0] * bins
        for gov_poev_attest_p in gov_poev_attest_points:
            gov_poev_attest_bi = min(bins - 1, int(((gov_poev_attest_p - gov_poev_attest_lo) / gov_poev_attest_span) * bins))
            gov_poev_attest_hist[gov_poev_attest_bi] += 1
        gov_poev_attest_tot = float(len(gov_poev_attest_points))
        gov_poev_attest_ent = -sum((c / gov_poev_attest_tot) * math.log2(c / gov_poev_attest_tot) for c in gov_poev_attest_hist if c > 0)
        return {
            "entity": "AttestCycle",
            "bins": gov_poev_attest_hist,
            "entropy": round(gov_poev_attest_ent, 4),
        }

    def filter_attest_cycle_above_poev(self, min_remediate_sla: float = 35.5) -> List[GovernancePolicyEvaluatorAttestCycleRecord]:
        """Return AttestCycle records in policy_evaluator where remediate_sla_poev >= threshold."""
        return [r for r in self._gov_poev_attest_registry.values() if r.remediate_sla_poev >= min_remediate_sla]

    def export_attest_cycle_snapshot_poev(self) -> str:
        """Serialize AttestCycle policy_evaluator registry state as JSON snapshot."""
        gov_poev_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_poev_stage,
                "remediate_sla": r.remediate_sla_poev,
                "score": r.compute_attest_cycle_score_poev(),
            }
            for r in self._gov_poev_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "policy_evaluator", "entity": "AttestCycle", "rows": gov_poev_attest_rows}, indent=2)

@dataclass
class GovernancePolicyEvaluatorRiskRegisterRecord:
    """Institutional Policy Evaluator record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_poev_stage: str = "PROPOSED"
    control_pct_poev: float = 12.9
    gov_poev_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "poev", "risk_register"])
    gov_poev_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_poev(self, weight: float = 1.24) -> float:
        """Evaluate poev weighted control_pct score for RiskRegister."""
        gov_poev_risk_r_raw = (self.control_pct_poev * weight) + 1.9
        gov_poev_risk_r_clamped = max(11.0, min(182.0, gov_poev_risk_r_raw))
        return round(gov_poev_risk_r_clamped, 4)

    def validate_risk_register_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister policy_evaluator invariants and control_pct bounds [11.0, 182.0]."""
        gov_poev_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_poev_risk_r_issues.append("GOV-poev-05: missing risk_register_id")
        if self.control_pct_poev < 11.0 or self.control_pct_poev > 182.0:
            gov_poev_risk_r_issues.append(f"GOV-poev-05: control_pct={self.control_pct_poev} outside [11.0, 182.0]")
        if self.governance_poev_stage not in GOV_POLICY_EVALUATOR_STATES:
            gov_poev_risk_r_issues.append(f"GOV-poev-05: invalid stage {self.governance_poev_stage}")
        return len(gov_poev_risk_r_issues) == 0, gov_poev_risk_r_issues


class GovernancePolicyEvaluatorRiskRegisterProcessor:
    """Institutional Policy Evaluator processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 182
    GOV_RISK_REGISTER_FACTOR = 1.24

    def __init__(self):
        self._gov_poev_risk_r_registry: Dict[str, GovernancePolicyEvaluatorRiskRegisterRecord] = {}
        self._gov_poev_risk_r_audit: List[str] = []

    def upsert_risk_register_poev(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernancePolicyEvaluatorRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in policy_evaluator."""
        gov_poev_risk_r_rec = GovernancePolicyEvaluatorRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_poev_stage=stage,
            control_pct_poev=float(value),
        )
        self._gov_poev_risk_r_registry[rec_id] = gov_poev_risk_r_rec
        self._gov_poev_risk_r_audit.append(f"GOV:poev:RiskRegister:{rec_id}={value:.2f}")
        return gov_poev_risk_r_rec

    def evaluate_risk_register_cohort(self, gov_poev_risk_r_samples: List[float]) -> Dict[str, Any]:
        """Compute RiskRegister cohort dispersion and z-score outlier count."""
        if not gov_poev_risk_r_samples:
            return {"entity": "RiskRegister", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        gov_poev_risk_r_scaled = [round((v * self.GOV_RISK_REGISTER_FACTOR) + 1.9, 4) for v in gov_poev_risk_r_samples]
        gov_poev_risk_r_n = len(gov_poev_risk_r_scaled)
        gov_poev_risk_r_mean = sum(gov_poev_risk_r_scaled) / float(gov_poev_risk_r_n)
        gov_poev_risk_r_var = sum((x - gov_poev_risk_r_mean) ** 2 for x in gov_poev_risk_r_scaled) / float(gov_poev_risk_r_n)
        gov_poev_risk_r_std = math.sqrt(gov_poev_risk_r_var) or 1e-6
        gov_poev_risk_r_outliers = sum(1 for x in gov_poev_risk_r_scaled if abs(x - gov_poev_risk_r_mean) > 2.0 * gov_poev_risk_r_std)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "count": gov_poev_risk_r_n,
            "mean": round(gov_poev_risk_r_mean, 4),
            "std_dev": round(gov_poev_risk_r_std, 4),
            "outliers": gov_poev_risk_r_outliers,
        }

    def filter_risk_register_above_poev(self, min_control_pct: float = 25.0) -> List[GovernancePolicyEvaluatorRiskRegisterRecord]:
        """Return RiskRegister records in policy_evaluator where control_pct_poev >= threshold."""
        return [r for r in self._gov_poev_risk_r_registry.values() if r.control_pct_poev >= min_control_pct]

    def export_risk_register_snapshot_poev(self) -> str:
        """Serialize RiskRegister policy_evaluator registry state as JSON snapshot."""
        gov_poev_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_poev_stage,
                "control_pct": r.control_pct_poev,
                "score": r.compute_risk_register_score_poev(),
            }
            for r in self._gov_poev_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "policy_evaluator", "entity": "RiskRegister", "rows": gov_poev_risk_r_rows}, indent=2)

@dataclass
class GovernancePolicyEvaluatorBoardBriefRecord:
    """Institutional Policy Evaluator record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_poev_stage: str = "ENFORCED"
    risk_rating_poev: float = 23.5
    gov_poev_board__tags: List[str] = field(default_factory=lambda: ["GOV", "poev", "board_brief"])
    gov_poev_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_poev(self, weight: float = 1.41) -> float:
        """Evaluate poev weighted risk_rating score for BoardBrief."""
        gov_poev_board__raw = (self.risk_rating_poev * weight) + 1.5
        gov_poev_board__clamped = max(22.0, min(61.0, gov_poev_board__raw))
        return round(gov_poev_board__clamped, 4)

    def validate_board_brief_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief policy_evaluator invariants and risk_rating bounds [22.0, 61.0]."""
        gov_poev_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_poev_board__issues.append("GOV-poev-06: missing board_brief_id")
        if self.risk_rating_poev < 22.0 or self.risk_rating_poev > 61.0:
            gov_poev_board__issues.append(f"GOV-poev-06: risk_rating={self.risk_rating_poev} outside [22.0, 61.0]")
        if self.governance_poev_stage not in GOV_POLICY_EVALUATOR_STATES:
            gov_poev_board__issues.append(f"GOV-poev-06: invalid stage {self.governance_poev_stage}")
        return len(gov_poev_board__issues) == 0, gov_poev_board__issues


class GovernancePolicyEvaluatorBoardBriefProcessor:
    """Institutional Policy Evaluator processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 61
    GOV_BOARD_BRIEF_FACTOR = 1.41

    def __init__(self):
        self._gov_poev_board__registry: Dict[str, GovernancePolicyEvaluatorBoardBriefRecord] = {}
        self._gov_poev_board__audit: List[str] = []

    def upsert_board_brief_poev(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernancePolicyEvaluatorBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in policy_evaluator."""
        gov_poev_board__rec = GovernancePolicyEvaluatorBoardBriefRecord(
            board_brief_id=rec_id,
            governance_poev_stage=stage,
            risk_rating_poev=float(value),
        )
        self._gov_poev_board__registry[rec_id] = gov_poev_board__rec
        self._gov_poev_board__audit.append(f"GOV:poev:BoardBrief:{rec_id}={value:.2f}")
        return gov_poev_board__rec

    def smooth_board_brief_series(self, gov_poev_board__series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over BoardBrief risk_rating time series."""
        if not gov_poev_board__series:
            return {"entity": "BoardBrief", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        gov_poev_board__ema = gov_poev_board__series[0] * self.GOV_BOARD_BRIEF_FACTOR
        gov_poev_board__prev = gov_poev_board__ema
        for gov_poev_board__pt in gov_poev_board__series[1:]:
            gov_poev_board__prev = gov_poev_board__ema
            gov_poev_board__adj = (gov_poev_board__pt * self.GOV_BOARD_BRIEF_FACTOR) + 1.5
            gov_poev_board__ema = (alpha * gov_poev_board__adj) + ((1.0 - alpha) * gov_poev_board__ema)
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "ema": round(gov_poev_board__ema, 4),
            "slope": round(gov_poev_board__ema - gov_poev_board__prev, 4),
        }

    def filter_board_brief_above_poev(self, min_risk_rating: float = 39.5) -> List[GovernancePolicyEvaluatorBoardBriefRecord]:
        """Return BoardBrief records in policy_evaluator where risk_rating_poev >= threshold."""
        return [r for r in self._gov_poev_board__registry.values() if r.risk_rating_poev >= min_risk_rating]

    def export_board_brief_snapshot_poev(self) -> str:
        """Serialize BoardBrief policy_evaluator registry state as JSON snapshot."""
        gov_poev_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_poev_stage,
                "risk_rating": r.risk_rating_poev,
                "score": r.compute_board_brief_score_poev(),
            }
            for r in self._gov_poev_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "policy_evaluator", "entity": "BoardBrief", "rows": gov_poev_board__rows}, indent=2)
