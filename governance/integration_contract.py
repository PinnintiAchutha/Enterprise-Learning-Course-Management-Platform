"""Enterprise LMS Governance: API Integration Contract.

Domain Code: GOV | Module: governance.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_INTEGRATION_CONTRACT_VERSION = "2.6.2"
GOV_INTEGRATION_CONTRACT_SEED = 522
GOV_INTEGRATION_CONTRACT_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_INTEGRATION_CONTRACT_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceIntegrationContractDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.47
    risk_rating: float = 1.6
    finding_age: float = 82.0
    remediate_sla: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_integration_contract_522"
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

class GovernanceIntegrationContractService:
    """Specialized API Integration Contract controller for Governance (GOV)."""

    def __init__(self, capacity: int = 222):
        self.capacity = capacity
        self._governance_integration_contract_items: Dict[str, GovernanceIntegrationContractDescriptor] = {}
        self._governance_integration_contract_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceIntegrationContractDescriptor) -> GovernanceIntegrationContractDescriptor:
        """Register PolicyCharter descriptor inside Governance integration_contract."""
        uid = item.governance_uid
        self._governance_integration_contract_items[uid] = item
        self._governance_integration_contract_events.append(f"GOV:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_integration_contract_items.values())
        if not items:
            return {"domain": "governance", "archetype": "integration_contract", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "integration_contract",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceIntegrationContractPolicyCharterRecord:
    """API Integration Contract record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_inco_stage: str = "PROPOSED"
    control_pct_inco: float = 24.5
    gov_inco_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "inco", "policy_charter"])
    gov_inco_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_inco(self, weight: float = 1.12) -> float:
        """Evaluate inco weighted control_pct score for PolicyCharter."""
        gov_inco_policy_raw = (self.control_pct_inco * weight) + 1.5
        gov_inco_policy_clamped = max(23.0, min(122.0, gov_inco_policy_raw))
        return round(gov_inco_policy_clamped, 4)

    def validate_policy_charter_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter integration_contract invariants and control_pct bounds [23.0, 122.0]."""
        gov_inco_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_inco_policy_issues.append("GOV-inco-01: missing policy_charter_id")
        if self.control_pct_inco < 23.0 or self.control_pct_inco > 122.0:
            gov_inco_policy_issues.append(f"GOV-inco-01: control_pct={self.control_pct_inco} outside [23.0, 122.0]")
        if self.governance_inco_stage not in GOV_INTEGRATION_CONTRACT_STATES:
            gov_inco_policy_issues.append(f"GOV-inco-01: invalid stage {self.governance_inco_stage}")
        return len(gov_inco_policy_issues) == 0, gov_inco_policy_issues


class GovernanceIntegrationContractPolicyCharterProcessor:
    """API Integration Contract processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 122
    GOV_POLICY_CHARTER_FACTOR = 1.12

    def __init__(self):
        self._gov_inco_policy_registry: Dict[str, GovernanceIntegrationContractPolicyCharterRecord] = {}
        self._gov_inco_policy_audit: List[str] = []

    def upsert_policy_charter_inco(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceIntegrationContractPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in integration_contract."""
        gov_inco_policy_rec = GovernanceIntegrationContractPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_inco_stage=stage,
            control_pct_inco=float(value),
        )
        self._gov_inco_policy_registry[rec_id] = gov_inco_policy_rec
        self._gov_inco_policy_audit.append(f"GOV:inco:PolicyCharter:{rec_id}={value:.2f}")
        return gov_inco_policy_rec

    def entropy_policy_charter_buckets(self, gov_inco_policy_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PolicyCharter."""
        if not gov_inco_policy_points:
            return {"entity": "PolicyCharter", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        gov_inco_policy_lo, gov_inco_policy_hi = min(gov_inco_policy_points), max(gov_inco_policy_points)
        gov_inco_policy_span = (gov_inco_policy_hi - gov_inco_policy_lo) or 1.0
        gov_inco_policy_hist = [0] * bins
        for gov_inco_policy_p in gov_inco_policy_points:
            gov_inco_policy_bi = min(bins - 1, int(((gov_inco_policy_p - gov_inco_policy_lo) / gov_inco_policy_span) * bins))
            gov_inco_policy_hist[gov_inco_policy_bi] += 1
        gov_inco_policy_tot = float(len(gov_inco_policy_points))
        gov_inco_policy_ent = -sum((c / gov_inco_policy_tot) * math.log2(c / gov_inco_policy_tot) for c in gov_inco_policy_hist if c > 0)
        return {
            "entity": "PolicyCharter",
            "bins": gov_inco_policy_hist,
            "entropy": round(gov_inco_policy_ent, 4),
        }

    def filter_policy_charter_above_inco(self, min_control_pct: float = 23.0) -> List[GovernanceIntegrationContractPolicyCharterRecord]:
        """Return PolicyCharter records in integration_contract where control_pct_inco >= threshold."""
        return [r for r in self._gov_inco_policy_registry.values() if r.control_pct_inco >= min_control_pct]

    def export_policy_charter_snapshot_inco(self) -> str:
        """Serialize PolicyCharter integration_contract registry state as JSON snapshot."""
        gov_inco_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_inco_stage,
                "control_pct": r.control_pct_inco,
                "score": r.compute_policy_charter_score_inco(),
            }
            for r in self._gov_inco_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "integration_contract", "entity": "PolicyCharter", "rows": gov_inco_policy_rows}, indent=2)

@dataclass
class GovernanceIntegrationContractControlCheckRecord:
    """API Integration Contract record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_inco_stage: str = "ENFORCED"
    risk_rating_inco: float = 11.0
    gov_inco_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "inco", "control_check"])
    gov_inco_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_inco(self, weight: float = 1.29) -> float:
        """Evaluate inco weighted risk_rating score for ControlCheck."""
        gov_inco_contro_raw = (self.risk_rating_inco * weight) + 2.0
        gov_inco_contro_clamped = max(9.0, min(151.0, gov_inco_contro_raw))
        return round(gov_inco_contro_clamped, 4)

    def validate_control_check_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck integration_contract invariants and risk_rating bounds [9.0, 151.0]."""
        gov_inco_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_inco_contro_issues.append("GOV-inco-02: missing control_check_id")
        if self.risk_rating_inco < 9.0 or self.risk_rating_inco > 151.0:
            gov_inco_contro_issues.append(f"GOV-inco-02: risk_rating={self.risk_rating_inco} outside [9.0, 151.0]")
        if self.governance_inco_stage not in GOV_INTEGRATION_CONTRACT_STATES:
            gov_inco_contro_issues.append(f"GOV-inco-02: invalid stage {self.governance_inco_stage}")
        return len(gov_inco_contro_issues) == 0, gov_inco_contro_issues


class GovernanceIntegrationContractControlCheckProcessor:
    """API Integration Contract processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 151
    GOV_CONTROL_CHECK_FACTOR = 1.29

    def __init__(self):
        self._gov_inco_contro_registry: Dict[str, GovernanceIntegrationContractControlCheckRecord] = {}
        self._gov_inco_contro_audit: List[str] = []

    def upsert_control_check_inco(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceIntegrationContractControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in integration_contract."""
        gov_inco_contro_rec = GovernanceIntegrationContractControlCheckRecord(
            control_check_id=rec_id,
            governance_inco_stage=stage,
            risk_rating_inco=float(value),
        )
        self._gov_inco_contro_registry[rec_id] = gov_inco_contro_rec
        self._gov_inco_contro_audit.append(f"GOV:inco:ControlCheck:{rec_id}={value:.2f}")
        return gov_inco_contro_rec

    def evaluate_control_check_cohort(self, gov_inco_contro_samples: List[float]) -> Dict[str, Any]:
        """Compute ControlCheck cohort dispersion and z-score outlier count."""
        if not gov_inco_contro_samples:
            return {"entity": "ControlCheck", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        gov_inco_contro_scaled = [round((v * self.GOV_CONTROL_CHECK_FACTOR) + 2.0, 4) for v in gov_inco_contro_samples]
        gov_inco_contro_n = len(gov_inco_contro_scaled)
        gov_inco_contro_mean = sum(gov_inco_contro_scaled) / float(gov_inco_contro_n)
        gov_inco_contro_var = sum((x - gov_inco_contro_mean) ** 2 for x in gov_inco_contro_scaled) / float(gov_inco_contro_n)
        gov_inco_contro_std = math.sqrt(gov_inco_contro_var) or 1e-6
        gov_inco_contro_outliers = sum(1 for x in gov_inco_contro_scaled if abs(x - gov_inco_contro_mean) > 2.0 * gov_inco_contro_std)
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "count": gov_inco_contro_n,
            "mean": round(gov_inco_contro_mean, 4),
            "std_dev": round(gov_inco_contro_std, 4),
            "outliers": gov_inco_contro_outliers,
        }

    def filter_control_check_above_inco(self, min_risk_rating: float = 12.5) -> List[GovernanceIntegrationContractControlCheckRecord]:
        """Return ControlCheck records in integration_contract where risk_rating_inco >= threshold."""
        return [r for r in self._gov_inco_contro_registry.values() if r.risk_rating_inco >= min_risk_rating]

    def export_control_check_snapshot_inco(self) -> str:
        """Serialize ControlCheck integration_contract registry state as JSON snapshot."""
        gov_inco_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_inco_stage,
                "risk_rating": r.risk_rating_inco,
                "score": r.compute_control_check_score_inco(),
            }
            for r in self._gov_inco_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "integration_contract", "entity": "ControlCheck", "rows": gov_inco_contro_rows}, indent=2)

@dataclass
class GovernanceIntegrationContractEscalationRuleRecord:
    """API Integration Contract record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_inco_stage: str = "AUDITED"
    finding_age_inco: float = 22.5
    gov_inco_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "inco", "escalation_rule"])
    gov_inco_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_inco(self, weight: float = 1.46) -> float:
        """Evaluate inco weighted finding_age score for EscalationRule."""
        gov_inco_escala_raw = (self.finding_age_inco * weight) + 2.5
        gov_inco_escala_clamped = max(20.0, min(180.0, gov_inco_escala_raw))
        return round(gov_inco_escala_clamped, 4)

    def validate_escalation_rule_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule integration_contract invariants and finding_age bounds [20.0, 180.0]."""
        gov_inco_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_inco_escala_issues.append("GOV-inco-03: missing escalation_rule_id")
        if self.finding_age_inco < 20.0 or self.finding_age_inco > 180.0:
            gov_inco_escala_issues.append(f"GOV-inco-03: finding_age={self.finding_age_inco} outside [20.0, 180.0]")
        if self.governance_inco_stage not in GOV_INTEGRATION_CONTRACT_STATES:
            gov_inco_escala_issues.append(f"GOV-inco-03: invalid stage {self.governance_inco_stage}")
        return len(gov_inco_escala_issues) == 0, gov_inco_escala_issues


class GovernanceIntegrationContractEscalationRuleProcessor:
    """API Integration Contract processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 180
    GOV_ESCALATION_RULE_FACTOR = 1.46

    def __init__(self):
        self._gov_inco_escala_registry: Dict[str, GovernanceIntegrationContractEscalationRuleRecord] = {}
        self._gov_inco_escala_audit: List[str] = []

    def upsert_escalation_rule_inco(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceIntegrationContractEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in integration_contract."""
        gov_inco_escala_rec = GovernanceIntegrationContractEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_inco_stage=stage,
            finding_age_inco=float(value),
        )
        self._gov_inco_escala_registry[rec_id] = gov_inco_escala_rec
        self._gov_inco_escala_audit.append(f"GOV:inco:EscalationRule:{rec_id}={value:.2f}")
        return gov_inco_escala_rec

    def smooth_escalation_rule_series(self, gov_inco_escala_series: List[float], alpha: float = 0.59) -> Dict[str, Any]:
        """Apply exponential smoothing over EscalationRule finding_age time series."""
        if not gov_inco_escala_series:
            return {"entity": "EscalationRule", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        gov_inco_escala_ema = gov_inco_escala_series[0] * self.GOV_ESCALATION_RULE_FACTOR
        gov_inco_escala_prev = gov_inco_escala_ema
        for gov_inco_escala_pt in gov_inco_escala_series[1:]:
            gov_inco_escala_prev = gov_inco_escala_ema
            gov_inco_escala_adj = (gov_inco_escala_pt * self.GOV_ESCALATION_RULE_FACTOR) + 2.5
            gov_inco_escala_ema = (alpha * gov_inco_escala_adj) + ((1.0 - alpha) * gov_inco_escala_ema)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "ema": round(gov_inco_escala_ema, 4),
            "slope": round(gov_inco_escala_ema - gov_inco_escala_prev, 4),
        }

    def filter_escalation_rule_above_inco(self, min_finding_age: float = 27.0) -> List[GovernanceIntegrationContractEscalationRuleRecord]:
        """Return EscalationRule records in integration_contract where finding_age_inco >= threshold."""
        return [r for r in self._gov_inco_escala_registry.values() if r.finding_age_inco >= min_finding_age]

    def export_escalation_rule_snapshot_inco(self) -> str:
        """Serialize EscalationRule integration_contract registry state as JSON snapshot."""
        gov_inco_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_inco_stage,
                "finding_age": r.finding_age_inco,
                "score": r.compute_escalation_rule_score_inco(),
            }
            for r in self._gov_inco_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "integration_contract", "entity": "EscalationRule", "rows": gov_inco_escala_rows}, indent=2)

@dataclass
class GovernanceIntegrationContractAttestCycleRecord:
    """API Integration Contract record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_inco_stage: str = "ATTESTED"
    remediate_sla_inco: float = 9.0
    gov_inco_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "inco", "attest_cycle"])
    gov_inco_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_inco(self, weight: float = 1.63) -> float:
        """Evaluate inco weighted remediate_sla score for AttestCycle."""
        gov_inco_attest_raw = (self.remediate_sla_inco * weight) + 3.0
        gov_inco_attest_clamped = max(6.0, min(59.0, gov_inco_attest_raw))
        return round(gov_inco_attest_clamped, 4)

    def validate_attest_cycle_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle integration_contract invariants and remediate_sla bounds [6.0, 59.0]."""
        gov_inco_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_inco_attest_issues.append("GOV-inco-04: missing attest_cycle_id")
        if self.remediate_sla_inco < 6.0 or self.remediate_sla_inco > 59.0:
            gov_inco_attest_issues.append(f"GOV-inco-04: remediate_sla={self.remediate_sla_inco} outside [6.0, 59.0]")
        if self.governance_inco_stage not in GOV_INTEGRATION_CONTRACT_STATES:
            gov_inco_attest_issues.append(f"GOV-inco-04: invalid stage {self.governance_inco_stage}")
        return len(gov_inco_attest_issues) == 0, gov_inco_attest_issues


class GovernanceIntegrationContractAttestCycleProcessor:
    """API Integration Contract processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 59
    GOV_ATTEST_CYCLE_FACTOR = 1.63

    def __init__(self):
        self._gov_inco_attest_registry: Dict[str, GovernanceIntegrationContractAttestCycleRecord] = {}
        self._gov_inco_attest_audit: List[str] = []

    def upsert_attest_cycle_inco(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceIntegrationContractAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in integration_contract."""
        gov_inco_attest_rec = GovernanceIntegrationContractAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_inco_stage=stage,
            remediate_sla_inco=float(value),
        )
        self._gov_inco_attest_registry[rec_id] = gov_inco_attest_rec
        self._gov_inco_attest_audit.append(f"GOV:inco:AttestCycle:{rec_id}={value:.2f}")
        return gov_inco_attest_rec

    def quantiles_attest_cycle_band(self, gov_inco_attest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AttestCycle remediate_sla."""
        if not gov_inco_attest_values:
            return {"entity": "AttestCycle", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_inco_attest_sorted = sorted(round(v * self.GOV_ATTEST_CYCLE_FACTOR + 3.0, 4) for v in gov_inco_attest_values)
        gov_inco_attest_k = len(gov_inco_attest_sorted) - 1
        gov_inco_attest_p25 = gov_inco_attest_sorted[int(0.25 * gov_inco_attest_k)]
        gov_inco_attest_p50 = gov_inco_attest_sorted[int(0.50 * gov_inco_attest_k)]
        gov_inco_attest_p90 = gov_inco_attest_sorted[int(0.90 * gov_inco_attest_k)]
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "p25": gov_inco_attest_p25,
            "p50": gov_inco_attest_p50,
            "p90": gov_inco_attest_p90,
        }

    def filter_attest_cycle_above_inco(self, min_remediate_sla: float = 16.5) -> List[GovernanceIntegrationContractAttestCycleRecord]:
        """Return AttestCycle records in integration_contract where remediate_sla_inco >= threshold."""
        return [r for r in self._gov_inco_attest_registry.values() if r.remediate_sla_inco >= min_remediate_sla]

    def export_attest_cycle_snapshot_inco(self) -> str:
        """Serialize AttestCycle integration_contract registry state as JSON snapshot."""
        gov_inco_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_inco_stage,
                "remediate_sla": r.remediate_sla_inco,
                "score": r.compute_attest_cycle_score_inco(),
            }
            for r in self._gov_inco_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "integration_contract", "entity": "AttestCycle", "rows": gov_inco_attest_rows}, indent=2)

@dataclass
class GovernanceIntegrationContractRiskRegisterRecord:
    """API Integration Contract record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_inco_stage: str = "PROPOSED"
    control_pct_inco: float = 20.5
    gov_inco_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "inco", "risk_register"])
    gov_inco_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_inco(self, weight: float = 1.8) -> float:
        """Evaluate inco weighted control_pct score for RiskRegister."""
        gov_inco_risk_r_raw = (self.control_pct_inco * weight) + 3.5
        gov_inco_risk_r_clamped = max(17.0, min(88.0, gov_inco_risk_r_raw))
        return round(gov_inco_risk_r_clamped, 4)

    def validate_risk_register_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister integration_contract invariants and control_pct bounds [17.0, 88.0]."""
        gov_inco_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_inco_risk_r_issues.append("GOV-inco-05: missing risk_register_id")
        if self.control_pct_inco < 17.0 or self.control_pct_inco > 88.0:
            gov_inco_risk_r_issues.append(f"GOV-inco-05: control_pct={self.control_pct_inco} outside [17.0, 88.0]")
        if self.governance_inco_stage not in GOV_INTEGRATION_CONTRACT_STATES:
            gov_inco_risk_r_issues.append(f"GOV-inco-05: invalid stage {self.governance_inco_stage}")
        return len(gov_inco_risk_r_issues) == 0, gov_inco_risk_r_issues


class GovernanceIntegrationContractRiskRegisterProcessor:
    """API Integration Contract processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 88
    GOV_RISK_REGISTER_FACTOR = 1.8

    def __init__(self):
        self._gov_inco_risk_r_registry: Dict[str, GovernanceIntegrationContractRiskRegisterRecord] = {}
        self._gov_inco_risk_r_audit: List[str] = []

    def upsert_risk_register_inco(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceIntegrationContractRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in integration_contract."""
        gov_inco_risk_r_rec = GovernanceIntegrationContractRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_inco_stage=stage,
            control_pct_inco=float(value),
        )
        self._gov_inco_risk_r_registry[rec_id] = gov_inco_risk_r_rec
        self._gov_inco_risk_r_audit.append(f"GOV:inco:RiskRegister:{rec_id}={value:.2f}")
        return gov_inco_risk_r_rec

    def audit_risk_register_drift(self, gov_inco_risk_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RiskRegister threshold drift and integrity digest."""
        gov_inco_risk_r_breaches = [x for x in gov_inco_risk_r_obs if x < 17.0 or x > 88.0]
        gov_inco_risk_r_digest_src = f"GOV:inco:RiskRegister:{len(gov_inco_risk_r_obs)}:{len(gov_inco_risk_r_breaches)}"
        gov_inco_risk_r_digest = hashlib.sha256(gov_inco_risk_r_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_inco_risk_r_ratio = round(len(gov_inco_risk_r_breaches) / float(len(gov_inco_risk_r_obs)), 4) if gov_inco_risk_r_obs else 0.0
        return {
            "entity": "RiskRegister",
            "total": len(gov_inco_risk_r_obs),
            "breaches": len(gov_inco_risk_r_breaches),
            "breach_ratio": gov_inco_risk_r_ratio,
            "digest": gov_inco_risk_r_digest,
        }

    def filter_risk_register_above_inco(self, min_control_pct: float = 31.0) -> List[GovernanceIntegrationContractRiskRegisterRecord]:
        """Return RiskRegister records in integration_contract where control_pct_inco >= threshold."""
        return [r for r in self._gov_inco_risk_r_registry.values() if r.control_pct_inco >= min_control_pct]

    def export_risk_register_snapshot_inco(self) -> str:
        """Serialize RiskRegister integration_contract registry state as JSON snapshot."""
        gov_inco_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_inco_stage,
                "control_pct": r.control_pct_inco,
                "score": r.compute_risk_register_score_inco(),
            }
            for r in self._gov_inco_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "integration_contract", "entity": "RiskRegister", "rows": gov_inco_risk_r_rows}, indent=2)

@dataclass
class GovernanceIntegrationContractBoardBriefRecord:
    """API Integration Contract record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_inco_stage: str = "ENFORCED"
    risk_rating_inco: float = 7.0
    gov_inco_board__tags: List[str] = field(default_factory=lambda: ["GOV", "inco", "board_brief"])
    gov_inco_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_inco(self, weight: float = 1.12) -> float:
        """Evaluate inco weighted risk_rating score for BoardBrief."""
        gov_inco_board__raw = (self.risk_rating_inco * weight) + 4.0
        gov_inco_board__clamped = max(3.0, min(117.0, gov_inco_board__raw))
        return round(gov_inco_board__clamped, 4)

    def validate_board_brief_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief integration_contract invariants and risk_rating bounds [3.0, 117.0]."""
        gov_inco_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_inco_board__issues.append("GOV-inco-06: missing board_brief_id")
        if self.risk_rating_inco < 3.0 or self.risk_rating_inco > 117.0:
            gov_inco_board__issues.append(f"GOV-inco-06: risk_rating={self.risk_rating_inco} outside [3.0, 117.0]")
        if self.governance_inco_stage not in GOV_INTEGRATION_CONTRACT_STATES:
            gov_inco_board__issues.append(f"GOV-inco-06: invalid stage {self.governance_inco_stage}")
        return len(gov_inco_board__issues) == 0, gov_inco_board__issues


class GovernanceIntegrationContractBoardBriefProcessor:
    """API Integration Contract processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 117
    GOV_BOARD_BRIEF_FACTOR = 1.12

    def __init__(self):
        self._gov_inco_board__registry: Dict[str, GovernanceIntegrationContractBoardBriefRecord] = {}
        self._gov_inco_board__audit: List[str] = []

    def upsert_board_brief_inco(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceIntegrationContractBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in integration_contract."""
        gov_inco_board__rec = GovernanceIntegrationContractBoardBriefRecord(
            board_brief_id=rec_id,
            governance_inco_stage=stage,
            risk_rating_inco=float(value),
        )
        self._gov_inco_board__registry[rec_id] = gov_inco_board__rec
        self._gov_inco_board__audit.append(f"GOV:inco:BoardBrief:{rec_id}={value:.2f}")
        return gov_inco_board__rec

    def entropy_board_brief_buckets(self, gov_inco_board__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BoardBrief."""
        if not gov_inco_board__points:
            return {"entity": "BoardBrief", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        gov_inco_board__lo, gov_inco_board__hi = min(gov_inco_board__points), max(gov_inco_board__points)
        gov_inco_board__span = (gov_inco_board__hi - gov_inco_board__lo) or 1.0
        gov_inco_board__hist = [0] * bins
        for gov_inco_board__p in gov_inco_board__points:
            gov_inco_board__bi = min(bins - 1, int(((gov_inco_board__p - gov_inco_board__lo) / gov_inco_board__span) * bins))
            gov_inco_board__hist[gov_inco_board__bi] += 1
        gov_inco_board__tot = float(len(gov_inco_board__points))
        gov_inco_board__ent = -sum((c / gov_inco_board__tot) * math.log2(c / gov_inco_board__tot) for c in gov_inco_board__hist if c > 0)
        return {
            "entity": "BoardBrief",
            "bins": gov_inco_board__hist,
            "entropy": round(gov_inco_board__ent, 4),
        }

    def filter_board_brief_above_inco(self, min_risk_rating: float = 20.5) -> List[GovernanceIntegrationContractBoardBriefRecord]:
        """Return BoardBrief records in integration_contract where risk_rating_inco >= threshold."""
        return [r for r in self._gov_inco_board__registry.values() if r.risk_rating_inco >= min_risk_rating]

    def export_board_brief_snapshot_inco(self) -> str:
        """Serialize BoardBrief integration_contract registry state as JSON snapshot."""
        gov_inco_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_inco_stage,
                "risk_rating": r.risk_rating_inco,
                "score": r.compute_board_brief_score_inco(),
            }
            for r in self._gov_inco_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "integration_contract", "entity": "BoardBrief", "rows": gov_inco_board__rows}, indent=2)
