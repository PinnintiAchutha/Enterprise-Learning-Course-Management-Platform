"""Enterprise LMS Governance: ETL Data Transformer.

Domain Code: GOV | Module: governance.data_transformer
Implements field normalization, enrichment mapping, and schema projection for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_DATA_TRANSFORMER_VERSION = "2.6.4"
GOV_DATA_TRANSFORMER_SEED = 424
GOV_DATA_TRANSFORMER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_DATA_TRANSFORMER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceDataTransformerDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.49
    risk_rating: float = 1.2
    finding_age: float = 74.0
    remediate_sla: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_data_transformer_424"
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

class GovernanceDataTransformerService:
    """Specialized ETL Data Transformer controller for Governance (GOV)."""

    def __init__(self, capacity: int = 124):
        self.capacity = capacity
        self._governance_data_transformer_items: Dict[str, GovernanceDataTransformerDescriptor] = {}
        self._governance_data_transformer_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceDataTransformerDescriptor) -> GovernanceDataTransformerDescriptor:
        """Register PolicyCharter descriptor inside Governance data_transformer."""
        uid = item.governance_uid
        self._governance_data_transformer_items[uid] = item
        self._governance_data_transformer_events.append(f"GOV:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_data_transformer_items.values())
        if not items:
            return {"domain": "governance", "archetype": "data_transformer", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "data_transformer",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceDataTransformerPolicyCharterRecord:
    """ETL Data Transformer record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_datr_stage: str = "PROPOSED"
    control_pct_datr: float = 25.3
    gov_datr_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "datr", "policy_charter"])
    gov_datr_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_datr(self, weight: float = 1.84) -> float:
        """Evaluate datr weighted control_pct score for PolicyCharter."""
        gov_datr_policy_raw = (self.control_pct_datr * weight) + 0.3
        gov_datr_policy_clamped = max(25.0, min(174.0, gov_datr_policy_raw))
        return round(gov_datr_policy_clamped, 4)

    def validate_policy_charter_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter data_transformer invariants and control_pct bounds [25.0, 174.0]."""
        gov_datr_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_datr_policy_issues.append("GOV-datr-01: missing policy_charter_id")
        if self.control_pct_datr < 25.0 or self.control_pct_datr > 174.0:
            gov_datr_policy_issues.append(f"GOV-datr-01: control_pct={self.control_pct_datr} outside [25.0, 174.0]")
        if self.governance_datr_stage not in GOV_DATA_TRANSFORMER_STATES:
            gov_datr_policy_issues.append(f"GOV-datr-01: invalid stage {self.governance_datr_stage}")
        return len(gov_datr_policy_issues) == 0, gov_datr_policy_issues


class GovernanceDataTransformerPolicyCharterProcessor:
    """ETL Data Transformer processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 174
    GOV_POLICY_CHARTER_FACTOR = 1.84

    def __init__(self):
        self._gov_datr_policy_registry: Dict[str, GovernanceDataTransformerPolicyCharterRecord] = {}
        self._gov_datr_policy_audit: List[str] = []

    def upsert_policy_charter_datr(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceDataTransformerPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in data_transformer."""
        gov_datr_policy_rec = GovernanceDataTransformerPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_datr_stage=stage,
            control_pct_datr=float(value),
        )
        self._gov_datr_policy_registry[rec_id] = gov_datr_policy_rec
        self._gov_datr_policy_audit.append(f"GOV:datr:PolicyCharter:{rec_id}={value:.2f}")
        return gov_datr_policy_rec

    def evaluate_policy_charter_cohort(self, gov_datr_policy_samples: List[float]) -> Dict[str, Any]:
        """Compute PolicyCharter cohort dispersion and z-score outlier count."""
        if not gov_datr_policy_samples:
            return {"entity": "PolicyCharter", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        gov_datr_policy_scaled = [round((v * self.GOV_POLICY_CHARTER_FACTOR) + 0.3, 4) for v in gov_datr_policy_samples]
        gov_datr_policy_n = len(gov_datr_policy_scaled)
        gov_datr_policy_mean = sum(gov_datr_policy_scaled) / float(gov_datr_policy_n)
        gov_datr_policy_var = sum((x - gov_datr_policy_mean) ** 2 for x in gov_datr_policy_scaled) / float(gov_datr_policy_n)
        gov_datr_policy_std = math.sqrt(gov_datr_policy_var) or 1e-6
        gov_datr_policy_outliers = sum(1 for x in gov_datr_policy_scaled if abs(x - gov_datr_policy_mean) > 2.0 * gov_datr_policy_std)
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "count": gov_datr_policy_n,
            "mean": round(gov_datr_policy_mean, 4),
            "std_dev": round(gov_datr_policy_std, 4),
            "outliers": gov_datr_policy_outliers,
        }

    def filter_policy_charter_above_datr(self, min_control_pct: float = 25.0) -> List[GovernanceDataTransformerPolicyCharterRecord]:
        """Return PolicyCharter records in data_transformer where control_pct_datr >= threshold."""
        return [r for r in self._gov_datr_policy_registry.values() if r.control_pct_datr >= min_control_pct]

    def export_policy_charter_snapshot_datr(self) -> str:
        """Serialize PolicyCharter data_transformer registry state as JSON snapshot."""
        gov_datr_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_datr_stage,
                "control_pct": r.control_pct_datr,
                "score": r.compute_policy_charter_score_datr(),
            }
            for r in self._gov_datr_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "data_transformer", "entity": "PolicyCharter", "rows": gov_datr_policy_rows}, indent=2)

@dataclass
class GovernanceDataTransformerControlCheckRecord:
    """ETL Data Transformer record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_datr_stage: str = "ENFORCED"
    risk_rating_datr: float = 11.4
    gov_datr_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "datr", "control_check"])
    gov_datr_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_datr(self, weight: float = 1.16) -> float:
        """Evaluate datr weighted risk_rating score for ControlCheck."""
        gov_datr_contro_raw = (self.risk_rating_datr * weight) + 0.4
        gov_datr_contro_clamped = max(11.0, min(53.0, gov_datr_contro_raw))
        return round(gov_datr_contro_clamped, 4)

    def validate_control_check_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck data_transformer invariants and risk_rating bounds [11.0, 53.0]."""
        gov_datr_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_datr_contro_issues.append("GOV-datr-02: missing control_check_id")
        if self.risk_rating_datr < 11.0 or self.risk_rating_datr > 53.0:
            gov_datr_contro_issues.append(f"GOV-datr-02: risk_rating={self.risk_rating_datr} outside [11.0, 53.0]")
        if self.governance_datr_stage not in GOV_DATA_TRANSFORMER_STATES:
            gov_datr_contro_issues.append(f"GOV-datr-02: invalid stage {self.governance_datr_stage}")
        return len(gov_datr_contro_issues) == 0, gov_datr_contro_issues


class GovernanceDataTransformerControlCheckProcessor:
    """ETL Data Transformer processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 53
    GOV_CONTROL_CHECK_FACTOR = 1.16

    def __init__(self):
        self._gov_datr_contro_registry: Dict[str, GovernanceDataTransformerControlCheckRecord] = {}
        self._gov_datr_contro_audit: List[str] = []

    def upsert_control_check_datr(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceDataTransformerControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in data_transformer."""
        gov_datr_contro_rec = GovernanceDataTransformerControlCheckRecord(
            control_check_id=rec_id,
            governance_datr_stage=stage,
            risk_rating_datr=float(value),
        )
        self._gov_datr_contro_registry[rec_id] = gov_datr_contro_rec
        self._gov_datr_contro_audit.append(f"GOV:datr:ControlCheck:{rec_id}={value:.2f}")
        return gov_datr_contro_rec

    def smooth_control_check_series(self, gov_datr_contro_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over ControlCheck risk_rating time series."""
        if not gov_datr_contro_series:
            return {"entity": "ControlCheck", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        gov_datr_contro_ema = gov_datr_contro_series[0] * self.GOV_CONTROL_CHECK_FACTOR
        gov_datr_contro_prev = gov_datr_contro_ema
        for gov_datr_contro_pt in gov_datr_contro_series[1:]:
            gov_datr_contro_prev = gov_datr_contro_ema
            gov_datr_contro_adj = (gov_datr_contro_pt * self.GOV_CONTROL_CHECK_FACTOR) + 0.4
            gov_datr_contro_ema = (alpha * gov_datr_contro_adj) + ((1.0 - alpha) * gov_datr_contro_ema)
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "ema": round(gov_datr_contro_ema, 4),
            "slope": round(gov_datr_contro_ema - gov_datr_contro_prev, 4),
        }

    def filter_control_check_above_datr(self, min_risk_rating: float = 14.5) -> List[GovernanceDataTransformerControlCheckRecord]:
        """Return ControlCheck records in data_transformer where risk_rating_datr >= threshold."""
        return [r for r in self._gov_datr_contro_registry.values() if r.risk_rating_datr >= min_risk_rating]

    def export_control_check_snapshot_datr(self) -> str:
        """Serialize ControlCheck data_transformer registry state as JSON snapshot."""
        gov_datr_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_datr_stage,
                "risk_rating": r.risk_rating_datr,
                "score": r.compute_control_check_score_datr(),
            }
            for r in self._gov_datr_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "data_transformer", "entity": "ControlCheck", "rows": gov_datr_contro_rows}, indent=2)

@dataclass
class GovernanceDataTransformerEscalationRuleRecord:
    """ETL Data Transformer record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_datr_stage: str = "AUDITED"
    finding_age_datr: float = 22.5
    gov_datr_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "datr", "escalation_rule"])
    gov_datr_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_datr(self, weight: float = 1.33) -> float:
        """Evaluate datr weighted finding_age score for EscalationRule."""
        gov_datr_escala_raw = (self.finding_age_datr * weight) + 0.5
        gov_datr_escala_clamped = max(22.0, min(82.0, gov_datr_escala_raw))
        return round(gov_datr_escala_clamped, 4)

    def validate_escalation_rule_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule data_transformer invariants and finding_age bounds [22.0, 82.0]."""
        gov_datr_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_datr_escala_issues.append("GOV-datr-03: missing escalation_rule_id")
        if self.finding_age_datr < 22.0 or self.finding_age_datr > 82.0:
            gov_datr_escala_issues.append(f"GOV-datr-03: finding_age={self.finding_age_datr} outside [22.0, 82.0]")
        if self.governance_datr_stage not in GOV_DATA_TRANSFORMER_STATES:
            gov_datr_escala_issues.append(f"GOV-datr-03: invalid stage {self.governance_datr_stage}")
        return len(gov_datr_escala_issues) == 0, gov_datr_escala_issues


class GovernanceDataTransformerEscalationRuleProcessor:
    """ETL Data Transformer processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 82
    GOV_ESCALATION_RULE_FACTOR = 1.33

    def __init__(self):
        self._gov_datr_escala_registry: Dict[str, GovernanceDataTransformerEscalationRuleRecord] = {}
        self._gov_datr_escala_audit: List[str] = []

    def upsert_escalation_rule_datr(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceDataTransformerEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in data_transformer."""
        gov_datr_escala_rec = GovernanceDataTransformerEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_datr_stage=stage,
            finding_age_datr=float(value),
        )
        self._gov_datr_escala_registry[rec_id] = gov_datr_escala_rec
        self._gov_datr_escala_audit.append(f"GOV:datr:EscalationRule:{rec_id}={value:.2f}")
        return gov_datr_escala_rec

    def quantiles_escalation_rule_band(self, gov_datr_escala_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EscalationRule finding_age."""
        if not gov_datr_escala_values:
            return {"entity": "EscalationRule", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_datr_escala_sorted = sorted(round(v * self.GOV_ESCALATION_RULE_FACTOR + 0.5, 4) for v in gov_datr_escala_values)
        gov_datr_escala_k = len(gov_datr_escala_sorted) - 1
        gov_datr_escala_p25 = gov_datr_escala_sorted[int(0.25 * gov_datr_escala_k)]
        gov_datr_escala_p50 = gov_datr_escala_sorted[int(0.50 * gov_datr_escala_k)]
        gov_datr_escala_p90 = gov_datr_escala_sorted[int(0.90 * gov_datr_escala_k)]
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "p25": gov_datr_escala_p25,
            "p50": gov_datr_escala_p50,
            "p90": gov_datr_escala_p90,
        }

    def filter_escalation_rule_above_datr(self, min_finding_age: float = 29.0) -> List[GovernanceDataTransformerEscalationRuleRecord]:
        """Return EscalationRule records in data_transformer where finding_age_datr >= threshold."""
        return [r for r in self._gov_datr_escala_registry.values() if r.finding_age_datr >= min_finding_age]

    def export_escalation_rule_snapshot_datr(self) -> str:
        """Serialize EscalationRule data_transformer registry state as JSON snapshot."""
        gov_datr_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_datr_stage,
                "finding_age": r.finding_age_datr,
                "score": r.compute_escalation_rule_score_datr(),
            }
            for r in self._gov_datr_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "data_transformer", "entity": "EscalationRule", "rows": gov_datr_escala_rows}, indent=2)

@dataclass
class GovernanceDataTransformerAttestCycleRecord:
    """ETL Data Transformer record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_datr_stage: str = "ATTESTED"
    remediate_sla_datr: float = 8.6
    gov_datr_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "datr", "attest_cycle"])
    gov_datr_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_datr(self, weight: float = 1.5) -> float:
        """Evaluate datr weighted remediate_sla score for AttestCycle."""
        gov_datr_attest_raw = (self.remediate_sla_datr * weight) + 0.6
        gov_datr_attest_clamped = max(8.0, min(111.0, gov_datr_attest_raw))
        return round(gov_datr_attest_clamped, 4)

    def validate_attest_cycle_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle data_transformer invariants and remediate_sla bounds [8.0, 111.0]."""
        gov_datr_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_datr_attest_issues.append("GOV-datr-04: missing attest_cycle_id")
        if self.remediate_sla_datr < 8.0 or self.remediate_sla_datr > 111.0:
            gov_datr_attest_issues.append(f"GOV-datr-04: remediate_sla={self.remediate_sla_datr} outside [8.0, 111.0]")
        if self.governance_datr_stage not in GOV_DATA_TRANSFORMER_STATES:
            gov_datr_attest_issues.append(f"GOV-datr-04: invalid stage {self.governance_datr_stage}")
        return len(gov_datr_attest_issues) == 0, gov_datr_attest_issues


class GovernanceDataTransformerAttestCycleProcessor:
    """ETL Data Transformer processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 111
    GOV_ATTEST_CYCLE_FACTOR = 1.5

    def __init__(self):
        self._gov_datr_attest_registry: Dict[str, GovernanceDataTransformerAttestCycleRecord] = {}
        self._gov_datr_attest_audit: List[str] = []

    def upsert_attest_cycle_datr(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceDataTransformerAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in data_transformer."""
        gov_datr_attest_rec = GovernanceDataTransformerAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_datr_stage=stage,
            remediate_sla_datr=float(value),
        )
        self._gov_datr_attest_registry[rec_id] = gov_datr_attest_rec
        self._gov_datr_attest_audit.append(f"GOV:datr:AttestCycle:{rec_id}={value:.2f}")
        return gov_datr_attest_rec

    def audit_attest_cycle_drift(self, gov_datr_attest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AttestCycle threshold drift and integrity digest."""
        gov_datr_attest_breaches = [x for x in gov_datr_attest_obs if x < 8.0 or x > 111.0]
        gov_datr_attest_digest_src = f"GOV:datr:AttestCycle:{len(gov_datr_attest_obs)}:{len(gov_datr_attest_breaches)}"
        gov_datr_attest_digest = hashlib.sha256(gov_datr_attest_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_datr_attest_ratio = round(len(gov_datr_attest_breaches) / float(len(gov_datr_attest_obs)), 4) if gov_datr_attest_obs else 0.0
        return {
            "entity": "AttestCycle",
            "total": len(gov_datr_attest_obs),
            "breaches": len(gov_datr_attest_breaches),
            "breach_ratio": gov_datr_attest_ratio,
            "digest": gov_datr_attest_digest,
        }

    def filter_attest_cycle_above_datr(self, min_remediate_sla: float = 18.5) -> List[GovernanceDataTransformerAttestCycleRecord]:
        """Return AttestCycle records in data_transformer where remediate_sla_datr >= threshold."""
        return [r for r in self._gov_datr_attest_registry.values() if r.remediate_sla_datr >= min_remediate_sla]

    def export_attest_cycle_snapshot_datr(self) -> str:
        """Serialize AttestCycle data_transformer registry state as JSON snapshot."""
        gov_datr_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_datr_stage,
                "remediate_sla": r.remediate_sla_datr,
                "score": r.compute_attest_cycle_score_datr(),
            }
            for r in self._gov_datr_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "data_transformer", "entity": "AttestCycle", "rows": gov_datr_attest_rows}, indent=2)

@dataclass
class GovernanceDataTransformerRiskRegisterRecord:
    """ETL Data Transformer record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_datr_stage: str = "PROPOSED"
    control_pct_datr: float = 19.7
    gov_datr_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "datr", "risk_register"])
    gov_datr_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_datr(self, weight: float = 1.67) -> float:
        """Evaluate datr weighted control_pct score for RiskRegister."""
        gov_datr_risk_r_raw = (self.control_pct_datr * weight) + 0.7
        gov_datr_risk_r_clamped = max(19.0, min(140.0, gov_datr_risk_r_raw))
        return round(gov_datr_risk_r_clamped, 4)

    def validate_risk_register_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister data_transformer invariants and control_pct bounds [19.0, 140.0]."""
        gov_datr_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_datr_risk_r_issues.append("GOV-datr-05: missing risk_register_id")
        if self.control_pct_datr < 19.0 or self.control_pct_datr > 140.0:
            gov_datr_risk_r_issues.append(f"GOV-datr-05: control_pct={self.control_pct_datr} outside [19.0, 140.0]")
        if self.governance_datr_stage not in GOV_DATA_TRANSFORMER_STATES:
            gov_datr_risk_r_issues.append(f"GOV-datr-05: invalid stage {self.governance_datr_stage}")
        return len(gov_datr_risk_r_issues) == 0, gov_datr_risk_r_issues


class GovernanceDataTransformerRiskRegisterProcessor:
    """ETL Data Transformer processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 140
    GOV_RISK_REGISTER_FACTOR = 1.67

    def __init__(self):
        self._gov_datr_risk_r_registry: Dict[str, GovernanceDataTransformerRiskRegisterRecord] = {}
        self._gov_datr_risk_r_audit: List[str] = []

    def upsert_risk_register_datr(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceDataTransformerRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in data_transformer."""
        gov_datr_risk_r_rec = GovernanceDataTransformerRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_datr_stage=stage,
            control_pct_datr=float(value),
        )
        self._gov_datr_risk_r_registry[rec_id] = gov_datr_risk_r_rec
        self._gov_datr_risk_r_audit.append(f"GOV:datr:RiskRegister:{rec_id}={value:.2f}")
        return gov_datr_risk_r_rec

    def entropy_risk_register_buckets(self, gov_datr_risk_r_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RiskRegister."""
        if not gov_datr_risk_r_points:
            return {"entity": "RiskRegister", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        gov_datr_risk_r_lo, gov_datr_risk_r_hi = min(gov_datr_risk_r_points), max(gov_datr_risk_r_points)
        gov_datr_risk_r_span = (gov_datr_risk_r_hi - gov_datr_risk_r_lo) or 1.0
        gov_datr_risk_r_hist = [0] * bins
        for gov_datr_risk_r_p in gov_datr_risk_r_points:
            gov_datr_risk_r_bi = min(bins - 1, int(((gov_datr_risk_r_p - gov_datr_risk_r_lo) / gov_datr_risk_r_span) * bins))
            gov_datr_risk_r_hist[gov_datr_risk_r_bi] += 1
        gov_datr_risk_r_tot = float(len(gov_datr_risk_r_points))
        gov_datr_risk_r_ent = -sum((c / gov_datr_risk_r_tot) * math.log2(c / gov_datr_risk_r_tot) for c in gov_datr_risk_r_hist if c > 0)
        return {
            "entity": "RiskRegister",
            "bins": gov_datr_risk_r_hist,
            "entropy": round(gov_datr_risk_r_ent, 4),
        }

    def filter_risk_register_above_datr(self, min_control_pct: float = 33.0) -> List[GovernanceDataTransformerRiskRegisterRecord]:
        """Return RiskRegister records in data_transformer where control_pct_datr >= threshold."""
        return [r for r in self._gov_datr_risk_r_registry.values() if r.control_pct_datr >= min_control_pct]

    def export_risk_register_snapshot_datr(self) -> str:
        """Serialize RiskRegister data_transformer registry state as JSON snapshot."""
        gov_datr_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_datr_stage,
                "control_pct": r.control_pct_datr,
                "score": r.compute_risk_register_score_datr(),
            }
            for r in self._gov_datr_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "data_transformer", "entity": "RiskRegister", "rows": gov_datr_risk_r_rows}, indent=2)

@dataclass
class GovernanceDataTransformerBoardBriefRecord:
    """ETL Data Transformer record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_datr_stage: str = "ENFORCED"
    risk_rating_datr: float = 5.8
    gov_datr_board__tags: List[str] = field(default_factory=lambda: ["GOV", "datr", "board_brief"])
    gov_datr_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_datr(self, weight: float = 1.84) -> float:
        """Evaluate datr weighted risk_rating score for BoardBrief."""
        gov_datr_board__raw = (self.risk_rating_datr * weight) + 0.8
        gov_datr_board__clamped = max(5.0, min(169.0, gov_datr_board__raw))
        return round(gov_datr_board__clamped, 4)

    def validate_board_brief_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief data_transformer invariants and risk_rating bounds [5.0, 169.0]."""
        gov_datr_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_datr_board__issues.append("GOV-datr-06: missing board_brief_id")
        if self.risk_rating_datr < 5.0 or self.risk_rating_datr > 169.0:
            gov_datr_board__issues.append(f"GOV-datr-06: risk_rating={self.risk_rating_datr} outside [5.0, 169.0]")
        if self.governance_datr_stage not in GOV_DATA_TRANSFORMER_STATES:
            gov_datr_board__issues.append(f"GOV-datr-06: invalid stage {self.governance_datr_stage}")
        return len(gov_datr_board__issues) == 0, gov_datr_board__issues


class GovernanceDataTransformerBoardBriefProcessor:
    """ETL Data Transformer processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 169
    GOV_BOARD_BRIEF_FACTOR = 1.84

    def __init__(self):
        self._gov_datr_board__registry: Dict[str, GovernanceDataTransformerBoardBriefRecord] = {}
        self._gov_datr_board__audit: List[str] = []

    def upsert_board_brief_datr(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceDataTransformerBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in data_transformer."""
        gov_datr_board__rec = GovernanceDataTransformerBoardBriefRecord(
            board_brief_id=rec_id,
            governance_datr_stage=stage,
            risk_rating_datr=float(value),
        )
        self._gov_datr_board__registry[rec_id] = gov_datr_board__rec
        self._gov_datr_board__audit.append(f"GOV:datr:BoardBrief:{rec_id}={value:.2f}")
        return gov_datr_board__rec

    def evaluate_board_brief_cohort(self, gov_datr_board__samples: List[float]) -> Dict[str, Any]:
        """Compute BoardBrief cohort dispersion and z-score outlier count."""
        if not gov_datr_board__samples:
            return {"entity": "BoardBrief", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        gov_datr_board__scaled = [round((v * self.GOV_BOARD_BRIEF_FACTOR) + 0.8, 4) for v in gov_datr_board__samples]
        gov_datr_board__n = len(gov_datr_board__scaled)
        gov_datr_board__mean = sum(gov_datr_board__scaled) / float(gov_datr_board__n)
        gov_datr_board__var = sum((x - gov_datr_board__mean) ** 2 for x in gov_datr_board__scaled) / float(gov_datr_board__n)
        gov_datr_board__std = math.sqrt(gov_datr_board__var) or 1e-6
        gov_datr_board__outliers = sum(1 for x in gov_datr_board__scaled if abs(x - gov_datr_board__mean) > 2.0 * gov_datr_board__std)
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "count": gov_datr_board__n,
            "mean": round(gov_datr_board__mean, 4),
            "std_dev": round(gov_datr_board__std, 4),
            "outliers": gov_datr_board__outliers,
        }

    def filter_board_brief_above_datr(self, min_risk_rating: float = 22.5) -> List[GovernanceDataTransformerBoardBriefRecord]:
        """Return BoardBrief records in data_transformer where risk_rating_datr >= threshold."""
        return [r for r in self._gov_datr_board__registry.values() if r.risk_rating_datr >= min_risk_rating]

    def export_board_brief_snapshot_datr(self) -> str:
        """Serialize BoardBrief data_transformer registry state as JSON snapshot."""
        gov_datr_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_datr_stage,
                "risk_rating": r.risk_rating_datr,
                "score": r.compute_board_brief_score_datr(),
            }
            for r in self._gov_datr_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "data_transformer", "entity": "BoardBrief", "rows": gov_datr_board__rows}, indent=2)
