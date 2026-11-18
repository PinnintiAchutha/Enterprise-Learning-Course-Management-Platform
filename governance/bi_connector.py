"""Enterprise LMS Governance: Business Intelligence Data Connector.

Domain Code: GOV | Module: governance.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_BI_CONNECTOR_VERSION = "2.6.5"
GOV_BI_CONNECTOR_SEED = 515
GOV_BI_CONNECTOR_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_BI_CONNECTOR_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceBiConnectorDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.4
    risk_rating: float = 1.25
    finding_age: float = 75.0
    remediate_sla: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_bi_connector_515"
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

class GovernanceBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Governance (GOV)."""

    def __init__(self, capacity: int = 215):
        self.capacity = capacity
        self._governance_bi_connector_items: Dict[str, GovernanceBiConnectorDescriptor] = {}
        self._governance_bi_connector_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceBiConnectorDescriptor) -> GovernanceBiConnectorDescriptor:
        """Register PolicyCharter descriptor inside Governance bi_connector."""
        uid = item.governance_uid
        self._governance_bi_connector_items[uid] = item
        self._governance_bi_connector_events.append(f"GOV:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_bi_connector_items.values())
        if not items:
            return {"domain": "governance", "archetype": "bi_connector", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "bi_connector",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceBiConnectorPolicyCharterRecord:
    """Business Intelligence Data Connector record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_bico_stage: str = "PROPOSED"
    control_pct_bico: float = 20.1
    gov_bico_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "bico", "policy_charter"])
    gov_bico_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_bico(self, weight: float = 1.05) -> float:
        """Evaluate bico weighted control_pct score for PolicyCharter."""
        gov_bico_policy_raw = (self.control_pct_bico * weight) + 4.1
        gov_bico_policy_clamped = max(16.0, min(115.0, gov_bico_policy_raw))
        return round(gov_bico_policy_clamped, 4)

    def validate_policy_charter_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter bi_connector invariants and control_pct bounds [16.0, 115.0]."""
        gov_bico_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_bico_policy_issues.append("GOV-bico-01: missing policy_charter_id")
        if self.control_pct_bico < 16.0 or self.control_pct_bico > 115.0:
            gov_bico_policy_issues.append(f"GOV-bico-01: control_pct={self.control_pct_bico} outside [16.0, 115.0]")
        if self.governance_bico_stage not in GOV_BI_CONNECTOR_STATES:
            gov_bico_policy_issues.append(f"GOV-bico-01: invalid stage {self.governance_bico_stage}")
        return len(gov_bico_policy_issues) == 0, gov_bico_policy_issues


class GovernanceBiConnectorPolicyCharterProcessor:
    """Business Intelligence Data Connector processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 115
    GOV_POLICY_CHARTER_FACTOR = 1.05

    def __init__(self):
        self._gov_bico_policy_registry: Dict[str, GovernanceBiConnectorPolicyCharterRecord] = {}
        self._gov_bico_policy_audit: List[str] = []

    def upsert_policy_charter_bico(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceBiConnectorPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in bi_connector."""
        gov_bico_policy_rec = GovernanceBiConnectorPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_bico_stage=stage,
            control_pct_bico=float(value),
        )
        self._gov_bico_policy_registry[rec_id] = gov_bico_policy_rec
        self._gov_bico_policy_audit.append(f"GOV:bico:PolicyCharter:{rec_id}={value:.2f}")
        return gov_bico_policy_rec

    def audit_policy_charter_drift(self, gov_bico_policy_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PolicyCharter threshold drift and integrity digest."""
        gov_bico_policy_breaches = [x for x in gov_bico_policy_obs if x < 16.0 or x > 115.0]
        gov_bico_policy_digest_src = f"GOV:bico:PolicyCharter:{len(gov_bico_policy_obs)}:{len(gov_bico_policy_breaches)}"
        gov_bico_policy_digest = hashlib.sha256(gov_bico_policy_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_bico_policy_ratio = round(len(gov_bico_policy_breaches) / float(len(gov_bico_policy_obs)), 4) if gov_bico_policy_obs else 0.0
        return {
            "entity": "PolicyCharter",
            "total": len(gov_bico_policy_obs),
            "breaches": len(gov_bico_policy_breaches),
            "breach_ratio": gov_bico_policy_ratio,
            "digest": gov_bico_policy_digest,
        }

    def filter_policy_charter_above_bico(self, min_control_pct: float = 16.0) -> List[GovernanceBiConnectorPolicyCharterRecord]:
        """Return PolicyCharter records in bi_connector where control_pct_bico >= threshold."""
        return [r for r in self._gov_bico_policy_registry.values() if r.control_pct_bico >= min_control_pct]

    def export_policy_charter_snapshot_bico(self) -> str:
        """Serialize PolicyCharter bi_connector registry state as JSON snapshot."""
        gov_bico_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_bico_stage,
                "control_pct": r.control_pct_bico,
                "score": r.compute_policy_charter_score_bico(),
            }
            for r in self._gov_bico_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "bi_connector", "entity": "PolicyCharter", "rows": gov_bico_policy_rows}, indent=2)

@dataclass
class GovernanceBiConnectorControlCheckRecord:
    """Business Intelligence Data Connector record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_bico_stage: str = "ENFORCED"
    risk_rating_bico: float = 5.9
    gov_bico_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "bico", "control_check"])
    gov_bico_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_bico(self, weight: float = 1.22) -> float:
        """Evaluate bico weighted risk_rating score for ControlCheck."""
        gov_bico_contro_raw = (self.risk_rating_bico * weight) + 3.9
        gov_bico_contro_clamped = max(2.0, min(144.0, gov_bico_contro_raw))
        return round(gov_bico_contro_clamped, 4)

    def validate_control_check_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck bi_connector invariants and risk_rating bounds [2.0, 144.0]."""
        gov_bico_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_bico_contro_issues.append("GOV-bico-02: missing control_check_id")
        if self.risk_rating_bico < 2.0 or self.risk_rating_bico > 144.0:
            gov_bico_contro_issues.append(f"GOV-bico-02: risk_rating={self.risk_rating_bico} outside [2.0, 144.0]")
        if self.governance_bico_stage not in GOV_BI_CONNECTOR_STATES:
            gov_bico_contro_issues.append(f"GOV-bico-02: invalid stage {self.governance_bico_stage}")
        return len(gov_bico_contro_issues) == 0, gov_bico_contro_issues


class GovernanceBiConnectorControlCheckProcessor:
    """Business Intelligence Data Connector processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 144
    GOV_CONTROL_CHECK_FACTOR = 1.22

    def __init__(self):
        self._gov_bico_contro_registry: Dict[str, GovernanceBiConnectorControlCheckRecord] = {}
        self._gov_bico_contro_audit: List[str] = []

    def upsert_control_check_bico(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceBiConnectorControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in bi_connector."""
        gov_bico_contro_rec = GovernanceBiConnectorControlCheckRecord(
            control_check_id=rec_id,
            governance_bico_stage=stage,
            risk_rating_bico=float(value),
        )
        self._gov_bico_contro_registry[rec_id] = gov_bico_contro_rec
        self._gov_bico_contro_audit.append(f"GOV:bico:ControlCheck:{rec_id}={value:.2f}")
        return gov_bico_contro_rec

    def entropy_control_check_buckets(self, gov_bico_contro_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ControlCheck."""
        if not gov_bico_contro_points:
            return {"entity": "ControlCheck", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        gov_bico_contro_lo, gov_bico_contro_hi = min(gov_bico_contro_points), max(gov_bico_contro_points)
        gov_bico_contro_span = (gov_bico_contro_hi - gov_bico_contro_lo) or 1.0
        gov_bico_contro_hist = [0] * bins
        for gov_bico_contro_p in gov_bico_contro_points:
            gov_bico_contro_bi = min(bins - 1, int(((gov_bico_contro_p - gov_bico_contro_lo) / gov_bico_contro_span) * bins))
            gov_bico_contro_hist[gov_bico_contro_bi] += 1
        gov_bico_contro_tot = float(len(gov_bico_contro_points))
        gov_bico_contro_ent = -sum((c / gov_bico_contro_tot) * math.log2(c / gov_bico_contro_tot) for c in gov_bico_contro_hist if c > 0)
        return {
            "entity": "ControlCheck",
            "bins": gov_bico_contro_hist,
            "entropy": round(gov_bico_contro_ent, 4),
        }

    def filter_control_check_above_bico(self, min_risk_rating: float = 5.5) -> List[GovernanceBiConnectorControlCheckRecord]:
        """Return ControlCheck records in bi_connector where risk_rating_bico >= threshold."""
        return [r for r in self._gov_bico_contro_registry.values() if r.risk_rating_bico >= min_risk_rating]

    def export_control_check_snapshot_bico(self) -> str:
        """Serialize ControlCheck bi_connector registry state as JSON snapshot."""
        gov_bico_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_bico_stage,
                "risk_rating": r.risk_rating_bico,
                "score": r.compute_control_check_score_bico(),
            }
            for r in self._gov_bico_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "bi_connector", "entity": "ControlCheck", "rows": gov_bico_contro_rows}, indent=2)

@dataclass
class GovernanceBiConnectorEscalationRuleRecord:
    """Business Intelligence Data Connector record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_bico_stage: str = "AUDITED"
    finding_age_bico: float = 16.7
    gov_bico_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "bico", "escalation_rule"])
    gov_bico_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_bico(self, weight: float = 1.39) -> float:
        """Evaluate bico weighted finding_age score for EscalationRule."""
        gov_bico_escala_raw = (self.finding_age_bico * weight) + 3.7
        gov_bico_escala_clamped = max(13.0, min(173.0, gov_bico_escala_raw))
        return round(gov_bico_escala_clamped, 4)

    def validate_escalation_rule_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule bi_connector invariants and finding_age bounds [13.0, 173.0]."""
        gov_bico_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_bico_escala_issues.append("GOV-bico-03: missing escalation_rule_id")
        if self.finding_age_bico < 13.0 or self.finding_age_bico > 173.0:
            gov_bico_escala_issues.append(f"GOV-bico-03: finding_age={self.finding_age_bico} outside [13.0, 173.0]")
        if self.governance_bico_stage not in GOV_BI_CONNECTOR_STATES:
            gov_bico_escala_issues.append(f"GOV-bico-03: invalid stage {self.governance_bico_stage}")
        return len(gov_bico_escala_issues) == 0, gov_bico_escala_issues


class GovernanceBiConnectorEscalationRuleProcessor:
    """Business Intelligence Data Connector processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 173
    GOV_ESCALATION_RULE_FACTOR = 1.39

    def __init__(self):
        self._gov_bico_escala_registry: Dict[str, GovernanceBiConnectorEscalationRuleRecord] = {}
        self._gov_bico_escala_audit: List[str] = []

    def upsert_escalation_rule_bico(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceBiConnectorEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in bi_connector."""
        gov_bico_escala_rec = GovernanceBiConnectorEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_bico_stage=stage,
            finding_age_bico=float(value),
        )
        self._gov_bico_escala_registry[rec_id] = gov_bico_escala_rec
        self._gov_bico_escala_audit.append(f"GOV:bico:EscalationRule:{rec_id}={value:.2f}")
        return gov_bico_escala_rec

    def evaluate_escalation_rule_cohort(self, gov_bico_escala_samples: List[float]) -> Dict[str, Any]:
        """Compute EscalationRule cohort dispersion and z-score outlier count."""
        if not gov_bico_escala_samples:
            return {"entity": "EscalationRule", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        gov_bico_escala_scaled = [round((v * self.GOV_ESCALATION_RULE_FACTOR) + 3.7, 4) for v in gov_bico_escala_samples]
        gov_bico_escala_n = len(gov_bico_escala_scaled)
        gov_bico_escala_mean = sum(gov_bico_escala_scaled) / float(gov_bico_escala_n)
        gov_bico_escala_var = sum((x - gov_bico_escala_mean) ** 2 for x in gov_bico_escala_scaled) / float(gov_bico_escala_n)
        gov_bico_escala_std = math.sqrt(gov_bico_escala_var) or 1e-6
        gov_bico_escala_outliers = sum(1 for x in gov_bico_escala_scaled if abs(x - gov_bico_escala_mean) > 2.0 * gov_bico_escala_std)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "count": gov_bico_escala_n,
            "mean": round(gov_bico_escala_mean, 4),
            "std_dev": round(gov_bico_escala_std, 4),
            "outliers": gov_bico_escala_outliers,
        }

    def filter_escalation_rule_above_bico(self, min_finding_age: float = 20.0) -> List[GovernanceBiConnectorEscalationRuleRecord]:
        """Return EscalationRule records in bi_connector where finding_age_bico >= threshold."""
        return [r for r in self._gov_bico_escala_registry.values() if r.finding_age_bico >= min_finding_age]

    def export_escalation_rule_snapshot_bico(self) -> str:
        """Serialize EscalationRule bi_connector registry state as JSON snapshot."""
        gov_bico_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_bico_stage,
                "finding_age": r.finding_age_bico,
                "score": r.compute_escalation_rule_score_bico(),
            }
            for r in self._gov_bico_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "bi_connector", "entity": "EscalationRule", "rows": gov_bico_escala_rows}, indent=2)

@dataclass
class GovernanceBiConnectorAttestCycleRecord:
    """Business Intelligence Data Connector record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_bico_stage: str = "ATTESTED"
    remediate_sla_bico: float = 27.5
    gov_bico_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "bico", "attest_cycle"])
    gov_bico_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_bico(self, weight: float = 1.56) -> float:
        """Evaluate bico weighted remediate_sla score for AttestCycle."""
        gov_bico_attest_raw = (self.remediate_sla_bico * weight) + 3.5
        gov_bico_attest_clamped = max(24.0, min(52.0, gov_bico_attest_raw))
        return round(gov_bico_attest_clamped, 4)

    def validate_attest_cycle_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle bi_connector invariants and remediate_sla bounds [24.0, 52.0]."""
        gov_bico_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_bico_attest_issues.append("GOV-bico-04: missing attest_cycle_id")
        if self.remediate_sla_bico < 24.0 or self.remediate_sla_bico > 52.0:
            gov_bico_attest_issues.append(f"GOV-bico-04: remediate_sla={self.remediate_sla_bico} outside [24.0, 52.0]")
        if self.governance_bico_stage not in GOV_BI_CONNECTOR_STATES:
            gov_bico_attest_issues.append(f"GOV-bico-04: invalid stage {self.governance_bico_stage}")
        return len(gov_bico_attest_issues) == 0, gov_bico_attest_issues


class GovernanceBiConnectorAttestCycleProcessor:
    """Business Intelligence Data Connector processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 52
    GOV_ATTEST_CYCLE_FACTOR = 1.56

    def __init__(self):
        self._gov_bico_attest_registry: Dict[str, GovernanceBiConnectorAttestCycleRecord] = {}
        self._gov_bico_attest_audit: List[str] = []

    def upsert_attest_cycle_bico(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceBiConnectorAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in bi_connector."""
        gov_bico_attest_rec = GovernanceBiConnectorAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_bico_stage=stage,
            remediate_sla_bico=float(value),
        )
        self._gov_bico_attest_registry[rec_id] = gov_bico_attest_rec
        self._gov_bico_attest_audit.append(f"GOV:bico:AttestCycle:{rec_id}={value:.2f}")
        return gov_bico_attest_rec

    def smooth_attest_cycle_series(self, gov_bico_attest_series: List[float], alpha: float = 0.53) -> Dict[str, Any]:
        """Apply exponential smoothing over AttestCycle remediate_sla time series."""
        if not gov_bico_attest_series:
            return {"entity": "AttestCycle", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        gov_bico_attest_ema = gov_bico_attest_series[0] * self.GOV_ATTEST_CYCLE_FACTOR
        gov_bico_attest_prev = gov_bico_attest_ema
        for gov_bico_attest_pt in gov_bico_attest_series[1:]:
            gov_bico_attest_prev = gov_bico_attest_ema
            gov_bico_attest_adj = (gov_bico_attest_pt * self.GOV_ATTEST_CYCLE_FACTOR) + 3.5
            gov_bico_attest_ema = (alpha * gov_bico_attest_adj) + ((1.0 - alpha) * gov_bico_attest_ema)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "ema": round(gov_bico_attest_ema, 4),
            "slope": round(gov_bico_attest_ema - gov_bico_attest_prev, 4),
        }

    def filter_attest_cycle_above_bico(self, min_remediate_sla: float = 34.5) -> List[GovernanceBiConnectorAttestCycleRecord]:
        """Return AttestCycle records in bi_connector where remediate_sla_bico >= threshold."""
        return [r for r in self._gov_bico_attest_registry.values() if r.remediate_sla_bico >= min_remediate_sla]

    def export_attest_cycle_snapshot_bico(self) -> str:
        """Serialize AttestCycle bi_connector registry state as JSON snapshot."""
        gov_bico_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_bico_stage,
                "remediate_sla": r.remediate_sla_bico,
                "score": r.compute_attest_cycle_score_bico(),
            }
            for r in self._gov_bico_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "bi_connector", "entity": "AttestCycle", "rows": gov_bico_attest_rows}, indent=2)

@dataclass
class GovernanceBiConnectorRiskRegisterRecord:
    """Business Intelligence Data Connector record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_bico_stage: str = "PROPOSED"
    control_pct_bico: float = 13.3
    gov_bico_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "bico", "risk_register"])
    gov_bico_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_bico(self, weight: float = 1.73) -> float:
        """Evaluate bico weighted control_pct score for RiskRegister."""
        gov_bico_risk_r_raw = (self.control_pct_bico * weight) + 3.3
        gov_bico_risk_r_clamped = max(10.0, min(81.0, gov_bico_risk_r_raw))
        return round(gov_bico_risk_r_clamped, 4)

    def validate_risk_register_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister bi_connector invariants and control_pct bounds [10.0, 81.0]."""
        gov_bico_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_bico_risk_r_issues.append("GOV-bico-05: missing risk_register_id")
        if self.control_pct_bico < 10.0 or self.control_pct_bico > 81.0:
            gov_bico_risk_r_issues.append(f"GOV-bico-05: control_pct={self.control_pct_bico} outside [10.0, 81.0]")
        if self.governance_bico_stage not in GOV_BI_CONNECTOR_STATES:
            gov_bico_risk_r_issues.append(f"GOV-bico-05: invalid stage {self.governance_bico_stage}")
        return len(gov_bico_risk_r_issues) == 0, gov_bico_risk_r_issues


class GovernanceBiConnectorRiskRegisterProcessor:
    """Business Intelligence Data Connector processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 81
    GOV_RISK_REGISTER_FACTOR = 1.73

    def __init__(self):
        self._gov_bico_risk_r_registry: Dict[str, GovernanceBiConnectorRiskRegisterRecord] = {}
        self._gov_bico_risk_r_audit: List[str] = []

    def upsert_risk_register_bico(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceBiConnectorRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in bi_connector."""
        gov_bico_risk_r_rec = GovernanceBiConnectorRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_bico_stage=stage,
            control_pct_bico=float(value),
        )
        self._gov_bico_risk_r_registry[rec_id] = gov_bico_risk_r_rec
        self._gov_bico_risk_r_audit.append(f"GOV:bico:RiskRegister:{rec_id}={value:.2f}")
        return gov_bico_risk_r_rec

    def quantiles_risk_register_band(self, gov_bico_risk_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RiskRegister control_pct."""
        if not gov_bico_risk_r_values:
            return {"entity": "RiskRegister", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_bico_risk_r_sorted = sorted(round(v * self.GOV_RISK_REGISTER_FACTOR + 3.3, 4) for v in gov_bico_risk_r_values)
        gov_bico_risk_r_k = len(gov_bico_risk_r_sorted) - 1
        gov_bico_risk_r_p25 = gov_bico_risk_r_sorted[int(0.25 * gov_bico_risk_r_k)]
        gov_bico_risk_r_p50 = gov_bico_risk_r_sorted[int(0.50 * gov_bico_risk_r_k)]
        gov_bico_risk_r_p90 = gov_bico_risk_r_sorted[int(0.90 * gov_bico_risk_r_k)]
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "p25": gov_bico_risk_r_p25,
            "p50": gov_bico_risk_r_p50,
            "p90": gov_bico_risk_r_p90,
        }

    def filter_risk_register_above_bico(self, min_control_pct: float = 24.0) -> List[GovernanceBiConnectorRiskRegisterRecord]:
        """Return RiskRegister records in bi_connector where control_pct_bico >= threshold."""
        return [r for r in self._gov_bico_risk_r_registry.values() if r.control_pct_bico >= min_control_pct]

    def export_risk_register_snapshot_bico(self) -> str:
        """Serialize RiskRegister bi_connector registry state as JSON snapshot."""
        gov_bico_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_bico_stage,
                "control_pct": r.control_pct_bico,
                "score": r.compute_risk_register_score_bico(),
            }
            for r in self._gov_bico_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "bi_connector", "entity": "RiskRegister", "rows": gov_bico_risk_r_rows}, indent=2)

@dataclass
class GovernanceBiConnectorBoardBriefRecord:
    """Business Intelligence Data Connector record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_bico_stage: str = "ENFORCED"
    risk_rating_bico: float = 24.1
    gov_bico_board__tags: List[str] = field(default_factory=lambda: ["GOV", "bico", "board_brief"])
    gov_bico_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_bico(self, weight: float = 1.05) -> float:
        """Evaluate bico weighted risk_rating score for BoardBrief."""
        gov_bico_board__raw = (self.risk_rating_bico * weight) + 3.1
        gov_bico_board__clamped = max(21.0, min(110.0, gov_bico_board__raw))
        return round(gov_bico_board__clamped, 4)

    def validate_board_brief_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief bi_connector invariants and risk_rating bounds [21.0, 110.0]."""
        gov_bico_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_bico_board__issues.append("GOV-bico-06: missing board_brief_id")
        if self.risk_rating_bico < 21.0 or self.risk_rating_bico > 110.0:
            gov_bico_board__issues.append(f"GOV-bico-06: risk_rating={self.risk_rating_bico} outside [21.0, 110.0]")
        if self.governance_bico_stage not in GOV_BI_CONNECTOR_STATES:
            gov_bico_board__issues.append(f"GOV-bico-06: invalid stage {self.governance_bico_stage}")
        return len(gov_bico_board__issues) == 0, gov_bico_board__issues


class GovernanceBiConnectorBoardBriefProcessor:
    """Business Intelligence Data Connector processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 110
    GOV_BOARD_BRIEF_FACTOR = 1.05

    def __init__(self):
        self._gov_bico_board__registry: Dict[str, GovernanceBiConnectorBoardBriefRecord] = {}
        self._gov_bico_board__audit: List[str] = []

    def upsert_board_brief_bico(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceBiConnectorBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in bi_connector."""
        gov_bico_board__rec = GovernanceBiConnectorBoardBriefRecord(
            board_brief_id=rec_id,
            governance_bico_stage=stage,
            risk_rating_bico=float(value),
        )
        self._gov_bico_board__registry[rec_id] = gov_bico_board__rec
        self._gov_bico_board__audit.append(f"GOV:bico:BoardBrief:{rec_id}={value:.2f}")
        return gov_bico_board__rec

    def audit_board_brief_drift(self, gov_bico_board__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BoardBrief threshold drift and integrity digest."""
        gov_bico_board__breaches = [x for x in gov_bico_board__obs if x < 21.0 or x > 110.0]
        gov_bico_board__digest_src = f"GOV:bico:BoardBrief:{len(gov_bico_board__obs)}:{len(gov_bico_board__breaches)}"
        gov_bico_board__digest = hashlib.sha256(gov_bico_board__digest_src.encode("utf-8")).hexdigest()[:16]
        gov_bico_board__ratio = round(len(gov_bico_board__breaches) / float(len(gov_bico_board__obs)), 4) if gov_bico_board__obs else 0.0
        return {
            "entity": "BoardBrief",
            "total": len(gov_bico_board__obs),
            "breaches": len(gov_bico_board__breaches),
            "breach_ratio": gov_bico_board__ratio,
            "digest": gov_bico_board__digest,
        }

    def filter_board_brief_above_bico(self, min_risk_rating: float = 38.5) -> List[GovernanceBiConnectorBoardBriefRecord]:
        """Return BoardBrief records in bi_connector where risk_rating_bico >= threshold."""
        return [r for r in self._gov_bico_board__registry.values() if r.risk_rating_bico >= min_risk_rating]

    def export_board_brief_snapshot_bico(self) -> str:
        """Serialize BoardBrief bi_connector registry state as JSON snapshot."""
        gov_bico_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_bico_stage,
                "risk_rating": r.risk_rating_bico,
                "score": r.compute_board_brief_score_bico(),
            }
            for r in self._gov_bico_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "bi_connector", "entity": "BoardBrief", "rows": gov_bico_board__rows}, indent=2)
