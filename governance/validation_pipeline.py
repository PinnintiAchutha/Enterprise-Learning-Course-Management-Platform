"""Enterprise LMS Governance: Business Invariant Validator.

Domain Code: GOV | Module: governance.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_VALIDATION_PIPELINE_VERSION = "2.6.7"
GOV_VALIDATION_PIPELINE_SEED = 417
GOV_VALIDATION_PIPELINE_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_VALIDATION_PIPELINE_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceValidationPipelineDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.42
    risk_rating: float = 2.35
    finding_age: float = 67.0
    remediate_sla: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_validation_pipeline_417"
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

class GovernanceValidationPipelineService:
    """Specialized Business Invariant Validator controller for Governance (GOV)."""

    def __init__(self, capacity: int = 117):
        self.capacity = capacity
        self._governance_validation_pipeline_items: Dict[str, GovernanceValidationPipelineDescriptor] = {}
        self._governance_validation_pipeline_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceValidationPipelineDescriptor) -> GovernanceValidationPipelineDescriptor:
        """Register PolicyCharter descriptor inside Governance validation_pipeline."""
        uid = item.governance_uid
        self._governance_validation_pipeline_items[uid] = item
        self._governance_validation_pipeline_events.append(f"GOV:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_validation_pipeline_items.values())
        if not items:
            return {"domain": "governance", "archetype": "validation_pipeline", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "validation_pipeline",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceValidationPipelinePolicyCharterRecord:
    """Business Invariant Validator record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_vapi_stage: str = "PROPOSED"
    control_pct_vapi: float = 20.9
    gov_vapi_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "vapi", "policy_charter"])
    gov_vapi_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_vapi(self, weight: float = 1.77) -> float:
        """Evaluate vapi weighted control_pct score for PolicyCharter."""
        gov_vapi_policy_raw = (self.control_pct_vapi * weight) + 2.9
        gov_vapi_policy_clamped = max(18.0, min(167.0, gov_vapi_policy_raw))
        return round(gov_vapi_policy_clamped, 4)

    def validate_policy_charter_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter validation_pipeline invariants and control_pct bounds [18.0, 167.0]."""
        gov_vapi_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_vapi_policy_issues.append("GOV-vapi-01: missing policy_charter_id")
        if self.control_pct_vapi < 18.0 or self.control_pct_vapi > 167.0:
            gov_vapi_policy_issues.append(f"GOV-vapi-01: control_pct={self.control_pct_vapi} outside [18.0, 167.0]")
        if self.governance_vapi_stage not in GOV_VALIDATION_PIPELINE_STATES:
            gov_vapi_policy_issues.append(f"GOV-vapi-01: invalid stage {self.governance_vapi_stage}")
        return len(gov_vapi_policy_issues) == 0, gov_vapi_policy_issues


class GovernanceValidationPipelinePolicyCharterProcessor:
    """Business Invariant Validator processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 167
    GOV_POLICY_CHARTER_FACTOR = 1.77

    def __init__(self):
        self._gov_vapi_policy_registry: Dict[str, GovernanceValidationPipelinePolicyCharterRecord] = {}
        self._gov_vapi_policy_audit: List[str] = []

    def upsert_policy_charter_vapi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceValidationPipelinePolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in validation_pipeline."""
        gov_vapi_policy_rec = GovernanceValidationPipelinePolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_vapi_stage=stage,
            control_pct_vapi=float(value),
        )
        self._gov_vapi_policy_registry[rec_id] = gov_vapi_policy_rec
        self._gov_vapi_policy_audit.append(f"GOV:vapi:PolicyCharter:{rec_id}={value:.2f}")
        return gov_vapi_policy_rec

    def entropy_policy_charter_buckets(self, gov_vapi_policy_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PolicyCharter."""
        if not gov_vapi_policy_points:
            return {"entity": "PolicyCharter", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        gov_vapi_policy_lo, gov_vapi_policy_hi = min(gov_vapi_policy_points), max(gov_vapi_policy_points)
        gov_vapi_policy_span = (gov_vapi_policy_hi - gov_vapi_policy_lo) or 1.0
        gov_vapi_policy_hist = [0] * bins
        for gov_vapi_policy_p in gov_vapi_policy_points:
            gov_vapi_policy_bi = min(bins - 1, int(((gov_vapi_policy_p - gov_vapi_policy_lo) / gov_vapi_policy_span) * bins))
            gov_vapi_policy_hist[gov_vapi_policy_bi] += 1
        gov_vapi_policy_tot = float(len(gov_vapi_policy_points))
        gov_vapi_policy_ent = -sum((c / gov_vapi_policy_tot) * math.log2(c / gov_vapi_policy_tot) for c in gov_vapi_policy_hist if c > 0)
        return {
            "entity": "PolicyCharter",
            "bins": gov_vapi_policy_hist,
            "entropy": round(gov_vapi_policy_ent, 4),
        }

    def filter_policy_charter_above_vapi(self, min_control_pct: float = 18.0) -> List[GovernanceValidationPipelinePolicyCharterRecord]:
        """Return PolicyCharter records in validation_pipeline where control_pct_vapi >= threshold."""
        return [r for r in self._gov_vapi_policy_registry.values() if r.control_pct_vapi >= min_control_pct]

    def export_policy_charter_snapshot_vapi(self) -> str:
        """Serialize PolicyCharter validation_pipeline registry state as JSON snapshot."""
        gov_vapi_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_vapi_stage,
                "control_pct": r.control_pct_vapi,
                "score": r.compute_policy_charter_score_vapi(),
            }
            for r in self._gov_vapi_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "validation_pipeline", "entity": "PolicyCharter", "rows": gov_vapi_policy_rows}, indent=2)

@dataclass
class GovernanceValidationPipelineControlCheckRecord:
    """Business Invariant Validator record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_vapi_stage: str = "ENFORCED"
    risk_rating_vapi: float = 6.3
    gov_vapi_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "vapi", "control_check"])
    gov_vapi_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_vapi(self, weight: float = 1.09) -> float:
        """Evaluate vapi weighted risk_rating score for ControlCheck."""
        gov_vapi_contro_raw = (self.risk_rating_vapi * weight) + 2.3
        gov_vapi_contro_clamped = max(4.0, min(196.0, gov_vapi_contro_raw))
        return round(gov_vapi_contro_clamped, 4)

    def validate_control_check_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck validation_pipeline invariants and risk_rating bounds [4.0, 196.0]."""
        gov_vapi_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_vapi_contro_issues.append("GOV-vapi-02: missing control_check_id")
        if self.risk_rating_vapi < 4.0 or self.risk_rating_vapi > 196.0:
            gov_vapi_contro_issues.append(f"GOV-vapi-02: risk_rating={self.risk_rating_vapi} outside [4.0, 196.0]")
        if self.governance_vapi_stage not in GOV_VALIDATION_PIPELINE_STATES:
            gov_vapi_contro_issues.append(f"GOV-vapi-02: invalid stage {self.governance_vapi_stage}")
        return len(gov_vapi_contro_issues) == 0, gov_vapi_contro_issues


class GovernanceValidationPipelineControlCheckProcessor:
    """Business Invariant Validator processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 196
    GOV_CONTROL_CHECK_FACTOR = 1.09

    def __init__(self):
        self._gov_vapi_contro_registry: Dict[str, GovernanceValidationPipelineControlCheckRecord] = {}
        self._gov_vapi_contro_audit: List[str] = []

    def upsert_control_check_vapi(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceValidationPipelineControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in validation_pipeline."""
        gov_vapi_contro_rec = GovernanceValidationPipelineControlCheckRecord(
            control_check_id=rec_id,
            governance_vapi_stage=stage,
            risk_rating_vapi=float(value),
        )
        self._gov_vapi_contro_registry[rec_id] = gov_vapi_contro_rec
        self._gov_vapi_contro_audit.append(f"GOV:vapi:ControlCheck:{rec_id}={value:.2f}")
        return gov_vapi_contro_rec

    def evaluate_control_check_cohort(self, gov_vapi_contro_samples: List[float]) -> Dict[str, Any]:
        """Compute ControlCheck cohort dispersion and z-score outlier count."""
        if not gov_vapi_contro_samples:
            return {"entity": "ControlCheck", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        gov_vapi_contro_scaled = [round((v * self.GOV_CONTROL_CHECK_FACTOR) + 2.3, 4) for v in gov_vapi_contro_samples]
        gov_vapi_contro_n = len(gov_vapi_contro_scaled)
        gov_vapi_contro_mean = sum(gov_vapi_contro_scaled) / float(gov_vapi_contro_n)
        gov_vapi_contro_var = sum((x - gov_vapi_contro_mean) ** 2 for x in gov_vapi_contro_scaled) / float(gov_vapi_contro_n)
        gov_vapi_contro_std = math.sqrt(gov_vapi_contro_var) or 1e-6
        gov_vapi_contro_outliers = sum(1 for x in gov_vapi_contro_scaled if abs(x - gov_vapi_contro_mean) > 2.0 * gov_vapi_contro_std)
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "count": gov_vapi_contro_n,
            "mean": round(gov_vapi_contro_mean, 4),
            "std_dev": round(gov_vapi_contro_std, 4),
            "outliers": gov_vapi_contro_outliers,
        }

    def filter_control_check_above_vapi(self, min_risk_rating: float = 7.5) -> List[GovernanceValidationPipelineControlCheckRecord]:
        """Return ControlCheck records in validation_pipeline where risk_rating_vapi >= threshold."""
        return [r for r in self._gov_vapi_contro_registry.values() if r.risk_rating_vapi >= min_risk_rating]

    def export_control_check_snapshot_vapi(self) -> str:
        """Serialize ControlCheck validation_pipeline registry state as JSON snapshot."""
        gov_vapi_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_vapi_stage,
                "risk_rating": r.risk_rating_vapi,
                "score": r.compute_control_check_score_vapi(),
            }
            for r in self._gov_vapi_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "validation_pipeline", "entity": "ControlCheck", "rows": gov_vapi_contro_rows}, indent=2)

@dataclass
class GovernanceValidationPipelineEscalationRuleRecord:
    """Business Invariant Validator record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_vapi_stage: str = "AUDITED"
    finding_age_vapi: float = 16.7
    gov_vapi_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "vapi", "escalation_rule"])
    gov_vapi_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_vapi(self, weight: float = 1.26) -> float:
        """Evaluate vapi weighted finding_age score for EscalationRule."""
        gov_vapi_escala_raw = (self.finding_age_vapi * weight) + 1.7
        gov_vapi_escala_clamped = max(15.0, min(75.0, gov_vapi_escala_raw))
        return round(gov_vapi_escala_clamped, 4)

    def validate_escalation_rule_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule validation_pipeline invariants and finding_age bounds [15.0, 75.0]."""
        gov_vapi_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_vapi_escala_issues.append("GOV-vapi-03: missing escalation_rule_id")
        if self.finding_age_vapi < 15.0 or self.finding_age_vapi > 75.0:
            gov_vapi_escala_issues.append(f"GOV-vapi-03: finding_age={self.finding_age_vapi} outside [15.0, 75.0]")
        if self.governance_vapi_stage not in GOV_VALIDATION_PIPELINE_STATES:
            gov_vapi_escala_issues.append(f"GOV-vapi-03: invalid stage {self.governance_vapi_stage}")
        return len(gov_vapi_escala_issues) == 0, gov_vapi_escala_issues


class GovernanceValidationPipelineEscalationRuleProcessor:
    """Business Invariant Validator processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 75
    GOV_ESCALATION_RULE_FACTOR = 1.26

    def __init__(self):
        self._gov_vapi_escala_registry: Dict[str, GovernanceValidationPipelineEscalationRuleRecord] = {}
        self._gov_vapi_escala_audit: List[str] = []

    def upsert_escalation_rule_vapi(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceValidationPipelineEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in validation_pipeline."""
        gov_vapi_escala_rec = GovernanceValidationPipelineEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_vapi_stage=stage,
            finding_age_vapi=float(value),
        )
        self._gov_vapi_escala_registry[rec_id] = gov_vapi_escala_rec
        self._gov_vapi_escala_audit.append(f"GOV:vapi:EscalationRule:{rec_id}={value:.2f}")
        return gov_vapi_escala_rec

    def smooth_escalation_rule_series(self, gov_vapi_escala_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over EscalationRule finding_age time series."""
        if not gov_vapi_escala_series:
            return {"entity": "EscalationRule", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        gov_vapi_escala_ema = gov_vapi_escala_series[0] * self.GOV_ESCALATION_RULE_FACTOR
        gov_vapi_escala_prev = gov_vapi_escala_ema
        for gov_vapi_escala_pt in gov_vapi_escala_series[1:]:
            gov_vapi_escala_prev = gov_vapi_escala_ema
            gov_vapi_escala_adj = (gov_vapi_escala_pt * self.GOV_ESCALATION_RULE_FACTOR) + 1.7
            gov_vapi_escala_ema = (alpha * gov_vapi_escala_adj) + ((1.0 - alpha) * gov_vapi_escala_ema)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "ema": round(gov_vapi_escala_ema, 4),
            "slope": round(gov_vapi_escala_ema - gov_vapi_escala_prev, 4),
        }

    def filter_escalation_rule_above_vapi(self, min_finding_age: float = 22.0) -> List[GovernanceValidationPipelineEscalationRuleRecord]:
        """Return EscalationRule records in validation_pipeline where finding_age_vapi >= threshold."""
        return [r for r in self._gov_vapi_escala_registry.values() if r.finding_age_vapi >= min_finding_age]

    def export_escalation_rule_snapshot_vapi(self) -> str:
        """Serialize EscalationRule validation_pipeline registry state as JSON snapshot."""
        gov_vapi_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_vapi_stage,
                "finding_age": r.finding_age_vapi,
                "score": r.compute_escalation_rule_score_vapi(),
            }
            for r in self._gov_vapi_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "validation_pipeline", "entity": "EscalationRule", "rows": gov_vapi_escala_rows}, indent=2)

@dataclass
class GovernanceValidationPipelineAttestCycleRecord:
    """Business Invariant Validator record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_vapi_stage: str = "ATTESTED"
    remediate_sla_vapi: float = 2.1
    gov_vapi_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "vapi", "attest_cycle"])
    gov_vapi_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_vapi(self, weight: float = 1.43) -> float:
        """Evaluate vapi weighted remediate_sla score for AttestCycle."""
        gov_vapi_attest_raw = (self.remediate_sla_vapi * weight) + 1.1
        gov_vapi_attest_clamped = max(1.0, min(104.0, gov_vapi_attest_raw))
        return round(gov_vapi_attest_clamped, 4)

    def validate_attest_cycle_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle validation_pipeline invariants and remediate_sla bounds [1.0, 104.0]."""
        gov_vapi_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_vapi_attest_issues.append("GOV-vapi-04: missing attest_cycle_id")
        if self.remediate_sla_vapi < 1.0 or self.remediate_sla_vapi > 104.0:
            gov_vapi_attest_issues.append(f"GOV-vapi-04: remediate_sla={self.remediate_sla_vapi} outside [1.0, 104.0]")
        if self.governance_vapi_stage not in GOV_VALIDATION_PIPELINE_STATES:
            gov_vapi_attest_issues.append(f"GOV-vapi-04: invalid stage {self.governance_vapi_stage}")
        return len(gov_vapi_attest_issues) == 0, gov_vapi_attest_issues


class GovernanceValidationPipelineAttestCycleProcessor:
    """Business Invariant Validator processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 104
    GOV_ATTEST_CYCLE_FACTOR = 1.43

    def __init__(self):
        self._gov_vapi_attest_registry: Dict[str, GovernanceValidationPipelineAttestCycleRecord] = {}
        self._gov_vapi_attest_audit: List[str] = []

    def upsert_attest_cycle_vapi(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceValidationPipelineAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in validation_pipeline."""
        gov_vapi_attest_rec = GovernanceValidationPipelineAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_vapi_stage=stage,
            remediate_sla_vapi=float(value),
        )
        self._gov_vapi_attest_registry[rec_id] = gov_vapi_attest_rec
        self._gov_vapi_attest_audit.append(f"GOV:vapi:AttestCycle:{rec_id}={value:.2f}")
        return gov_vapi_attest_rec

    def quantiles_attest_cycle_band(self, gov_vapi_attest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AttestCycle remediate_sla."""
        if not gov_vapi_attest_values:
            return {"entity": "AttestCycle", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_vapi_attest_sorted = sorted(round(v * self.GOV_ATTEST_CYCLE_FACTOR + 1.1, 4) for v in gov_vapi_attest_values)
        gov_vapi_attest_k = len(gov_vapi_attest_sorted) - 1
        gov_vapi_attest_p25 = gov_vapi_attest_sorted[int(0.25 * gov_vapi_attest_k)]
        gov_vapi_attest_p50 = gov_vapi_attest_sorted[int(0.50 * gov_vapi_attest_k)]
        gov_vapi_attest_p90 = gov_vapi_attest_sorted[int(0.90 * gov_vapi_attest_k)]
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "p25": gov_vapi_attest_p25,
            "p50": gov_vapi_attest_p50,
            "p90": gov_vapi_attest_p90,
        }

    def filter_attest_cycle_above_vapi(self, min_remediate_sla: float = 11.5) -> List[GovernanceValidationPipelineAttestCycleRecord]:
        """Return AttestCycle records in validation_pipeline where remediate_sla_vapi >= threshold."""
        return [r for r in self._gov_vapi_attest_registry.values() if r.remediate_sla_vapi >= min_remediate_sla]

    def export_attest_cycle_snapshot_vapi(self) -> str:
        """Serialize AttestCycle validation_pipeline registry state as JSON snapshot."""
        gov_vapi_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_vapi_stage,
                "remediate_sla": r.remediate_sla_vapi,
                "score": r.compute_attest_cycle_score_vapi(),
            }
            for r in self._gov_vapi_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "validation_pipeline", "entity": "AttestCycle", "rows": gov_vapi_attest_rows}, indent=2)

@dataclass
class GovernanceValidationPipelineRiskRegisterRecord:
    """Business Invariant Validator record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_vapi_stage: str = "PROPOSED"
    control_pct_vapi: float = 12.5
    gov_vapi_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "vapi", "risk_register"])
    gov_vapi_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_vapi(self, weight: float = 1.6) -> float:
        """Evaluate vapi weighted control_pct score for RiskRegister."""
        gov_vapi_risk_r_raw = (self.control_pct_vapi * weight) + 0.5
        gov_vapi_risk_r_clamped = max(12.0, min(133.0, gov_vapi_risk_r_raw))
        return round(gov_vapi_risk_r_clamped, 4)

    def validate_risk_register_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister validation_pipeline invariants and control_pct bounds [12.0, 133.0]."""
        gov_vapi_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_vapi_risk_r_issues.append("GOV-vapi-05: missing risk_register_id")
        if self.control_pct_vapi < 12.0 or self.control_pct_vapi > 133.0:
            gov_vapi_risk_r_issues.append(f"GOV-vapi-05: control_pct={self.control_pct_vapi} outside [12.0, 133.0]")
        if self.governance_vapi_stage not in GOV_VALIDATION_PIPELINE_STATES:
            gov_vapi_risk_r_issues.append(f"GOV-vapi-05: invalid stage {self.governance_vapi_stage}")
        return len(gov_vapi_risk_r_issues) == 0, gov_vapi_risk_r_issues


class GovernanceValidationPipelineRiskRegisterProcessor:
    """Business Invariant Validator processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 133
    GOV_RISK_REGISTER_FACTOR = 1.6

    def __init__(self):
        self._gov_vapi_risk_r_registry: Dict[str, GovernanceValidationPipelineRiskRegisterRecord] = {}
        self._gov_vapi_risk_r_audit: List[str] = []

    def upsert_risk_register_vapi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceValidationPipelineRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in validation_pipeline."""
        gov_vapi_risk_r_rec = GovernanceValidationPipelineRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_vapi_stage=stage,
            control_pct_vapi=float(value),
        )
        self._gov_vapi_risk_r_registry[rec_id] = gov_vapi_risk_r_rec
        self._gov_vapi_risk_r_audit.append(f"GOV:vapi:RiskRegister:{rec_id}={value:.2f}")
        return gov_vapi_risk_r_rec

    def audit_risk_register_drift(self, gov_vapi_risk_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RiskRegister threshold drift and integrity digest."""
        gov_vapi_risk_r_breaches = [x for x in gov_vapi_risk_r_obs if x < 12.0 or x > 133.0]
        gov_vapi_risk_r_digest_src = f"GOV:vapi:RiskRegister:{len(gov_vapi_risk_r_obs)}:{len(gov_vapi_risk_r_breaches)}"
        gov_vapi_risk_r_digest = hashlib.sha256(gov_vapi_risk_r_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_vapi_risk_r_ratio = round(len(gov_vapi_risk_r_breaches) / float(len(gov_vapi_risk_r_obs)), 4) if gov_vapi_risk_r_obs else 0.0
        return {
            "entity": "RiskRegister",
            "total": len(gov_vapi_risk_r_obs),
            "breaches": len(gov_vapi_risk_r_breaches),
            "breach_ratio": gov_vapi_risk_r_ratio,
            "digest": gov_vapi_risk_r_digest,
        }

    def filter_risk_register_above_vapi(self, min_control_pct: float = 26.0) -> List[GovernanceValidationPipelineRiskRegisterRecord]:
        """Return RiskRegister records in validation_pipeline where control_pct_vapi >= threshold."""
        return [r for r in self._gov_vapi_risk_r_registry.values() if r.control_pct_vapi >= min_control_pct]

    def export_risk_register_snapshot_vapi(self) -> str:
        """Serialize RiskRegister validation_pipeline registry state as JSON snapshot."""
        gov_vapi_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_vapi_stage,
                "control_pct": r.control_pct_vapi,
                "score": r.compute_risk_register_score_vapi(),
            }
            for r in self._gov_vapi_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "validation_pipeline", "entity": "RiskRegister", "rows": gov_vapi_risk_r_rows}, indent=2)

@dataclass
class GovernanceValidationPipelineBoardBriefRecord:
    """Business Invariant Validator record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_vapi_stage: str = "ENFORCED"
    risk_rating_vapi: float = 27.6
    gov_vapi_board__tags: List[str] = field(default_factory=lambda: ["GOV", "vapi", "board_brief"])
    gov_vapi_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_vapi(self, weight: float = 1.77) -> float:
        """Evaluate vapi weighted risk_rating score for BoardBrief."""
        gov_vapi_board__raw = (self.risk_rating_vapi * weight) + 4.6
        gov_vapi_board__clamped = max(23.0, min(162.0, gov_vapi_board__raw))
        return round(gov_vapi_board__clamped, 4)

    def validate_board_brief_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief validation_pipeline invariants and risk_rating bounds [23.0, 162.0]."""
        gov_vapi_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_vapi_board__issues.append("GOV-vapi-06: missing board_brief_id")
        if self.risk_rating_vapi < 23.0 or self.risk_rating_vapi > 162.0:
            gov_vapi_board__issues.append(f"GOV-vapi-06: risk_rating={self.risk_rating_vapi} outside [23.0, 162.0]")
        if self.governance_vapi_stage not in GOV_VALIDATION_PIPELINE_STATES:
            gov_vapi_board__issues.append(f"GOV-vapi-06: invalid stage {self.governance_vapi_stage}")
        return len(gov_vapi_board__issues) == 0, gov_vapi_board__issues


class GovernanceValidationPipelineBoardBriefProcessor:
    """Business Invariant Validator processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 162
    GOV_BOARD_BRIEF_FACTOR = 1.77

    def __init__(self):
        self._gov_vapi_board__registry: Dict[str, GovernanceValidationPipelineBoardBriefRecord] = {}
        self._gov_vapi_board__audit: List[str] = []

    def upsert_board_brief_vapi(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceValidationPipelineBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in validation_pipeline."""
        gov_vapi_board__rec = GovernanceValidationPipelineBoardBriefRecord(
            board_brief_id=rec_id,
            governance_vapi_stage=stage,
            risk_rating_vapi=float(value),
        )
        self._gov_vapi_board__registry[rec_id] = gov_vapi_board__rec
        self._gov_vapi_board__audit.append(f"GOV:vapi:BoardBrief:{rec_id}={value:.2f}")
        return gov_vapi_board__rec

    def entropy_board_brief_buckets(self, gov_vapi_board__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BoardBrief."""
        if not gov_vapi_board__points:
            return {"entity": "BoardBrief", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        gov_vapi_board__lo, gov_vapi_board__hi = min(gov_vapi_board__points), max(gov_vapi_board__points)
        gov_vapi_board__span = (gov_vapi_board__hi - gov_vapi_board__lo) or 1.0
        gov_vapi_board__hist = [0] * bins
        for gov_vapi_board__p in gov_vapi_board__points:
            gov_vapi_board__bi = min(bins - 1, int(((gov_vapi_board__p - gov_vapi_board__lo) / gov_vapi_board__span) * bins))
            gov_vapi_board__hist[gov_vapi_board__bi] += 1
        gov_vapi_board__tot = float(len(gov_vapi_board__points))
        gov_vapi_board__ent = -sum((c / gov_vapi_board__tot) * math.log2(c / gov_vapi_board__tot) for c in gov_vapi_board__hist if c > 0)
        return {
            "entity": "BoardBrief",
            "bins": gov_vapi_board__hist,
            "entropy": round(gov_vapi_board__ent, 4),
        }

    def filter_board_brief_above_vapi(self, min_risk_rating: float = 40.5) -> List[GovernanceValidationPipelineBoardBriefRecord]:
        """Return BoardBrief records in validation_pipeline where risk_rating_vapi >= threshold."""
        return [r for r in self._gov_vapi_board__registry.values() if r.risk_rating_vapi >= min_risk_rating]

    def export_board_brief_snapshot_vapi(self) -> str:
        """Serialize BoardBrief validation_pipeline registry state as JSON snapshot."""
        gov_vapi_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_vapi_stage,
                "risk_rating": r.risk_rating_vapi,
                "score": r.compute_board_brief_score_vapi(),
            }
            for r in self._gov_vapi_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "validation_pipeline", "entity": "BoardBrief", "rows": gov_vapi_board__rows}, indent=2)
