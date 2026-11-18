"""Enterprise LMS Governance: REST API Endpoint Controller.

Domain Code: GOV | Module: governance.rest_controller
Implements request validation, route dispatch, and structured response envelopes for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_REST_CONTROLLER_VERSION = "2.6.2"
GOV_REST_CONTROLLER_SEED = 452
GOV_REST_CONTROLLER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_REST_CONTROLLER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceRestControllerDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.27
    risk_rating: float = 1.1
    finding_age: float = 12.0
    remediate_sla: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_rest_controller_452"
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

class GovernanceRestControllerService:
    """Specialized REST API Endpoint Controller controller for Governance (GOV)."""

    def __init__(self, capacity: int = 152):
        self.capacity = capacity
        self._governance_rest_controller_items: Dict[str, GovernanceRestControllerDescriptor] = {}
        self._governance_rest_controller_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceRestControllerDescriptor) -> GovernanceRestControllerDescriptor:
        """Register PolicyCharter descriptor inside Governance rest_controller."""
        uid = item.governance_uid
        self._governance_rest_controller_items[uid] = item
        self._governance_rest_controller_events.append(f"GOV:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_rest_controller_items.values())
        if not items:
            return {"domain": "governance", "archetype": "rest_controller", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "rest_controller",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceRestControllerPolicyCharterRecord:
    """REST API Endpoint Controller record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_reco_stage: str = "PROPOSED"
    control_pct_reco: float = 7.0
    gov_reco_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "reco", "policy_charter"])
    gov_reco_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_reco(self, weight: float = 1.27) -> float:
        """Evaluate reco weighted control_pct score for PolicyCharter."""
        gov_reco_policy_raw = (self.control_pct_reco * weight) + 4.0
        gov_reco_policy_clamped = max(3.0, min(52.0, gov_reco_policy_raw))
        return round(gov_reco_policy_clamped, 4)

    def validate_policy_charter_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter rest_controller invariants and control_pct bounds [3.0, 52.0]."""
        gov_reco_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_reco_policy_issues.append("GOV-reco-01: missing policy_charter_id")
        if self.control_pct_reco < 3.0 or self.control_pct_reco > 52.0:
            gov_reco_policy_issues.append(f"GOV-reco-01: control_pct={self.control_pct_reco} outside [3.0, 52.0]")
        if self.governance_reco_stage not in GOV_REST_CONTROLLER_STATES:
            gov_reco_policy_issues.append(f"GOV-reco-01: invalid stage {self.governance_reco_stage}")
        return len(gov_reco_policy_issues) == 0, gov_reco_policy_issues


class GovernanceRestControllerPolicyCharterProcessor:
    """REST API Endpoint Controller processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 52
    GOV_POLICY_CHARTER_FACTOR = 1.27

    def __init__(self):
        self._gov_reco_policy_registry: Dict[str, GovernanceRestControllerPolicyCharterRecord] = {}
        self._gov_reco_policy_audit: List[str] = []

    def upsert_policy_charter_reco(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceRestControllerPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in rest_controller."""
        gov_reco_policy_rec = GovernanceRestControllerPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_reco_stage=stage,
            control_pct_reco=float(value),
        )
        self._gov_reco_policy_registry[rec_id] = gov_reco_policy_rec
        self._gov_reco_policy_audit.append(f"GOV:reco:PolicyCharter:{rec_id}={value:.2f}")
        return gov_reco_policy_rec

    def entropy_policy_charter_buckets(self, gov_reco_policy_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PolicyCharter."""
        if not gov_reco_policy_points:
            return {"entity": "PolicyCharter", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        gov_reco_policy_lo, gov_reco_policy_hi = min(gov_reco_policy_points), max(gov_reco_policy_points)
        gov_reco_policy_span = (gov_reco_policy_hi - gov_reco_policy_lo) or 1.0
        gov_reco_policy_hist = [0] * bins
        for gov_reco_policy_p in gov_reco_policy_points:
            gov_reco_policy_bi = min(bins - 1, int(((gov_reco_policy_p - gov_reco_policy_lo) / gov_reco_policy_span) * bins))
            gov_reco_policy_hist[gov_reco_policy_bi] += 1
        gov_reco_policy_tot = float(len(gov_reco_policy_points))
        gov_reco_policy_ent = -sum((c / gov_reco_policy_tot) * math.log2(c / gov_reco_policy_tot) for c in gov_reco_policy_hist if c > 0)
        return {
            "entity": "PolicyCharter",
            "bins": gov_reco_policy_hist,
            "entropy": round(gov_reco_policy_ent, 4),
        }

    def filter_policy_charter_above_reco(self, min_control_pct: float = 3.0) -> List[GovernanceRestControllerPolicyCharterRecord]:
        """Return PolicyCharter records in rest_controller where control_pct_reco >= threshold."""
        return [r for r in self._gov_reco_policy_registry.values() if r.control_pct_reco >= min_control_pct]

    def export_policy_charter_snapshot_reco(self) -> str:
        """Serialize PolicyCharter rest_controller registry state as JSON snapshot."""
        gov_reco_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_reco_stage,
                "control_pct": r.control_pct_reco,
                "score": r.compute_policy_charter_score_reco(),
            }
            for r in self._gov_reco_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "rest_controller", "entity": "PolicyCharter", "rows": gov_reco_policy_rows}, indent=2)

@dataclass
class GovernanceRestControllerControlCheckRecord:
    """REST API Endpoint Controller record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_reco_stage: str = "ENFORCED"
    risk_rating_reco: float = 16.2
    gov_reco_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "reco", "control_check"])
    gov_reco_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_reco(self, weight: float = 1.44) -> float:
        """Evaluate reco weighted risk_rating score for ControlCheck."""
        gov_reco_contro_raw = (self.risk_rating_reco * weight) + 2.2
        gov_reco_contro_clamped = max(14.0, min(81.0, gov_reco_contro_raw))
        return round(gov_reco_contro_clamped, 4)

    def validate_control_check_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck rest_controller invariants and risk_rating bounds [14.0, 81.0]."""
        gov_reco_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_reco_contro_issues.append("GOV-reco-02: missing control_check_id")
        if self.risk_rating_reco < 14.0 or self.risk_rating_reco > 81.0:
            gov_reco_contro_issues.append(f"GOV-reco-02: risk_rating={self.risk_rating_reco} outside [14.0, 81.0]")
        if self.governance_reco_stage not in GOV_REST_CONTROLLER_STATES:
            gov_reco_contro_issues.append(f"GOV-reco-02: invalid stage {self.governance_reco_stage}")
        return len(gov_reco_contro_issues) == 0, gov_reco_contro_issues


class GovernanceRestControllerControlCheckProcessor:
    """REST API Endpoint Controller processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 81
    GOV_CONTROL_CHECK_FACTOR = 1.44

    def __init__(self):
        self._gov_reco_contro_registry: Dict[str, GovernanceRestControllerControlCheckRecord] = {}
        self._gov_reco_contro_audit: List[str] = []

    def upsert_control_check_reco(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceRestControllerControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in rest_controller."""
        gov_reco_contro_rec = GovernanceRestControllerControlCheckRecord(
            control_check_id=rec_id,
            governance_reco_stage=stage,
            risk_rating_reco=float(value),
        )
        self._gov_reco_contro_registry[rec_id] = gov_reco_contro_rec
        self._gov_reco_contro_audit.append(f"GOV:reco:ControlCheck:{rec_id}={value:.2f}")
        return gov_reco_contro_rec

    def evaluate_control_check_cohort(self, gov_reco_contro_samples: List[float]) -> Dict[str, Any]:
        """Compute ControlCheck cohort dispersion and z-score outlier count."""
        if not gov_reco_contro_samples:
            return {"entity": "ControlCheck", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        gov_reco_contro_scaled = [round((v * self.GOV_CONTROL_CHECK_FACTOR) + 2.2, 4) for v in gov_reco_contro_samples]
        gov_reco_contro_n = len(gov_reco_contro_scaled)
        gov_reco_contro_mean = sum(gov_reco_contro_scaled) / float(gov_reco_contro_n)
        gov_reco_contro_var = sum((x - gov_reco_contro_mean) ** 2 for x in gov_reco_contro_scaled) / float(gov_reco_contro_n)
        gov_reco_contro_std = math.sqrt(gov_reco_contro_var) or 1e-6
        gov_reco_contro_outliers = sum(1 for x in gov_reco_contro_scaled if abs(x - gov_reco_contro_mean) > 2.0 * gov_reco_contro_std)
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "count": gov_reco_contro_n,
            "mean": round(gov_reco_contro_mean, 4),
            "std_dev": round(gov_reco_contro_std, 4),
            "outliers": gov_reco_contro_outliers,
        }

    def filter_control_check_above_reco(self, min_risk_rating: float = 17.5) -> List[GovernanceRestControllerControlCheckRecord]:
        """Return ControlCheck records in rest_controller where risk_rating_reco >= threshold."""
        return [r for r in self._gov_reco_contro_registry.values() if r.risk_rating_reco >= min_risk_rating]

    def export_control_check_snapshot_reco(self) -> str:
        """Serialize ControlCheck rest_controller registry state as JSON snapshot."""
        gov_reco_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_reco_stage,
                "risk_rating": r.risk_rating_reco,
                "score": r.compute_control_check_score_reco(),
            }
            for r in self._gov_reco_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "rest_controller", "entity": "ControlCheck", "rows": gov_reco_contro_rows}, indent=2)

@dataclass
class GovernanceRestControllerEscalationRuleRecord:
    """REST API Endpoint Controller record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_reco_stage: str = "AUDITED"
    finding_age_reco: float = 25.4
    gov_reco_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "reco", "escalation_rule"])
    gov_reco_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_reco(self, weight: float = 1.61) -> float:
        """Evaluate reco weighted finding_age score for EscalationRule."""
        gov_reco_escala_raw = (self.finding_age_reco * weight) + 0.4
        gov_reco_escala_clamped = max(25.0, min(110.0, gov_reco_escala_raw))
        return round(gov_reco_escala_clamped, 4)

    def validate_escalation_rule_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule rest_controller invariants and finding_age bounds [25.0, 110.0]."""
        gov_reco_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_reco_escala_issues.append("GOV-reco-03: missing escalation_rule_id")
        if self.finding_age_reco < 25.0 or self.finding_age_reco > 110.0:
            gov_reco_escala_issues.append(f"GOV-reco-03: finding_age={self.finding_age_reco} outside [25.0, 110.0]")
        if self.governance_reco_stage not in GOV_REST_CONTROLLER_STATES:
            gov_reco_escala_issues.append(f"GOV-reco-03: invalid stage {self.governance_reco_stage}")
        return len(gov_reco_escala_issues) == 0, gov_reco_escala_issues


class GovernanceRestControllerEscalationRuleProcessor:
    """REST API Endpoint Controller processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 110
    GOV_ESCALATION_RULE_FACTOR = 1.61

    def __init__(self):
        self._gov_reco_escala_registry: Dict[str, GovernanceRestControllerEscalationRuleRecord] = {}
        self._gov_reco_escala_audit: List[str] = []

    def upsert_escalation_rule_reco(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceRestControllerEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in rest_controller."""
        gov_reco_escala_rec = GovernanceRestControllerEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_reco_stage=stage,
            finding_age_reco=float(value),
        )
        self._gov_reco_escala_registry[rec_id] = gov_reco_escala_rec
        self._gov_reco_escala_audit.append(f"GOV:reco:EscalationRule:{rec_id}={value:.2f}")
        return gov_reco_escala_rec

    def smooth_escalation_rule_series(self, gov_reco_escala_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over EscalationRule finding_age time series."""
        if not gov_reco_escala_series:
            return {"entity": "EscalationRule", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        gov_reco_escala_ema = gov_reco_escala_series[0] * self.GOV_ESCALATION_RULE_FACTOR
        gov_reco_escala_prev = gov_reco_escala_ema
        for gov_reco_escala_pt in gov_reco_escala_series[1:]:
            gov_reco_escala_prev = gov_reco_escala_ema
            gov_reco_escala_adj = (gov_reco_escala_pt * self.GOV_ESCALATION_RULE_FACTOR) + 0.4
            gov_reco_escala_ema = (alpha * gov_reco_escala_adj) + ((1.0 - alpha) * gov_reco_escala_ema)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "ema": round(gov_reco_escala_ema, 4),
            "slope": round(gov_reco_escala_ema - gov_reco_escala_prev, 4),
        }

    def filter_escalation_rule_above_reco(self, min_finding_age: float = 32.0) -> List[GovernanceRestControllerEscalationRuleRecord]:
        """Return EscalationRule records in rest_controller where finding_age_reco >= threshold."""
        return [r for r in self._gov_reco_escala_registry.values() if r.finding_age_reco >= min_finding_age]

    def export_escalation_rule_snapshot_reco(self) -> str:
        """Serialize EscalationRule rest_controller registry state as JSON snapshot."""
        gov_reco_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_reco_stage,
                "finding_age": r.finding_age_reco,
                "score": r.compute_escalation_rule_score_reco(),
            }
            for r in self._gov_reco_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "rest_controller", "entity": "EscalationRule", "rows": gov_reco_escala_rows}, indent=2)

@dataclass
class GovernanceRestControllerAttestCycleRecord:
    """REST API Endpoint Controller record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_reco_stage: str = "ATTESTED"
    remediate_sla_reco: float = 14.3
    gov_reco_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "reco", "attest_cycle"])
    gov_reco_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_reco(self, weight: float = 1.78) -> float:
        """Evaluate reco weighted remediate_sla score for AttestCycle."""
        gov_reco_attest_raw = (self.remediate_sla_reco * weight) + 3.3
        gov_reco_attest_clamped = max(11.0, min(139.0, gov_reco_attest_raw))
        return round(gov_reco_attest_clamped, 4)

    def validate_attest_cycle_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle rest_controller invariants and remediate_sla bounds [11.0, 139.0]."""
        gov_reco_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_reco_attest_issues.append("GOV-reco-04: missing attest_cycle_id")
        if self.remediate_sla_reco < 11.0 or self.remediate_sla_reco > 139.0:
            gov_reco_attest_issues.append(f"GOV-reco-04: remediate_sla={self.remediate_sla_reco} outside [11.0, 139.0]")
        if self.governance_reco_stage not in GOV_REST_CONTROLLER_STATES:
            gov_reco_attest_issues.append(f"GOV-reco-04: invalid stage {self.governance_reco_stage}")
        return len(gov_reco_attest_issues) == 0, gov_reco_attest_issues


class GovernanceRestControllerAttestCycleProcessor:
    """REST API Endpoint Controller processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 139
    GOV_ATTEST_CYCLE_FACTOR = 1.78

    def __init__(self):
        self._gov_reco_attest_registry: Dict[str, GovernanceRestControllerAttestCycleRecord] = {}
        self._gov_reco_attest_audit: List[str] = []

    def upsert_attest_cycle_reco(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceRestControllerAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in rest_controller."""
        gov_reco_attest_rec = GovernanceRestControllerAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_reco_stage=stage,
            remediate_sla_reco=float(value),
        )
        self._gov_reco_attest_registry[rec_id] = gov_reco_attest_rec
        self._gov_reco_attest_audit.append(f"GOV:reco:AttestCycle:{rec_id}={value:.2f}")
        return gov_reco_attest_rec

    def quantiles_attest_cycle_band(self, gov_reco_attest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AttestCycle remediate_sla."""
        if not gov_reco_attest_values:
            return {"entity": "AttestCycle", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_reco_attest_sorted = sorted(round(v * self.GOV_ATTEST_CYCLE_FACTOR + 3.3, 4) for v in gov_reco_attest_values)
        gov_reco_attest_k = len(gov_reco_attest_sorted) - 1
        gov_reco_attest_p25 = gov_reco_attest_sorted[int(0.25 * gov_reco_attest_k)]
        gov_reco_attest_p50 = gov_reco_attest_sorted[int(0.50 * gov_reco_attest_k)]
        gov_reco_attest_p90 = gov_reco_attest_sorted[int(0.90 * gov_reco_attest_k)]
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "p25": gov_reco_attest_p25,
            "p50": gov_reco_attest_p50,
            "p90": gov_reco_attest_p90,
        }

    def filter_attest_cycle_above_reco(self, min_remediate_sla: float = 21.5) -> List[GovernanceRestControllerAttestCycleRecord]:
        """Return AttestCycle records in rest_controller where remediate_sla_reco >= threshold."""
        return [r for r in self._gov_reco_attest_registry.values() if r.remediate_sla_reco >= min_remediate_sla]

    def export_attest_cycle_snapshot_reco(self) -> str:
        """Serialize AttestCycle rest_controller registry state as JSON snapshot."""
        gov_reco_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_reco_stage,
                "remediate_sla": r.remediate_sla_reco,
                "score": r.compute_attest_cycle_score_reco(),
            }
            for r in self._gov_reco_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "rest_controller", "entity": "AttestCycle", "rows": gov_reco_attest_rows}, indent=2)

@dataclass
class GovernanceRestControllerRiskRegisterRecord:
    """REST API Endpoint Controller record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_reco_stage: str = "PROPOSED"
    control_pct_reco: float = 23.5
    gov_reco_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "reco", "risk_register"])
    gov_reco_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_reco(self, weight: float = 1.1) -> float:
        """Evaluate reco weighted control_pct score for RiskRegister."""
        gov_reco_risk_r_raw = (self.control_pct_reco * weight) + 1.5
        gov_reco_risk_r_clamped = max(22.0, min(168.0, gov_reco_risk_r_raw))
        return round(gov_reco_risk_r_clamped, 4)

    def validate_risk_register_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister rest_controller invariants and control_pct bounds [22.0, 168.0]."""
        gov_reco_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_reco_risk_r_issues.append("GOV-reco-05: missing risk_register_id")
        if self.control_pct_reco < 22.0 or self.control_pct_reco > 168.0:
            gov_reco_risk_r_issues.append(f"GOV-reco-05: control_pct={self.control_pct_reco} outside [22.0, 168.0]")
        if self.governance_reco_stage not in GOV_REST_CONTROLLER_STATES:
            gov_reco_risk_r_issues.append(f"GOV-reco-05: invalid stage {self.governance_reco_stage}")
        return len(gov_reco_risk_r_issues) == 0, gov_reco_risk_r_issues


class GovernanceRestControllerRiskRegisterProcessor:
    """REST API Endpoint Controller processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 168
    GOV_RISK_REGISTER_FACTOR = 1.1

    def __init__(self):
        self._gov_reco_risk_r_registry: Dict[str, GovernanceRestControllerRiskRegisterRecord] = {}
        self._gov_reco_risk_r_audit: List[str] = []

    def upsert_risk_register_reco(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceRestControllerRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in rest_controller."""
        gov_reco_risk_r_rec = GovernanceRestControllerRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_reco_stage=stage,
            control_pct_reco=float(value),
        )
        self._gov_reco_risk_r_registry[rec_id] = gov_reco_risk_r_rec
        self._gov_reco_risk_r_audit.append(f"GOV:reco:RiskRegister:{rec_id}={value:.2f}")
        return gov_reco_risk_r_rec

    def audit_risk_register_drift(self, gov_reco_risk_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RiskRegister threshold drift and integrity digest."""
        gov_reco_risk_r_breaches = [x for x in gov_reco_risk_r_obs if x < 22.0 or x > 168.0]
        gov_reco_risk_r_digest_src = f"GOV:reco:RiskRegister:{len(gov_reco_risk_r_obs)}:{len(gov_reco_risk_r_breaches)}"
        gov_reco_risk_r_digest = hashlib.sha256(gov_reco_risk_r_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_reco_risk_r_ratio = round(len(gov_reco_risk_r_breaches) / float(len(gov_reco_risk_r_obs)), 4) if gov_reco_risk_r_obs else 0.0
        return {
            "entity": "RiskRegister",
            "total": len(gov_reco_risk_r_obs),
            "breaches": len(gov_reco_risk_r_breaches),
            "breach_ratio": gov_reco_risk_r_ratio,
            "digest": gov_reco_risk_r_digest,
        }

    def filter_risk_register_above_reco(self, min_control_pct: float = 36.0) -> List[GovernanceRestControllerRiskRegisterRecord]:
        """Return RiskRegister records in rest_controller where control_pct_reco >= threshold."""
        return [r for r in self._gov_reco_risk_r_registry.values() if r.control_pct_reco >= min_control_pct]

    def export_risk_register_snapshot_reco(self) -> str:
        """Serialize RiskRegister rest_controller registry state as JSON snapshot."""
        gov_reco_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_reco_stage,
                "control_pct": r.control_pct_reco,
                "score": r.compute_risk_register_score_reco(),
            }
            for r in self._gov_reco_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "rest_controller", "entity": "RiskRegister", "rows": gov_reco_risk_r_rows}, indent=2)

@dataclass
class GovernanceRestControllerBoardBriefRecord:
    """REST API Endpoint Controller record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_reco_stage: str = "ENFORCED"
    risk_rating_reco: float = 12.4
    gov_reco_board__tags: List[str] = field(default_factory=lambda: ["GOV", "reco", "board_brief"])
    gov_reco_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_reco(self, weight: float = 1.27) -> float:
        """Evaluate reco weighted risk_rating score for BoardBrief."""
        gov_reco_board__raw = (self.risk_rating_reco * weight) + 4.4
        gov_reco_board__clamped = max(8.0, min(197.0, gov_reco_board__raw))
        return round(gov_reco_board__clamped, 4)

    def validate_board_brief_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief rest_controller invariants and risk_rating bounds [8.0, 197.0]."""
        gov_reco_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_reco_board__issues.append("GOV-reco-06: missing board_brief_id")
        if self.risk_rating_reco < 8.0 or self.risk_rating_reco > 197.0:
            gov_reco_board__issues.append(f"GOV-reco-06: risk_rating={self.risk_rating_reco} outside [8.0, 197.0]")
        if self.governance_reco_stage not in GOV_REST_CONTROLLER_STATES:
            gov_reco_board__issues.append(f"GOV-reco-06: invalid stage {self.governance_reco_stage}")
        return len(gov_reco_board__issues) == 0, gov_reco_board__issues


class GovernanceRestControllerBoardBriefProcessor:
    """REST API Endpoint Controller processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 197
    GOV_BOARD_BRIEF_FACTOR = 1.27

    def __init__(self):
        self._gov_reco_board__registry: Dict[str, GovernanceRestControllerBoardBriefRecord] = {}
        self._gov_reco_board__audit: List[str] = []

    def upsert_board_brief_reco(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceRestControllerBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in rest_controller."""
        gov_reco_board__rec = GovernanceRestControllerBoardBriefRecord(
            board_brief_id=rec_id,
            governance_reco_stage=stage,
            risk_rating_reco=float(value),
        )
        self._gov_reco_board__registry[rec_id] = gov_reco_board__rec
        self._gov_reco_board__audit.append(f"GOV:reco:BoardBrief:{rec_id}={value:.2f}")
        return gov_reco_board__rec

    def entropy_board_brief_buckets(self, gov_reco_board__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BoardBrief."""
        if not gov_reco_board__points:
            return {"entity": "BoardBrief", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        gov_reco_board__lo, gov_reco_board__hi = min(gov_reco_board__points), max(gov_reco_board__points)
        gov_reco_board__span = (gov_reco_board__hi - gov_reco_board__lo) or 1.0
        gov_reco_board__hist = [0] * bins
        for gov_reco_board__p in gov_reco_board__points:
            gov_reco_board__bi = min(bins - 1, int(((gov_reco_board__p - gov_reco_board__lo) / gov_reco_board__span) * bins))
            gov_reco_board__hist[gov_reco_board__bi] += 1
        gov_reco_board__tot = float(len(gov_reco_board__points))
        gov_reco_board__ent = -sum((c / gov_reco_board__tot) * math.log2(c / gov_reco_board__tot) for c in gov_reco_board__hist if c > 0)
        return {
            "entity": "BoardBrief",
            "bins": gov_reco_board__hist,
            "entropy": round(gov_reco_board__ent, 4),
        }

    def filter_board_brief_above_reco(self, min_risk_rating: float = 25.5) -> List[GovernanceRestControllerBoardBriefRecord]:
        """Return BoardBrief records in rest_controller where risk_rating_reco >= threshold."""
        return [r for r in self._gov_reco_board__registry.values() if r.risk_rating_reco >= min_risk_rating]

    def export_board_brief_snapshot_reco(self) -> str:
        """Serialize BoardBrief rest_controller registry state as JSON snapshot."""
        gov_reco_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_reco_stage,
                "risk_rating": r.risk_rating_reco,
                "score": r.compute_board_brief_score_reco(),
            }
            for r in self._gov_reco_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "rest_controller", "entity": "BoardBrief", "rows": gov_reco_board__rows}, indent=2)
