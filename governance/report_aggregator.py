"""Enterprise LMS Governance: Analytical Report Aggregator.

Domain Code: GOV | Module: governance.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_REPORT_AGGREGATOR_VERSION = "2.6.1"
GOV_REPORT_AGGREGATOR_SEED = 431
GOV_REPORT_AGGREGATOR_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_REPORT_AGGREGATOR_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceReportAggregatorDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.56
    risk_rating: float = 1.55
    finding_age: float = 81.0
    remediate_sla: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_report_aggregator_431"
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

class GovernanceReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Governance (GOV)."""

    def __init__(self, capacity: int = 131):
        self.capacity = capacity
        self._governance_report_aggregator_items: Dict[str, GovernanceReportAggregatorDescriptor] = {}
        self._governance_report_aggregator_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceReportAggregatorDescriptor) -> GovernanceReportAggregatorDescriptor:
        """Register PolicyCharter descriptor inside Governance report_aggregator."""
        uid = item.governance_uid
        self._governance_report_aggregator_items[uid] = item
        self._governance_report_aggregator_events.append(f"GOV:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_report_aggregator_items.values())
        if not items:
            return {"domain": "governance", "archetype": "report_aggregator", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "report_aggregator",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceReportAggregatorPolicyCharterRecord:
    """Analytical Report Aggregator record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_reag_stage: str = "PROPOSED"
    control_pct_reag: float = 9.4
    gov_reag_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "reag", "policy_charter"])
    gov_reag_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_reag(self, weight: float = 1.06) -> float:
        """Evaluate reag weighted control_pct score for PolicyCharter."""
        gov_reag_policy_raw = (self.control_pct_reag * weight) + 2.4
        gov_reag_policy_clamped = max(7.0, min(181.0, gov_reag_policy_raw))
        return round(gov_reag_policy_clamped, 4)

    def validate_policy_charter_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter report_aggregator invariants and control_pct bounds [7.0, 181.0]."""
        gov_reag_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_reag_policy_issues.append("GOV-reag-01: missing policy_charter_id")
        if self.control_pct_reag < 7.0 or self.control_pct_reag > 181.0:
            gov_reag_policy_issues.append(f"GOV-reag-01: control_pct={self.control_pct_reag} outside [7.0, 181.0]")
        if self.governance_reag_stage not in GOV_REPORT_AGGREGATOR_STATES:
            gov_reag_policy_issues.append(f"GOV-reag-01: invalid stage {self.governance_reag_stage}")
        return len(gov_reag_policy_issues) == 0, gov_reag_policy_issues


class GovernanceReportAggregatorPolicyCharterProcessor:
    """Analytical Report Aggregator processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 181
    GOV_POLICY_CHARTER_FACTOR = 1.06

    def __init__(self):
        self._gov_reag_policy_registry: Dict[str, GovernanceReportAggregatorPolicyCharterRecord] = {}
        self._gov_reag_policy_audit: List[str] = []

    def upsert_policy_charter_reag(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceReportAggregatorPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in report_aggregator."""
        gov_reag_policy_rec = GovernanceReportAggregatorPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_reag_stage=stage,
            control_pct_reag=float(value),
        )
        self._gov_reag_policy_registry[rec_id] = gov_reag_policy_rec
        self._gov_reag_policy_audit.append(f"GOV:reag:PolicyCharter:{rec_id}={value:.2f}")
        return gov_reag_policy_rec

    def smooth_policy_charter_series(self, gov_reag_policy_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyCharter control_pct time series."""
        if not gov_reag_policy_series:
            return {"entity": "PolicyCharter", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        gov_reag_policy_ema = gov_reag_policy_series[0] * self.GOV_POLICY_CHARTER_FACTOR
        gov_reag_policy_prev = gov_reag_policy_ema
        for gov_reag_policy_pt in gov_reag_policy_series[1:]:
            gov_reag_policy_prev = gov_reag_policy_ema
            gov_reag_policy_adj = (gov_reag_policy_pt * self.GOV_POLICY_CHARTER_FACTOR) + 2.4
            gov_reag_policy_ema = (alpha * gov_reag_policy_adj) + ((1.0 - alpha) * gov_reag_policy_ema)
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "ema": round(gov_reag_policy_ema, 4),
            "slope": round(gov_reag_policy_ema - gov_reag_policy_prev, 4),
        }

    def filter_policy_charter_above_reag(self, min_control_pct: float = 7.0) -> List[GovernanceReportAggregatorPolicyCharterRecord]:
        """Return PolicyCharter records in report_aggregator where control_pct_reag >= threshold."""
        return [r for r in self._gov_reag_policy_registry.values() if r.control_pct_reag >= min_control_pct]

    def export_policy_charter_snapshot_reag(self) -> str:
        """Serialize PolicyCharter report_aggregator registry state as JSON snapshot."""
        gov_reag_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_reag_stage,
                "control_pct": r.control_pct_reag,
                "score": r.compute_policy_charter_score_reag(),
            }
            for r in self._gov_reag_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "report_aggregator", "entity": "PolicyCharter", "rows": gov_reag_policy_rows}, indent=2)

@dataclass
class GovernanceReportAggregatorControlCheckRecord:
    """Analytical Report Aggregator record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_reag_stage: str = "ENFORCED"
    risk_rating_reag: float = 21.2
    gov_reag_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "reag", "control_check"])
    gov_reag_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_reag(self, weight: float = 1.23) -> float:
        """Evaluate reag weighted risk_rating score for ControlCheck."""
        gov_reag_contro_raw = (self.risk_rating_reag * weight) + 3.2
        gov_reag_contro_clamped = max(18.0, min(60.0, gov_reag_contro_raw))
        return round(gov_reag_contro_clamped, 4)

    def validate_control_check_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck report_aggregator invariants and risk_rating bounds [18.0, 60.0]."""
        gov_reag_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_reag_contro_issues.append("GOV-reag-02: missing control_check_id")
        if self.risk_rating_reag < 18.0 or self.risk_rating_reag > 60.0:
            gov_reag_contro_issues.append(f"GOV-reag-02: risk_rating={self.risk_rating_reag} outside [18.0, 60.0]")
        if self.governance_reag_stage not in GOV_REPORT_AGGREGATOR_STATES:
            gov_reag_contro_issues.append(f"GOV-reag-02: invalid stage {self.governance_reag_stage}")
        return len(gov_reag_contro_issues) == 0, gov_reag_contro_issues


class GovernanceReportAggregatorControlCheckProcessor:
    """Analytical Report Aggregator processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 60
    GOV_CONTROL_CHECK_FACTOR = 1.23

    def __init__(self):
        self._gov_reag_contro_registry: Dict[str, GovernanceReportAggregatorControlCheckRecord] = {}
        self._gov_reag_contro_audit: List[str] = []

    def upsert_control_check_reag(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceReportAggregatorControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in report_aggregator."""
        gov_reag_contro_rec = GovernanceReportAggregatorControlCheckRecord(
            control_check_id=rec_id,
            governance_reag_stage=stage,
            risk_rating_reag=float(value),
        )
        self._gov_reag_contro_registry[rec_id] = gov_reag_contro_rec
        self._gov_reag_contro_audit.append(f"GOV:reag:ControlCheck:{rec_id}={value:.2f}")
        return gov_reag_contro_rec

    def quantiles_control_check_band(self, gov_reag_contro_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ControlCheck risk_rating."""
        if not gov_reag_contro_values:
            return {"entity": "ControlCheck", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_reag_contro_sorted = sorted(round(v * self.GOV_CONTROL_CHECK_FACTOR + 3.2, 4) for v in gov_reag_contro_values)
        gov_reag_contro_k = len(gov_reag_contro_sorted) - 1
        gov_reag_contro_p25 = gov_reag_contro_sorted[int(0.25 * gov_reag_contro_k)]
        gov_reag_contro_p50 = gov_reag_contro_sorted[int(0.50 * gov_reag_contro_k)]
        gov_reag_contro_p90 = gov_reag_contro_sorted[int(0.90 * gov_reag_contro_k)]
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "p25": gov_reag_contro_p25,
            "p50": gov_reag_contro_p50,
            "p90": gov_reag_contro_p90,
        }

    def filter_control_check_above_reag(self, min_risk_rating: float = 21.5) -> List[GovernanceReportAggregatorControlCheckRecord]:
        """Return ControlCheck records in report_aggregator where risk_rating_reag >= threshold."""
        return [r for r in self._gov_reag_contro_registry.values() if r.risk_rating_reag >= min_risk_rating]

    def export_control_check_snapshot_reag(self) -> str:
        """Serialize ControlCheck report_aggregator registry state as JSON snapshot."""
        gov_reag_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_reag_stage,
                "risk_rating": r.risk_rating_reag,
                "score": r.compute_control_check_score_reag(),
            }
            for r in self._gov_reag_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "report_aggregator", "entity": "ControlCheck", "rows": gov_reag_contro_rows}, indent=2)

@dataclass
class GovernanceReportAggregatorEscalationRuleRecord:
    """Analytical Report Aggregator record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_reag_stage: str = "AUDITED"
    finding_age_reag: float = 8.0
    gov_reag_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "reag", "escalation_rule"])
    gov_reag_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_reag(self, weight: float = 1.4) -> float:
        """Evaluate reag weighted finding_age score for EscalationRule."""
        gov_reag_escala_raw = (self.finding_age_reag * weight) + 4.0
        gov_reag_escala_clamped = max(4.0, min(89.0, gov_reag_escala_raw))
        return round(gov_reag_escala_clamped, 4)

    def validate_escalation_rule_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule report_aggregator invariants and finding_age bounds [4.0, 89.0]."""
        gov_reag_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_reag_escala_issues.append("GOV-reag-03: missing escalation_rule_id")
        if self.finding_age_reag < 4.0 or self.finding_age_reag > 89.0:
            gov_reag_escala_issues.append(f"GOV-reag-03: finding_age={self.finding_age_reag} outside [4.0, 89.0]")
        if self.governance_reag_stage not in GOV_REPORT_AGGREGATOR_STATES:
            gov_reag_escala_issues.append(f"GOV-reag-03: invalid stage {self.governance_reag_stage}")
        return len(gov_reag_escala_issues) == 0, gov_reag_escala_issues


class GovernanceReportAggregatorEscalationRuleProcessor:
    """Analytical Report Aggregator processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 89
    GOV_ESCALATION_RULE_FACTOR = 1.4

    def __init__(self):
        self._gov_reag_escala_registry: Dict[str, GovernanceReportAggregatorEscalationRuleRecord] = {}
        self._gov_reag_escala_audit: List[str] = []

    def upsert_escalation_rule_reag(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceReportAggregatorEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in report_aggregator."""
        gov_reag_escala_rec = GovernanceReportAggregatorEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_reag_stage=stage,
            finding_age_reag=float(value),
        )
        self._gov_reag_escala_registry[rec_id] = gov_reag_escala_rec
        self._gov_reag_escala_audit.append(f"GOV:reag:EscalationRule:{rec_id}={value:.2f}")
        return gov_reag_escala_rec

    def audit_escalation_rule_drift(self, gov_reag_escala_obs: List[float]) -> Dict[str, Any]:
        """Evaluate EscalationRule threshold drift and integrity digest."""
        gov_reag_escala_breaches = [x for x in gov_reag_escala_obs if x < 4.0 or x > 89.0]
        gov_reag_escala_digest_src = f"GOV:reag:EscalationRule:{len(gov_reag_escala_obs)}:{len(gov_reag_escala_breaches)}"
        gov_reag_escala_digest = hashlib.sha256(gov_reag_escala_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_reag_escala_ratio = round(len(gov_reag_escala_breaches) / float(len(gov_reag_escala_obs)), 4) if gov_reag_escala_obs else 0.0
        return {
            "entity": "EscalationRule",
            "total": len(gov_reag_escala_obs),
            "breaches": len(gov_reag_escala_breaches),
            "breach_ratio": gov_reag_escala_ratio,
            "digest": gov_reag_escala_digest,
        }

    def filter_escalation_rule_above_reag(self, min_finding_age: float = 11.0) -> List[GovernanceReportAggregatorEscalationRuleRecord]:
        """Return EscalationRule records in report_aggregator where finding_age_reag >= threshold."""
        return [r for r in self._gov_reag_escala_registry.values() if r.finding_age_reag >= min_finding_age]

    def export_escalation_rule_snapshot_reag(self) -> str:
        """Serialize EscalationRule report_aggregator registry state as JSON snapshot."""
        gov_reag_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_reag_stage,
                "finding_age": r.finding_age_reag,
                "score": r.compute_escalation_rule_score_reag(),
            }
            for r in self._gov_reag_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "report_aggregator", "entity": "EscalationRule", "rows": gov_reag_escala_rows}, indent=2)

@dataclass
class GovernanceReportAggregatorAttestCycleRecord:
    """Analytical Report Aggregator record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_reag_stage: str = "ATTESTED"
    remediate_sla_reag: float = 15.1
    gov_reag_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "reag", "attest_cycle"])
    gov_reag_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_reag(self, weight: float = 1.57) -> float:
        """Evaluate reag weighted remediate_sla score for AttestCycle."""
        gov_reag_attest_raw = (self.remediate_sla_reag * weight) + 0.1
        gov_reag_attest_clamped = max(15.0, min(118.0, gov_reag_attest_raw))
        return round(gov_reag_attest_clamped, 4)

    def validate_attest_cycle_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle report_aggregator invariants and remediate_sla bounds [15.0, 118.0]."""
        gov_reag_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_reag_attest_issues.append("GOV-reag-04: missing attest_cycle_id")
        if self.remediate_sla_reag < 15.0 or self.remediate_sla_reag > 118.0:
            gov_reag_attest_issues.append(f"GOV-reag-04: remediate_sla={self.remediate_sla_reag} outside [15.0, 118.0]")
        if self.governance_reag_stage not in GOV_REPORT_AGGREGATOR_STATES:
            gov_reag_attest_issues.append(f"GOV-reag-04: invalid stage {self.governance_reag_stage}")
        return len(gov_reag_attest_issues) == 0, gov_reag_attest_issues


class GovernanceReportAggregatorAttestCycleProcessor:
    """Analytical Report Aggregator processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 118
    GOV_ATTEST_CYCLE_FACTOR = 1.57

    def __init__(self):
        self._gov_reag_attest_registry: Dict[str, GovernanceReportAggregatorAttestCycleRecord] = {}
        self._gov_reag_attest_audit: List[str] = []

    def upsert_attest_cycle_reag(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceReportAggregatorAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in report_aggregator."""
        gov_reag_attest_rec = GovernanceReportAggregatorAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_reag_stage=stage,
            remediate_sla_reag=float(value),
        )
        self._gov_reag_attest_registry[rec_id] = gov_reag_attest_rec
        self._gov_reag_attest_audit.append(f"GOV:reag:AttestCycle:{rec_id}={value:.2f}")
        return gov_reag_attest_rec

    def entropy_attest_cycle_buckets(self, gov_reag_attest_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AttestCycle."""
        if not gov_reag_attest_points:
            return {"entity": "AttestCycle", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        gov_reag_attest_lo, gov_reag_attest_hi = min(gov_reag_attest_points), max(gov_reag_attest_points)
        gov_reag_attest_span = (gov_reag_attest_hi - gov_reag_attest_lo) or 1.0
        gov_reag_attest_hist = [0] * bins
        for gov_reag_attest_p in gov_reag_attest_points:
            gov_reag_attest_bi = min(bins - 1, int(((gov_reag_attest_p - gov_reag_attest_lo) / gov_reag_attest_span) * bins))
            gov_reag_attest_hist[gov_reag_attest_bi] += 1
        gov_reag_attest_tot = float(len(gov_reag_attest_points))
        gov_reag_attest_ent = -sum((c / gov_reag_attest_tot) * math.log2(c / gov_reag_attest_tot) for c in gov_reag_attest_hist if c > 0)
        return {
            "entity": "AttestCycle",
            "bins": gov_reag_attest_hist,
            "entropy": round(gov_reag_attest_ent, 4),
        }

    def filter_attest_cycle_above_reag(self, min_remediate_sla: float = 25.5) -> List[GovernanceReportAggregatorAttestCycleRecord]:
        """Return AttestCycle records in report_aggregator where remediate_sla_reag >= threshold."""
        return [r for r in self._gov_reag_attest_registry.values() if r.remediate_sla_reag >= min_remediate_sla]

    def export_attest_cycle_snapshot_reag(self) -> str:
        """Serialize AttestCycle report_aggregator registry state as JSON snapshot."""
        gov_reag_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_reag_stage,
                "remediate_sla": r.remediate_sla_reag,
                "score": r.compute_attest_cycle_score_reag(),
            }
            for r in self._gov_reag_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "report_aggregator", "entity": "AttestCycle", "rows": gov_reag_attest_rows}, indent=2)

@dataclass
class GovernanceReportAggregatorRiskRegisterRecord:
    """Analytical Report Aggregator record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_reag_stage: str = "PROPOSED"
    control_pct_reag: float = 1.9
    gov_reag_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "reag", "risk_register"])
    gov_reag_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_reag(self, weight: float = 1.74) -> float:
        """Evaluate reag weighted control_pct score for RiskRegister."""
        gov_reag_risk_r_raw = (self.control_pct_reag * weight) + 0.9
        gov_reag_risk_r_clamped = max(1.0, min(147.0, gov_reag_risk_r_raw))
        return round(gov_reag_risk_r_clamped, 4)

    def validate_risk_register_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister report_aggregator invariants and control_pct bounds [1.0, 147.0]."""
        gov_reag_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_reag_risk_r_issues.append("GOV-reag-05: missing risk_register_id")
        if self.control_pct_reag < 1.0 or self.control_pct_reag > 147.0:
            gov_reag_risk_r_issues.append(f"GOV-reag-05: control_pct={self.control_pct_reag} outside [1.0, 147.0]")
        if self.governance_reag_stage not in GOV_REPORT_AGGREGATOR_STATES:
            gov_reag_risk_r_issues.append(f"GOV-reag-05: invalid stage {self.governance_reag_stage}")
        return len(gov_reag_risk_r_issues) == 0, gov_reag_risk_r_issues


class GovernanceReportAggregatorRiskRegisterProcessor:
    """Analytical Report Aggregator processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 147
    GOV_RISK_REGISTER_FACTOR = 1.74

    def __init__(self):
        self._gov_reag_risk_r_registry: Dict[str, GovernanceReportAggregatorRiskRegisterRecord] = {}
        self._gov_reag_risk_r_audit: List[str] = []

    def upsert_risk_register_reag(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceReportAggregatorRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in report_aggregator."""
        gov_reag_risk_r_rec = GovernanceReportAggregatorRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_reag_stage=stage,
            control_pct_reag=float(value),
        )
        self._gov_reag_risk_r_registry[rec_id] = gov_reag_risk_r_rec
        self._gov_reag_risk_r_audit.append(f"GOV:reag:RiskRegister:{rec_id}={value:.2f}")
        return gov_reag_risk_r_rec

    def evaluate_risk_register_cohort(self, gov_reag_risk_r_samples: List[float]) -> Dict[str, Any]:
        """Compute RiskRegister cohort dispersion and z-score outlier count."""
        if not gov_reag_risk_r_samples:
            return {"entity": "RiskRegister", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        gov_reag_risk_r_scaled = [round((v * self.GOV_RISK_REGISTER_FACTOR) + 0.9, 4) for v in gov_reag_risk_r_samples]
        gov_reag_risk_r_n = len(gov_reag_risk_r_scaled)
        gov_reag_risk_r_mean = sum(gov_reag_risk_r_scaled) / float(gov_reag_risk_r_n)
        gov_reag_risk_r_var = sum((x - gov_reag_risk_r_mean) ** 2 for x in gov_reag_risk_r_scaled) / float(gov_reag_risk_r_n)
        gov_reag_risk_r_std = math.sqrt(gov_reag_risk_r_var) or 1e-6
        gov_reag_risk_r_outliers = sum(1 for x in gov_reag_risk_r_scaled if abs(x - gov_reag_risk_r_mean) > 2.0 * gov_reag_risk_r_std)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "count": gov_reag_risk_r_n,
            "mean": round(gov_reag_risk_r_mean, 4),
            "std_dev": round(gov_reag_risk_r_std, 4),
            "outliers": gov_reag_risk_r_outliers,
        }

    def filter_risk_register_above_reag(self, min_control_pct: float = 15.0) -> List[GovernanceReportAggregatorRiskRegisterRecord]:
        """Return RiskRegister records in report_aggregator where control_pct_reag >= threshold."""
        return [r for r in self._gov_reag_risk_r_registry.values() if r.control_pct_reag >= min_control_pct]

    def export_risk_register_snapshot_reag(self) -> str:
        """Serialize RiskRegister report_aggregator registry state as JSON snapshot."""
        gov_reag_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_reag_stage,
                "control_pct": r.control_pct_reag,
                "score": r.compute_risk_register_score_reag(),
            }
            for r in self._gov_reag_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "report_aggregator", "entity": "RiskRegister", "rows": gov_reag_risk_r_rows}, indent=2)

@dataclass
class GovernanceReportAggregatorBoardBriefRecord:
    """Analytical Report Aggregator record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_reag_stage: str = "ENFORCED"
    risk_rating_reag: float = 13.7
    gov_reag_board__tags: List[str] = field(default_factory=lambda: ["GOV", "reag", "board_brief"])
    gov_reag_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_reag(self, weight: float = 1.06) -> float:
        """Evaluate reag weighted risk_rating score for BoardBrief."""
        gov_reag_board__raw = (self.risk_rating_reag * weight) + 1.7
        gov_reag_board__clamped = max(12.0, min(176.0, gov_reag_board__raw))
        return round(gov_reag_board__clamped, 4)

    def validate_board_brief_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief report_aggregator invariants and risk_rating bounds [12.0, 176.0]."""
        gov_reag_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_reag_board__issues.append("GOV-reag-06: missing board_brief_id")
        if self.risk_rating_reag < 12.0 or self.risk_rating_reag > 176.0:
            gov_reag_board__issues.append(f"GOV-reag-06: risk_rating={self.risk_rating_reag} outside [12.0, 176.0]")
        if self.governance_reag_stage not in GOV_REPORT_AGGREGATOR_STATES:
            gov_reag_board__issues.append(f"GOV-reag-06: invalid stage {self.governance_reag_stage}")
        return len(gov_reag_board__issues) == 0, gov_reag_board__issues


class GovernanceReportAggregatorBoardBriefProcessor:
    """Analytical Report Aggregator processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 176
    GOV_BOARD_BRIEF_FACTOR = 1.06

    def __init__(self):
        self._gov_reag_board__registry: Dict[str, GovernanceReportAggregatorBoardBriefRecord] = {}
        self._gov_reag_board__audit: List[str] = []

    def upsert_board_brief_reag(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceReportAggregatorBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in report_aggregator."""
        gov_reag_board__rec = GovernanceReportAggregatorBoardBriefRecord(
            board_brief_id=rec_id,
            governance_reag_stage=stage,
            risk_rating_reag=float(value),
        )
        self._gov_reag_board__registry[rec_id] = gov_reag_board__rec
        self._gov_reag_board__audit.append(f"GOV:reag:BoardBrief:{rec_id}={value:.2f}")
        return gov_reag_board__rec

    def smooth_board_brief_series(self, gov_reag_board__series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over BoardBrief risk_rating time series."""
        if not gov_reag_board__series:
            return {"entity": "BoardBrief", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        gov_reag_board__ema = gov_reag_board__series[0] * self.GOV_BOARD_BRIEF_FACTOR
        gov_reag_board__prev = gov_reag_board__ema
        for gov_reag_board__pt in gov_reag_board__series[1:]:
            gov_reag_board__prev = gov_reag_board__ema
            gov_reag_board__adj = (gov_reag_board__pt * self.GOV_BOARD_BRIEF_FACTOR) + 1.7
            gov_reag_board__ema = (alpha * gov_reag_board__adj) + ((1.0 - alpha) * gov_reag_board__ema)
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "ema": round(gov_reag_board__ema, 4),
            "slope": round(gov_reag_board__ema - gov_reag_board__prev, 4),
        }

    def filter_board_brief_above_reag(self, min_risk_rating: float = 29.5) -> List[GovernanceReportAggregatorBoardBriefRecord]:
        """Return BoardBrief records in report_aggregator where risk_rating_reag >= threshold."""
        return [r for r in self._gov_reag_board__registry.values() if r.risk_rating_reag >= min_risk_rating]

    def export_board_brief_snapshot_reag(self) -> str:
        """Serialize BoardBrief report_aggregator registry state as JSON snapshot."""
        gov_reag_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_reag_stage,
                "risk_rating": r.risk_rating_reag,
                "score": r.compute_board_brief_score_reag(),
            }
            for r in self._gov_reag_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "report_aggregator", "entity": "BoardBrief", "rows": gov_reag_board__rows}, indent=2)
