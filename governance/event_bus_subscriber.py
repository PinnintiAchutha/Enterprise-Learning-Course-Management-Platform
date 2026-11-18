"""Enterprise LMS Governance: Domain Event Bus Subscriber.

Domain Code: GOV | Module: governance.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
GOV_EVENT_BUS_SUBSCRIBER_SEED = 410
GOV_EVENT_BUS_SUBSCRIBER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_EVENT_BUS_SUBSCRIBER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceEventBusSubscriberDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.35
    risk_rating: float = 2.0
    finding_age: float = 60.0
    remediate_sla: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_event_bus_subscriber_410"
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

class GovernanceEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Governance (GOV)."""

    def __init__(self, capacity: int = 110):
        self.capacity = capacity
        self._governance_event_bus_subscriber_items: Dict[str, GovernanceEventBusSubscriberDescriptor] = {}
        self._governance_event_bus_subscriber_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceEventBusSubscriberDescriptor) -> GovernanceEventBusSubscriberDescriptor:
        """Register PolicyCharter descriptor inside Governance event_bus_subscriber."""
        uid = item.governance_uid
        self._governance_event_bus_subscriber_items[uid] = item
        self._governance_event_bus_subscriber_events.append(f"GOV:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "governance", "archetype": "event_bus_subscriber", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceEventBusSubscriberPolicyCharterRecord:
    """Domain Event Bus Subscriber record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_evbusu_stage: str = "PROPOSED"
    control_pct_evbusu: float = 11.8
    gov_evbusu_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "evbusu", "policy_charter"])
    gov_evbusu_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_evbusu(self, weight: float = 1.7) -> float:
        """Evaluate evbusu weighted control_pct score for PolicyCharter."""
        gov_evbusu_policy_raw = (self.control_pct_evbusu * weight) + 0.8
        gov_evbusu_policy_clamped = max(11.0, min(160.0, gov_evbusu_policy_raw))
        return round(gov_evbusu_policy_clamped, 4)

    def validate_policy_charter_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter event_bus_subscriber invariants and control_pct bounds [11.0, 160.0]."""
        gov_evbusu_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_evbusu_policy_issues.append("GOV-evbusu-01: missing policy_charter_id")
        if self.control_pct_evbusu < 11.0 or self.control_pct_evbusu > 160.0:
            gov_evbusu_policy_issues.append(f"GOV-evbusu-01: control_pct={self.control_pct_evbusu} outside [11.0, 160.0]")
        if self.governance_evbusu_stage not in GOV_EVENT_BUS_SUBSCRIBER_STATES:
            gov_evbusu_policy_issues.append(f"GOV-evbusu-01: invalid stage {self.governance_evbusu_stage}")
        return len(gov_evbusu_policy_issues) == 0, gov_evbusu_policy_issues


class GovernanceEventBusSubscriberPolicyCharterProcessor:
    """Domain Event Bus Subscriber processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 160
    GOV_POLICY_CHARTER_FACTOR = 1.7

    def __init__(self):
        self._gov_evbusu_policy_registry: Dict[str, GovernanceEventBusSubscriberPolicyCharterRecord] = {}
        self._gov_evbusu_policy_audit: List[str] = []

    def upsert_policy_charter_evbusu(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceEventBusSubscriberPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in event_bus_subscriber."""
        gov_evbusu_policy_rec = GovernanceEventBusSubscriberPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_evbusu_stage=stage,
            control_pct_evbusu=float(value),
        )
        self._gov_evbusu_policy_registry[rec_id] = gov_evbusu_policy_rec
        self._gov_evbusu_policy_audit.append(f"GOV:evbusu:PolicyCharter:{rec_id}={value:.2f}")
        return gov_evbusu_policy_rec

    def audit_policy_charter_drift(self, gov_evbusu_policy_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PolicyCharter threshold drift and integrity digest."""
        gov_evbusu_policy_breaches = [x for x in gov_evbusu_policy_obs if x < 11.0 or x > 160.0]
        gov_evbusu_policy_digest_src = f"GOV:evbusu:PolicyCharter:{len(gov_evbusu_policy_obs)}:{len(gov_evbusu_policy_breaches)}"
        gov_evbusu_policy_digest = hashlib.sha256(gov_evbusu_policy_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_evbusu_policy_ratio = round(len(gov_evbusu_policy_breaches) / float(len(gov_evbusu_policy_obs)), 4) if gov_evbusu_policy_obs else 0.0
        return {
            "entity": "PolicyCharter",
            "total": len(gov_evbusu_policy_obs),
            "breaches": len(gov_evbusu_policy_breaches),
            "breach_ratio": gov_evbusu_policy_ratio,
            "digest": gov_evbusu_policy_digest,
        }

    def filter_policy_charter_above_evbusu(self, min_control_pct: float = 11.0) -> List[GovernanceEventBusSubscriberPolicyCharterRecord]:
        """Return PolicyCharter records in event_bus_subscriber where control_pct_evbusu >= threshold."""
        return [r for r in self._gov_evbusu_policy_registry.values() if r.control_pct_evbusu >= min_control_pct]

    def export_policy_charter_snapshot_evbusu(self) -> str:
        """Serialize PolicyCharter event_bus_subscriber registry state as JSON snapshot."""
        gov_evbusu_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_evbusu_stage,
                "control_pct": r.control_pct_evbusu,
                "score": r.compute_policy_charter_score_evbusu(),
            }
            for r in self._gov_evbusu_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "event_bus_subscriber", "entity": "PolicyCharter", "rows": gov_evbusu_policy_rows}, indent=2)

@dataclass
class GovernanceEventBusSubscriberControlCheckRecord:
    """Domain Event Bus Subscriber record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_evbusu_stage: str = "ENFORCED"
    risk_rating_evbusu: float = 26.2
    gov_evbusu_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "evbusu", "control_check"])
    gov_evbusu_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_evbusu(self, weight: float = 1.02) -> float:
        """Evaluate evbusu weighted risk_rating score for ControlCheck."""
        gov_evbusu_contro_raw = (self.risk_rating_evbusu * weight) + 4.2
        gov_evbusu_contro_clamped = max(22.0, min(189.0, gov_evbusu_contro_raw))
        return round(gov_evbusu_contro_clamped, 4)

    def validate_control_check_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck event_bus_subscriber invariants and risk_rating bounds [22.0, 189.0]."""
        gov_evbusu_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_evbusu_contro_issues.append("GOV-evbusu-02: missing control_check_id")
        if self.risk_rating_evbusu < 22.0 or self.risk_rating_evbusu > 189.0:
            gov_evbusu_contro_issues.append(f"GOV-evbusu-02: risk_rating={self.risk_rating_evbusu} outside [22.0, 189.0]")
        if self.governance_evbusu_stage not in GOV_EVENT_BUS_SUBSCRIBER_STATES:
            gov_evbusu_contro_issues.append(f"GOV-evbusu-02: invalid stage {self.governance_evbusu_stage}")
        return len(gov_evbusu_contro_issues) == 0, gov_evbusu_contro_issues


class GovernanceEventBusSubscriberControlCheckProcessor:
    """Domain Event Bus Subscriber processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 189
    GOV_CONTROL_CHECK_FACTOR = 1.02

    def __init__(self):
        self._gov_evbusu_contro_registry: Dict[str, GovernanceEventBusSubscriberControlCheckRecord] = {}
        self._gov_evbusu_contro_audit: List[str] = []

    def upsert_control_check_evbusu(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceEventBusSubscriberControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in event_bus_subscriber."""
        gov_evbusu_contro_rec = GovernanceEventBusSubscriberControlCheckRecord(
            control_check_id=rec_id,
            governance_evbusu_stage=stage,
            risk_rating_evbusu=float(value),
        )
        self._gov_evbusu_contro_registry[rec_id] = gov_evbusu_contro_rec
        self._gov_evbusu_contro_audit.append(f"GOV:evbusu:ControlCheck:{rec_id}={value:.2f}")
        return gov_evbusu_contro_rec

    def entropy_control_check_buckets(self, gov_evbusu_contro_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ControlCheck."""
        if not gov_evbusu_contro_points:
            return {"entity": "ControlCheck", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        gov_evbusu_contro_lo, gov_evbusu_contro_hi = min(gov_evbusu_contro_points), max(gov_evbusu_contro_points)
        gov_evbusu_contro_span = (gov_evbusu_contro_hi - gov_evbusu_contro_lo) or 1.0
        gov_evbusu_contro_hist = [0] * bins
        for gov_evbusu_contro_p in gov_evbusu_contro_points:
            gov_evbusu_contro_bi = min(bins - 1, int(((gov_evbusu_contro_p - gov_evbusu_contro_lo) / gov_evbusu_contro_span) * bins))
            gov_evbusu_contro_hist[gov_evbusu_contro_bi] += 1
        gov_evbusu_contro_tot = float(len(gov_evbusu_contro_points))
        gov_evbusu_contro_ent = -sum((c / gov_evbusu_contro_tot) * math.log2(c / gov_evbusu_contro_tot) for c in gov_evbusu_contro_hist if c > 0)
        return {
            "entity": "ControlCheck",
            "bins": gov_evbusu_contro_hist,
            "entropy": round(gov_evbusu_contro_ent, 4),
        }

    def filter_control_check_above_evbusu(self, min_risk_rating: float = 25.5) -> List[GovernanceEventBusSubscriberControlCheckRecord]:
        """Return ControlCheck records in event_bus_subscriber where risk_rating_evbusu >= threshold."""
        return [r for r in self._gov_evbusu_contro_registry.values() if r.risk_rating_evbusu >= min_risk_rating]

    def export_control_check_snapshot_evbusu(self) -> str:
        """Serialize ControlCheck event_bus_subscriber registry state as JSON snapshot."""
        gov_evbusu_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_evbusu_stage,
                "risk_rating": r.risk_rating_evbusu,
                "score": r.compute_control_check_score_evbusu(),
            }
            for r in self._gov_evbusu_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "event_bus_subscriber", "entity": "ControlCheck", "rows": gov_evbusu_contro_rows}, indent=2)

@dataclass
class GovernanceEventBusSubscriberEscalationRuleRecord:
    """Domain Event Bus Subscriber record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_evbusu_stage: str = "AUDITED"
    finding_age_evbusu: float = 10.9
    gov_evbusu_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "evbusu", "escalation_rule"])
    gov_evbusu_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_evbusu(self, weight: float = 1.19) -> float:
        """Evaluate evbusu weighted finding_age score for EscalationRule."""
        gov_evbusu_escala_raw = (self.finding_age_evbusu * weight) + 2.9
        gov_evbusu_escala_clamped = max(8.0, min(68.0, gov_evbusu_escala_raw))
        return round(gov_evbusu_escala_clamped, 4)

    def validate_escalation_rule_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule event_bus_subscriber invariants and finding_age bounds [8.0, 68.0]."""
        gov_evbusu_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_evbusu_escala_issues.append("GOV-evbusu-03: missing escalation_rule_id")
        if self.finding_age_evbusu < 8.0 or self.finding_age_evbusu > 68.0:
            gov_evbusu_escala_issues.append(f"GOV-evbusu-03: finding_age={self.finding_age_evbusu} outside [8.0, 68.0]")
        if self.governance_evbusu_stage not in GOV_EVENT_BUS_SUBSCRIBER_STATES:
            gov_evbusu_escala_issues.append(f"GOV-evbusu-03: invalid stage {self.governance_evbusu_stage}")
        return len(gov_evbusu_escala_issues) == 0, gov_evbusu_escala_issues


class GovernanceEventBusSubscriberEscalationRuleProcessor:
    """Domain Event Bus Subscriber processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 68
    GOV_ESCALATION_RULE_FACTOR = 1.19

    def __init__(self):
        self._gov_evbusu_escala_registry: Dict[str, GovernanceEventBusSubscriberEscalationRuleRecord] = {}
        self._gov_evbusu_escala_audit: List[str] = []

    def upsert_escalation_rule_evbusu(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceEventBusSubscriberEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in event_bus_subscriber."""
        gov_evbusu_escala_rec = GovernanceEventBusSubscriberEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_evbusu_stage=stage,
            finding_age_evbusu=float(value),
        )
        self._gov_evbusu_escala_registry[rec_id] = gov_evbusu_escala_rec
        self._gov_evbusu_escala_audit.append(f"GOV:evbusu:EscalationRule:{rec_id}={value:.2f}")
        return gov_evbusu_escala_rec

    def evaluate_escalation_rule_cohort(self, gov_evbusu_escala_samples: List[float]) -> Dict[str, Any]:
        """Compute EscalationRule cohort dispersion and z-score outlier count."""
        if not gov_evbusu_escala_samples:
            return {"entity": "EscalationRule", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        gov_evbusu_escala_scaled = [round((v * self.GOV_ESCALATION_RULE_FACTOR) + 2.9, 4) for v in gov_evbusu_escala_samples]
        gov_evbusu_escala_n = len(gov_evbusu_escala_scaled)
        gov_evbusu_escala_mean = sum(gov_evbusu_escala_scaled) / float(gov_evbusu_escala_n)
        gov_evbusu_escala_var = sum((x - gov_evbusu_escala_mean) ** 2 for x in gov_evbusu_escala_scaled) / float(gov_evbusu_escala_n)
        gov_evbusu_escala_std = math.sqrt(gov_evbusu_escala_var) or 1e-6
        gov_evbusu_escala_outliers = sum(1 for x in gov_evbusu_escala_scaled if abs(x - gov_evbusu_escala_mean) > 2.0 * gov_evbusu_escala_std)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "count": gov_evbusu_escala_n,
            "mean": round(gov_evbusu_escala_mean, 4),
            "std_dev": round(gov_evbusu_escala_std, 4),
            "outliers": gov_evbusu_escala_outliers,
        }

    def filter_escalation_rule_above_evbusu(self, min_finding_age: float = 15.0) -> List[GovernanceEventBusSubscriberEscalationRuleRecord]:
        """Return EscalationRule records in event_bus_subscriber where finding_age_evbusu >= threshold."""
        return [r for r in self._gov_evbusu_escala_registry.values() if r.finding_age_evbusu >= min_finding_age]

    def export_escalation_rule_snapshot_evbusu(self) -> str:
        """Serialize EscalationRule event_bus_subscriber registry state as JSON snapshot."""
        gov_evbusu_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_evbusu_stage,
                "finding_age": r.finding_age_evbusu,
                "score": r.compute_escalation_rule_score_evbusu(),
            }
            for r in self._gov_evbusu_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "event_bus_subscriber", "entity": "EscalationRule", "rows": gov_evbusu_escala_rows}, indent=2)

@dataclass
class GovernanceEventBusSubscriberAttestCycleRecord:
    """Domain Event Bus Subscriber record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_evbusu_stage: str = "ATTESTED"
    remediate_sla_evbusu: float = 20.6
    gov_evbusu_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "evbusu", "attest_cycle"])
    gov_evbusu_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_evbusu(self, weight: float = 1.36) -> float:
        """Evaluate evbusu weighted remediate_sla score for AttestCycle."""
        gov_evbusu_attest_raw = (self.remediate_sla_evbusu * weight) + 1.6
        gov_evbusu_attest_clamped = max(19.0, min(97.0, gov_evbusu_attest_raw))
        return round(gov_evbusu_attest_clamped, 4)

    def validate_attest_cycle_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle event_bus_subscriber invariants and remediate_sla bounds [19.0, 97.0]."""
        gov_evbusu_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_evbusu_attest_issues.append("GOV-evbusu-04: missing attest_cycle_id")
        if self.remediate_sla_evbusu < 19.0 or self.remediate_sla_evbusu > 97.0:
            gov_evbusu_attest_issues.append(f"GOV-evbusu-04: remediate_sla={self.remediate_sla_evbusu} outside [19.0, 97.0]")
        if self.governance_evbusu_stage not in GOV_EVENT_BUS_SUBSCRIBER_STATES:
            gov_evbusu_attest_issues.append(f"GOV-evbusu-04: invalid stage {self.governance_evbusu_stage}")
        return len(gov_evbusu_attest_issues) == 0, gov_evbusu_attest_issues


class GovernanceEventBusSubscriberAttestCycleProcessor:
    """Domain Event Bus Subscriber processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 97
    GOV_ATTEST_CYCLE_FACTOR = 1.36

    def __init__(self):
        self._gov_evbusu_attest_registry: Dict[str, GovernanceEventBusSubscriberAttestCycleRecord] = {}
        self._gov_evbusu_attest_audit: List[str] = []

    def upsert_attest_cycle_evbusu(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceEventBusSubscriberAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in event_bus_subscriber."""
        gov_evbusu_attest_rec = GovernanceEventBusSubscriberAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_evbusu_stage=stage,
            remediate_sla_evbusu=float(value),
        )
        self._gov_evbusu_attest_registry[rec_id] = gov_evbusu_attest_rec
        self._gov_evbusu_attest_audit.append(f"GOV:evbusu:AttestCycle:{rec_id}={value:.2f}")
        return gov_evbusu_attest_rec

    def smooth_attest_cycle_series(self, gov_evbusu_attest_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over AttestCycle remediate_sla time series."""
        if not gov_evbusu_attest_series:
            return {"entity": "AttestCycle", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        gov_evbusu_attest_ema = gov_evbusu_attest_series[0] * self.GOV_ATTEST_CYCLE_FACTOR
        gov_evbusu_attest_prev = gov_evbusu_attest_ema
        for gov_evbusu_attest_pt in gov_evbusu_attest_series[1:]:
            gov_evbusu_attest_prev = gov_evbusu_attest_ema
            gov_evbusu_attest_adj = (gov_evbusu_attest_pt * self.GOV_ATTEST_CYCLE_FACTOR) + 1.6
            gov_evbusu_attest_ema = (alpha * gov_evbusu_attest_adj) + ((1.0 - alpha) * gov_evbusu_attest_ema)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "ema": round(gov_evbusu_attest_ema, 4),
            "slope": round(gov_evbusu_attest_ema - gov_evbusu_attest_prev, 4),
        }

    def filter_attest_cycle_above_evbusu(self, min_remediate_sla: float = 29.5) -> List[GovernanceEventBusSubscriberAttestCycleRecord]:
        """Return AttestCycle records in event_bus_subscriber where remediate_sla_evbusu >= threshold."""
        return [r for r in self._gov_evbusu_attest_registry.values() if r.remediate_sla_evbusu >= min_remediate_sla]

    def export_attest_cycle_snapshot_evbusu(self) -> str:
        """Serialize AttestCycle event_bus_subscriber registry state as JSON snapshot."""
        gov_evbusu_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_evbusu_stage,
                "remediate_sla": r.remediate_sla_evbusu,
                "score": r.compute_attest_cycle_score_evbusu(),
            }
            for r in self._gov_evbusu_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "event_bus_subscriber", "entity": "AttestCycle", "rows": gov_evbusu_attest_rows}, indent=2)

@dataclass
class GovernanceEventBusSubscriberRiskRegisterRecord:
    """Domain Event Bus Subscriber record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_evbusu_stage: str = "PROPOSED"
    control_pct_evbusu: float = 5.3
    gov_evbusu_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "evbusu", "risk_register"])
    gov_evbusu_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_evbusu(self, weight: float = 1.53) -> float:
        """Evaluate evbusu weighted control_pct score for RiskRegister."""
        gov_evbusu_risk_r_raw = (self.control_pct_evbusu * weight) + 0.3
        gov_evbusu_risk_r_clamped = max(5.0, min(126.0, gov_evbusu_risk_r_raw))
        return round(gov_evbusu_risk_r_clamped, 4)

    def validate_risk_register_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister event_bus_subscriber invariants and control_pct bounds [5.0, 126.0]."""
        gov_evbusu_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_evbusu_risk_r_issues.append("GOV-evbusu-05: missing risk_register_id")
        if self.control_pct_evbusu < 5.0 or self.control_pct_evbusu > 126.0:
            gov_evbusu_risk_r_issues.append(f"GOV-evbusu-05: control_pct={self.control_pct_evbusu} outside [5.0, 126.0]")
        if self.governance_evbusu_stage not in GOV_EVENT_BUS_SUBSCRIBER_STATES:
            gov_evbusu_risk_r_issues.append(f"GOV-evbusu-05: invalid stage {self.governance_evbusu_stage}")
        return len(gov_evbusu_risk_r_issues) == 0, gov_evbusu_risk_r_issues


class GovernanceEventBusSubscriberRiskRegisterProcessor:
    """Domain Event Bus Subscriber processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 126
    GOV_RISK_REGISTER_FACTOR = 1.53

    def __init__(self):
        self._gov_evbusu_risk_r_registry: Dict[str, GovernanceEventBusSubscriberRiskRegisterRecord] = {}
        self._gov_evbusu_risk_r_audit: List[str] = []

    def upsert_risk_register_evbusu(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceEventBusSubscriberRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in event_bus_subscriber."""
        gov_evbusu_risk_r_rec = GovernanceEventBusSubscriberRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_evbusu_stage=stage,
            control_pct_evbusu=float(value),
        )
        self._gov_evbusu_risk_r_registry[rec_id] = gov_evbusu_risk_r_rec
        self._gov_evbusu_risk_r_audit.append(f"GOV:evbusu:RiskRegister:{rec_id}={value:.2f}")
        return gov_evbusu_risk_r_rec

    def quantiles_risk_register_band(self, gov_evbusu_risk_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RiskRegister control_pct."""
        if not gov_evbusu_risk_r_values:
            return {"entity": "RiskRegister", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_evbusu_risk_r_sorted = sorted(round(v * self.GOV_RISK_REGISTER_FACTOR + 0.3, 4) for v in gov_evbusu_risk_r_values)
        gov_evbusu_risk_r_k = len(gov_evbusu_risk_r_sorted) - 1
        gov_evbusu_risk_r_p25 = gov_evbusu_risk_r_sorted[int(0.25 * gov_evbusu_risk_r_k)]
        gov_evbusu_risk_r_p50 = gov_evbusu_risk_r_sorted[int(0.50 * gov_evbusu_risk_r_k)]
        gov_evbusu_risk_r_p90 = gov_evbusu_risk_r_sorted[int(0.90 * gov_evbusu_risk_r_k)]
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "p25": gov_evbusu_risk_r_p25,
            "p50": gov_evbusu_risk_r_p50,
            "p90": gov_evbusu_risk_r_p90,
        }

    def filter_risk_register_above_evbusu(self, min_control_pct: float = 19.0) -> List[GovernanceEventBusSubscriberRiskRegisterRecord]:
        """Return RiskRegister records in event_bus_subscriber where control_pct_evbusu >= threshold."""
        return [r for r in self._gov_evbusu_risk_r_registry.values() if r.control_pct_evbusu >= min_control_pct]

    def export_risk_register_snapshot_evbusu(self) -> str:
        """Serialize RiskRegister event_bus_subscriber registry state as JSON snapshot."""
        gov_evbusu_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_evbusu_stage,
                "control_pct": r.control_pct_evbusu,
                "score": r.compute_risk_register_score_evbusu(),
            }
            for r in self._gov_evbusu_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "event_bus_subscriber", "entity": "RiskRegister", "rows": gov_evbusu_risk_r_rows}, indent=2)

@dataclass
class GovernanceEventBusSubscriberBoardBriefRecord:
    """Domain Event Bus Subscriber record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_evbusu_stage: str = "ENFORCED"
    risk_rating_evbusu: float = 19.7
    gov_evbusu_board__tags: List[str] = field(default_factory=lambda: ["GOV", "evbusu", "board_brief"])
    gov_evbusu_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_evbusu(self, weight: float = 1.7) -> float:
        """Evaluate evbusu weighted risk_rating score for BoardBrief."""
        gov_evbusu_board__raw = (self.risk_rating_evbusu * weight) + 3.7
        gov_evbusu_board__clamped = max(16.0, min(155.0, gov_evbusu_board__raw))
        return round(gov_evbusu_board__clamped, 4)

    def validate_board_brief_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief event_bus_subscriber invariants and risk_rating bounds [16.0, 155.0]."""
        gov_evbusu_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_evbusu_board__issues.append("GOV-evbusu-06: missing board_brief_id")
        if self.risk_rating_evbusu < 16.0 or self.risk_rating_evbusu > 155.0:
            gov_evbusu_board__issues.append(f"GOV-evbusu-06: risk_rating={self.risk_rating_evbusu} outside [16.0, 155.0]")
        if self.governance_evbusu_stage not in GOV_EVENT_BUS_SUBSCRIBER_STATES:
            gov_evbusu_board__issues.append(f"GOV-evbusu-06: invalid stage {self.governance_evbusu_stage}")
        return len(gov_evbusu_board__issues) == 0, gov_evbusu_board__issues


class GovernanceEventBusSubscriberBoardBriefProcessor:
    """Domain Event Bus Subscriber processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 155
    GOV_BOARD_BRIEF_FACTOR = 1.7

    def __init__(self):
        self._gov_evbusu_board__registry: Dict[str, GovernanceEventBusSubscriberBoardBriefRecord] = {}
        self._gov_evbusu_board__audit: List[str] = []

    def upsert_board_brief_evbusu(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceEventBusSubscriberBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in event_bus_subscriber."""
        gov_evbusu_board__rec = GovernanceEventBusSubscriberBoardBriefRecord(
            board_brief_id=rec_id,
            governance_evbusu_stage=stage,
            risk_rating_evbusu=float(value),
        )
        self._gov_evbusu_board__registry[rec_id] = gov_evbusu_board__rec
        self._gov_evbusu_board__audit.append(f"GOV:evbusu:BoardBrief:{rec_id}={value:.2f}")
        return gov_evbusu_board__rec

    def audit_board_brief_drift(self, gov_evbusu_board__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BoardBrief threshold drift and integrity digest."""
        gov_evbusu_board__breaches = [x for x in gov_evbusu_board__obs if x < 16.0 or x > 155.0]
        gov_evbusu_board__digest_src = f"GOV:evbusu:BoardBrief:{len(gov_evbusu_board__obs)}:{len(gov_evbusu_board__breaches)}"
        gov_evbusu_board__digest = hashlib.sha256(gov_evbusu_board__digest_src.encode("utf-8")).hexdigest()[:16]
        gov_evbusu_board__ratio = round(len(gov_evbusu_board__breaches) / float(len(gov_evbusu_board__obs)), 4) if gov_evbusu_board__obs else 0.0
        return {
            "entity": "BoardBrief",
            "total": len(gov_evbusu_board__obs),
            "breaches": len(gov_evbusu_board__breaches),
            "breach_ratio": gov_evbusu_board__ratio,
            "digest": gov_evbusu_board__digest,
        }

    def filter_board_brief_above_evbusu(self, min_risk_rating: float = 33.5) -> List[GovernanceEventBusSubscriberBoardBriefRecord]:
        """Return BoardBrief records in event_bus_subscriber where risk_rating_evbusu >= threshold."""
        return [r for r in self._gov_evbusu_board__registry.values() if r.risk_rating_evbusu >= min_risk_rating]

    def export_board_brief_snapshot_evbusu(self) -> str:
        """Serialize BoardBrief event_bus_subscriber registry state as JSON snapshot."""
        gov_evbusu_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_evbusu_stage,
                "risk_rating": r.risk_rating_evbusu,
                "score": r.compute_board_brief_score_evbusu(),
            }
            for r in self._gov_evbusu_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "event_bus_subscriber", "entity": "BoardBrief", "rows": gov_evbusu_board__rows}, indent=2)
