"""Enterprise LMS Governance: Alert & Notification Dispatcher.

Domain Code: GOV | Module: governance.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
GOV_NOTIFICATION_DISPATCHER_SEED = 508
GOV_NOTIFICATION_DISPATCHER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_NOTIFICATION_DISPATCHER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceNotificationDispatcherDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.33
    risk_rating: float = 2.4
    finding_age: float = 68.0
    remediate_sla: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_notification_dispatcher_508"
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

class GovernanceNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Governance (GOV)."""

    def __init__(self, capacity: int = 208):
        self.capacity = capacity
        self._governance_notification_dispatcher_items: Dict[str, GovernanceNotificationDispatcherDescriptor] = {}
        self._governance_notification_dispatcher_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceNotificationDispatcherDescriptor) -> GovernanceNotificationDispatcherDescriptor:
        """Register PolicyCharter descriptor inside Governance notification_dispatcher."""
        uid = item.governance_uid
        self._governance_notification_dispatcher_items[uid] = item
        self._governance_notification_dispatcher_events.append(f"GOV:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_notification_dispatcher_items.values())
        if not items:
            return {"domain": "governance", "archetype": "notification_dispatcher", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceNotificationDispatcherPolicyCharterRecord:
    """Alert & Notification Dispatcher record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_nodi_stage: str = "PROPOSED"
    control_pct_nodi: float = 11.0
    gov_nodi_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "nodi", "policy_charter"])
    gov_nodi_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_nodi(self, weight: float = 1.83) -> float:
        """Evaluate nodi weighted control_pct score for PolicyCharter."""
        gov_nodi_policy_raw = (self.control_pct_nodi * weight) + 2.0
        gov_nodi_policy_clamped = max(9.0, min(108.0, gov_nodi_policy_raw))
        return round(gov_nodi_policy_clamped, 4)

    def validate_policy_charter_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter notification_dispatcher invariants and control_pct bounds [9.0, 108.0]."""
        gov_nodi_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_nodi_policy_issues.append("GOV-nodi-01: missing policy_charter_id")
        if self.control_pct_nodi < 9.0 or self.control_pct_nodi > 108.0:
            gov_nodi_policy_issues.append(f"GOV-nodi-01: control_pct={self.control_pct_nodi} outside [9.0, 108.0]")
        if self.governance_nodi_stage not in GOV_NOTIFICATION_DISPATCHER_STATES:
            gov_nodi_policy_issues.append(f"GOV-nodi-01: invalid stage {self.governance_nodi_stage}")
        return len(gov_nodi_policy_issues) == 0, gov_nodi_policy_issues


class GovernanceNotificationDispatcherPolicyCharterProcessor:
    """Alert & Notification Dispatcher processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 108
    GOV_POLICY_CHARTER_FACTOR = 1.83

    def __init__(self):
        self._gov_nodi_policy_registry: Dict[str, GovernanceNotificationDispatcherPolicyCharterRecord] = {}
        self._gov_nodi_policy_audit: List[str] = []

    def upsert_policy_charter_nodi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceNotificationDispatcherPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in notification_dispatcher."""
        gov_nodi_policy_rec = GovernanceNotificationDispatcherPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_nodi_stage=stage,
            control_pct_nodi=float(value),
        )
        self._gov_nodi_policy_registry[rec_id] = gov_nodi_policy_rec
        self._gov_nodi_policy_audit.append(f"GOV:nodi:PolicyCharter:{rec_id}={value:.2f}")
        return gov_nodi_policy_rec

    def quantiles_policy_charter_band(self, gov_nodi_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyCharter control_pct."""
        if not gov_nodi_policy_values:
            return {"entity": "PolicyCharter", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_nodi_policy_sorted = sorted(round(v * self.GOV_POLICY_CHARTER_FACTOR + 2.0, 4) for v in gov_nodi_policy_values)
        gov_nodi_policy_k = len(gov_nodi_policy_sorted) - 1
        gov_nodi_policy_p25 = gov_nodi_policy_sorted[int(0.25 * gov_nodi_policy_k)]
        gov_nodi_policy_p50 = gov_nodi_policy_sorted[int(0.50 * gov_nodi_policy_k)]
        gov_nodi_policy_p90 = gov_nodi_policy_sorted[int(0.90 * gov_nodi_policy_k)]
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "p25": gov_nodi_policy_p25,
            "p50": gov_nodi_policy_p50,
            "p90": gov_nodi_policy_p90,
        }

    def filter_policy_charter_above_nodi(self, min_control_pct: float = 9.0) -> List[GovernanceNotificationDispatcherPolicyCharterRecord]:
        """Return PolicyCharter records in notification_dispatcher where control_pct_nodi >= threshold."""
        return [r for r in self._gov_nodi_policy_registry.values() if r.control_pct_nodi >= min_control_pct]

    def export_policy_charter_snapshot_nodi(self) -> str:
        """Serialize PolicyCharter notification_dispatcher registry state as JSON snapshot."""
        gov_nodi_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_nodi_stage,
                "control_pct": r.control_pct_nodi,
                "score": r.compute_policy_charter_score_nodi(),
            }
            for r in self._gov_nodi_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "notification_dispatcher", "entity": "PolicyCharter", "rows": gov_nodi_policy_rows}, indent=2)

@dataclass
class GovernanceNotificationDispatcherControlCheckRecord:
    """Alert & Notification Dispatcher record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_nodi_stage: str = "ENFORCED"
    risk_rating_nodi: float = 21.1
    gov_nodi_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "nodi", "control_check"])
    gov_nodi_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_nodi(self, weight: float = 1.15) -> float:
        """Evaluate nodi weighted risk_rating score for ControlCheck."""
        gov_nodi_contro_raw = (self.risk_rating_nodi * weight) + 1.1
        gov_nodi_contro_clamped = max(20.0, min(137.0, gov_nodi_contro_raw))
        return round(gov_nodi_contro_clamped, 4)

    def validate_control_check_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck notification_dispatcher invariants and risk_rating bounds [20.0, 137.0]."""
        gov_nodi_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_nodi_contro_issues.append("GOV-nodi-02: missing control_check_id")
        if self.risk_rating_nodi < 20.0 or self.risk_rating_nodi > 137.0:
            gov_nodi_contro_issues.append(f"GOV-nodi-02: risk_rating={self.risk_rating_nodi} outside [20.0, 137.0]")
        if self.governance_nodi_stage not in GOV_NOTIFICATION_DISPATCHER_STATES:
            gov_nodi_contro_issues.append(f"GOV-nodi-02: invalid stage {self.governance_nodi_stage}")
        return len(gov_nodi_contro_issues) == 0, gov_nodi_contro_issues


class GovernanceNotificationDispatcherControlCheckProcessor:
    """Alert & Notification Dispatcher processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 137
    GOV_CONTROL_CHECK_FACTOR = 1.15

    def __init__(self):
        self._gov_nodi_contro_registry: Dict[str, GovernanceNotificationDispatcherControlCheckRecord] = {}
        self._gov_nodi_contro_audit: List[str] = []

    def upsert_control_check_nodi(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceNotificationDispatcherControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in notification_dispatcher."""
        gov_nodi_contro_rec = GovernanceNotificationDispatcherControlCheckRecord(
            control_check_id=rec_id,
            governance_nodi_stage=stage,
            risk_rating_nodi=float(value),
        )
        self._gov_nodi_contro_registry[rec_id] = gov_nodi_contro_rec
        self._gov_nodi_contro_audit.append(f"GOV:nodi:ControlCheck:{rec_id}={value:.2f}")
        return gov_nodi_contro_rec

    def audit_control_check_drift(self, gov_nodi_contro_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ControlCheck threshold drift and integrity digest."""
        gov_nodi_contro_breaches = [x for x in gov_nodi_contro_obs if x < 20.0 or x > 137.0]
        gov_nodi_contro_digest_src = f"GOV:nodi:ControlCheck:{len(gov_nodi_contro_obs)}:{len(gov_nodi_contro_breaches)}"
        gov_nodi_contro_digest = hashlib.sha256(gov_nodi_contro_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_nodi_contro_ratio = round(len(gov_nodi_contro_breaches) / float(len(gov_nodi_contro_obs)), 4) if gov_nodi_contro_obs else 0.0
        return {
            "entity": "ControlCheck",
            "total": len(gov_nodi_contro_obs),
            "breaches": len(gov_nodi_contro_breaches),
            "breach_ratio": gov_nodi_contro_ratio,
            "digest": gov_nodi_contro_digest,
        }

    def filter_control_check_above_nodi(self, min_risk_rating: float = 23.5) -> List[GovernanceNotificationDispatcherControlCheckRecord]:
        """Return ControlCheck records in notification_dispatcher where risk_rating_nodi >= threshold."""
        return [r for r in self._gov_nodi_contro_registry.values() if r.risk_rating_nodi >= min_risk_rating]

    def export_control_check_snapshot_nodi(self) -> str:
        """Serialize ControlCheck notification_dispatcher registry state as JSON snapshot."""
        gov_nodi_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_nodi_stage,
                "risk_rating": r.risk_rating_nodi,
                "score": r.compute_control_check_score_nodi(),
            }
            for r in self._gov_nodi_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "notification_dispatcher", "entity": "ControlCheck", "rows": gov_nodi_contro_rows}, indent=2)

@dataclass
class GovernanceNotificationDispatcherEscalationRuleRecord:
    """Alert & Notification Dispatcher record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_nodi_stage: str = "AUDITED"
    finding_age_nodi: float = 6.2
    gov_nodi_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "nodi", "escalation_rule"])
    gov_nodi_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_nodi(self, weight: float = 1.32) -> float:
        """Evaluate nodi weighted finding_age score for EscalationRule."""
        gov_nodi_escala_raw = (self.finding_age_nodi * weight) + 0.2
        gov_nodi_escala_clamped = max(6.0, min(166.0, gov_nodi_escala_raw))
        return round(gov_nodi_escala_clamped, 4)

    def validate_escalation_rule_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule notification_dispatcher invariants and finding_age bounds [6.0, 166.0]."""
        gov_nodi_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_nodi_escala_issues.append("GOV-nodi-03: missing escalation_rule_id")
        if self.finding_age_nodi < 6.0 or self.finding_age_nodi > 166.0:
            gov_nodi_escala_issues.append(f"GOV-nodi-03: finding_age={self.finding_age_nodi} outside [6.0, 166.0]")
        if self.governance_nodi_stage not in GOV_NOTIFICATION_DISPATCHER_STATES:
            gov_nodi_escala_issues.append(f"GOV-nodi-03: invalid stage {self.governance_nodi_stage}")
        return len(gov_nodi_escala_issues) == 0, gov_nodi_escala_issues


class GovernanceNotificationDispatcherEscalationRuleProcessor:
    """Alert & Notification Dispatcher processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 166
    GOV_ESCALATION_RULE_FACTOR = 1.32

    def __init__(self):
        self._gov_nodi_escala_registry: Dict[str, GovernanceNotificationDispatcherEscalationRuleRecord] = {}
        self._gov_nodi_escala_audit: List[str] = []

    def upsert_escalation_rule_nodi(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceNotificationDispatcherEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in notification_dispatcher."""
        gov_nodi_escala_rec = GovernanceNotificationDispatcherEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_nodi_stage=stage,
            finding_age_nodi=float(value),
        )
        self._gov_nodi_escala_registry[rec_id] = gov_nodi_escala_rec
        self._gov_nodi_escala_audit.append(f"GOV:nodi:EscalationRule:{rec_id}={value:.2f}")
        return gov_nodi_escala_rec

    def entropy_escalation_rule_buckets(self, gov_nodi_escala_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for EscalationRule."""
        if not gov_nodi_escala_points:
            return {"entity": "EscalationRule", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        gov_nodi_escala_lo, gov_nodi_escala_hi = min(gov_nodi_escala_points), max(gov_nodi_escala_points)
        gov_nodi_escala_span = (gov_nodi_escala_hi - gov_nodi_escala_lo) or 1.0
        gov_nodi_escala_hist = [0] * bins
        for gov_nodi_escala_p in gov_nodi_escala_points:
            gov_nodi_escala_bi = min(bins - 1, int(((gov_nodi_escala_p - gov_nodi_escala_lo) / gov_nodi_escala_span) * bins))
            gov_nodi_escala_hist[gov_nodi_escala_bi] += 1
        gov_nodi_escala_tot = float(len(gov_nodi_escala_points))
        gov_nodi_escala_ent = -sum((c / gov_nodi_escala_tot) * math.log2(c / gov_nodi_escala_tot) for c in gov_nodi_escala_hist if c > 0)
        return {
            "entity": "EscalationRule",
            "bins": gov_nodi_escala_hist,
            "entropy": round(gov_nodi_escala_ent, 4),
        }

    def filter_escalation_rule_above_nodi(self, min_finding_age: float = 13.0) -> List[GovernanceNotificationDispatcherEscalationRuleRecord]:
        """Return EscalationRule records in notification_dispatcher where finding_age_nodi >= threshold."""
        return [r for r in self._gov_nodi_escala_registry.values() if r.finding_age_nodi >= min_finding_age]

    def export_escalation_rule_snapshot_nodi(self) -> str:
        """Serialize EscalationRule notification_dispatcher registry state as JSON snapshot."""
        gov_nodi_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_nodi_stage,
                "finding_age": r.finding_age_nodi,
                "score": r.compute_escalation_rule_score_nodi(),
            }
            for r in self._gov_nodi_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "notification_dispatcher", "entity": "EscalationRule", "rows": gov_nodi_escala_rows}, indent=2)

@dataclass
class GovernanceNotificationDispatcherAttestCycleRecord:
    """Alert & Notification Dispatcher record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_nodi_stage: str = "ATTESTED"
    remediate_sla_nodi: float = 21.0
    gov_nodi_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "nodi", "attest_cycle"])
    gov_nodi_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_nodi(self, weight: float = 1.49) -> float:
        """Evaluate nodi weighted remediate_sla score for AttestCycle."""
        gov_nodi_attest_raw = (self.remediate_sla_nodi * weight) + 4.0
        gov_nodi_attest_clamped = max(17.0, min(195.0, gov_nodi_attest_raw))
        return round(gov_nodi_attest_clamped, 4)

    def validate_attest_cycle_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle notification_dispatcher invariants and remediate_sla bounds [17.0, 195.0]."""
        gov_nodi_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_nodi_attest_issues.append("GOV-nodi-04: missing attest_cycle_id")
        if self.remediate_sla_nodi < 17.0 or self.remediate_sla_nodi > 195.0:
            gov_nodi_attest_issues.append(f"GOV-nodi-04: remediate_sla={self.remediate_sla_nodi} outside [17.0, 195.0]")
        if self.governance_nodi_stage not in GOV_NOTIFICATION_DISPATCHER_STATES:
            gov_nodi_attest_issues.append(f"GOV-nodi-04: invalid stage {self.governance_nodi_stage}")
        return len(gov_nodi_attest_issues) == 0, gov_nodi_attest_issues


class GovernanceNotificationDispatcherAttestCycleProcessor:
    """Alert & Notification Dispatcher processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 195
    GOV_ATTEST_CYCLE_FACTOR = 1.49

    def __init__(self):
        self._gov_nodi_attest_registry: Dict[str, GovernanceNotificationDispatcherAttestCycleRecord] = {}
        self._gov_nodi_attest_audit: List[str] = []

    def upsert_attest_cycle_nodi(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceNotificationDispatcherAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in notification_dispatcher."""
        gov_nodi_attest_rec = GovernanceNotificationDispatcherAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_nodi_stage=stage,
            remediate_sla_nodi=float(value),
        )
        self._gov_nodi_attest_registry[rec_id] = gov_nodi_attest_rec
        self._gov_nodi_attest_audit.append(f"GOV:nodi:AttestCycle:{rec_id}={value:.2f}")
        return gov_nodi_attest_rec

    def evaluate_attest_cycle_cohort(self, gov_nodi_attest_samples: List[float]) -> Dict[str, Any]:
        """Compute AttestCycle cohort dispersion and z-score outlier count."""
        if not gov_nodi_attest_samples:
            return {"entity": "AttestCycle", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        gov_nodi_attest_scaled = [round((v * self.GOV_ATTEST_CYCLE_FACTOR) + 4.0, 4) for v in gov_nodi_attest_samples]
        gov_nodi_attest_n = len(gov_nodi_attest_scaled)
        gov_nodi_attest_mean = sum(gov_nodi_attest_scaled) / float(gov_nodi_attest_n)
        gov_nodi_attest_var = sum((x - gov_nodi_attest_mean) ** 2 for x in gov_nodi_attest_scaled) / float(gov_nodi_attest_n)
        gov_nodi_attest_std = math.sqrt(gov_nodi_attest_var) or 1e-6
        gov_nodi_attest_outliers = sum(1 for x in gov_nodi_attest_scaled if abs(x - gov_nodi_attest_mean) > 2.0 * gov_nodi_attest_std)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "count": gov_nodi_attest_n,
            "mean": round(gov_nodi_attest_mean, 4),
            "std_dev": round(gov_nodi_attest_std, 4),
            "outliers": gov_nodi_attest_outliers,
        }

    def filter_attest_cycle_above_nodi(self, min_remediate_sla: float = 27.5) -> List[GovernanceNotificationDispatcherAttestCycleRecord]:
        """Return AttestCycle records in notification_dispatcher where remediate_sla_nodi >= threshold."""
        return [r for r in self._gov_nodi_attest_registry.values() if r.remediate_sla_nodi >= min_remediate_sla]

    def export_attest_cycle_snapshot_nodi(self) -> str:
        """Serialize AttestCycle notification_dispatcher registry state as JSON snapshot."""
        gov_nodi_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_nodi_stage,
                "remediate_sla": r.remediate_sla_nodi,
                "score": r.compute_attest_cycle_score_nodi(),
            }
            for r in self._gov_nodi_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "notification_dispatcher", "entity": "AttestCycle", "rows": gov_nodi_attest_rows}, indent=2)

@dataclass
class GovernanceNotificationDispatcherRiskRegisterRecord:
    """Alert & Notification Dispatcher record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_nodi_stage: str = "PROPOSED"
    control_pct_nodi: float = 6.1
    gov_nodi_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "nodi", "risk_register"])
    gov_nodi_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_nodi(self, weight: float = 1.66) -> float:
        """Evaluate nodi weighted control_pct score for RiskRegister."""
        gov_nodi_risk_r_raw = (self.control_pct_nodi * weight) + 3.1
        gov_nodi_risk_r_clamped = max(3.0, min(74.0, gov_nodi_risk_r_raw))
        return round(gov_nodi_risk_r_clamped, 4)

    def validate_risk_register_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister notification_dispatcher invariants and control_pct bounds [3.0, 74.0]."""
        gov_nodi_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_nodi_risk_r_issues.append("GOV-nodi-05: missing risk_register_id")
        if self.control_pct_nodi < 3.0 or self.control_pct_nodi > 74.0:
            gov_nodi_risk_r_issues.append(f"GOV-nodi-05: control_pct={self.control_pct_nodi} outside [3.0, 74.0]")
        if self.governance_nodi_stage not in GOV_NOTIFICATION_DISPATCHER_STATES:
            gov_nodi_risk_r_issues.append(f"GOV-nodi-05: invalid stage {self.governance_nodi_stage}")
        return len(gov_nodi_risk_r_issues) == 0, gov_nodi_risk_r_issues


class GovernanceNotificationDispatcherRiskRegisterProcessor:
    """Alert & Notification Dispatcher processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 74
    GOV_RISK_REGISTER_FACTOR = 1.66

    def __init__(self):
        self._gov_nodi_risk_r_registry: Dict[str, GovernanceNotificationDispatcherRiskRegisterRecord] = {}
        self._gov_nodi_risk_r_audit: List[str] = []

    def upsert_risk_register_nodi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceNotificationDispatcherRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in notification_dispatcher."""
        gov_nodi_risk_r_rec = GovernanceNotificationDispatcherRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_nodi_stage=stage,
            control_pct_nodi=float(value),
        )
        self._gov_nodi_risk_r_registry[rec_id] = gov_nodi_risk_r_rec
        self._gov_nodi_risk_r_audit.append(f"GOV:nodi:RiskRegister:{rec_id}={value:.2f}")
        return gov_nodi_risk_r_rec

    def smooth_risk_register_series(self, gov_nodi_risk_r_series: List[float], alpha: float = 0.47) -> Dict[str, Any]:
        """Apply exponential smoothing over RiskRegister control_pct time series."""
        if not gov_nodi_risk_r_series:
            return {"entity": "RiskRegister", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        gov_nodi_risk_r_ema = gov_nodi_risk_r_series[0] * self.GOV_RISK_REGISTER_FACTOR
        gov_nodi_risk_r_prev = gov_nodi_risk_r_ema
        for gov_nodi_risk_r_pt in gov_nodi_risk_r_series[1:]:
            gov_nodi_risk_r_prev = gov_nodi_risk_r_ema
            gov_nodi_risk_r_adj = (gov_nodi_risk_r_pt * self.GOV_RISK_REGISTER_FACTOR) + 3.1
            gov_nodi_risk_r_ema = (alpha * gov_nodi_risk_r_adj) + ((1.0 - alpha) * gov_nodi_risk_r_ema)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "ema": round(gov_nodi_risk_r_ema, 4),
            "slope": round(gov_nodi_risk_r_ema - gov_nodi_risk_r_prev, 4),
        }

    def filter_risk_register_above_nodi(self, min_control_pct: float = 17.0) -> List[GovernanceNotificationDispatcherRiskRegisterRecord]:
        """Return RiskRegister records in notification_dispatcher where control_pct_nodi >= threshold."""
        return [r for r in self._gov_nodi_risk_r_registry.values() if r.control_pct_nodi >= min_control_pct]

    def export_risk_register_snapshot_nodi(self) -> str:
        """Serialize RiskRegister notification_dispatcher registry state as JSON snapshot."""
        gov_nodi_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_nodi_stage,
                "control_pct": r.control_pct_nodi,
                "score": r.compute_risk_register_score_nodi(),
            }
            for r in self._gov_nodi_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "notification_dispatcher", "entity": "RiskRegister", "rows": gov_nodi_risk_r_rows}, indent=2)

@dataclass
class GovernanceNotificationDispatcherBoardBriefRecord:
    """Alert & Notification Dispatcher record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_nodi_stage: str = "ENFORCED"
    risk_rating_nodi: float = 16.2
    gov_nodi_board__tags: List[str] = field(default_factory=lambda: ["GOV", "nodi", "board_brief"])
    gov_nodi_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_nodi(self, weight: float = 1.83) -> float:
        """Evaluate nodi weighted risk_rating score for BoardBrief."""
        gov_nodi_board__raw = (self.risk_rating_nodi * weight) + 2.2
        gov_nodi_board__clamped = max(14.0, min(103.0, gov_nodi_board__raw))
        return round(gov_nodi_board__clamped, 4)

    def validate_board_brief_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief notification_dispatcher invariants and risk_rating bounds [14.0, 103.0]."""
        gov_nodi_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_nodi_board__issues.append("GOV-nodi-06: missing board_brief_id")
        if self.risk_rating_nodi < 14.0 or self.risk_rating_nodi > 103.0:
            gov_nodi_board__issues.append(f"GOV-nodi-06: risk_rating={self.risk_rating_nodi} outside [14.0, 103.0]")
        if self.governance_nodi_stage not in GOV_NOTIFICATION_DISPATCHER_STATES:
            gov_nodi_board__issues.append(f"GOV-nodi-06: invalid stage {self.governance_nodi_stage}")
        return len(gov_nodi_board__issues) == 0, gov_nodi_board__issues


class GovernanceNotificationDispatcherBoardBriefProcessor:
    """Alert & Notification Dispatcher processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 103
    GOV_BOARD_BRIEF_FACTOR = 1.83

    def __init__(self):
        self._gov_nodi_board__registry: Dict[str, GovernanceNotificationDispatcherBoardBriefRecord] = {}
        self._gov_nodi_board__audit: List[str] = []

    def upsert_board_brief_nodi(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceNotificationDispatcherBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in notification_dispatcher."""
        gov_nodi_board__rec = GovernanceNotificationDispatcherBoardBriefRecord(
            board_brief_id=rec_id,
            governance_nodi_stage=stage,
            risk_rating_nodi=float(value),
        )
        self._gov_nodi_board__registry[rec_id] = gov_nodi_board__rec
        self._gov_nodi_board__audit.append(f"GOV:nodi:BoardBrief:{rec_id}={value:.2f}")
        return gov_nodi_board__rec

    def quantiles_board_brief_band(self, gov_nodi_board__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BoardBrief risk_rating."""
        if not gov_nodi_board__values:
            return {"entity": "BoardBrief", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_nodi_board__sorted = sorted(round(v * self.GOV_BOARD_BRIEF_FACTOR + 2.2, 4) for v in gov_nodi_board__values)
        gov_nodi_board__k = len(gov_nodi_board__sorted) - 1
        gov_nodi_board__p25 = gov_nodi_board__sorted[int(0.25 * gov_nodi_board__k)]
        gov_nodi_board__p50 = gov_nodi_board__sorted[int(0.50 * gov_nodi_board__k)]
        gov_nodi_board__p90 = gov_nodi_board__sorted[int(0.90 * gov_nodi_board__k)]
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "p25": gov_nodi_board__p25,
            "p50": gov_nodi_board__p50,
            "p90": gov_nodi_board__p90,
        }

    def filter_board_brief_above_nodi(self, min_risk_rating: float = 31.5) -> List[GovernanceNotificationDispatcherBoardBriefRecord]:
        """Return BoardBrief records in notification_dispatcher where risk_rating_nodi >= threshold."""
        return [r for r in self._gov_nodi_board__registry.values() if r.risk_rating_nodi >= min_risk_rating]

    def export_board_brief_snapshot_nodi(self) -> str:
        """Serialize BoardBrief notification_dispatcher registry state as JSON snapshot."""
        gov_nodi_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_nodi_stage,
                "risk_rating": r.risk_rating_nodi,
                "score": r.compute_board_brief_score_nodi(),
            }
            for r in self._gov_nodi_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "notification_dispatcher", "entity": "BoardBrief", "rows": gov_nodi_board__rows}, indent=2)
