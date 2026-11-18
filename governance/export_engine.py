"""Enterprise LMS Governance: Multi-Format Export Engine.

Domain Code: GOV | Module: governance.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_EXPORT_ENGINE_VERSION = "2.6.0"
GOV_EXPORT_ENGINE_SEED = 480
GOV_EXPORT_ENGINE_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_EXPORT_ENGINE_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceExportEngineDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.55
    risk_rating: float = 1.0
    finding_age: float = 40.0
    remediate_sla: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_export_engine_480"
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

class GovernanceExportEngineService:
    """Specialized Multi-Format Export Engine controller for Governance (GOV)."""

    def __init__(self, capacity: int = 180):
        self.capacity = capacity
        self._governance_export_engine_items: Dict[str, GovernanceExportEngineDescriptor] = {}
        self._governance_export_engine_events: List[str] = []

    def register_policy_charter_gov(self, item: GovernanceExportEngineDescriptor) -> GovernanceExportEngineDescriptor:
        """Register PolicyCharter descriptor inside Governance export_engine."""
        uid = item.governance_uid
        self._governance_export_engine_items[uid] = item
        self._governance_export_engine_events.append(f"GOV:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_control_check_gov(self) -> Dict[str, Any]:
        """Summarize control_pct and risk_rating across registered ControlCheck records."""
        items = list(self._governance_export_engine_items.values())
        if not items:
            return {"domain": "governance", "archetype": "export_engine", "count": 0, "control_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "control_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "risk_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "governance",
            "archetype": "export_engine",
            "count": len(items),
            "control_pct_avg": round(avg_m0, 4),
            "risk_rating_avg": round(avg_m1, 4),
        }

@dataclass
class GovernanceExportEnginePolicyCharterRecord:
    """Multi-Format Export Engine record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_exen_stage: str = "PROPOSED"
    control_pct_exen: float = 9.0
    gov_exen_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "exen", "policy_charter"])
    gov_exen_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_exen(self, weight: float = 1.55) -> float:
        """Evaluate exen weighted control_pct score for PolicyCharter."""
        gov_exen_policy_raw = (self.control_pct_exen * weight) + 3.0
        gov_exen_policy_clamped = max(6.0, min(80.0, gov_exen_policy_raw))
        return round(gov_exen_policy_clamped, 4)

    def validate_policy_charter_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter export_engine invariants and control_pct bounds [6.0, 80.0]."""
        gov_exen_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_exen_policy_issues.append("GOV-exen-01: missing policy_charter_id")
        if self.control_pct_exen < 6.0 or self.control_pct_exen > 80.0:
            gov_exen_policy_issues.append(f"GOV-exen-01: control_pct={self.control_pct_exen} outside [6.0, 80.0]")
        if self.governance_exen_stage not in GOV_EXPORT_ENGINE_STATES:
            gov_exen_policy_issues.append(f"GOV-exen-01: invalid stage {self.governance_exen_stage}")
        return len(gov_exen_policy_issues) == 0, gov_exen_policy_issues


class GovernanceExportEnginePolicyCharterProcessor:
    """Multi-Format Export Engine processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 80
    GOV_POLICY_CHARTER_FACTOR = 1.55

    def __init__(self):
        self._gov_exen_policy_registry: Dict[str, GovernanceExportEnginePolicyCharterRecord] = {}
        self._gov_exen_policy_audit: List[str] = []

    def upsert_policy_charter_exen(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceExportEnginePolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in export_engine."""
        gov_exen_policy_rec = GovernanceExportEnginePolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_exen_stage=stage,
            control_pct_exen=float(value),
        )
        self._gov_exen_policy_registry[rec_id] = gov_exen_policy_rec
        self._gov_exen_policy_audit.append(f"GOV:exen:PolicyCharter:{rec_id}={value:.2f}")
        return gov_exen_policy_rec

    def audit_policy_charter_drift(self, gov_exen_policy_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PolicyCharter threshold drift and integrity digest."""
        gov_exen_policy_breaches = [x for x in gov_exen_policy_obs if x < 6.0 or x > 80.0]
        gov_exen_policy_digest_src = f"GOV:exen:PolicyCharter:{len(gov_exen_policy_obs)}:{len(gov_exen_policy_breaches)}"
        gov_exen_policy_digest = hashlib.sha256(gov_exen_policy_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_exen_policy_ratio = round(len(gov_exen_policy_breaches) / float(len(gov_exen_policy_obs)), 4) if gov_exen_policy_obs else 0.0
        return {
            "entity": "PolicyCharter",
            "total": len(gov_exen_policy_obs),
            "breaches": len(gov_exen_policy_breaches),
            "breach_ratio": gov_exen_policy_ratio,
            "digest": gov_exen_policy_digest,
        }

    def filter_policy_charter_above_exen(self, min_control_pct: float = 6.0) -> List[GovernanceExportEnginePolicyCharterRecord]:
        """Return PolicyCharter records in export_engine where control_pct_exen >= threshold."""
        return [r for r in self._gov_exen_policy_registry.values() if r.control_pct_exen >= min_control_pct]

    def export_policy_charter_snapshot_exen(self) -> str:
        """Serialize PolicyCharter export_engine registry state as JSON snapshot."""
        gov_exen_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_exen_stage,
                "control_pct": r.control_pct_exen,
                "score": r.compute_policy_charter_score_exen(),
            }
            for r in self._gov_exen_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "export_engine", "entity": "PolicyCharter", "rows": gov_exen_policy_rows}, indent=2)

@dataclass
class GovernanceExportEngineControlCheckRecord:
    """Multi-Format Export Engine record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_exen_stage: str = "ENFORCED"
    risk_rating_exen: float = 21.0
    gov_exen_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "exen", "control_check"])
    gov_exen_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_exen(self, weight: float = 1.72) -> float:
        """Evaluate exen weighted risk_rating score for ControlCheck."""
        gov_exen_contro_raw = (self.risk_rating_exen * weight) + 4.0
        gov_exen_contro_clamped = max(17.0, min(109.0, gov_exen_contro_raw))
        return round(gov_exen_contro_clamped, 4)

    def validate_control_check_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck export_engine invariants and risk_rating bounds [17.0, 109.0]."""
        gov_exen_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_exen_contro_issues.append("GOV-exen-02: missing control_check_id")
        if self.risk_rating_exen < 17.0 or self.risk_rating_exen > 109.0:
            gov_exen_contro_issues.append(f"GOV-exen-02: risk_rating={self.risk_rating_exen} outside [17.0, 109.0]")
        if self.governance_exen_stage not in GOV_EXPORT_ENGINE_STATES:
            gov_exen_contro_issues.append(f"GOV-exen-02: invalid stage {self.governance_exen_stage}")
        return len(gov_exen_contro_issues) == 0, gov_exen_contro_issues


class GovernanceExportEngineControlCheckProcessor:
    """Multi-Format Export Engine processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 109
    GOV_CONTROL_CHECK_FACTOR = 1.72

    def __init__(self):
        self._gov_exen_contro_registry: Dict[str, GovernanceExportEngineControlCheckRecord] = {}
        self._gov_exen_contro_audit: List[str] = []

    def upsert_control_check_exen(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceExportEngineControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in export_engine."""
        gov_exen_contro_rec = GovernanceExportEngineControlCheckRecord(
            control_check_id=rec_id,
            governance_exen_stage=stage,
            risk_rating_exen=float(value),
        )
        self._gov_exen_contro_registry[rec_id] = gov_exen_contro_rec
        self._gov_exen_contro_audit.append(f"GOV:exen:ControlCheck:{rec_id}={value:.2f}")
        return gov_exen_contro_rec

    def entropy_control_check_buckets(self, gov_exen_contro_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ControlCheck."""
        if not gov_exen_contro_points:
            return {"entity": "ControlCheck", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        gov_exen_contro_lo, gov_exen_contro_hi = min(gov_exen_contro_points), max(gov_exen_contro_points)
        gov_exen_contro_span = (gov_exen_contro_hi - gov_exen_contro_lo) or 1.0
        gov_exen_contro_hist = [0] * bins
        for gov_exen_contro_p in gov_exen_contro_points:
            gov_exen_contro_bi = min(bins - 1, int(((gov_exen_contro_p - gov_exen_contro_lo) / gov_exen_contro_span) * bins))
            gov_exen_contro_hist[gov_exen_contro_bi] += 1
        gov_exen_contro_tot = float(len(gov_exen_contro_points))
        gov_exen_contro_ent = -sum((c / gov_exen_contro_tot) * math.log2(c / gov_exen_contro_tot) for c in gov_exen_contro_hist if c > 0)
        return {
            "entity": "ControlCheck",
            "bins": gov_exen_contro_hist,
            "entropy": round(gov_exen_contro_ent, 4),
        }

    def filter_control_check_above_exen(self, min_risk_rating: float = 20.5) -> List[GovernanceExportEngineControlCheckRecord]:
        """Return ControlCheck records in export_engine where risk_rating_exen >= threshold."""
        return [r for r in self._gov_exen_contro_registry.values() if r.risk_rating_exen >= min_risk_rating]

    def export_control_check_snapshot_exen(self) -> str:
        """Serialize ControlCheck export_engine registry state as JSON snapshot."""
        gov_exen_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_exen_stage,
                "risk_rating": r.risk_rating_exen,
                "score": r.compute_control_check_score_exen(),
            }
            for r in self._gov_exen_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "export_engine", "entity": "ControlCheck", "rows": gov_exen_contro_rows}, indent=2)

@dataclass
class GovernanceExportEngineEscalationRuleRecord:
    """Multi-Format Export Engine record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_exen_stage: str = "AUDITED"
    finding_age_exen: float = 3.3
    gov_exen_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "exen", "escalation_rule"])
    gov_exen_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_exen(self, weight: float = 1.04) -> float:
        """Evaluate exen weighted finding_age score for EscalationRule."""
        gov_exen_escala_raw = (self.finding_age_exen * weight) + 0.3
        gov_exen_escala_clamped = max(3.0, min(138.0, gov_exen_escala_raw))
        return round(gov_exen_escala_clamped, 4)

    def validate_escalation_rule_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule export_engine invariants and finding_age bounds [3.0, 138.0]."""
        gov_exen_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_exen_escala_issues.append("GOV-exen-03: missing escalation_rule_id")
        if self.finding_age_exen < 3.0 or self.finding_age_exen > 138.0:
            gov_exen_escala_issues.append(f"GOV-exen-03: finding_age={self.finding_age_exen} outside [3.0, 138.0]")
        if self.governance_exen_stage not in GOV_EXPORT_ENGINE_STATES:
            gov_exen_escala_issues.append(f"GOV-exen-03: invalid stage {self.governance_exen_stage}")
        return len(gov_exen_escala_issues) == 0, gov_exen_escala_issues


class GovernanceExportEngineEscalationRuleProcessor:
    """Multi-Format Export Engine processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 138
    GOV_ESCALATION_RULE_FACTOR = 1.04

    def __init__(self):
        self._gov_exen_escala_registry: Dict[str, GovernanceExportEngineEscalationRuleRecord] = {}
        self._gov_exen_escala_audit: List[str] = []

    def upsert_escalation_rule_exen(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceExportEngineEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in export_engine."""
        gov_exen_escala_rec = GovernanceExportEngineEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_exen_stage=stage,
            finding_age_exen=float(value),
        )
        self._gov_exen_escala_registry[rec_id] = gov_exen_escala_rec
        self._gov_exen_escala_audit.append(f"GOV:exen:EscalationRule:{rec_id}={value:.2f}")
        return gov_exen_escala_rec

    def evaluate_escalation_rule_cohort(self, gov_exen_escala_samples: List[float]) -> Dict[str, Any]:
        """Compute EscalationRule cohort dispersion and z-score outlier count."""
        if not gov_exen_escala_samples:
            return {"entity": "EscalationRule", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        gov_exen_escala_scaled = [round((v * self.GOV_ESCALATION_RULE_FACTOR) + 0.3, 4) for v in gov_exen_escala_samples]
        gov_exen_escala_n = len(gov_exen_escala_scaled)
        gov_exen_escala_mean = sum(gov_exen_escala_scaled) / float(gov_exen_escala_n)
        gov_exen_escala_var = sum((x - gov_exen_escala_mean) ** 2 for x in gov_exen_escala_scaled) / float(gov_exen_escala_n)
        gov_exen_escala_std = math.sqrt(gov_exen_escala_var) or 1e-6
        gov_exen_escala_outliers = sum(1 for x in gov_exen_escala_scaled if abs(x - gov_exen_escala_mean) > 2.0 * gov_exen_escala_std)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "count": gov_exen_escala_n,
            "mean": round(gov_exen_escala_mean, 4),
            "std_dev": round(gov_exen_escala_std, 4),
            "outliers": gov_exen_escala_outliers,
        }

    def filter_escalation_rule_above_exen(self, min_finding_age: float = 10.0) -> List[GovernanceExportEngineEscalationRuleRecord]:
        """Return EscalationRule records in export_engine where finding_age_exen >= threshold."""
        return [r for r in self._gov_exen_escala_registry.values() if r.finding_age_exen >= min_finding_age]

    def export_escalation_rule_snapshot_exen(self) -> str:
        """Serialize EscalationRule export_engine registry state as JSON snapshot."""
        gov_exen_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_exen_stage,
                "finding_age": r.finding_age_exen,
                "score": r.compute_escalation_rule_score_exen(),
            }
            for r in self._gov_exen_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "export_engine", "entity": "EscalationRule", "rows": gov_exen_escala_rows}, indent=2)

@dataclass
class GovernanceExportEngineAttestCycleRecord:
    """Multi-Format Export Engine record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_exen_stage: str = "ATTESTED"
    remediate_sla_exen: float = 15.3
    gov_exen_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "exen", "attest_cycle"])
    gov_exen_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_exen(self, weight: float = 1.21) -> float:
        """Evaluate exen weighted remediate_sla score for AttestCycle."""
        gov_exen_attest_raw = (self.remediate_sla_exen * weight) + 1.3
        gov_exen_attest_clamped = max(14.0, min(167.0, gov_exen_attest_raw))
        return round(gov_exen_attest_clamped, 4)

    def validate_attest_cycle_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle export_engine invariants and remediate_sla bounds [14.0, 167.0]."""
        gov_exen_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_exen_attest_issues.append("GOV-exen-04: missing attest_cycle_id")
        if self.remediate_sla_exen < 14.0 or self.remediate_sla_exen > 167.0:
            gov_exen_attest_issues.append(f"GOV-exen-04: remediate_sla={self.remediate_sla_exen} outside [14.0, 167.0]")
        if self.governance_exen_stage not in GOV_EXPORT_ENGINE_STATES:
            gov_exen_attest_issues.append(f"GOV-exen-04: invalid stage {self.governance_exen_stage}")
        return len(gov_exen_attest_issues) == 0, gov_exen_attest_issues


class GovernanceExportEngineAttestCycleProcessor:
    """Multi-Format Export Engine processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 167
    GOV_ATTEST_CYCLE_FACTOR = 1.21

    def __init__(self):
        self._gov_exen_attest_registry: Dict[str, GovernanceExportEngineAttestCycleRecord] = {}
        self._gov_exen_attest_audit: List[str] = []

    def upsert_attest_cycle_exen(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceExportEngineAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in export_engine."""
        gov_exen_attest_rec = GovernanceExportEngineAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_exen_stage=stage,
            remediate_sla_exen=float(value),
        )
        self._gov_exen_attest_registry[rec_id] = gov_exen_attest_rec
        self._gov_exen_attest_audit.append(f"GOV:exen:AttestCycle:{rec_id}={value:.2f}")
        return gov_exen_attest_rec

    def smooth_attest_cycle_series(self, gov_exen_attest_series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over AttestCycle remediate_sla time series."""
        if not gov_exen_attest_series:
            return {"entity": "AttestCycle", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        gov_exen_attest_ema = gov_exen_attest_series[0] * self.GOV_ATTEST_CYCLE_FACTOR
        gov_exen_attest_prev = gov_exen_attest_ema
        for gov_exen_attest_pt in gov_exen_attest_series[1:]:
            gov_exen_attest_prev = gov_exen_attest_ema
            gov_exen_attest_adj = (gov_exen_attest_pt * self.GOV_ATTEST_CYCLE_FACTOR) + 1.3
            gov_exen_attest_ema = (alpha * gov_exen_attest_adj) + ((1.0 - alpha) * gov_exen_attest_ema)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "ema": round(gov_exen_attest_ema, 4),
            "slope": round(gov_exen_attest_ema - gov_exen_attest_prev, 4),
        }

    def filter_attest_cycle_above_exen(self, min_remediate_sla: float = 24.5) -> List[GovernanceExportEngineAttestCycleRecord]:
        """Return AttestCycle records in export_engine where remediate_sla_exen >= threshold."""
        return [r for r in self._gov_exen_attest_registry.values() if r.remediate_sla_exen >= min_remediate_sla]

    def export_attest_cycle_snapshot_exen(self) -> str:
        """Serialize AttestCycle export_engine registry state as JSON snapshot."""
        gov_exen_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_exen_stage,
                "remediate_sla": r.remediate_sla_exen,
                "score": r.compute_attest_cycle_score_exen(),
            }
            for r in self._gov_exen_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "export_engine", "entity": "AttestCycle", "rows": gov_exen_attest_rows}, indent=2)

@dataclass
class GovernanceExportEngineRiskRegisterRecord:
    """Multi-Format Export Engine record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_exen_stage: str = "PROPOSED"
    control_pct_exen: float = 27.3
    gov_exen_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "exen", "risk_register"])
    gov_exen_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_exen(self, weight: float = 1.38) -> float:
        """Evaluate exen weighted control_pct score for RiskRegister."""
        gov_exen_risk_r_raw = (self.control_pct_exen * weight) + 2.3
        gov_exen_risk_r_clamped = max(25.0, min(196.0, gov_exen_risk_r_raw))
        return round(gov_exen_risk_r_clamped, 4)

    def validate_risk_register_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister export_engine invariants and control_pct bounds [25.0, 196.0]."""
        gov_exen_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_exen_risk_r_issues.append("GOV-exen-05: missing risk_register_id")
        if self.control_pct_exen < 25.0 or self.control_pct_exen > 196.0:
            gov_exen_risk_r_issues.append(f"GOV-exen-05: control_pct={self.control_pct_exen} outside [25.0, 196.0]")
        if self.governance_exen_stage not in GOV_EXPORT_ENGINE_STATES:
            gov_exen_risk_r_issues.append(f"GOV-exen-05: invalid stage {self.governance_exen_stage}")
        return len(gov_exen_risk_r_issues) == 0, gov_exen_risk_r_issues


class GovernanceExportEngineRiskRegisterProcessor:
    """Multi-Format Export Engine processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 196
    GOV_RISK_REGISTER_FACTOR = 1.38

    def __init__(self):
        self._gov_exen_risk_r_registry: Dict[str, GovernanceExportEngineRiskRegisterRecord] = {}
        self._gov_exen_risk_r_audit: List[str] = []

    def upsert_risk_register_exen(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceExportEngineRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in export_engine."""
        gov_exen_risk_r_rec = GovernanceExportEngineRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_exen_stage=stage,
            control_pct_exen=float(value),
        )
        self._gov_exen_risk_r_registry[rec_id] = gov_exen_risk_r_rec
        self._gov_exen_risk_r_audit.append(f"GOV:exen:RiskRegister:{rec_id}={value:.2f}")
        return gov_exen_risk_r_rec

    def quantiles_risk_register_band(self, gov_exen_risk_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RiskRegister control_pct."""
        if not gov_exen_risk_r_values:
            return {"entity": "RiskRegister", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_exen_risk_r_sorted = sorted(round(v * self.GOV_RISK_REGISTER_FACTOR + 2.3, 4) for v in gov_exen_risk_r_values)
        gov_exen_risk_r_k = len(gov_exen_risk_r_sorted) - 1
        gov_exen_risk_r_p25 = gov_exen_risk_r_sorted[int(0.25 * gov_exen_risk_r_k)]
        gov_exen_risk_r_p50 = gov_exen_risk_r_sorted[int(0.50 * gov_exen_risk_r_k)]
        gov_exen_risk_r_p90 = gov_exen_risk_r_sorted[int(0.90 * gov_exen_risk_r_k)]
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "p25": gov_exen_risk_r_p25,
            "p50": gov_exen_risk_r_p50,
            "p90": gov_exen_risk_r_p90,
        }

    def filter_risk_register_above_exen(self, min_control_pct: float = 39.0) -> List[GovernanceExportEngineRiskRegisterRecord]:
        """Return RiskRegister records in export_engine where control_pct_exen >= threshold."""
        return [r for r in self._gov_exen_risk_r_registry.values() if r.control_pct_exen >= min_control_pct]

    def export_risk_register_snapshot_exen(self) -> str:
        """Serialize RiskRegister export_engine registry state as JSON snapshot."""
        gov_exen_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_exen_stage,
                "control_pct": r.control_pct_exen,
                "score": r.compute_risk_register_score_exen(),
            }
            for r in self._gov_exen_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "export_engine", "entity": "RiskRegister", "rows": gov_exen_risk_r_rows}, indent=2)

@dataclass
class GovernanceExportEngineBoardBriefRecord:
    """Multi-Format Export Engine record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_exen_stage: str = "ENFORCED"
    risk_rating_exen: float = 14.3
    gov_exen_board__tags: List[str] = field(default_factory=lambda: ["GOV", "exen", "board_brief"])
    gov_exen_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_exen(self, weight: float = 1.55) -> float:
        """Evaluate exen weighted risk_rating score for BoardBrief."""
        gov_exen_board__raw = (self.risk_rating_exen * weight) + 3.3
        gov_exen_board__clamped = max(11.0, min(75.0, gov_exen_board__raw))
        return round(gov_exen_board__clamped, 4)

    def validate_board_brief_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief export_engine invariants and risk_rating bounds [11.0, 75.0]."""
        gov_exen_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_exen_board__issues.append("GOV-exen-06: missing board_brief_id")
        if self.risk_rating_exen < 11.0 or self.risk_rating_exen > 75.0:
            gov_exen_board__issues.append(f"GOV-exen-06: risk_rating={self.risk_rating_exen} outside [11.0, 75.0]")
        if self.governance_exen_stage not in GOV_EXPORT_ENGINE_STATES:
            gov_exen_board__issues.append(f"GOV-exen-06: invalid stage {self.governance_exen_stage}")
        return len(gov_exen_board__issues) == 0, gov_exen_board__issues


class GovernanceExportEngineBoardBriefProcessor:
    """Multi-Format Export Engine processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 75
    GOV_BOARD_BRIEF_FACTOR = 1.55

    def __init__(self):
        self._gov_exen_board__registry: Dict[str, GovernanceExportEngineBoardBriefRecord] = {}
        self._gov_exen_board__audit: List[str] = []

    def upsert_board_brief_exen(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceExportEngineBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in export_engine."""
        gov_exen_board__rec = GovernanceExportEngineBoardBriefRecord(
            board_brief_id=rec_id,
            governance_exen_stage=stage,
            risk_rating_exen=float(value),
        )
        self._gov_exen_board__registry[rec_id] = gov_exen_board__rec
        self._gov_exen_board__audit.append(f"GOV:exen:BoardBrief:{rec_id}={value:.2f}")
        return gov_exen_board__rec

    def audit_board_brief_drift(self, gov_exen_board__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BoardBrief threshold drift and integrity digest."""
        gov_exen_board__breaches = [x for x in gov_exen_board__obs if x < 11.0 or x > 75.0]
        gov_exen_board__digest_src = f"GOV:exen:BoardBrief:{len(gov_exen_board__obs)}:{len(gov_exen_board__breaches)}"
        gov_exen_board__digest = hashlib.sha256(gov_exen_board__digest_src.encode("utf-8")).hexdigest()[:16]
        gov_exen_board__ratio = round(len(gov_exen_board__breaches) / float(len(gov_exen_board__obs)), 4) if gov_exen_board__obs else 0.0
        return {
            "entity": "BoardBrief",
            "total": len(gov_exen_board__obs),
            "breaches": len(gov_exen_board__breaches),
            "breach_ratio": gov_exen_board__ratio,
            "digest": gov_exen_board__digest,
        }

    def filter_board_brief_above_exen(self, min_risk_rating: float = 28.5) -> List[GovernanceExportEngineBoardBriefRecord]:
        """Return BoardBrief records in export_engine where risk_rating_exen >= threshold."""
        return [r for r in self._gov_exen_board__registry.values() if r.risk_rating_exen >= min_risk_rating]

    def export_board_brief_snapshot_exen(self) -> str:
        """Serialize BoardBrief export_engine registry state as JSON snapshot."""
        gov_exen_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_exen_stage,
                "risk_rating": r.risk_rating_exen,
                "score": r.compute_board_brief_score_exen(),
            }
            for r in self._gov_exen_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "export_engine", "entity": "BoardBrief", "rows": gov_exen_board__rows}, indent=2)
