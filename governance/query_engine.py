"""Enterprise LMS Governance: Advanced Query Engine.

Domain Code: GOV | Module: governance.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_QUERY_ENGINE_VERSION = "2.6.6"
GOV_QUERY_ENGINE_SEED = 396
GOV_QUERY_ENGINE_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_QUERY_ENGINE_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceQueryEngineDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.71
    risk_rating: float = 1.3
    finding_age: float = 46.0
    remediate_sla: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_query_engine_396"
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

class GovernanceQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Governance (GOV)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._governance_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_policy_charter_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over PolicyCharter records."""
        matched = []
        for row in self._governance_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_control_check(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 31) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class GovernanceQueryEnginePolicyCharterRecord:
    """Advanced Query Engine record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_quen_stage: str = "PROPOSED"
    control_pct_quen: float = 23.3
    gov_quen_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "quen", "policy_charter"])
    gov_quen_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_quen(self, weight: float = 1.56) -> float:
        """Evaluate quen weighted control_pct score for PolicyCharter."""
        gov_quen_policy_raw = (self.control_pct_quen * weight) + 1.3
        gov_quen_policy_clamped = max(22.0, min(146.0, gov_quen_policy_raw))
        return round(gov_quen_policy_clamped, 4)

    def validate_policy_charter_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter query_engine invariants and control_pct bounds [22.0, 146.0]."""
        gov_quen_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_quen_policy_issues.append("GOV-quen-01: missing policy_charter_id")
        if self.control_pct_quen < 22.0 or self.control_pct_quen > 146.0:
            gov_quen_policy_issues.append(f"GOV-quen-01: control_pct={self.control_pct_quen} outside [22.0, 146.0]")
        if self.governance_quen_stage not in GOV_QUERY_ENGINE_STATES:
            gov_quen_policy_issues.append(f"GOV-quen-01: invalid stage {self.governance_quen_stage}")
        return len(gov_quen_policy_issues) == 0, gov_quen_policy_issues


class GovernanceQueryEnginePolicyCharterProcessor:
    """Advanced Query Engine processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 146
    GOV_POLICY_CHARTER_FACTOR = 1.56

    def __init__(self):
        self._gov_quen_policy_registry: Dict[str, GovernanceQueryEnginePolicyCharterRecord] = {}
        self._gov_quen_policy_audit: List[str] = []

    def upsert_policy_charter_quen(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceQueryEnginePolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in query_engine."""
        gov_quen_policy_rec = GovernanceQueryEnginePolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_quen_stage=stage,
            control_pct_quen=float(value),
        )
        self._gov_quen_policy_registry[rec_id] = gov_quen_policy_rec
        self._gov_quen_policy_audit.append(f"GOV:quen:PolicyCharter:{rec_id}={value:.2f}")
        return gov_quen_policy_rec

    def smooth_policy_charter_series(self, gov_quen_policy_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyCharter control_pct time series."""
        if not gov_quen_policy_series:
            return {"entity": "PolicyCharter", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        gov_quen_policy_ema = gov_quen_policy_series[0] * self.GOV_POLICY_CHARTER_FACTOR
        gov_quen_policy_prev = gov_quen_policy_ema
        for gov_quen_policy_pt in gov_quen_policy_series[1:]:
            gov_quen_policy_prev = gov_quen_policy_ema
            gov_quen_policy_adj = (gov_quen_policy_pt * self.GOV_POLICY_CHARTER_FACTOR) + 1.3
            gov_quen_policy_ema = (alpha * gov_quen_policy_adj) + ((1.0 - alpha) * gov_quen_policy_ema)
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "ema": round(gov_quen_policy_ema, 4),
            "slope": round(gov_quen_policy_ema - gov_quen_policy_prev, 4),
        }

    def filter_policy_charter_above_quen(self, min_control_pct: float = 22.0) -> List[GovernanceQueryEnginePolicyCharterRecord]:
        """Return PolicyCharter records in query_engine where control_pct_quen >= threshold."""
        return [r for r in self._gov_quen_policy_registry.values() if r.control_pct_quen >= min_control_pct]

    def export_policy_charter_snapshot_quen(self) -> str:
        """Serialize PolicyCharter query_engine registry state as JSON snapshot."""
        gov_quen_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_quen_stage,
                "control_pct": r.control_pct_quen,
                "score": r.compute_policy_charter_score_quen(),
            }
            for r in self._gov_quen_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "query_engine", "entity": "PolicyCharter", "rows": gov_quen_policy_rows}, indent=2)

@dataclass
class GovernanceQueryEngineControlCheckRecord:
    """Advanced Query Engine record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_quen_stage: str = "ENFORCED"
    risk_rating_quen: float = 11.3
    gov_quen_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "quen", "control_check"])
    gov_quen_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_quen(self, weight: float = 1.73) -> float:
        """Evaluate quen weighted risk_rating score for ControlCheck."""
        gov_quen_contro_raw = (self.risk_rating_quen * weight) + 3.3
        gov_quen_contro_clamped = max(8.0, min(175.0, gov_quen_contro_raw))
        return round(gov_quen_contro_clamped, 4)

    def validate_control_check_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck query_engine invariants and risk_rating bounds [8.0, 175.0]."""
        gov_quen_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_quen_contro_issues.append("GOV-quen-02: missing control_check_id")
        if self.risk_rating_quen < 8.0 or self.risk_rating_quen > 175.0:
            gov_quen_contro_issues.append(f"GOV-quen-02: risk_rating={self.risk_rating_quen} outside [8.0, 175.0]")
        if self.governance_quen_stage not in GOV_QUERY_ENGINE_STATES:
            gov_quen_contro_issues.append(f"GOV-quen-02: invalid stage {self.governance_quen_stage}")
        return len(gov_quen_contro_issues) == 0, gov_quen_contro_issues


class GovernanceQueryEngineControlCheckProcessor:
    """Advanced Query Engine processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 175
    GOV_CONTROL_CHECK_FACTOR = 1.73

    def __init__(self):
        self._gov_quen_contro_registry: Dict[str, GovernanceQueryEngineControlCheckRecord] = {}
        self._gov_quen_contro_audit: List[str] = []

    def upsert_control_check_quen(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceQueryEngineControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in query_engine."""
        gov_quen_contro_rec = GovernanceQueryEngineControlCheckRecord(
            control_check_id=rec_id,
            governance_quen_stage=stage,
            risk_rating_quen=float(value),
        )
        self._gov_quen_contro_registry[rec_id] = gov_quen_contro_rec
        self._gov_quen_contro_audit.append(f"GOV:quen:ControlCheck:{rec_id}={value:.2f}")
        return gov_quen_contro_rec

    def quantiles_control_check_band(self, gov_quen_contro_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ControlCheck risk_rating."""
        if not gov_quen_contro_values:
            return {"entity": "ControlCheck", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_quen_contro_sorted = sorted(round(v * self.GOV_CONTROL_CHECK_FACTOR + 3.3, 4) for v in gov_quen_contro_values)
        gov_quen_contro_k = len(gov_quen_contro_sorted) - 1
        gov_quen_contro_p25 = gov_quen_contro_sorted[int(0.25 * gov_quen_contro_k)]
        gov_quen_contro_p50 = gov_quen_contro_sorted[int(0.50 * gov_quen_contro_k)]
        gov_quen_contro_p90 = gov_quen_contro_sorted[int(0.90 * gov_quen_contro_k)]
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "p25": gov_quen_contro_p25,
            "p50": gov_quen_contro_p50,
            "p90": gov_quen_contro_p90,
        }

    def filter_control_check_above_quen(self, min_risk_rating: float = 11.5) -> List[GovernanceQueryEngineControlCheckRecord]:
        """Return ControlCheck records in query_engine where risk_rating_quen >= threshold."""
        return [r for r in self._gov_quen_contro_registry.values() if r.risk_rating_quen >= min_risk_rating]

    def export_control_check_snapshot_quen(self) -> str:
        """Serialize ControlCheck query_engine registry state as JSON snapshot."""
        gov_quen_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_quen_stage,
                "risk_rating": r.risk_rating_quen,
                "score": r.compute_control_check_score_quen(),
            }
            for r in self._gov_quen_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "query_engine", "entity": "ControlCheck", "rows": gov_quen_contro_rows}, indent=2)

@dataclass
class GovernanceQueryEngineEscalationRuleRecord:
    """Advanced Query Engine record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_quen_stage: str = "AUDITED"
    finding_age_quen: float = 19.6
    gov_quen_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "quen", "escalation_rule"])
    gov_quen_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_quen(self, weight: float = 1.05) -> float:
        """Evaluate quen weighted finding_age score for EscalationRule."""
        gov_quen_escala_raw = (self.finding_age_quen * weight) + 0.6
        gov_quen_escala_clamped = max(19.0, min(54.0, gov_quen_escala_raw))
        return round(gov_quen_escala_clamped, 4)

    def validate_escalation_rule_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule query_engine invariants and finding_age bounds [19.0, 54.0]."""
        gov_quen_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_quen_escala_issues.append("GOV-quen-03: missing escalation_rule_id")
        if self.finding_age_quen < 19.0 or self.finding_age_quen > 54.0:
            gov_quen_escala_issues.append(f"GOV-quen-03: finding_age={self.finding_age_quen} outside [19.0, 54.0]")
        if self.governance_quen_stage not in GOV_QUERY_ENGINE_STATES:
            gov_quen_escala_issues.append(f"GOV-quen-03: invalid stage {self.governance_quen_stage}")
        return len(gov_quen_escala_issues) == 0, gov_quen_escala_issues


class GovernanceQueryEngineEscalationRuleProcessor:
    """Advanced Query Engine processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 54
    GOV_ESCALATION_RULE_FACTOR = 1.05

    def __init__(self):
        self._gov_quen_escala_registry: Dict[str, GovernanceQueryEngineEscalationRuleRecord] = {}
        self._gov_quen_escala_audit: List[str] = []

    def upsert_escalation_rule_quen(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceQueryEngineEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in query_engine."""
        gov_quen_escala_rec = GovernanceQueryEngineEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_quen_stage=stage,
            finding_age_quen=float(value),
        )
        self._gov_quen_escala_registry[rec_id] = gov_quen_escala_rec
        self._gov_quen_escala_audit.append(f"GOV:quen:EscalationRule:{rec_id}={value:.2f}")
        return gov_quen_escala_rec

    def audit_escalation_rule_drift(self, gov_quen_escala_obs: List[float]) -> Dict[str, Any]:
        """Evaluate EscalationRule threshold drift and integrity digest."""
        gov_quen_escala_breaches = [x for x in gov_quen_escala_obs if x < 19.0 or x > 54.0]
        gov_quen_escala_digest_src = f"GOV:quen:EscalationRule:{len(gov_quen_escala_obs)}:{len(gov_quen_escala_breaches)}"
        gov_quen_escala_digest = hashlib.sha256(gov_quen_escala_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_quen_escala_ratio = round(len(gov_quen_escala_breaches) / float(len(gov_quen_escala_obs)), 4) if gov_quen_escala_obs else 0.0
        return {
            "entity": "EscalationRule",
            "total": len(gov_quen_escala_obs),
            "breaches": len(gov_quen_escala_breaches),
            "breach_ratio": gov_quen_escala_ratio,
            "digest": gov_quen_escala_digest,
        }

    def filter_escalation_rule_above_quen(self, min_finding_age: float = 26.0) -> List[GovernanceQueryEngineEscalationRuleRecord]:
        """Return EscalationRule records in query_engine where finding_age_quen >= threshold."""
        return [r for r in self._gov_quen_escala_registry.values() if r.finding_age_quen >= min_finding_age]

    def export_escalation_rule_snapshot_quen(self) -> str:
        """Serialize EscalationRule query_engine registry state as JSON snapshot."""
        gov_quen_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_quen_stage,
                "finding_age": r.finding_age_quen,
                "score": r.compute_escalation_rule_score_quen(),
            }
            for r in self._gov_quen_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "query_engine", "entity": "EscalationRule", "rows": gov_quen_escala_rows}, indent=2)

@dataclass
class GovernanceQueryEngineAttestCycleRecord:
    """Advanced Query Engine record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_quen_stage: str = "ATTESTED"
    remediate_sla_quen: float = 7.6
    gov_quen_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "quen", "attest_cycle"])
    gov_quen_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_quen(self, weight: float = 1.22) -> float:
        """Evaluate quen weighted remediate_sla score for AttestCycle."""
        gov_quen_attest_raw = (self.remediate_sla_quen * weight) + 2.6
        gov_quen_attest_clamped = max(5.0, min(83.0, gov_quen_attest_raw))
        return round(gov_quen_attest_clamped, 4)

    def validate_attest_cycle_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle query_engine invariants and remediate_sla bounds [5.0, 83.0]."""
        gov_quen_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_quen_attest_issues.append("GOV-quen-04: missing attest_cycle_id")
        if self.remediate_sla_quen < 5.0 or self.remediate_sla_quen > 83.0:
            gov_quen_attest_issues.append(f"GOV-quen-04: remediate_sla={self.remediate_sla_quen} outside [5.0, 83.0]")
        if self.governance_quen_stage not in GOV_QUERY_ENGINE_STATES:
            gov_quen_attest_issues.append(f"GOV-quen-04: invalid stage {self.governance_quen_stage}")
        return len(gov_quen_attest_issues) == 0, gov_quen_attest_issues


class GovernanceQueryEngineAttestCycleProcessor:
    """Advanced Query Engine processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 83
    GOV_ATTEST_CYCLE_FACTOR = 1.22

    def __init__(self):
        self._gov_quen_attest_registry: Dict[str, GovernanceQueryEngineAttestCycleRecord] = {}
        self._gov_quen_attest_audit: List[str] = []

    def upsert_attest_cycle_quen(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceQueryEngineAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in query_engine."""
        gov_quen_attest_rec = GovernanceQueryEngineAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_quen_stage=stage,
            remediate_sla_quen=float(value),
        )
        self._gov_quen_attest_registry[rec_id] = gov_quen_attest_rec
        self._gov_quen_attest_audit.append(f"GOV:quen:AttestCycle:{rec_id}={value:.2f}")
        return gov_quen_attest_rec

    def entropy_attest_cycle_buckets(self, gov_quen_attest_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AttestCycle."""
        if not gov_quen_attest_points:
            return {"entity": "AttestCycle", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        gov_quen_attest_lo, gov_quen_attest_hi = min(gov_quen_attest_points), max(gov_quen_attest_points)
        gov_quen_attest_span = (gov_quen_attest_hi - gov_quen_attest_lo) or 1.0
        gov_quen_attest_hist = [0] * bins
        for gov_quen_attest_p in gov_quen_attest_points:
            gov_quen_attest_bi = min(bins - 1, int(((gov_quen_attest_p - gov_quen_attest_lo) / gov_quen_attest_span) * bins))
            gov_quen_attest_hist[gov_quen_attest_bi] += 1
        gov_quen_attest_tot = float(len(gov_quen_attest_points))
        gov_quen_attest_ent = -sum((c / gov_quen_attest_tot) * math.log2(c / gov_quen_attest_tot) for c in gov_quen_attest_hist if c > 0)
        return {
            "entity": "AttestCycle",
            "bins": gov_quen_attest_hist,
            "entropy": round(gov_quen_attest_ent, 4),
        }

    def filter_attest_cycle_above_quen(self, min_remediate_sla: float = 15.5) -> List[GovernanceQueryEngineAttestCycleRecord]:
        """Return AttestCycle records in query_engine where remediate_sla_quen >= threshold."""
        return [r for r in self._gov_quen_attest_registry.values() if r.remediate_sla_quen >= min_remediate_sla]

    def export_attest_cycle_snapshot_quen(self) -> str:
        """Serialize AttestCycle query_engine registry state as JSON snapshot."""
        gov_quen_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_quen_stage,
                "remediate_sla": r.remediate_sla_quen,
                "score": r.compute_attest_cycle_score_quen(),
            }
            for r in self._gov_quen_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "query_engine", "entity": "AttestCycle", "rows": gov_quen_attest_rows}, indent=2)

@dataclass
class GovernanceQueryEngineRiskRegisterRecord:
    """Advanced Query Engine record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_quen_stage: str = "PROPOSED"
    control_pct_quen: float = 20.6
    gov_quen_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "quen", "risk_register"])
    gov_quen_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_quen(self, weight: float = 1.39) -> float:
        """Evaluate quen weighted control_pct score for RiskRegister."""
        gov_quen_risk_r_raw = (self.control_pct_quen * weight) + 4.6
        gov_quen_risk_r_clamped = max(16.0, min(112.0, gov_quen_risk_r_raw))
        return round(gov_quen_risk_r_clamped, 4)

    def validate_risk_register_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister query_engine invariants and control_pct bounds [16.0, 112.0]."""
        gov_quen_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_quen_risk_r_issues.append("GOV-quen-05: missing risk_register_id")
        if self.control_pct_quen < 16.0 or self.control_pct_quen > 112.0:
            gov_quen_risk_r_issues.append(f"GOV-quen-05: control_pct={self.control_pct_quen} outside [16.0, 112.0]")
        if self.governance_quen_stage not in GOV_QUERY_ENGINE_STATES:
            gov_quen_risk_r_issues.append(f"GOV-quen-05: invalid stage {self.governance_quen_stage}")
        return len(gov_quen_risk_r_issues) == 0, gov_quen_risk_r_issues


class GovernanceQueryEngineRiskRegisterProcessor:
    """Advanced Query Engine processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 112
    GOV_RISK_REGISTER_FACTOR = 1.39

    def __init__(self):
        self._gov_quen_risk_r_registry: Dict[str, GovernanceQueryEngineRiskRegisterRecord] = {}
        self._gov_quen_risk_r_audit: List[str] = []

    def upsert_risk_register_quen(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceQueryEngineRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in query_engine."""
        gov_quen_risk_r_rec = GovernanceQueryEngineRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_quen_stage=stage,
            control_pct_quen=float(value),
        )
        self._gov_quen_risk_r_registry[rec_id] = gov_quen_risk_r_rec
        self._gov_quen_risk_r_audit.append(f"GOV:quen:RiskRegister:{rec_id}={value:.2f}")
        return gov_quen_risk_r_rec

    def evaluate_risk_register_cohort(self, gov_quen_risk_r_samples: List[float]) -> Dict[str, Any]:
        """Compute RiskRegister cohort dispersion and z-score outlier count."""
        if not gov_quen_risk_r_samples:
            return {"entity": "RiskRegister", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        gov_quen_risk_r_scaled = [round((v * self.GOV_RISK_REGISTER_FACTOR) + 4.6, 4) for v in gov_quen_risk_r_samples]
        gov_quen_risk_r_n = len(gov_quen_risk_r_scaled)
        gov_quen_risk_r_mean = sum(gov_quen_risk_r_scaled) / float(gov_quen_risk_r_n)
        gov_quen_risk_r_var = sum((x - gov_quen_risk_r_mean) ** 2 for x in gov_quen_risk_r_scaled) / float(gov_quen_risk_r_n)
        gov_quen_risk_r_std = math.sqrt(gov_quen_risk_r_var) or 1e-6
        gov_quen_risk_r_outliers = sum(1 for x in gov_quen_risk_r_scaled if abs(x - gov_quen_risk_r_mean) > 2.0 * gov_quen_risk_r_std)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "count": gov_quen_risk_r_n,
            "mean": round(gov_quen_risk_r_mean, 4),
            "std_dev": round(gov_quen_risk_r_std, 4),
            "outliers": gov_quen_risk_r_outliers,
        }

    def filter_risk_register_above_quen(self, min_control_pct: float = 30.0) -> List[GovernanceQueryEngineRiskRegisterRecord]:
        """Return RiskRegister records in query_engine where control_pct_quen >= threshold."""
        return [r for r in self._gov_quen_risk_r_registry.values() if r.control_pct_quen >= min_control_pct]

    def export_risk_register_snapshot_quen(self) -> str:
        """Serialize RiskRegister query_engine registry state as JSON snapshot."""
        gov_quen_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_quen_stage,
                "control_pct": r.control_pct_quen,
                "score": r.compute_risk_register_score_quen(),
            }
            for r in self._gov_quen_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "query_engine", "entity": "RiskRegister", "rows": gov_quen_risk_r_rows}, indent=2)

@dataclass
class GovernanceQueryEngineBoardBriefRecord:
    """Advanced Query Engine record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_quen_stage: str = "ENFORCED"
    risk_rating_quen: float = 3.9
    gov_quen_board__tags: List[str] = field(default_factory=lambda: ["GOV", "quen", "board_brief"])
    gov_quen_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_quen(self, weight: float = 1.56) -> float:
        """Evaluate quen weighted risk_rating score for BoardBrief."""
        gov_quen_board__raw = (self.risk_rating_quen * weight) + 1.9
        gov_quen_board__clamped = max(2.0, min(141.0, gov_quen_board__raw))
        return round(gov_quen_board__clamped, 4)

    def validate_board_brief_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief query_engine invariants and risk_rating bounds [2.0, 141.0]."""
        gov_quen_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_quen_board__issues.append("GOV-quen-06: missing board_brief_id")
        if self.risk_rating_quen < 2.0 or self.risk_rating_quen > 141.0:
            gov_quen_board__issues.append(f"GOV-quen-06: risk_rating={self.risk_rating_quen} outside [2.0, 141.0]")
        if self.governance_quen_stage not in GOV_QUERY_ENGINE_STATES:
            gov_quen_board__issues.append(f"GOV-quen-06: invalid stage {self.governance_quen_stage}")
        return len(gov_quen_board__issues) == 0, gov_quen_board__issues


class GovernanceQueryEngineBoardBriefProcessor:
    """Advanced Query Engine processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 141
    GOV_BOARD_BRIEF_FACTOR = 1.56

    def __init__(self):
        self._gov_quen_board__registry: Dict[str, GovernanceQueryEngineBoardBriefRecord] = {}
        self._gov_quen_board__audit: List[str] = []

    def upsert_board_brief_quen(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceQueryEngineBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in query_engine."""
        gov_quen_board__rec = GovernanceQueryEngineBoardBriefRecord(
            board_brief_id=rec_id,
            governance_quen_stage=stage,
            risk_rating_quen=float(value),
        )
        self._gov_quen_board__registry[rec_id] = gov_quen_board__rec
        self._gov_quen_board__audit.append(f"GOV:quen:BoardBrief:{rec_id}={value:.2f}")
        return gov_quen_board__rec

    def smooth_board_brief_series(self, gov_quen_board__series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over BoardBrief risk_rating time series."""
        if not gov_quen_board__series:
            return {"entity": "BoardBrief", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        gov_quen_board__ema = gov_quen_board__series[0] * self.GOV_BOARD_BRIEF_FACTOR
        gov_quen_board__prev = gov_quen_board__ema
        for gov_quen_board__pt in gov_quen_board__series[1:]:
            gov_quen_board__prev = gov_quen_board__ema
            gov_quen_board__adj = (gov_quen_board__pt * self.GOV_BOARD_BRIEF_FACTOR) + 1.9
            gov_quen_board__ema = (alpha * gov_quen_board__adj) + ((1.0 - alpha) * gov_quen_board__ema)
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "ema": round(gov_quen_board__ema, 4),
            "slope": round(gov_quen_board__ema - gov_quen_board__prev, 4),
        }

    def filter_board_brief_above_quen(self, min_risk_rating: float = 19.5) -> List[GovernanceQueryEngineBoardBriefRecord]:
        """Return BoardBrief records in query_engine where risk_rating_quen >= threshold."""
        return [r for r in self._gov_quen_board__registry.values() if r.risk_rating_quen >= min_risk_rating]

    def export_board_brief_snapshot_quen(self) -> str:
        """Serialize BoardBrief query_engine registry state as JSON snapshot."""
        gov_quen_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_quen_stage,
                "risk_rating": r.risk_rating_quen,
                "score": r.compute_board_brief_score_quen(),
            }
            for r in self._gov_quen_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "query_engine", "entity": "BoardBrief", "rows": gov_quen_board__rows}, indent=2)
