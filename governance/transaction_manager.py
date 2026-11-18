"""Enterprise LMS Governance: Transaction & Rollback Manager.

Domain Code: GOV | Module: governance.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_TRANSACTION_MANAGER_VERSION = "2.6.3"
GOV_TRANSACTION_MANAGER_SEED = 403
GOV_TRANSACTION_MANAGER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_TRANSACTION_MANAGER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceTransactionManagerDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.28
    risk_rating: float = 1.65
    finding_age: float = 53.0
    remediate_sla: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_transaction_manager_403"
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

class GovernanceTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Governance (GOV)."""

    def __init__(self):
        self._governance_locks: Dict[str, str] = {}
        self._governance_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_policy_charter_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on PolicyCharter resource_key for tx_id."""
        holder = self._governance_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._governance_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._governance_journal)
        return True

    def record_control_check_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._governance_journal.append((tx_id, key, dict(previous_state)))

    def rollback_control_check(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo ControlCheck mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._governance_journal) > mark:
            j_tx, j_key, prev = self._governance_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._governance_locks.items() if v == tx_id]:
            del self._governance_locks[rk]
        return reverted

@dataclass
class GovernanceTransactionManagerPolicyCharterRecord:
    """Transaction & Rollback Manager record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_trma_stage: str = "PROPOSED"
    control_pct_trma: float = 7.4
    gov_trma_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "trma", "policy_charter"])
    gov_trma_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_trma(self, weight: float = 1.63) -> float:
        """Evaluate trma weighted control_pct score for PolicyCharter."""
        gov_trma_policy_raw = (self.control_pct_trma * weight) + 3.4
        gov_trma_policy_clamped = max(4.0, min(153.0, gov_trma_policy_raw))
        return round(gov_trma_policy_clamped, 4)

    def validate_policy_charter_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter transaction_manager invariants and control_pct bounds [4.0, 153.0]."""
        gov_trma_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_trma_policy_issues.append("GOV-trma-01: missing policy_charter_id")
        if self.control_pct_trma < 4.0 or self.control_pct_trma > 153.0:
            gov_trma_policy_issues.append(f"GOV-trma-01: control_pct={self.control_pct_trma} outside [4.0, 153.0]")
        if self.governance_trma_stage not in GOV_TRANSACTION_MANAGER_STATES:
            gov_trma_policy_issues.append(f"GOV-trma-01: invalid stage {self.governance_trma_stage}")
        return len(gov_trma_policy_issues) == 0, gov_trma_policy_issues


class GovernanceTransactionManagerPolicyCharterProcessor:
    """Transaction & Rollback Manager processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 153
    GOV_POLICY_CHARTER_FACTOR = 1.63

    def __init__(self):
        self._gov_trma_policy_registry: Dict[str, GovernanceTransactionManagerPolicyCharterRecord] = {}
        self._gov_trma_policy_audit: List[str] = []

    def upsert_policy_charter_trma(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceTransactionManagerPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in transaction_manager."""
        gov_trma_policy_rec = GovernanceTransactionManagerPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_trma_stage=stage,
            control_pct_trma=float(value),
        )
        self._gov_trma_policy_registry[rec_id] = gov_trma_policy_rec
        self._gov_trma_policy_audit.append(f"GOV:trma:PolicyCharter:{rec_id}={value:.2f}")
        return gov_trma_policy_rec

    def quantiles_policy_charter_band(self, gov_trma_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyCharter control_pct."""
        if not gov_trma_policy_values:
            return {"entity": "PolicyCharter", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_trma_policy_sorted = sorted(round(v * self.GOV_POLICY_CHARTER_FACTOR + 3.4, 4) for v in gov_trma_policy_values)
        gov_trma_policy_k = len(gov_trma_policy_sorted) - 1
        gov_trma_policy_p25 = gov_trma_policy_sorted[int(0.25 * gov_trma_policy_k)]
        gov_trma_policy_p50 = gov_trma_policy_sorted[int(0.50 * gov_trma_policy_k)]
        gov_trma_policy_p90 = gov_trma_policy_sorted[int(0.90 * gov_trma_policy_k)]
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "p25": gov_trma_policy_p25,
            "p50": gov_trma_policy_p50,
            "p90": gov_trma_policy_p90,
        }

    def filter_policy_charter_above_trma(self, min_control_pct: float = 4.0) -> List[GovernanceTransactionManagerPolicyCharterRecord]:
        """Return PolicyCharter records in transaction_manager where control_pct_trma >= threshold."""
        return [r for r in self._gov_trma_policy_registry.values() if r.control_pct_trma >= min_control_pct]

    def export_policy_charter_snapshot_trma(self) -> str:
        """Serialize PolicyCharter transaction_manager registry state as JSON snapshot."""
        gov_trma_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_trma_stage,
                "control_pct": r.control_pct_trma,
                "score": r.compute_policy_charter_score_trma(),
            }
            for r in self._gov_trma_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "transaction_manager", "entity": "PolicyCharter", "rows": gov_trma_policy_rows}, indent=2)

@dataclass
class GovernanceTransactionManagerControlCheckRecord:
    """Transaction & Rollback Manager record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_trma_stage: str = "ENFORCED"
    risk_rating_trma: float = 16.4
    gov_trma_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "trma", "control_check"])
    gov_trma_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_trma(self, weight: float = 1.8) -> float:
        """Evaluate trma weighted risk_rating score for ControlCheck."""
        gov_trma_contro_raw = (self.risk_rating_trma * weight) + 1.4
        gov_trma_contro_clamped = max(15.0, min(182.0, gov_trma_contro_raw))
        return round(gov_trma_contro_clamped, 4)

    def validate_control_check_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck transaction_manager invariants and risk_rating bounds [15.0, 182.0]."""
        gov_trma_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_trma_contro_issues.append("GOV-trma-02: missing control_check_id")
        if self.risk_rating_trma < 15.0 or self.risk_rating_trma > 182.0:
            gov_trma_contro_issues.append(f"GOV-trma-02: risk_rating={self.risk_rating_trma} outside [15.0, 182.0]")
        if self.governance_trma_stage not in GOV_TRANSACTION_MANAGER_STATES:
            gov_trma_contro_issues.append(f"GOV-trma-02: invalid stage {self.governance_trma_stage}")
        return len(gov_trma_contro_issues) == 0, gov_trma_contro_issues


class GovernanceTransactionManagerControlCheckProcessor:
    """Transaction & Rollback Manager processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 182
    GOV_CONTROL_CHECK_FACTOR = 1.8

    def __init__(self):
        self._gov_trma_contro_registry: Dict[str, GovernanceTransactionManagerControlCheckRecord] = {}
        self._gov_trma_contro_audit: List[str] = []

    def upsert_control_check_trma(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceTransactionManagerControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in transaction_manager."""
        gov_trma_contro_rec = GovernanceTransactionManagerControlCheckRecord(
            control_check_id=rec_id,
            governance_trma_stage=stage,
            risk_rating_trma=float(value),
        )
        self._gov_trma_contro_registry[rec_id] = gov_trma_contro_rec
        self._gov_trma_contro_audit.append(f"GOV:trma:ControlCheck:{rec_id}={value:.2f}")
        return gov_trma_contro_rec

    def audit_control_check_drift(self, gov_trma_contro_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ControlCheck threshold drift and integrity digest."""
        gov_trma_contro_breaches = [x for x in gov_trma_contro_obs if x < 15.0 or x > 182.0]
        gov_trma_contro_digest_src = f"GOV:trma:ControlCheck:{len(gov_trma_contro_obs)}:{len(gov_trma_contro_breaches)}"
        gov_trma_contro_digest = hashlib.sha256(gov_trma_contro_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_trma_contro_ratio = round(len(gov_trma_contro_breaches) / float(len(gov_trma_contro_obs)), 4) if gov_trma_contro_obs else 0.0
        return {
            "entity": "ControlCheck",
            "total": len(gov_trma_contro_obs),
            "breaches": len(gov_trma_contro_breaches),
            "breach_ratio": gov_trma_contro_ratio,
            "digest": gov_trma_contro_digest,
        }

    def filter_control_check_above_trma(self, min_risk_rating: float = 18.5) -> List[GovernanceTransactionManagerControlCheckRecord]:
        """Return ControlCheck records in transaction_manager where risk_rating_trma >= threshold."""
        return [r for r in self._gov_trma_contro_registry.values() if r.risk_rating_trma >= min_risk_rating]

    def export_control_check_snapshot_trma(self) -> str:
        """Serialize ControlCheck transaction_manager registry state as JSON snapshot."""
        gov_trma_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_trma_stage,
                "risk_rating": r.risk_rating_trma,
                "score": r.compute_control_check_score_trma(),
            }
            for r in self._gov_trma_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "transaction_manager", "entity": "ControlCheck", "rows": gov_trma_contro_rows}, indent=2)

@dataclass
class GovernanceTransactionManagerEscalationRuleRecord:
    """Transaction & Rollback Manager record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_trma_stage: str = "AUDITED"
    finding_age_trma: float = 5.1
    gov_trma_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "trma", "escalation_rule"])
    gov_trma_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_trma(self, weight: float = 1.12) -> float:
        """Evaluate trma weighted finding_age score for EscalationRule."""
        gov_trma_escala_raw = (self.finding_age_trma * weight) + 4.1
        gov_trma_escala_clamped = max(1.0, min(61.0, gov_trma_escala_raw))
        return round(gov_trma_escala_clamped, 4)

    def validate_escalation_rule_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule transaction_manager invariants and finding_age bounds [1.0, 61.0]."""
        gov_trma_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_trma_escala_issues.append("GOV-trma-03: missing escalation_rule_id")
        if self.finding_age_trma < 1.0 or self.finding_age_trma > 61.0:
            gov_trma_escala_issues.append(f"GOV-trma-03: finding_age={self.finding_age_trma} outside [1.0, 61.0]")
        if self.governance_trma_stage not in GOV_TRANSACTION_MANAGER_STATES:
            gov_trma_escala_issues.append(f"GOV-trma-03: invalid stage {self.governance_trma_stage}")
        return len(gov_trma_escala_issues) == 0, gov_trma_escala_issues


class GovernanceTransactionManagerEscalationRuleProcessor:
    """Transaction & Rollback Manager processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 61
    GOV_ESCALATION_RULE_FACTOR = 1.12

    def __init__(self):
        self._gov_trma_escala_registry: Dict[str, GovernanceTransactionManagerEscalationRuleRecord] = {}
        self._gov_trma_escala_audit: List[str] = []

    def upsert_escalation_rule_trma(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceTransactionManagerEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in transaction_manager."""
        gov_trma_escala_rec = GovernanceTransactionManagerEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_trma_stage=stage,
            finding_age_trma=float(value),
        )
        self._gov_trma_escala_registry[rec_id] = gov_trma_escala_rec
        self._gov_trma_escala_audit.append(f"GOV:trma:EscalationRule:{rec_id}={value:.2f}")
        return gov_trma_escala_rec

    def entropy_escalation_rule_buckets(self, gov_trma_escala_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for EscalationRule."""
        if not gov_trma_escala_points:
            return {"entity": "EscalationRule", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        gov_trma_escala_lo, gov_trma_escala_hi = min(gov_trma_escala_points), max(gov_trma_escala_points)
        gov_trma_escala_span = (gov_trma_escala_hi - gov_trma_escala_lo) or 1.0
        gov_trma_escala_hist = [0] * bins
        for gov_trma_escala_p in gov_trma_escala_points:
            gov_trma_escala_bi = min(bins - 1, int(((gov_trma_escala_p - gov_trma_escala_lo) / gov_trma_escala_span) * bins))
            gov_trma_escala_hist[gov_trma_escala_bi] += 1
        gov_trma_escala_tot = float(len(gov_trma_escala_points))
        gov_trma_escala_ent = -sum((c / gov_trma_escala_tot) * math.log2(c / gov_trma_escala_tot) for c in gov_trma_escala_hist if c > 0)
        return {
            "entity": "EscalationRule",
            "bins": gov_trma_escala_hist,
            "entropy": round(gov_trma_escala_ent, 4),
        }

    def filter_escalation_rule_above_trma(self, min_finding_age: float = 8.0) -> List[GovernanceTransactionManagerEscalationRuleRecord]:
        """Return EscalationRule records in transaction_manager where finding_age_trma >= threshold."""
        return [r for r in self._gov_trma_escala_registry.values() if r.finding_age_trma >= min_finding_age]

    def export_escalation_rule_snapshot_trma(self) -> str:
        """Serialize EscalationRule transaction_manager registry state as JSON snapshot."""
        gov_trma_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_trma_stage,
                "finding_age": r.finding_age_trma,
                "score": r.compute_escalation_rule_score_trma(),
            }
            for r in self._gov_trma_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "transaction_manager", "entity": "EscalationRule", "rows": gov_trma_escala_rows}, indent=2)

@dataclass
class GovernanceTransactionManagerAttestCycleRecord:
    """Transaction & Rollback Manager record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_trma_stage: str = "ATTESTED"
    remediate_sla_trma: float = 14.1
    gov_trma_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "trma", "attest_cycle"])
    gov_trma_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_trma(self, weight: float = 1.29) -> float:
        """Evaluate trma weighted remediate_sla score for AttestCycle."""
        gov_trma_attest_raw = (self.remediate_sla_trma * weight) + 2.1
        gov_trma_attest_clamped = max(12.0, min(90.0, gov_trma_attest_raw))
        return round(gov_trma_attest_clamped, 4)

    def validate_attest_cycle_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle transaction_manager invariants and remediate_sla bounds [12.0, 90.0]."""
        gov_trma_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_trma_attest_issues.append("GOV-trma-04: missing attest_cycle_id")
        if self.remediate_sla_trma < 12.0 or self.remediate_sla_trma > 90.0:
            gov_trma_attest_issues.append(f"GOV-trma-04: remediate_sla={self.remediate_sla_trma} outside [12.0, 90.0]")
        if self.governance_trma_stage not in GOV_TRANSACTION_MANAGER_STATES:
            gov_trma_attest_issues.append(f"GOV-trma-04: invalid stage {self.governance_trma_stage}")
        return len(gov_trma_attest_issues) == 0, gov_trma_attest_issues


class GovernanceTransactionManagerAttestCycleProcessor:
    """Transaction & Rollback Manager processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 90
    GOV_ATTEST_CYCLE_FACTOR = 1.29

    def __init__(self):
        self._gov_trma_attest_registry: Dict[str, GovernanceTransactionManagerAttestCycleRecord] = {}
        self._gov_trma_attest_audit: List[str] = []

    def upsert_attest_cycle_trma(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceTransactionManagerAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in transaction_manager."""
        gov_trma_attest_rec = GovernanceTransactionManagerAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_trma_stage=stage,
            remediate_sla_trma=float(value),
        )
        self._gov_trma_attest_registry[rec_id] = gov_trma_attest_rec
        self._gov_trma_attest_audit.append(f"GOV:trma:AttestCycle:{rec_id}={value:.2f}")
        return gov_trma_attest_rec

    def evaluate_attest_cycle_cohort(self, gov_trma_attest_samples: List[float]) -> Dict[str, Any]:
        """Compute AttestCycle cohort dispersion and z-score outlier count."""
        if not gov_trma_attest_samples:
            return {"entity": "AttestCycle", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        gov_trma_attest_scaled = [round((v * self.GOV_ATTEST_CYCLE_FACTOR) + 2.1, 4) for v in gov_trma_attest_samples]
        gov_trma_attest_n = len(gov_trma_attest_scaled)
        gov_trma_attest_mean = sum(gov_trma_attest_scaled) / float(gov_trma_attest_n)
        gov_trma_attest_var = sum((x - gov_trma_attest_mean) ** 2 for x in gov_trma_attest_scaled) / float(gov_trma_attest_n)
        gov_trma_attest_std = math.sqrt(gov_trma_attest_var) or 1e-6
        gov_trma_attest_outliers = sum(1 for x in gov_trma_attest_scaled if abs(x - gov_trma_attest_mean) > 2.0 * gov_trma_attest_std)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "count": gov_trma_attest_n,
            "mean": round(gov_trma_attest_mean, 4),
            "std_dev": round(gov_trma_attest_std, 4),
            "outliers": gov_trma_attest_outliers,
        }

    def filter_attest_cycle_above_trma(self, min_remediate_sla: float = 22.5) -> List[GovernanceTransactionManagerAttestCycleRecord]:
        """Return AttestCycle records in transaction_manager where remediate_sla_trma >= threshold."""
        return [r for r in self._gov_trma_attest_registry.values() if r.remediate_sla_trma >= min_remediate_sla]

    def export_attest_cycle_snapshot_trma(self) -> str:
        """Serialize AttestCycle transaction_manager registry state as JSON snapshot."""
        gov_trma_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_trma_stage,
                "remediate_sla": r.remediate_sla_trma,
                "score": r.compute_attest_cycle_score_trma(),
            }
            for r in self._gov_trma_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "transaction_manager", "entity": "AttestCycle", "rows": gov_trma_attest_rows}, indent=2)

@dataclass
class GovernanceTransactionManagerRiskRegisterRecord:
    """Transaction & Rollback Manager record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_trma_stage: str = "PROPOSED"
    control_pct_trma: float = 23.1
    gov_trma_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "trma", "risk_register"])
    gov_trma_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_trma(self, weight: float = 1.46) -> float:
        """Evaluate trma weighted control_pct score for RiskRegister."""
        gov_trma_risk_r_raw = (self.control_pct_trma * weight) + 0.1
        gov_trma_risk_r_clamped = max(23.0, min(119.0, gov_trma_risk_r_raw))
        return round(gov_trma_risk_r_clamped, 4)

    def validate_risk_register_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister transaction_manager invariants and control_pct bounds [23.0, 119.0]."""
        gov_trma_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_trma_risk_r_issues.append("GOV-trma-05: missing risk_register_id")
        if self.control_pct_trma < 23.0 or self.control_pct_trma > 119.0:
            gov_trma_risk_r_issues.append(f"GOV-trma-05: control_pct={self.control_pct_trma} outside [23.0, 119.0]")
        if self.governance_trma_stage not in GOV_TRANSACTION_MANAGER_STATES:
            gov_trma_risk_r_issues.append(f"GOV-trma-05: invalid stage {self.governance_trma_stage}")
        return len(gov_trma_risk_r_issues) == 0, gov_trma_risk_r_issues


class GovernanceTransactionManagerRiskRegisterProcessor:
    """Transaction & Rollback Manager processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 119
    GOV_RISK_REGISTER_FACTOR = 1.46

    def __init__(self):
        self._gov_trma_risk_r_registry: Dict[str, GovernanceTransactionManagerRiskRegisterRecord] = {}
        self._gov_trma_risk_r_audit: List[str] = []

    def upsert_risk_register_trma(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceTransactionManagerRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in transaction_manager."""
        gov_trma_risk_r_rec = GovernanceTransactionManagerRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_trma_stage=stage,
            control_pct_trma=float(value),
        )
        self._gov_trma_risk_r_registry[rec_id] = gov_trma_risk_r_rec
        self._gov_trma_risk_r_audit.append(f"GOV:trma:RiskRegister:{rec_id}={value:.2f}")
        return gov_trma_risk_r_rec

    def smooth_risk_register_series(self, gov_trma_risk_r_series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over RiskRegister control_pct time series."""
        if not gov_trma_risk_r_series:
            return {"entity": "RiskRegister", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        gov_trma_risk_r_ema = gov_trma_risk_r_series[0] * self.GOV_RISK_REGISTER_FACTOR
        gov_trma_risk_r_prev = gov_trma_risk_r_ema
        for gov_trma_risk_r_pt in gov_trma_risk_r_series[1:]:
            gov_trma_risk_r_prev = gov_trma_risk_r_ema
            gov_trma_risk_r_adj = (gov_trma_risk_r_pt * self.GOV_RISK_REGISTER_FACTOR) + 0.1
            gov_trma_risk_r_ema = (alpha * gov_trma_risk_r_adj) + ((1.0 - alpha) * gov_trma_risk_r_ema)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "ema": round(gov_trma_risk_r_ema, 4),
            "slope": round(gov_trma_risk_r_ema - gov_trma_risk_r_prev, 4),
        }

    def filter_risk_register_above_trma(self, min_control_pct: float = 37.0) -> List[GovernanceTransactionManagerRiskRegisterRecord]:
        """Return RiskRegister records in transaction_manager where control_pct_trma >= threshold."""
        return [r for r in self._gov_trma_risk_r_registry.values() if r.control_pct_trma >= min_control_pct]

    def export_risk_register_snapshot_trma(self) -> str:
        """Serialize RiskRegister transaction_manager registry state as JSON snapshot."""
        gov_trma_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_trma_stage,
                "control_pct": r.control_pct_trma,
                "score": r.compute_risk_register_score_trma(),
            }
            for r in self._gov_trma_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "transaction_manager", "entity": "RiskRegister", "rows": gov_trma_risk_r_rows}, indent=2)

@dataclass
class GovernanceTransactionManagerBoardBriefRecord:
    """Transaction & Rollback Manager record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_trma_stage: str = "ENFORCED"
    risk_rating_trma: float = 11.8
    gov_trma_board__tags: List[str] = field(default_factory=lambda: ["GOV", "trma", "board_brief"])
    gov_trma_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_trma(self, weight: float = 1.63) -> float:
        """Evaluate trma weighted risk_rating score for BoardBrief."""
        gov_trma_board__raw = (self.risk_rating_trma * weight) + 2.8
        gov_trma_board__clamped = max(9.0, min(148.0, gov_trma_board__raw))
        return round(gov_trma_board__clamped, 4)

    def validate_board_brief_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief transaction_manager invariants and risk_rating bounds [9.0, 148.0]."""
        gov_trma_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_trma_board__issues.append("GOV-trma-06: missing board_brief_id")
        if self.risk_rating_trma < 9.0 or self.risk_rating_trma > 148.0:
            gov_trma_board__issues.append(f"GOV-trma-06: risk_rating={self.risk_rating_trma} outside [9.0, 148.0]")
        if self.governance_trma_stage not in GOV_TRANSACTION_MANAGER_STATES:
            gov_trma_board__issues.append(f"GOV-trma-06: invalid stage {self.governance_trma_stage}")
        return len(gov_trma_board__issues) == 0, gov_trma_board__issues


class GovernanceTransactionManagerBoardBriefProcessor:
    """Transaction & Rollback Manager processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 148
    GOV_BOARD_BRIEF_FACTOR = 1.63

    def __init__(self):
        self._gov_trma_board__registry: Dict[str, GovernanceTransactionManagerBoardBriefRecord] = {}
        self._gov_trma_board__audit: List[str] = []

    def upsert_board_brief_trma(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceTransactionManagerBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in transaction_manager."""
        gov_trma_board__rec = GovernanceTransactionManagerBoardBriefRecord(
            board_brief_id=rec_id,
            governance_trma_stage=stage,
            risk_rating_trma=float(value),
        )
        self._gov_trma_board__registry[rec_id] = gov_trma_board__rec
        self._gov_trma_board__audit.append(f"GOV:trma:BoardBrief:{rec_id}={value:.2f}")
        return gov_trma_board__rec

    def quantiles_board_brief_band(self, gov_trma_board__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BoardBrief risk_rating."""
        if not gov_trma_board__values:
            return {"entity": "BoardBrief", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_trma_board__sorted = sorted(round(v * self.GOV_BOARD_BRIEF_FACTOR + 2.8, 4) for v in gov_trma_board__values)
        gov_trma_board__k = len(gov_trma_board__sorted) - 1
        gov_trma_board__p25 = gov_trma_board__sorted[int(0.25 * gov_trma_board__k)]
        gov_trma_board__p50 = gov_trma_board__sorted[int(0.50 * gov_trma_board__k)]
        gov_trma_board__p90 = gov_trma_board__sorted[int(0.90 * gov_trma_board__k)]
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "p25": gov_trma_board__p25,
            "p50": gov_trma_board__p50,
            "p90": gov_trma_board__p90,
        }

    def filter_board_brief_above_trma(self, min_risk_rating: float = 26.5) -> List[GovernanceTransactionManagerBoardBriefRecord]:
        """Return BoardBrief records in transaction_manager where risk_rating_trma >= threshold."""
        return [r for r in self._gov_trma_board__registry.values() if r.risk_rating_trma >= min_risk_rating]

    def export_board_brief_snapshot_trma(self) -> str:
        """Serialize BoardBrief transaction_manager registry state as JSON snapshot."""
        gov_trma_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_trma_stage,
                "risk_rating": r.risk_rating_trma,
                "score": r.compute_board_brief_score_trma(),
            }
            for r in self._gov_trma_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "transaction_manager", "entity": "BoardBrief", "rows": gov_trma_board__rows}, indent=2)
