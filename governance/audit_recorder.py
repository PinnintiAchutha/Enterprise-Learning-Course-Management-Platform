"""Enterprise LMS Governance: Cryptographic Audit Recorder.

Domain Code: GOV | Module: governance.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_AUDIT_RECORDER_VERSION = "2.6.5"
GOV_AUDIT_RECORDER_SEED = 445
GOV_AUDIT_RECORDER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_AUDIT_RECORDER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceAuditRecorderDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.7
    risk_rating: float = 2.25
    finding_age: float = 95.0
    remediate_sla: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_audit_recorder_445"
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

class GovernanceAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Governance (GOV)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"gov_audit_recorder_445_genesis").hexdigest()
        self._governance_blocks: List[Dict[str, Any]] = []

    def append_policy_charter_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable PolicyCharter audit block linked to previous SHA-256 digest."""
        prev = self._governance_blocks[-1]["block_hash"] if self._governance_blocks else self._genesis
        seq = len(self._governance_blocks) + 1
        body = {
            "seq": seq,
            "domain": "governance",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._governance_blocks.append(body)
        return body

    def verify_control_check_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full ControlCheck ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._governance_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class GovernanceAuditRecorderPolicyCharterRecord:
    """Cryptographic Audit Recorder record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_aure_stage: str = "PROPOSED"
    control_pct_aure: float = 22.9
    gov_aure_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "aure", "policy_charter"])
    gov_aure_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_aure(self, weight: float = 1.2) -> float:
        """Evaluate aure weighted control_pct score for PolicyCharter."""
        gov_aure_policy_raw = (self.control_pct_aure * weight) + 1.9
        gov_aure_policy_clamped = max(21.0, min(195.0, gov_aure_policy_raw))
        return round(gov_aure_policy_clamped, 4)

    def validate_policy_charter_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter audit_recorder invariants and control_pct bounds [21.0, 195.0]."""
        gov_aure_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_aure_policy_issues.append("GOV-aure-01: missing policy_charter_id")
        if self.control_pct_aure < 21.0 or self.control_pct_aure > 195.0:
            gov_aure_policy_issues.append(f"GOV-aure-01: control_pct={self.control_pct_aure} outside [21.0, 195.0]")
        if self.governance_aure_stage not in GOV_AUDIT_RECORDER_STATES:
            gov_aure_policy_issues.append(f"GOV-aure-01: invalid stage {self.governance_aure_stage}")
        return len(gov_aure_policy_issues) == 0, gov_aure_policy_issues


class GovernanceAuditRecorderPolicyCharterProcessor:
    """Cryptographic Audit Recorder processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 195
    GOV_POLICY_CHARTER_FACTOR = 1.2

    def __init__(self):
        self._gov_aure_policy_registry: Dict[str, GovernanceAuditRecorderPolicyCharterRecord] = {}
        self._gov_aure_policy_audit: List[str] = []

    def upsert_policy_charter_aure(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceAuditRecorderPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in audit_recorder."""
        gov_aure_policy_rec = GovernanceAuditRecorderPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_aure_stage=stage,
            control_pct_aure=float(value),
        )
        self._gov_aure_policy_registry[rec_id] = gov_aure_policy_rec
        self._gov_aure_policy_audit.append(f"GOV:aure:PolicyCharter:{rec_id}={value:.2f}")
        return gov_aure_policy_rec

    def audit_policy_charter_drift(self, gov_aure_policy_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PolicyCharter threshold drift and integrity digest."""
        gov_aure_policy_breaches = [x for x in gov_aure_policy_obs if x < 21.0 or x > 195.0]
        gov_aure_policy_digest_src = f"GOV:aure:PolicyCharter:{len(gov_aure_policy_obs)}:{len(gov_aure_policy_breaches)}"
        gov_aure_policy_digest = hashlib.sha256(gov_aure_policy_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_aure_policy_ratio = round(len(gov_aure_policy_breaches) / float(len(gov_aure_policy_obs)), 4) if gov_aure_policy_obs else 0.0
        return {
            "entity": "PolicyCharter",
            "total": len(gov_aure_policy_obs),
            "breaches": len(gov_aure_policy_breaches),
            "breach_ratio": gov_aure_policy_ratio,
            "digest": gov_aure_policy_digest,
        }

    def filter_policy_charter_above_aure(self, min_control_pct: float = 21.0) -> List[GovernanceAuditRecorderPolicyCharterRecord]:
        """Return PolicyCharter records in audit_recorder where control_pct_aure >= threshold."""
        return [r for r in self._gov_aure_policy_registry.values() if r.control_pct_aure >= min_control_pct]

    def export_policy_charter_snapshot_aure(self) -> str:
        """Serialize PolicyCharter audit_recorder registry state as JSON snapshot."""
        gov_aure_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_aure_stage,
                "control_pct": r.control_pct_aure,
                "score": r.compute_policy_charter_score_aure(),
            }
            for r in self._gov_aure_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "audit_recorder", "entity": "PolicyCharter", "rows": gov_aure_policy_rows}, indent=2)

@dataclass
class GovernanceAuditRecorderControlCheckRecord:
    """Cryptographic Audit Recorder record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_aure_stage: str = "ENFORCED"
    risk_rating_aure: float = 11.1
    gov_aure_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "aure", "control_check"])
    gov_aure_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_aure(self, weight: float = 1.37) -> float:
        """Evaluate aure weighted risk_rating score for ControlCheck."""
        gov_aure_contro_raw = (self.risk_rating_aure * weight) + 4.1
        gov_aure_contro_clamped = max(7.0, min(74.0, gov_aure_contro_raw))
        return round(gov_aure_contro_clamped, 4)

    def validate_control_check_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck audit_recorder invariants and risk_rating bounds [7.0, 74.0]."""
        gov_aure_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_aure_contro_issues.append("GOV-aure-02: missing control_check_id")
        if self.risk_rating_aure < 7.0 or self.risk_rating_aure > 74.0:
            gov_aure_contro_issues.append(f"GOV-aure-02: risk_rating={self.risk_rating_aure} outside [7.0, 74.0]")
        if self.governance_aure_stage not in GOV_AUDIT_RECORDER_STATES:
            gov_aure_contro_issues.append(f"GOV-aure-02: invalid stage {self.governance_aure_stage}")
        return len(gov_aure_contro_issues) == 0, gov_aure_contro_issues


class GovernanceAuditRecorderControlCheckProcessor:
    """Cryptographic Audit Recorder processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 74
    GOV_CONTROL_CHECK_FACTOR = 1.37

    def __init__(self):
        self._gov_aure_contro_registry: Dict[str, GovernanceAuditRecorderControlCheckRecord] = {}
        self._gov_aure_contro_audit: List[str] = []

    def upsert_control_check_aure(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceAuditRecorderControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in audit_recorder."""
        gov_aure_contro_rec = GovernanceAuditRecorderControlCheckRecord(
            control_check_id=rec_id,
            governance_aure_stage=stage,
            risk_rating_aure=float(value),
        )
        self._gov_aure_contro_registry[rec_id] = gov_aure_contro_rec
        self._gov_aure_contro_audit.append(f"GOV:aure:ControlCheck:{rec_id}={value:.2f}")
        return gov_aure_contro_rec

    def entropy_control_check_buckets(self, gov_aure_contro_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ControlCheck."""
        if not gov_aure_contro_points:
            return {"entity": "ControlCheck", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        gov_aure_contro_lo, gov_aure_contro_hi = min(gov_aure_contro_points), max(gov_aure_contro_points)
        gov_aure_contro_span = (gov_aure_contro_hi - gov_aure_contro_lo) or 1.0
        gov_aure_contro_hist = [0] * bins
        for gov_aure_contro_p in gov_aure_contro_points:
            gov_aure_contro_bi = min(bins - 1, int(((gov_aure_contro_p - gov_aure_contro_lo) / gov_aure_contro_span) * bins))
            gov_aure_contro_hist[gov_aure_contro_bi] += 1
        gov_aure_contro_tot = float(len(gov_aure_contro_points))
        gov_aure_contro_ent = -sum((c / gov_aure_contro_tot) * math.log2(c / gov_aure_contro_tot) for c in gov_aure_contro_hist if c > 0)
        return {
            "entity": "ControlCheck",
            "bins": gov_aure_contro_hist,
            "entropy": round(gov_aure_contro_ent, 4),
        }

    def filter_control_check_above_aure(self, min_risk_rating: float = 10.5) -> List[GovernanceAuditRecorderControlCheckRecord]:
        """Return ControlCheck records in audit_recorder where risk_rating_aure >= threshold."""
        return [r for r in self._gov_aure_contro_registry.values() if r.risk_rating_aure >= min_risk_rating]

    def export_control_check_snapshot_aure(self) -> str:
        """Serialize ControlCheck audit_recorder registry state as JSON snapshot."""
        gov_aure_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_aure_stage,
                "risk_rating": r.risk_rating_aure,
                "score": r.compute_control_check_score_aure(),
            }
            for r in self._gov_aure_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "audit_recorder", "entity": "ControlCheck", "rows": gov_aure_contro_rows}, indent=2)

@dataclass
class GovernanceAuditRecorderEscalationRuleRecord:
    """Cryptographic Audit Recorder record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_aure_stage: str = "AUDITED"
    finding_age_aure: float = 19.6
    gov_aure_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "aure", "escalation_rule"])
    gov_aure_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_aure(self, weight: float = 1.54) -> float:
        """Evaluate aure weighted finding_age score for EscalationRule."""
        gov_aure_escala_raw = (self.finding_age_aure * weight) + 1.6
        gov_aure_escala_clamped = max(18.0, min(103.0, gov_aure_escala_raw))
        return round(gov_aure_escala_clamped, 4)

    def validate_escalation_rule_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule audit_recorder invariants and finding_age bounds [18.0, 103.0]."""
        gov_aure_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_aure_escala_issues.append("GOV-aure-03: missing escalation_rule_id")
        if self.finding_age_aure < 18.0 or self.finding_age_aure > 103.0:
            gov_aure_escala_issues.append(f"GOV-aure-03: finding_age={self.finding_age_aure} outside [18.0, 103.0]")
        if self.governance_aure_stage not in GOV_AUDIT_RECORDER_STATES:
            gov_aure_escala_issues.append(f"GOV-aure-03: invalid stage {self.governance_aure_stage}")
        return len(gov_aure_escala_issues) == 0, gov_aure_escala_issues


class GovernanceAuditRecorderEscalationRuleProcessor:
    """Cryptographic Audit Recorder processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 103
    GOV_ESCALATION_RULE_FACTOR = 1.54

    def __init__(self):
        self._gov_aure_escala_registry: Dict[str, GovernanceAuditRecorderEscalationRuleRecord] = {}
        self._gov_aure_escala_audit: List[str] = []

    def upsert_escalation_rule_aure(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceAuditRecorderEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in audit_recorder."""
        gov_aure_escala_rec = GovernanceAuditRecorderEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_aure_stage=stage,
            finding_age_aure=float(value),
        )
        self._gov_aure_escala_registry[rec_id] = gov_aure_escala_rec
        self._gov_aure_escala_audit.append(f"GOV:aure:EscalationRule:{rec_id}={value:.2f}")
        return gov_aure_escala_rec

    def evaluate_escalation_rule_cohort(self, gov_aure_escala_samples: List[float]) -> Dict[str, Any]:
        """Compute EscalationRule cohort dispersion and z-score outlier count."""
        if not gov_aure_escala_samples:
            return {"entity": "EscalationRule", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        gov_aure_escala_scaled = [round((v * self.GOV_ESCALATION_RULE_FACTOR) + 1.6, 4) for v in gov_aure_escala_samples]
        gov_aure_escala_n = len(gov_aure_escala_scaled)
        gov_aure_escala_mean = sum(gov_aure_escala_scaled) / float(gov_aure_escala_n)
        gov_aure_escala_var = sum((x - gov_aure_escala_mean) ** 2 for x in gov_aure_escala_scaled) / float(gov_aure_escala_n)
        gov_aure_escala_std = math.sqrt(gov_aure_escala_var) or 1e-6
        gov_aure_escala_outliers = sum(1 for x in gov_aure_escala_scaled if abs(x - gov_aure_escala_mean) > 2.0 * gov_aure_escala_std)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "count": gov_aure_escala_n,
            "mean": round(gov_aure_escala_mean, 4),
            "std_dev": round(gov_aure_escala_std, 4),
            "outliers": gov_aure_escala_outliers,
        }

    def filter_escalation_rule_above_aure(self, min_finding_age: float = 25.0) -> List[GovernanceAuditRecorderEscalationRuleRecord]:
        """Return EscalationRule records in audit_recorder where finding_age_aure >= threshold."""
        return [r for r in self._gov_aure_escala_registry.values() if r.finding_age_aure >= min_finding_age]

    def export_escalation_rule_snapshot_aure(self) -> str:
        """Serialize EscalationRule audit_recorder registry state as JSON snapshot."""
        gov_aure_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_aure_stage,
                "finding_age": r.finding_age_aure,
                "score": r.compute_escalation_rule_score_aure(),
            }
            for r in self._gov_aure_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "audit_recorder", "entity": "EscalationRule", "rows": gov_aure_escala_rows}, indent=2)

@dataclass
class GovernanceAuditRecorderAttestCycleRecord:
    """Cryptographic Audit Recorder record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_aure_stage: str = "ATTESTED"
    remediate_sla_aure: float = 7.8
    gov_aure_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "aure", "attest_cycle"])
    gov_aure_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_aure(self, weight: float = 1.71) -> float:
        """Evaluate aure weighted remediate_sla score for AttestCycle."""
        gov_aure_attest_raw = (self.remediate_sla_aure * weight) + 3.8
        gov_aure_attest_clamped = max(4.0, min(132.0, gov_aure_attest_raw))
        return round(gov_aure_attest_clamped, 4)

    def validate_attest_cycle_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle audit_recorder invariants and remediate_sla bounds [4.0, 132.0]."""
        gov_aure_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_aure_attest_issues.append("GOV-aure-04: missing attest_cycle_id")
        if self.remediate_sla_aure < 4.0 or self.remediate_sla_aure > 132.0:
            gov_aure_attest_issues.append(f"GOV-aure-04: remediate_sla={self.remediate_sla_aure} outside [4.0, 132.0]")
        if self.governance_aure_stage not in GOV_AUDIT_RECORDER_STATES:
            gov_aure_attest_issues.append(f"GOV-aure-04: invalid stage {self.governance_aure_stage}")
        return len(gov_aure_attest_issues) == 0, gov_aure_attest_issues


class GovernanceAuditRecorderAttestCycleProcessor:
    """Cryptographic Audit Recorder processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 132
    GOV_ATTEST_CYCLE_FACTOR = 1.71

    def __init__(self):
        self._gov_aure_attest_registry: Dict[str, GovernanceAuditRecorderAttestCycleRecord] = {}
        self._gov_aure_attest_audit: List[str] = []

    def upsert_attest_cycle_aure(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceAuditRecorderAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in audit_recorder."""
        gov_aure_attest_rec = GovernanceAuditRecorderAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_aure_stage=stage,
            remediate_sla_aure=float(value),
        )
        self._gov_aure_attest_registry[rec_id] = gov_aure_attest_rec
        self._gov_aure_attest_audit.append(f"GOV:aure:AttestCycle:{rec_id}={value:.2f}")
        return gov_aure_attest_rec

    def smooth_attest_cycle_series(self, gov_aure_attest_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over AttestCycle remediate_sla time series."""
        if not gov_aure_attest_series:
            return {"entity": "AttestCycle", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        gov_aure_attest_ema = gov_aure_attest_series[0] * self.GOV_ATTEST_CYCLE_FACTOR
        gov_aure_attest_prev = gov_aure_attest_ema
        for gov_aure_attest_pt in gov_aure_attest_series[1:]:
            gov_aure_attest_prev = gov_aure_attest_ema
            gov_aure_attest_adj = (gov_aure_attest_pt * self.GOV_ATTEST_CYCLE_FACTOR) + 3.8
            gov_aure_attest_ema = (alpha * gov_aure_attest_adj) + ((1.0 - alpha) * gov_aure_attest_ema)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "ema": round(gov_aure_attest_ema, 4),
            "slope": round(gov_aure_attest_ema - gov_aure_attest_prev, 4),
        }

    def filter_attest_cycle_above_aure(self, min_remediate_sla: float = 14.5) -> List[GovernanceAuditRecorderAttestCycleRecord]:
        """Return AttestCycle records in audit_recorder where remediate_sla_aure >= threshold."""
        return [r for r in self._gov_aure_attest_registry.values() if r.remediate_sla_aure >= min_remediate_sla]

    def export_attest_cycle_snapshot_aure(self) -> str:
        """Serialize AttestCycle audit_recorder registry state as JSON snapshot."""
        gov_aure_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_aure_stage,
                "remediate_sla": r.remediate_sla_aure,
                "score": r.compute_attest_cycle_score_aure(),
            }
            for r in self._gov_aure_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "audit_recorder", "entity": "AttestCycle", "rows": gov_aure_attest_rows}, indent=2)

@dataclass
class GovernanceAuditRecorderRiskRegisterRecord:
    """Cryptographic Audit Recorder record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_aure_stage: str = "PROPOSED"
    control_pct_aure: float = 16.3
    gov_aure_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "aure", "risk_register"])
    gov_aure_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_aure(self, weight: float = 1.03) -> float:
        """Evaluate aure weighted control_pct score for RiskRegister."""
        gov_aure_risk_r_raw = (self.control_pct_aure * weight) + 1.3
        gov_aure_risk_r_clamped = max(15.0, min(161.0, gov_aure_risk_r_raw))
        return round(gov_aure_risk_r_clamped, 4)

    def validate_risk_register_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister audit_recorder invariants and control_pct bounds [15.0, 161.0]."""
        gov_aure_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_aure_risk_r_issues.append("GOV-aure-05: missing risk_register_id")
        if self.control_pct_aure < 15.0 or self.control_pct_aure > 161.0:
            gov_aure_risk_r_issues.append(f"GOV-aure-05: control_pct={self.control_pct_aure} outside [15.0, 161.0]")
        if self.governance_aure_stage not in GOV_AUDIT_RECORDER_STATES:
            gov_aure_risk_r_issues.append(f"GOV-aure-05: invalid stage {self.governance_aure_stage}")
        return len(gov_aure_risk_r_issues) == 0, gov_aure_risk_r_issues


class GovernanceAuditRecorderRiskRegisterProcessor:
    """Cryptographic Audit Recorder processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 161
    GOV_RISK_REGISTER_FACTOR = 1.03

    def __init__(self):
        self._gov_aure_risk_r_registry: Dict[str, GovernanceAuditRecorderRiskRegisterRecord] = {}
        self._gov_aure_risk_r_audit: List[str] = []

    def upsert_risk_register_aure(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceAuditRecorderRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in audit_recorder."""
        gov_aure_risk_r_rec = GovernanceAuditRecorderRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_aure_stage=stage,
            control_pct_aure=float(value),
        )
        self._gov_aure_risk_r_registry[rec_id] = gov_aure_risk_r_rec
        self._gov_aure_risk_r_audit.append(f"GOV:aure:RiskRegister:{rec_id}={value:.2f}")
        return gov_aure_risk_r_rec

    def quantiles_risk_register_band(self, gov_aure_risk_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RiskRegister control_pct."""
        if not gov_aure_risk_r_values:
            return {"entity": "RiskRegister", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_aure_risk_r_sorted = sorted(round(v * self.GOV_RISK_REGISTER_FACTOR + 1.3, 4) for v in gov_aure_risk_r_values)
        gov_aure_risk_r_k = len(gov_aure_risk_r_sorted) - 1
        gov_aure_risk_r_p25 = gov_aure_risk_r_sorted[int(0.25 * gov_aure_risk_r_k)]
        gov_aure_risk_r_p50 = gov_aure_risk_r_sorted[int(0.50 * gov_aure_risk_r_k)]
        gov_aure_risk_r_p90 = gov_aure_risk_r_sorted[int(0.90 * gov_aure_risk_r_k)]
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "p25": gov_aure_risk_r_p25,
            "p50": gov_aure_risk_r_p50,
            "p90": gov_aure_risk_r_p90,
        }

    def filter_risk_register_above_aure(self, min_control_pct: float = 29.0) -> List[GovernanceAuditRecorderRiskRegisterRecord]:
        """Return RiskRegister records in audit_recorder where control_pct_aure >= threshold."""
        return [r for r in self._gov_aure_risk_r_registry.values() if r.control_pct_aure >= min_control_pct]

    def export_risk_register_snapshot_aure(self) -> str:
        """Serialize RiskRegister audit_recorder registry state as JSON snapshot."""
        gov_aure_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_aure_stage,
                "control_pct": r.control_pct_aure,
                "score": r.compute_risk_register_score_aure(),
            }
            for r in self._gov_aure_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "audit_recorder", "entity": "RiskRegister", "rows": gov_aure_risk_r_rows}, indent=2)

@dataclass
class GovernanceAuditRecorderBoardBriefRecord:
    """Cryptographic Audit Recorder record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_aure_stage: str = "ENFORCED"
    risk_rating_aure: float = 4.5
    gov_aure_board__tags: List[str] = field(default_factory=lambda: ["GOV", "aure", "board_brief"])
    gov_aure_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_aure(self, weight: float = 1.2) -> float:
        """Evaluate aure weighted risk_rating score for BoardBrief."""
        gov_aure_board__raw = (self.risk_rating_aure * weight) + 3.5
        gov_aure_board__clamped = max(1.0, min(190.0, gov_aure_board__raw))
        return round(gov_aure_board__clamped, 4)

    def validate_board_brief_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief audit_recorder invariants and risk_rating bounds [1.0, 190.0]."""
        gov_aure_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_aure_board__issues.append("GOV-aure-06: missing board_brief_id")
        if self.risk_rating_aure < 1.0 or self.risk_rating_aure > 190.0:
            gov_aure_board__issues.append(f"GOV-aure-06: risk_rating={self.risk_rating_aure} outside [1.0, 190.0]")
        if self.governance_aure_stage not in GOV_AUDIT_RECORDER_STATES:
            gov_aure_board__issues.append(f"GOV-aure-06: invalid stage {self.governance_aure_stage}")
        return len(gov_aure_board__issues) == 0, gov_aure_board__issues


class GovernanceAuditRecorderBoardBriefProcessor:
    """Cryptographic Audit Recorder processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 190
    GOV_BOARD_BRIEF_FACTOR = 1.2

    def __init__(self):
        self._gov_aure_board__registry: Dict[str, GovernanceAuditRecorderBoardBriefRecord] = {}
        self._gov_aure_board__audit: List[str] = []

    def upsert_board_brief_aure(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceAuditRecorderBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in audit_recorder."""
        gov_aure_board__rec = GovernanceAuditRecorderBoardBriefRecord(
            board_brief_id=rec_id,
            governance_aure_stage=stage,
            risk_rating_aure=float(value),
        )
        self._gov_aure_board__registry[rec_id] = gov_aure_board__rec
        self._gov_aure_board__audit.append(f"GOV:aure:BoardBrief:{rec_id}={value:.2f}")
        return gov_aure_board__rec

    def audit_board_brief_drift(self, gov_aure_board__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BoardBrief threshold drift and integrity digest."""
        gov_aure_board__breaches = [x for x in gov_aure_board__obs if x < 1.0 or x > 190.0]
        gov_aure_board__digest_src = f"GOV:aure:BoardBrief:{len(gov_aure_board__obs)}:{len(gov_aure_board__breaches)}"
        gov_aure_board__digest = hashlib.sha256(gov_aure_board__digest_src.encode("utf-8")).hexdigest()[:16]
        gov_aure_board__ratio = round(len(gov_aure_board__breaches) / float(len(gov_aure_board__obs)), 4) if gov_aure_board__obs else 0.0
        return {
            "entity": "BoardBrief",
            "total": len(gov_aure_board__obs),
            "breaches": len(gov_aure_board__breaches),
            "breach_ratio": gov_aure_board__ratio,
            "digest": gov_aure_board__digest,
        }

    def filter_board_brief_above_aure(self, min_risk_rating: float = 18.5) -> List[GovernanceAuditRecorderBoardBriefRecord]:
        """Return BoardBrief records in audit_recorder where risk_rating_aure >= threshold."""
        return [r for r in self._gov_aure_board__registry.values() if r.risk_rating_aure >= min_risk_rating]

    def export_board_brief_snapshot_aure(self) -> str:
        """Serialize BoardBrief audit_recorder registry state as JSON snapshot."""
        gov_aure_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_aure_stage,
                "risk_rating": r.risk_rating_aure,
                "score": r.compute_board_brief_score_aure(),
            }
            for r in self._gov_aure_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "audit_recorder", "entity": "BoardBrief", "rows": gov_aure_board__rows}, indent=2)
