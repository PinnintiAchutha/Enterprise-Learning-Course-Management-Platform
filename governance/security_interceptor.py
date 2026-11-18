"""Enterprise LMS Governance: Security Boundary Interceptor.

Domain Code: GOV | Module: governance.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_SECURITY_INTERCEPTOR_VERSION = "2.6.7"
GOV_SECURITY_INTERCEPTOR_SEED = 487
GOV_SECURITY_INTERCEPTOR_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_SECURITY_INTERCEPTOR_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceSecurityInterceptorDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.62
    risk_rating: float = 1.35
    finding_age: float = 47.0
    remediate_sla: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_security_interceptor_487"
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

class GovernanceSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Governance (GOV)."""

    def __init__(self, capacity: float = 27.0, refill_per_sec: float = 4.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._governance_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_policy_charter_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for PolicyCharter actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._governance_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._governance_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._governance_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_control_check_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from ControlCheck input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class GovernanceSecurityInterceptorPolicyCharterRecord:
    """Security Boundary Interceptor record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_sein_stage: str = "PROPOSED"
    control_pct_sein: float = 13.4
    gov_sein_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "policy_charter"])
    gov_sein_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted control_pct score for PolicyCharter."""
        gov_sein_policy_raw = (self.control_pct_sein * weight) + 0.4
        gov_sein_policy_clamped = max(13.0, min(87.0, gov_sein_policy_raw))
        return round(gov_sein_policy_clamped, 4)

    def validate_policy_charter_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter security_interceptor invariants and control_pct bounds [13.0, 87.0]."""
        gov_sein_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_sein_policy_issues.append("GOV-sein-01: missing policy_charter_id")
        if self.control_pct_sein < 13.0 or self.control_pct_sein > 87.0:
            gov_sein_policy_issues.append(f"GOV-sein-01: control_pct={self.control_pct_sein} outside [13.0, 87.0]")
        if self.governance_sein_stage not in GOV_SECURITY_INTERCEPTOR_STATES:
            gov_sein_policy_issues.append(f"GOV-sein-01: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_policy_issues) == 0, gov_sein_policy_issues


class GovernanceSecurityInterceptorPolicyCharterProcessor:
    """Security Boundary Interceptor processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 87
    GOV_POLICY_CHARTER_FACTOR = 1.62

    def __init__(self):
        self._gov_sein_policy_registry: Dict[str, GovernanceSecurityInterceptorPolicyCharterRecord] = {}
        self._gov_sein_policy_audit: List[str] = []

    def upsert_policy_charter_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceSecurityInterceptorPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in security_interceptor."""
        gov_sein_policy_rec = GovernanceSecurityInterceptorPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_sein_stage=stage,
            control_pct_sein=float(value),
        )
        self._gov_sein_policy_registry[rec_id] = gov_sein_policy_rec
        self._gov_sein_policy_audit.append(f"GOV:sein:PolicyCharter:{rec_id}={value:.2f}")
        return gov_sein_policy_rec

    def entropy_policy_charter_buckets(self, gov_sein_policy_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PolicyCharter."""
        if not gov_sein_policy_points:
            return {"entity": "PolicyCharter", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        gov_sein_policy_lo, gov_sein_policy_hi = min(gov_sein_policy_points), max(gov_sein_policy_points)
        gov_sein_policy_span = (gov_sein_policy_hi - gov_sein_policy_lo) or 1.0
        gov_sein_policy_hist = [0] * bins
        for gov_sein_policy_p in gov_sein_policy_points:
            gov_sein_policy_bi = min(bins - 1, int(((gov_sein_policy_p - gov_sein_policy_lo) / gov_sein_policy_span) * bins))
            gov_sein_policy_hist[gov_sein_policy_bi] += 1
        gov_sein_policy_tot = float(len(gov_sein_policy_points))
        gov_sein_policy_ent = -sum((c / gov_sein_policy_tot) * math.log2(c / gov_sein_policy_tot) for c in gov_sein_policy_hist if c > 0)
        return {
            "entity": "PolicyCharter",
            "bins": gov_sein_policy_hist,
            "entropy": round(gov_sein_policy_ent, 4),
        }

    def filter_policy_charter_above_sein(self, min_control_pct: float = 13.0) -> List[GovernanceSecurityInterceptorPolicyCharterRecord]:
        """Return PolicyCharter records in security_interceptor where control_pct_sein >= threshold."""
        return [r for r in self._gov_sein_policy_registry.values() if r.control_pct_sein >= min_control_pct]

    def export_policy_charter_snapshot_sein(self) -> str:
        """Serialize PolicyCharter security_interceptor registry state as JSON snapshot."""
        gov_sein_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_sein_stage,
                "control_pct": r.control_pct_sein,
                "score": r.compute_policy_charter_score_sein(),
            }
            for r in self._gov_sein_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "security_interceptor", "entity": "PolicyCharter", "rows": gov_sein_policy_rows}, indent=2)

@dataclass
class GovernanceSecurityInterceptorControlCheckRecord:
    """Security Boundary Interceptor record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_sein_stage: str = "ENFORCED"
    risk_rating_sein: float = 26.1
    gov_sein_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "control_check"])
    gov_sein_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted risk_rating score for ControlCheck."""
        gov_sein_contro_raw = (self.risk_rating_sein * weight) + 2.1
        gov_sein_contro_clamped = max(24.0, min(116.0, gov_sein_contro_raw))
        return round(gov_sein_contro_clamped, 4)

    def validate_control_check_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck security_interceptor invariants and risk_rating bounds [24.0, 116.0]."""
        gov_sein_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_sein_contro_issues.append("GOV-sein-02: missing control_check_id")
        if self.risk_rating_sein < 24.0 or self.risk_rating_sein > 116.0:
            gov_sein_contro_issues.append(f"GOV-sein-02: risk_rating={self.risk_rating_sein} outside [24.0, 116.0]")
        if self.governance_sein_stage not in GOV_SECURITY_INTERCEPTOR_STATES:
            gov_sein_contro_issues.append(f"GOV-sein-02: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_contro_issues) == 0, gov_sein_contro_issues


class GovernanceSecurityInterceptorControlCheckProcessor:
    """Security Boundary Interceptor processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 116
    GOV_CONTROL_CHECK_FACTOR = 1.79

    def __init__(self):
        self._gov_sein_contro_registry: Dict[str, GovernanceSecurityInterceptorControlCheckRecord] = {}
        self._gov_sein_contro_audit: List[str] = []

    def upsert_control_check_sein(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceSecurityInterceptorControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in security_interceptor."""
        gov_sein_contro_rec = GovernanceSecurityInterceptorControlCheckRecord(
            control_check_id=rec_id,
            governance_sein_stage=stage,
            risk_rating_sein=float(value),
        )
        self._gov_sein_contro_registry[rec_id] = gov_sein_contro_rec
        self._gov_sein_contro_audit.append(f"GOV:sein:ControlCheck:{rec_id}={value:.2f}")
        return gov_sein_contro_rec

    def evaluate_control_check_cohort(self, gov_sein_contro_samples: List[float]) -> Dict[str, Any]:
        """Compute ControlCheck cohort dispersion and z-score outlier count."""
        if not gov_sein_contro_samples:
            return {"entity": "ControlCheck", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        gov_sein_contro_scaled = [round((v * self.GOV_CONTROL_CHECK_FACTOR) + 2.1, 4) for v in gov_sein_contro_samples]
        gov_sein_contro_n = len(gov_sein_contro_scaled)
        gov_sein_contro_mean = sum(gov_sein_contro_scaled) / float(gov_sein_contro_n)
        gov_sein_contro_var = sum((x - gov_sein_contro_mean) ** 2 for x in gov_sein_contro_scaled) / float(gov_sein_contro_n)
        gov_sein_contro_std = math.sqrt(gov_sein_contro_var) or 1e-6
        gov_sein_contro_outliers = sum(1 for x in gov_sein_contro_scaled if abs(x - gov_sein_contro_mean) > 2.0 * gov_sein_contro_std)
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "count": gov_sein_contro_n,
            "mean": round(gov_sein_contro_mean, 4),
            "std_dev": round(gov_sein_contro_std, 4),
            "outliers": gov_sein_contro_outliers,
        }

    def filter_control_check_above_sein(self, min_risk_rating: float = 27.5) -> List[GovernanceSecurityInterceptorControlCheckRecord]:
        """Return ControlCheck records in security_interceptor where risk_rating_sein >= threshold."""
        return [r for r in self._gov_sein_contro_registry.values() if r.risk_rating_sein >= min_risk_rating]

    def export_control_check_snapshot_sein(self) -> str:
        """Serialize ControlCheck security_interceptor registry state as JSON snapshot."""
        gov_sein_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_sein_stage,
                "risk_rating": r.risk_rating_sein,
                "score": r.compute_control_check_score_sein(),
            }
            for r in self._gov_sein_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "security_interceptor", "entity": "ControlCheck", "rows": gov_sein_contro_rows}, indent=2)

@dataclass
class GovernanceSecurityInterceptorEscalationRuleRecord:
    """Security Boundary Interceptor record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_sein_stage: str = "AUDITED"
    finding_age_sein: float = 13.8
    gov_sein_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "escalation_rule"])
    gov_sein_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_sein(self, weight: float = 1.11) -> float:
        """Evaluate sein weighted finding_age score for EscalationRule."""
        gov_sein_escala_raw = (self.finding_age_sein * weight) + 3.8
        gov_sein_escala_clamped = max(10.0, min(145.0, gov_sein_escala_raw))
        return round(gov_sein_escala_clamped, 4)

    def validate_escalation_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule security_interceptor invariants and finding_age bounds [10.0, 145.0]."""
        gov_sein_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_sein_escala_issues.append("GOV-sein-03: missing escalation_rule_id")
        if self.finding_age_sein < 10.0 or self.finding_age_sein > 145.0:
            gov_sein_escala_issues.append(f"GOV-sein-03: finding_age={self.finding_age_sein} outside [10.0, 145.0]")
        if self.governance_sein_stage not in GOV_SECURITY_INTERCEPTOR_STATES:
            gov_sein_escala_issues.append(f"GOV-sein-03: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_escala_issues) == 0, gov_sein_escala_issues


class GovernanceSecurityInterceptorEscalationRuleProcessor:
    """Security Boundary Interceptor processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 145
    GOV_ESCALATION_RULE_FACTOR = 1.11

    def __init__(self):
        self._gov_sein_escala_registry: Dict[str, GovernanceSecurityInterceptorEscalationRuleRecord] = {}
        self._gov_sein_escala_audit: List[str] = []

    def upsert_escalation_rule_sein(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceSecurityInterceptorEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in security_interceptor."""
        gov_sein_escala_rec = GovernanceSecurityInterceptorEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_sein_stage=stage,
            finding_age_sein=float(value),
        )
        self._gov_sein_escala_registry[rec_id] = gov_sein_escala_rec
        self._gov_sein_escala_audit.append(f"GOV:sein:EscalationRule:{rec_id}={value:.2f}")
        return gov_sein_escala_rec

    def smooth_escalation_rule_series(self, gov_sein_escala_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over EscalationRule finding_age time series."""
        if not gov_sein_escala_series:
            return {"entity": "EscalationRule", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        gov_sein_escala_ema = gov_sein_escala_series[0] * self.GOV_ESCALATION_RULE_FACTOR
        gov_sein_escala_prev = gov_sein_escala_ema
        for gov_sein_escala_pt in gov_sein_escala_series[1:]:
            gov_sein_escala_prev = gov_sein_escala_ema
            gov_sein_escala_adj = (gov_sein_escala_pt * self.GOV_ESCALATION_RULE_FACTOR) + 3.8
            gov_sein_escala_ema = (alpha * gov_sein_escala_adj) + ((1.0 - alpha) * gov_sein_escala_ema)
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "ema": round(gov_sein_escala_ema, 4),
            "slope": round(gov_sein_escala_ema - gov_sein_escala_prev, 4),
        }

    def filter_escalation_rule_above_sein(self, min_finding_age: float = 17.0) -> List[GovernanceSecurityInterceptorEscalationRuleRecord]:
        """Return EscalationRule records in security_interceptor where finding_age_sein >= threshold."""
        return [r for r in self._gov_sein_escala_registry.values() if r.finding_age_sein >= min_finding_age]

    def export_escalation_rule_snapshot_sein(self) -> str:
        """Serialize EscalationRule security_interceptor registry state as JSON snapshot."""
        gov_sein_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_sein_stage,
                "finding_age": r.finding_age_sein,
                "score": r.compute_escalation_rule_score_sein(),
            }
            for r in self._gov_sein_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "security_interceptor", "entity": "EscalationRule", "rows": gov_sein_escala_rows}, indent=2)

@dataclass
class GovernanceSecurityInterceptorAttestCycleRecord:
    """Security Boundary Interceptor record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_sein_stage: str = "ATTESTED"
    remediate_sla_sein: float = 21.8
    gov_sein_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "attest_cycle"])
    gov_sein_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_sein(self, weight: float = 1.28) -> float:
        """Evaluate sein weighted remediate_sla score for AttestCycle."""
        gov_sein_attest_raw = (self.remediate_sla_sein * weight) + 0.8
        gov_sein_attest_clamped = max(21.0, min(174.0, gov_sein_attest_raw))
        return round(gov_sein_attest_clamped, 4)

    def validate_attest_cycle_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle security_interceptor invariants and remediate_sla bounds [21.0, 174.0]."""
        gov_sein_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_sein_attest_issues.append("GOV-sein-04: missing attest_cycle_id")
        if self.remediate_sla_sein < 21.0 or self.remediate_sla_sein > 174.0:
            gov_sein_attest_issues.append(f"GOV-sein-04: remediate_sla={self.remediate_sla_sein} outside [21.0, 174.0]")
        if self.governance_sein_stage not in GOV_SECURITY_INTERCEPTOR_STATES:
            gov_sein_attest_issues.append(f"GOV-sein-04: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_attest_issues) == 0, gov_sein_attest_issues


class GovernanceSecurityInterceptorAttestCycleProcessor:
    """Security Boundary Interceptor processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 174
    GOV_ATTEST_CYCLE_FACTOR = 1.28

    def __init__(self):
        self._gov_sein_attest_registry: Dict[str, GovernanceSecurityInterceptorAttestCycleRecord] = {}
        self._gov_sein_attest_audit: List[str] = []

    def upsert_attest_cycle_sein(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceSecurityInterceptorAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in security_interceptor."""
        gov_sein_attest_rec = GovernanceSecurityInterceptorAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_sein_stage=stage,
            remediate_sla_sein=float(value),
        )
        self._gov_sein_attest_registry[rec_id] = gov_sein_attest_rec
        self._gov_sein_attest_audit.append(f"GOV:sein:AttestCycle:{rec_id}={value:.2f}")
        return gov_sein_attest_rec

    def quantiles_attest_cycle_band(self, gov_sein_attest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AttestCycle remediate_sla."""
        if not gov_sein_attest_values:
            return {"entity": "AttestCycle", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_sein_attest_sorted = sorted(round(v * self.GOV_ATTEST_CYCLE_FACTOR + 0.8, 4) for v in gov_sein_attest_values)
        gov_sein_attest_k = len(gov_sein_attest_sorted) - 1
        gov_sein_attest_p25 = gov_sein_attest_sorted[int(0.25 * gov_sein_attest_k)]
        gov_sein_attest_p50 = gov_sein_attest_sorted[int(0.50 * gov_sein_attest_k)]
        gov_sein_attest_p90 = gov_sein_attest_sorted[int(0.90 * gov_sein_attest_k)]
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "p25": gov_sein_attest_p25,
            "p50": gov_sein_attest_p50,
            "p90": gov_sein_attest_p90,
        }

    def filter_attest_cycle_above_sein(self, min_remediate_sla: float = 31.5) -> List[GovernanceSecurityInterceptorAttestCycleRecord]:
        """Return AttestCycle records in security_interceptor where remediate_sla_sein >= threshold."""
        return [r for r in self._gov_sein_attest_registry.values() if r.remediate_sla_sein >= min_remediate_sla]

    def export_attest_cycle_snapshot_sein(self) -> str:
        """Serialize AttestCycle security_interceptor registry state as JSON snapshot."""
        gov_sein_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_sein_stage,
                "remediate_sla": r.remediate_sla_sein,
                "score": r.compute_attest_cycle_score_sein(),
            }
            for r in self._gov_sein_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "security_interceptor", "entity": "AttestCycle", "rows": gov_sein_attest_rows}, indent=2)

@dataclass
class GovernanceSecurityInterceptorRiskRegisterRecord:
    """Security Boundary Interceptor record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_sein_stage: str = "PROPOSED"
    control_pct_sein: float = 9.5
    gov_sein_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "risk_register"])
    gov_sein_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_sein(self, weight: float = 1.45) -> float:
        """Evaluate sein weighted control_pct score for RiskRegister."""
        gov_sein_risk_r_raw = (self.control_pct_sein * weight) + 2.5
        gov_sein_risk_r_clamped = max(7.0, min(53.0, gov_sein_risk_r_raw))
        return round(gov_sein_risk_r_clamped, 4)

    def validate_risk_register_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister security_interceptor invariants and control_pct bounds [7.0, 53.0]."""
        gov_sein_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_sein_risk_r_issues.append("GOV-sein-05: missing risk_register_id")
        if self.control_pct_sein < 7.0 or self.control_pct_sein > 53.0:
            gov_sein_risk_r_issues.append(f"GOV-sein-05: control_pct={self.control_pct_sein} outside [7.0, 53.0]")
        if self.governance_sein_stage not in GOV_SECURITY_INTERCEPTOR_STATES:
            gov_sein_risk_r_issues.append(f"GOV-sein-05: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_risk_r_issues) == 0, gov_sein_risk_r_issues


class GovernanceSecurityInterceptorRiskRegisterProcessor:
    """Security Boundary Interceptor processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 53
    GOV_RISK_REGISTER_FACTOR = 1.45

    def __init__(self):
        self._gov_sein_risk_r_registry: Dict[str, GovernanceSecurityInterceptorRiskRegisterRecord] = {}
        self._gov_sein_risk_r_audit: List[str] = []

    def upsert_risk_register_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceSecurityInterceptorRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in security_interceptor."""
        gov_sein_risk_r_rec = GovernanceSecurityInterceptorRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_sein_stage=stage,
            control_pct_sein=float(value),
        )
        self._gov_sein_risk_r_registry[rec_id] = gov_sein_risk_r_rec
        self._gov_sein_risk_r_audit.append(f"GOV:sein:RiskRegister:{rec_id}={value:.2f}")
        return gov_sein_risk_r_rec

    def audit_risk_register_drift(self, gov_sein_risk_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RiskRegister threshold drift and integrity digest."""
        gov_sein_risk_r_breaches = [x for x in gov_sein_risk_r_obs if x < 7.0 or x > 53.0]
        gov_sein_risk_r_digest_src = f"GOV:sein:RiskRegister:{len(gov_sein_risk_r_obs)}:{len(gov_sein_risk_r_breaches)}"
        gov_sein_risk_r_digest = hashlib.sha256(gov_sein_risk_r_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_sein_risk_r_ratio = round(len(gov_sein_risk_r_breaches) / float(len(gov_sein_risk_r_obs)), 4) if gov_sein_risk_r_obs else 0.0
        return {
            "entity": "RiskRegister",
            "total": len(gov_sein_risk_r_obs),
            "breaches": len(gov_sein_risk_r_breaches),
            "breach_ratio": gov_sein_risk_r_ratio,
            "digest": gov_sein_risk_r_digest,
        }

    def filter_risk_register_above_sein(self, min_control_pct: float = 21.0) -> List[GovernanceSecurityInterceptorRiskRegisterRecord]:
        """Return RiskRegister records in security_interceptor where control_pct_sein >= threshold."""
        return [r for r in self._gov_sein_risk_r_registry.values() if r.control_pct_sein >= min_control_pct]

    def export_risk_register_snapshot_sein(self) -> str:
        """Serialize RiskRegister security_interceptor registry state as JSON snapshot."""
        gov_sein_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_sein_stage,
                "control_pct": r.control_pct_sein,
                "score": r.compute_risk_register_score_sein(),
            }
            for r in self._gov_sein_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "security_interceptor", "entity": "RiskRegister", "rows": gov_sein_risk_r_rows}, indent=2)

@dataclass
class GovernanceSecurityInterceptorBoardBriefRecord:
    """Security Boundary Interceptor record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_sein_stage: str = "ENFORCED"
    risk_rating_sein: float = 22.2
    gov_sein_board__tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "board_brief"])
    gov_sein_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted risk_rating score for BoardBrief."""
        gov_sein_board__raw = (self.risk_rating_sein * weight) + 4.2
        gov_sein_board__clamped = max(18.0, min(82.0, gov_sein_board__raw))
        return round(gov_sein_board__clamped, 4)

    def validate_board_brief_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief security_interceptor invariants and risk_rating bounds [18.0, 82.0]."""
        gov_sein_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_sein_board__issues.append("GOV-sein-06: missing board_brief_id")
        if self.risk_rating_sein < 18.0 or self.risk_rating_sein > 82.0:
            gov_sein_board__issues.append(f"GOV-sein-06: risk_rating={self.risk_rating_sein} outside [18.0, 82.0]")
        if self.governance_sein_stage not in GOV_SECURITY_INTERCEPTOR_STATES:
            gov_sein_board__issues.append(f"GOV-sein-06: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_board__issues) == 0, gov_sein_board__issues


class GovernanceSecurityInterceptorBoardBriefProcessor:
    """Security Boundary Interceptor processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 82
    GOV_BOARD_BRIEF_FACTOR = 1.62

    def __init__(self):
        self._gov_sein_board__registry: Dict[str, GovernanceSecurityInterceptorBoardBriefRecord] = {}
        self._gov_sein_board__audit: List[str] = []

    def upsert_board_brief_sein(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceSecurityInterceptorBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in security_interceptor."""
        gov_sein_board__rec = GovernanceSecurityInterceptorBoardBriefRecord(
            board_brief_id=rec_id,
            governance_sein_stage=stage,
            risk_rating_sein=float(value),
        )
        self._gov_sein_board__registry[rec_id] = gov_sein_board__rec
        self._gov_sein_board__audit.append(f"GOV:sein:BoardBrief:{rec_id}={value:.2f}")
        return gov_sein_board__rec

    def entropy_board_brief_buckets(self, gov_sein_board__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BoardBrief."""
        if not gov_sein_board__points:
            return {"entity": "BoardBrief", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        gov_sein_board__lo, gov_sein_board__hi = min(gov_sein_board__points), max(gov_sein_board__points)
        gov_sein_board__span = (gov_sein_board__hi - gov_sein_board__lo) or 1.0
        gov_sein_board__hist = [0] * bins
        for gov_sein_board__p in gov_sein_board__points:
            gov_sein_board__bi = min(bins - 1, int(((gov_sein_board__p - gov_sein_board__lo) / gov_sein_board__span) * bins))
            gov_sein_board__hist[gov_sein_board__bi] += 1
        gov_sein_board__tot = float(len(gov_sein_board__points))
        gov_sein_board__ent = -sum((c / gov_sein_board__tot) * math.log2(c / gov_sein_board__tot) for c in gov_sein_board__hist if c > 0)
        return {
            "entity": "BoardBrief",
            "bins": gov_sein_board__hist,
            "entropy": round(gov_sein_board__ent, 4),
        }

    def filter_board_brief_above_sein(self, min_risk_rating: float = 35.5) -> List[GovernanceSecurityInterceptorBoardBriefRecord]:
        """Return BoardBrief records in security_interceptor where risk_rating_sein >= threshold."""
        return [r for r in self._gov_sein_board__registry.values() if r.risk_rating_sein >= min_risk_rating]

    def export_board_brief_snapshot_sein(self) -> str:
        """Serialize BoardBrief security_interceptor registry state as JSON snapshot."""
        gov_sein_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_sein_stage,
                "risk_rating": r.risk_rating_sein,
                "score": r.compute_board_brief_score_sein(),
            }
            for r in self._gov_sein_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "security_interceptor", "entity": "BoardBrief", "rows": gov_sein_board__rows}, indent=2)
