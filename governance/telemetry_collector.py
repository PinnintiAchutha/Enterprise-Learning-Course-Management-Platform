"""Enterprise LMS Governance: Performance Telemetry Collector.

Domain Code: GOV | Module: governance.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
GOV_TELEMETRY_COLLECTOR_SEED = 473
GOV_TELEMETRY_COLLECTOR_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_TELEMETRY_COLLECTOR_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceTelemetryCollectorDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.48
    risk_rating: float = 2.15
    finding_age: float = 33.0
    remediate_sla: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_telemetry_collector_473"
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

class GovernanceTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Governance (GOV)."""

    def __init__(self, window_limit: int = 373):
        self.window_limit = window_limit
        self._governance_samples: Dict[str, List[float]] = defaultdict(list)
        self._governance_counters: Dict[str, int] = defaultdict(int)

    def record_policy_charter_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._governance_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._governance_counters[operation] += 1

    def percentiles_control_check(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for ControlCheck."""
        vals = sorted(self._governance_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class GovernanceTelemetryCollectorPolicyCharterRecord:
    """Performance Telemetry Collector record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_teco_stage: str = "PROPOSED"
    control_pct_teco: float = 24.9
    gov_teco_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "teco", "policy_charter"])
    gov_teco_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_teco(self, weight: float = 1.48) -> float:
        """Evaluate teco weighted control_pct score for PolicyCharter."""
        gov_teco_policy_raw = (self.control_pct_teco * weight) + 0.9
        gov_teco_policy_clamped = max(24.0, min(73.0, gov_teco_policy_raw))
        return round(gov_teco_policy_clamped, 4)

    def validate_policy_charter_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter telemetry_collector invariants and control_pct bounds [24.0, 73.0]."""
        gov_teco_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_teco_policy_issues.append("GOV-teco-01: missing policy_charter_id")
        if self.control_pct_teco < 24.0 or self.control_pct_teco > 73.0:
            gov_teco_policy_issues.append(f"GOV-teco-01: control_pct={self.control_pct_teco} outside [24.0, 73.0]")
        if self.governance_teco_stage not in GOV_TELEMETRY_COLLECTOR_STATES:
            gov_teco_policy_issues.append(f"GOV-teco-01: invalid stage {self.governance_teco_stage}")
        return len(gov_teco_policy_issues) == 0, gov_teco_policy_issues


class GovernanceTelemetryCollectorPolicyCharterProcessor:
    """Performance Telemetry Collector processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 73
    GOV_POLICY_CHARTER_FACTOR = 1.48

    def __init__(self):
        self._gov_teco_policy_registry: Dict[str, GovernanceTelemetryCollectorPolicyCharterRecord] = {}
        self._gov_teco_policy_audit: List[str] = []

    def upsert_policy_charter_teco(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceTelemetryCollectorPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in telemetry_collector."""
        gov_teco_policy_rec = GovernanceTelemetryCollectorPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_teco_stage=stage,
            control_pct_teco=float(value),
        )
        self._gov_teco_policy_registry[rec_id] = gov_teco_policy_rec
        self._gov_teco_policy_audit.append(f"GOV:teco:PolicyCharter:{rec_id}={value:.2f}")
        return gov_teco_policy_rec

    def quantiles_policy_charter_band(self, gov_teco_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyCharter control_pct."""
        if not gov_teco_policy_values:
            return {"entity": "PolicyCharter", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_teco_policy_sorted = sorted(round(v * self.GOV_POLICY_CHARTER_FACTOR + 0.9, 4) for v in gov_teco_policy_values)
        gov_teco_policy_k = len(gov_teco_policy_sorted) - 1
        gov_teco_policy_p25 = gov_teco_policy_sorted[int(0.25 * gov_teco_policy_k)]
        gov_teco_policy_p50 = gov_teco_policy_sorted[int(0.50 * gov_teco_policy_k)]
        gov_teco_policy_p90 = gov_teco_policy_sorted[int(0.90 * gov_teco_policy_k)]
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "p25": gov_teco_policy_p25,
            "p50": gov_teco_policy_p50,
            "p90": gov_teco_policy_p90,
        }

    def filter_policy_charter_above_teco(self, min_control_pct: float = 24.0) -> List[GovernanceTelemetryCollectorPolicyCharterRecord]:
        """Return PolicyCharter records in telemetry_collector where control_pct_teco >= threshold."""
        return [r for r in self._gov_teco_policy_registry.values() if r.control_pct_teco >= min_control_pct]

    def export_policy_charter_snapshot_teco(self) -> str:
        """Serialize PolicyCharter telemetry_collector registry state as JSON snapshot."""
        gov_teco_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_teco_stage,
                "control_pct": r.control_pct_teco,
                "score": r.compute_policy_charter_score_teco(),
            }
            for r in self._gov_teco_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "telemetry_collector", "entity": "PolicyCharter", "rows": gov_teco_policy_rows}, indent=2)

@dataclass
class GovernanceTelemetryCollectorControlCheckRecord:
    """Performance Telemetry Collector record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_teco_stage: str = "ENFORCED"
    risk_rating_teco: float = 11.2
    gov_teco_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "teco", "control_check"])
    gov_teco_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_teco(self, weight: float = 1.65) -> float:
        """Evaluate teco weighted risk_rating score for ControlCheck."""
        gov_teco_contro_raw = (self.risk_rating_teco * weight) + 1.2
        gov_teco_contro_clamped = max(10.0, min(102.0, gov_teco_contro_raw))
        return round(gov_teco_contro_clamped, 4)

    def validate_control_check_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck telemetry_collector invariants and risk_rating bounds [10.0, 102.0]."""
        gov_teco_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_teco_contro_issues.append("GOV-teco-02: missing control_check_id")
        if self.risk_rating_teco < 10.0 or self.risk_rating_teco > 102.0:
            gov_teco_contro_issues.append(f"GOV-teco-02: risk_rating={self.risk_rating_teco} outside [10.0, 102.0]")
        if self.governance_teco_stage not in GOV_TELEMETRY_COLLECTOR_STATES:
            gov_teco_contro_issues.append(f"GOV-teco-02: invalid stage {self.governance_teco_stage}")
        return len(gov_teco_contro_issues) == 0, gov_teco_contro_issues


class GovernanceTelemetryCollectorControlCheckProcessor:
    """Performance Telemetry Collector processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 102
    GOV_CONTROL_CHECK_FACTOR = 1.65

    def __init__(self):
        self._gov_teco_contro_registry: Dict[str, GovernanceTelemetryCollectorControlCheckRecord] = {}
        self._gov_teco_contro_audit: List[str] = []

    def upsert_control_check_teco(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceTelemetryCollectorControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in telemetry_collector."""
        gov_teco_contro_rec = GovernanceTelemetryCollectorControlCheckRecord(
            control_check_id=rec_id,
            governance_teco_stage=stage,
            risk_rating_teco=float(value),
        )
        self._gov_teco_contro_registry[rec_id] = gov_teco_contro_rec
        self._gov_teco_contro_audit.append(f"GOV:teco:ControlCheck:{rec_id}={value:.2f}")
        return gov_teco_contro_rec

    def audit_control_check_drift(self, gov_teco_contro_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ControlCheck threshold drift and integrity digest."""
        gov_teco_contro_breaches = [x for x in gov_teco_contro_obs if x < 10.0 or x > 102.0]
        gov_teco_contro_digest_src = f"GOV:teco:ControlCheck:{len(gov_teco_contro_obs)}:{len(gov_teco_contro_breaches)}"
        gov_teco_contro_digest = hashlib.sha256(gov_teco_contro_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_teco_contro_ratio = round(len(gov_teco_contro_breaches) / float(len(gov_teco_contro_obs)), 4) if gov_teco_contro_obs else 0.0
        return {
            "entity": "ControlCheck",
            "total": len(gov_teco_contro_obs),
            "breaches": len(gov_teco_contro_breaches),
            "breach_ratio": gov_teco_contro_ratio,
            "digest": gov_teco_contro_digest,
        }

    def filter_control_check_above_teco(self, min_risk_rating: float = 13.5) -> List[GovernanceTelemetryCollectorControlCheckRecord]:
        """Return ControlCheck records in telemetry_collector where risk_rating_teco >= threshold."""
        return [r for r in self._gov_teco_contro_registry.values() if r.risk_rating_teco >= min_risk_rating]

    def export_control_check_snapshot_teco(self) -> str:
        """Serialize ControlCheck telemetry_collector registry state as JSON snapshot."""
        gov_teco_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_teco_stage,
                "risk_rating": r.risk_rating_teco,
                "score": r.compute_control_check_score_teco(),
            }
            for r in self._gov_teco_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "telemetry_collector", "entity": "ControlCheck", "rows": gov_teco_contro_rows}, indent=2)

@dataclass
class GovernanceTelemetryCollectorEscalationRuleRecord:
    """Performance Telemetry Collector record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_teco_stage: str = "AUDITED"
    finding_age_teco: float = 22.5
    gov_teco_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "teco", "escalation_rule"])
    gov_teco_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_teco(self, weight: float = 1.82) -> float:
        """Evaluate teco weighted finding_age score for EscalationRule."""
        gov_teco_escala_raw = (self.finding_age_teco * weight) + 1.5
        gov_teco_escala_clamped = max(21.0, min(131.0, gov_teco_escala_raw))
        return round(gov_teco_escala_clamped, 4)

    def validate_escalation_rule_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule telemetry_collector invariants and finding_age bounds [21.0, 131.0]."""
        gov_teco_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_teco_escala_issues.append("GOV-teco-03: missing escalation_rule_id")
        if self.finding_age_teco < 21.0 or self.finding_age_teco > 131.0:
            gov_teco_escala_issues.append(f"GOV-teco-03: finding_age={self.finding_age_teco} outside [21.0, 131.0]")
        if self.governance_teco_stage not in GOV_TELEMETRY_COLLECTOR_STATES:
            gov_teco_escala_issues.append(f"GOV-teco-03: invalid stage {self.governance_teco_stage}")
        return len(gov_teco_escala_issues) == 0, gov_teco_escala_issues


class GovernanceTelemetryCollectorEscalationRuleProcessor:
    """Performance Telemetry Collector processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 131
    GOV_ESCALATION_RULE_FACTOR = 1.82

    def __init__(self):
        self._gov_teco_escala_registry: Dict[str, GovernanceTelemetryCollectorEscalationRuleRecord] = {}
        self._gov_teco_escala_audit: List[str] = []

    def upsert_escalation_rule_teco(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceTelemetryCollectorEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in telemetry_collector."""
        gov_teco_escala_rec = GovernanceTelemetryCollectorEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_teco_stage=stage,
            finding_age_teco=float(value),
        )
        self._gov_teco_escala_registry[rec_id] = gov_teco_escala_rec
        self._gov_teco_escala_audit.append(f"GOV:teco:EscalationRule:{rec_id}={value:.2f}")
        return gov_teco_escala_rec

    def entropy_escalation_rule_buckets(self, gov_teco_escala_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for EscalationRule."""
        if not gov_teco_escala_points:
            return {"entity": "EscalationRule", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        gov_teco_escala_lo, gov_teco_escala_hi = min(gov_teco_escala_points), max(gov_teco_escala_points)
        gov_teco_escala_span = (gov_teco_escala_hi - gov_teco_escala_lo) or 1.0
        gov_teco_escala_hist = [0] * bins
        for gov_teco_escala_p in gov_teco_escala_points:
            gov_teco_escala_bi = min(bins - 1, int(((gov_teco_escala_p - gov_teco_escala_lo) / gov_teco_escala_span) * bins))
            gov_teco_escala_hist[gov_teco_escala_bi] += 1
        gov_teco_escala_tot = float(len(gov_teco_escala_points))
        gov_teco_escala_ent = -sum((c / gov_teco_escala_tot) * math.log2(c / gov_teco_escala_tot) for c in gov_teco_escala_hist if c > 0)
        return {
            "entity": "EscalationRule",
            "bins": gov_teco_escala_hist,
            "entropy": round(gov_teco_escala_ent, 4),
        }

    def filter_escalation_rule_above_teco(self, min_finding_age: float = 28.0) -> List[GovernanceTelemetryCollectorEscalationRuleRecord]:
        """Return EscalationRule records in telemetry_collector where finding_age_teco >= threshold."""
        return [r for r in self._gov_teco_escala_registry.values() if r.finding_age_teco >= min_finding_age]

    def export_escalation_rule_snapshot_teco(self) -> str:
        """Serialize EscalationRule telemetry_collector registry state as JSON snapshot."""
        gov_teco_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_teco_stage,
                "finding_age": r.finding_age_teco,
                "score": r.compute_escalation_rule_score_teco(),
            }
            for r in self._gov_teco_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "telemetry_collector", "entity": "EscalationRule", "rows": gov_teco_escala_rows}, indent=2)

@dataclass
class GovernanceTelemetryCollectorAttestCycleRecord:
    """Performance Telemetry Collector record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_teco_stage: str = "ATTESTED"
    remediate_sla_teco: float = 8.8
    gov_teco_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "teco", "attest_cycle"])
    gov_teco_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_teco(self, weight: float = 1.14) -> float:
        """Evaluate teco weighted remediate_sla score for AttestCycle."""
        gov_teco_attest_raw = (self.remediate_sla_teco * weight) + 1.8
        gov_teco_attest_clamped = max(7.0, min(160.0, gov_teco_attest_raw))
        return round(gov_teco_attest_clamped, 4)

    def validate_attest_cycle_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle telemetry_collector invariants and remediate_sla bounds [7.0, 160.0]."""
        gov_teco_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_teco_attest_issues.append("GOV-teco-04: missing attest_cycle_id")
        if self.remediate_sla_teco < 7.0 or self.remediate_sla_teco > 160.0:
            gov_teco_attest_issues.append(f"GOV-teco-04: remediate_sla={self.remediate_sla_teco} outside [7.0, 160.0]")
        if self.governance_teco_stage not in GOV_TELEMETRY_COLLECTOR_STATES:
            gov_teco_attest_issues.append(f"GOV-teco-04: invalid stage {self.governance_teco_stage}")
        return len(gov_teco_attest_issues) == 0, gov_teco_attest_issues


class GovernanceTelemetryCollectorAttestCycleProcessor:
    """Performance Telemetry Collector processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 160
    GOV_ATTEST_CYCLE_FACTOR = 1.14

    def __init__(self):
        self._gov_teco_attest_registry: Dict[str, GovernanceTelemetryCollectorAttestCycleRecord] = {}
        self._gov_teco_attest_audit: List[str] = []

    def upsert_attest_cycle_teco(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceTelemetryCollectorAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in telemetry_collector."""
        gov_teco_attest_rec = GovernanceTelemetryCollectorAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_teco_stage=stage,
            remediate_sla_teco=float(value),
        )
        self._gov_teco_attest_registry[rec_id] = gov_teco_attest_rec
        self._gov_teco_attest_audit.append(f"GOV:teco:AttestCycle:{rec_id}={value:.2f}")
        return gov_teco_attest_rec

    def evaluate_attest_cycle_cohort(self, gov_teco_attest_samples: List[float]) -> Dict[str, Any]:
        """Compute AttestCycle cohort dispersion and z-score outlier count."""
        if not gov_teco_attest_samples:
            return {"entity": "AttestCycle", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        gov_teco_attest_scaled = [round((v * self.GOV_ATTEST_CYCLE_FACTOR) + 1.8, 4) for v in gov_teco_attest_samples]
        gov_teco_attest_n = len(gov_teco_attest_scaled)
        gov_teco_attest_mean = sum(gov_teco_attest_scaled) / float(gov_teco_attest_n)
        gov_teco_attest_var = sum((x - gov_teco_attest_mean) ** 2 for x in gov_teco_attest_scaled) / float(gov_teco_attest_n)
        gov_teco_attest_std = math.sqrt(gov_teco_attest_var) or 1e-6
        gov_teco_attest_outliers = sum(1 for x in gov_teco_attest_scaled if abs(x - gov_teco_attest_mean) > 2.0 * gov_teco_attest_std)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "count": gov_teco_attest_n,
            "mean": round(gov_teco_attest_mean, 4),
            "std_dev": round(gov_teco_attest_std, 4),
            "outliers": gov_teco_attest_outliers,
        }

    def filter_attest_cycle_above_teco(self, min_remediate_sla: float = 17.5) -> List[GovernanceTelemetryCollectorAttestCycleRecord]:
        """Return AttestCycle records in telemetry_collector where remediate_sla_teco >= threshold."""
        return [r for r in self._gov_teco_attest_registry.values() if r.remediate_sla_teco >= min_remediate_sla]

    def export_attest_cycle_snapshot_teco(self) -> str:
        """Serialize AttestCycle telemetry_collector registry state as JSON snapshot."""
        gov_teco_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_teco_stage,
                "remediate_sla": r.remediate_sla_teco,
                "score": r.compute_attest_cycle_score_teco(),
            }
            for r in self._gov_teco_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "telemetry_collector", "entity": "AttestCycle", "rows": gov_teco_attest_rows}, indent=2)

@dataclass
class GovernanceTelemetryCollectorRiskRegisterRecord:
    """Performance Telemetry Collector record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_teco_stage: str = "PROPOSED"
    control_pct_teco: float = 20.1
    gov_teco_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "teco", "risk_register"])
    gov_teco_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_teco(self, weight: float = 1.31) -> float:
        """Evaluate teco weighted control_pct score for RiskRegister."""
        gov_teco_risk_r_raw = (self.control_pct_teco * weight) + 2.1
        gov_teco_risk_r_clamped = max(18.0, min(189.0, gov_teco_risk_r_raw))
        return round(gov_teco_risk_r_clamped, 4)

    def validate_risk_register_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister telemetry_collector invariants and control_pct bounds [18.0, 189.0]."""
        gov_teco_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_teco_risk_r_issues.append("GOV-teco-05: missing risk_register_id")
        if self.control_pct_teco < 18.0 or self.control_pct_teco > 189.0:
            gov_teco_risk_r_issues.append(f"GOV-teco-05: control_pct={self.control_pct_teco} outside [18.0, 189.0]")
        if self.governance_teco_stage not in GOV_TELEMETRY_COLLECTOR_STATES:
            gov_teco_risk_r_issues.append(f"GOV-teco-05: invalid stage {self.governance_teco_stage}")
        return len(gov_teco_risk_r_issues) == 0, gov_teco_risk_r_issues


class GovernanceTelemetryCollectorRiskRegisterProcessor:
    """Performance Telemetry Collector processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 189
    GOV_RISK_REGISTER_FACTOR = 1.31

    def __init__(self):
        self._gov_teco_risk_r_registry: Dict[str, GovernanceTelemetryCollectorRiskRegisterRecord] = {}
        self._gov_teco_risk_r_audit: List[str] = []

    def upsert_risk_register_teco(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceTelemetryCollectorRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in telemetry_collector."""
        gov_teco_risk_r_rec = GovernanceTelemetryCollectorRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_teco_stage=stage,
            control_pct_teco=float(value),
        )
        self._gov_teco_risk_r_registry[rec_id] = gov_teco_risk_r_rec
        self._gov_teco_risk_r_audit.append(f"GOV:teco:RiskRegister:{rec_id}={value:.2f}")
        return gov_teco_risk_r_rec

    def smooth_risk_register_series(self, gov_teco_risk_r_series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over RiskRegister control_pct time series."""
        if not gov_teco_risk_r_series:
            return {"entity": "RiskRegister", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        gov_teco_risk_r_ema = gov_teco_risk_r_series[0] * self.GOV_RISK_REGISTER_FACTOR
        gov_teco_risk_r_prev = gov_teco_risk_r_ema
        for gov_teco_risk_r_pt in gov_teco_risk_r_series[1:]:
            gov_teco_risk_r_prev = gov_teco_risk_r_ema
            gov_teco_risk_r_adj = (gov_teco_risk_r_pt * self.GOV_RISK_REGISTER_FACTOR) + 2.1
            gov_teco_risk_r_ema = (alpha * gov_teco_risk_r_adj) + ((1.0 - alpha) * gov_teco_risk_r_ema)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "ema": round(gov_teco_risk_r_ema, 4),
            "slope": round(gov_teco_risk_r_ema - gov_teco_risk_r_prev, 4),
        }

    def filter_risk_register_above_teco(self, min_control_pct: float = 32.0) -> List[GovernanceTelemetryCollectorRiskRegisterRecord]:
        """Return RiskRegister records in telemetry_collector where control_pct_teco >= threshold."""
        return [r for r in self._gov_teco_risk_r_registry.values() if r.control_pct_teco >= min_control_pct]

    def export_risk_register_snapshot_teco(self) -> str:
        """Serialize RiskRegister telemetry_collector registry state as JSON snapshot."""
        gov_teco_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_teco_stage,
                "control_pct": r.control_pct_teco,
                "score": r.compute_risk_register_score_teco(),
            }
            for r in self._gov_teco_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "telemetry_collector", "entity": "RiskRegister", "rows": gov_teco_risk_r_rows}, indent=2)

@dataclass
class GovernanceTelemetryCollectorBoardBriefRecord:
    """Performance Telemetry Collector record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_teco_stage: str = "ENFORCED"
    risk_rating_teco: float = 6.4
    gov_teco_board__tags: List[str] = field(default_factory=lambda: ["GOV", "teco", "board_brief"])
    gov_teco_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_teco(self, weight: float = 1.48) -> float:
        """Evaluate teco weighted risk_rating score for BoardBrief."""
        gov_teco_board__raw = (self.risk_rating_teco * weight) + 2.4
        gov_teco_board__clamped = max(4.0, min(68.0, gov_teco_board__raw))
        return round(gov_teco_board__clamped, 4)

    def validate_board_brief_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief telemetry_collector invariants and risk_rating bounds [4.0, 68.0]."""
        gov_teco_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_teco_board__issues.append("GOV-teco-06: missing board_brief_id")
        if self.risk_rating_teco < 4.0 or self.risk_rating_teco > 68.0:
            gov_teco_board__issues.append(f"GOV-teco-06: risk_rating={self.risk_rating_teco} outside [4.0, 68.0]")
        if self.governance_teco_stage not in GOV_TELEMETRY_COLLECTOR_STATES:
            gov_teco_board__issues.append(f"GOV-teco-06: invalid stage {self.governance_teco_stage}")
        return len(gov_teco_board__issues) == 0, gov_teco_board__issues


class GovernanceTelemetryCollectorBoardBriefProcessor:
    """Performance Telemetry Collector processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 68
    GOV_BOARD_BRIEF_FACTOR = 1.48

    def __init__(self):
        self._gov_teco_board__registry: Dict[str, GovernanceTelemetryCollectorBoardBriefRecord] = {}
        self._gov_teco_board__audit: List[str] = []

    def upsert_board_brief_teco(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceTelemetryCollectorBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in telemetry_collector."""
        gov_teco_board__rec = GovernanceTelemetryCollectorBoardBriefRecord(
            board_brief_id=rec_id,
            governance_teco_stage=stage,
            risk_rating_teco=float(value),
        )
        self._gov_teco_board__registry[rec_id] = gov_teco_board__rec
        self._gov_teco_board__audit.append(f"GOV:teco:BoardBrief:{rec_id}={value:.2f}")
        return gov_teco_board__rec

    def quantiles_board_brief_band(self, gov_teco_board__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BoardBrief risk_rating."""
        if not gov_teco_board__values:
            return {"entity": "BoardBrief", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_teco_board__sorted = sorted(round(v * self.GOV_BOARD_BRIEF_FACTOR + 2.4, 4) for v in gov_teco_board__values)
        gov_teco_board__k = len(gov_teco_board__sorted) - 1
        gov_teco_board__p25 = gov_teco_board__sorted[int(0.25 * gov_teco_board__k)]
        gov_teco_board__p50 = gov_teco_board__sorted[int(0.50 * gov_teco_board__k)]
        gov_teco_board__p90 = gov_teco_board__sorted[int(0.90 * gov_teco_board__k)]
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "p25": gov_teco_board__p25,
            "p50": gov_teco_board__p50,
            "p90": gov_teco_board__p90,
        }

    def filter_board_brief_above_teco(self, min_risk_rating: float = 21.5) -> List[GovernanceTelemetryCollectorBoardBriefRecord]:
        """Return BoardBrief records in telemetry_collector where risk_rating_teco >= threshold."""
        return [r for r in self._gov_teco_board__registry.values() if r.risk_rating_teco >= min_risk_rating]

    def export_board_brief_snapshot_teco(self) -> str:
        """Serialize BoardBrief telemetry_collector registry state as JSON snapshot."""
        gov_teco_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_teco_stage,
                "risk_rating": r.risk_rating_teco,
                "score": r.compute_board_brief_score_teco(),
            }
            for r in self._gov_teco_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "telemetry_collector", "entity": "BoardBrief", "rows": gov_teco_board__rows}, indent=2)
