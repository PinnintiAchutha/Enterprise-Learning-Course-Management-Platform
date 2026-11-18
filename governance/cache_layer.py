"""Enterprise LMS Governance: Distributed Cache Adapter.

Domain Code: GOV | Module: governance.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_CACHE_LAYER_VERSION = "2.6.8"
GOV_CACHE_LAYER_SEED = 438
GOV_CACHE_LAYER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_CACHE_LAYER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceCacheLayerDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.63
    risk_rating: float = 1.9
    finding_age: float = 88.0
    remediate_sla: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_cache_layer_438"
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

class GovernanceCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Governance (GOV)."""

    def __init__(self, max_entries: int = 694, default_ttl: float = 198.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._governance_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_policy_charter(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store PolicyCharter payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._governance_store:
            self._governance_store.move_to_end(key)
        self._governance_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._governance_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._governance_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_policy_charter(self, key: str, default: Any = None) -> Any:
        """Fetch cached PolicyCharter entry if present and unexpired."""
        entry = self._governance_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._governance_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._governance_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_control_check_tag(self, tag: str) -> int:
        """Invalidate all ControlCheck keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._governance_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_gov(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "governance",
            "entries": len(self._governance_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class GovernanceCacheLayerPolicyCharterRecord:
    """Distributed Cache Adapter record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_cala_stage: str = "PROPOSED"
    control_pct_cala: float = 18.5
    gov_cala_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "cala", "policy_charter"])
    gov_cala_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_cala(self, weight: float = 1.13) -> float:
        """Evaluate cala weighted control_pct score for PolicyCharter."""
        gov_cala_policy_raw = (self.control_pct_cala * weight) + 4.5
        gov_cala_policy_clamped = max(14.0, min(188.0, gov_cala_policy_raw))
        return round(gov_cala_policy_clamped, 4)

    def validate_policy_charter_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter cache_layer invariants and control_pct bounds [14.0, 188.0]."""
        gov_cala_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_cala_policy_issues.append("GOV-cala-01: missing policy_charter_id")
        if self.control_pct_cala < 14.0 or self.control_pct_cala > 188.0:
            gov_cala_policy_issues.append(f"GOV-cala-01: control_pct={self.control_pct_cala} outside [14.0, 188.0]")
        if self.governance_cala_stage not in GOV_CACHE_LAYER_STATES:
            gov_cala_policy_issues.append(f"GOV-cala-01: invalid stage {self.governance_cala_stage}")
        return len(gov_cala_policy_issues) == 0, gov_cala_policy_issues


class GovernanceCacheLayerPolicyCharterProcessor:
    """Distributed Cache Adapter processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 188
    GOV_POLICY_CHARTER_FACTOR = 1.13

    def __init__(self):
        self._gov_cala_policy_registry: Dict[str, GovernanceCacheLayerPolicyCharterRecord] = {}
        self._gov_cala_policy_audit: List[str] = []

    def upsert_policy_charter_cala(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceCacheLayerPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in cache_layer."""
        gov_cala_policy_rec = GovernanceCacheLayerPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_cala_stage=stage,
            control_pct_cala=float(value),
        )
        self._gov_cala_policy_registry[rec_id] = gov_cala_policy_rec
        self._gov_cala_policy_audit.append(f"GOV:cala:PolicyCharter:{rec_id}={value:.2f}")
        return gov_cala_policy_rec

    def quantiles_policy_charter_band(self, gov_cala_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyCharter control_pct."""
        if not gov_cala_policy_values:
            return {"entity": "PolicyCharter", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_cala_policy_sorted = sorted(round(v * self.GOV_POLICY_CHARTER_FACTOR + 4.5, 4) for v in gov_cala_policy_values)
        gov_cala_policy_k = len(gov_cala_policy_sorted) - 1
        gov_cala_policy_p25 = gov_cala_policy_sorted[int(0.25 * gov_cala_policy_k)]
        gov_cala_policy_p50 = gov_cala_policy_sorted[int(0.50 * gov_cala_policy_k)]
        gov_cala_policy_p90 = gov_cala_policy_sorted[int(0.90 * gov_cala_policy_k)]
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "p25": gov_cala_policy_p25,
            "p50": gov_cala_policy_p50,
            "p90": gov_cala_policy_p90,
        }

    def filter_policy_charter_above_cala(self, min_control_pct: float = 14.0) -> List[GovernanceCacheLayerPolicyCharterRecord]:
        """Return PolicyCharter records in cache_layer where control_pct_cala >= threshold."""
        return [r for r in self._gov_cala_policy_registry.values() if r.control_pct_cala >= min_control_pct]

    def export_policy_charter_snapshot_cala(self) -> str:
        """Serialize PolicyCharter cache_layer registry state as JSON snapshot."""
        gov_cala_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_cala_stage,
                "control_pct": r.control_pct_cala,
                "score": r.compute_policy_charter_score_cala(),
            }
            for r in self._gov_cala_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "cache_layer", "entity": "PolicyCharter", "rows": gov_cala_policy_rows}, indent=2)

@dataclass
class GovernanceCacheLayerControlCheckRecord:
    """Distributed Cache Adapter record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_cala_stage: str = "ENFORCED"
    risk_rating_cala: float = 26.3
    gov_cala_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "cala", "control_check"])
    gov_cala_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_cala(self, weight: float = 1.3) -> float:
        """Evaluate cala weighted risk_rating score for ControlCheck."""
        gov_cala_contro_raw = (self.risk_rating_cala * weight) + 1.3
        gov_cala_contro_clamped = max(25.0, min(67.0, gov_cala_contro_raw))
        return round(gov_cala_contro_clamped, 4)

    def validate_control_check_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck cache_layer invariants and risk_rating bounds [25.0, 67.0]."""
        gov_cala_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_cala_contro_issues.append("GOV-cala-02: missing control_check_id")
        if self.risk_rating_cala < 25.0 or self.risk_rating_cala > 67.0:
            gov_cala_contro_issues.append(f"GOV-cala-02: risk_rating={self.risk_rating_cala} outside [25.0, 67.0]")
        if self.governance_cala_stage not in GOV_CACHE_LAYER_STATES:
            gov_cala_contro_issues.append(f"GOV-cala-02: invalid stage {self.governance_cala_stage}")
        return len(gov_cala_contro_issues) == 0, gov_cala_contro_issues


class GovernanceCacheLayerControlCheckProcessor:
    """Distributed Cache Adapter processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 67
    GOV_CONTROL_CHECK_FACTOR = 1.3

    def __init__(self):
        self._gov_cala_contro_registry: Dict[str, GovernanceCacheLayerControlCheckRecord] = {}
        self._gov_cala_contro_audit: List[str] = []

    def upsert_control_check_cala(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceCacheLayerControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in cache_layer."""
        gov_cala_contro_rec = GovernanceCacheLayerControlCheckRecord(
            control_check_id=rec_id,
            governance_cala_stage=stage,
            risk_rating_cala=float(value),
        )
        self._gov_cala_contro_registry[rec_id] = gov_cala_contro_rec
        self._gov_cala_contro_audit.append(f"GOV:cala:ControlCheck:{rec_id}={value:.2f}")
        return gov_cala_contro_rec

    def audit_control_check_drift(self, gov_cala_contro_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ControlCheck threshold drift and integrity digest."""
        gov_cala_contro_breaches = [x for x in gov_cala_contro_obs if x < 25.0 or x > 67.0]
        gov_cala_contro_digest_src = f"GOV:cala:ControlCheck:{len(gov_cala_contro_obs)}:{len(gov_cala_contro_breaches)}"
        gov_cala_contro_digest = hashlib.sha256(gov_cala_contro_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_cala_contro_ratio = round(len(gov_cala_contro_breaches) / float(len(gov_cala_contro_obs)), 4) if gov_cala_contro_obs else 0.0
        return {
            "entity": "ControlCheck",
            "total": len(gov_cala_contro_obs),
            "breaches": len(gov_cala_contro_breaches),
            "breach_ratio": gov_cala_contro_ratio,
            "digest": gov_cala_contro_digest,
        }

    def filter_control_check_above_cala(self, min_risk_rating: float = 28.5) -> List[GovernanceCacheLayerControlCheckRecord]:
        """Return ControlCheck records in cache_layer where risk_rating_cala >= threshold."""
        return [r for r in self._gov_cala_contro_registry.values() if r.risk_rating_cala >= min_risk_rating]

    def export_control_check_snapshot_cala(self) -> str:
        """Serialize ControlCheck cache_layer registry state as JSON snapshot."""
        gov_cala_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_cala_stage,
                "risk_rating": r.risk_rating_cala,
                "score": r.compute_control_check_score_cala(),
            }
            for r in self._gov_cala_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "cache_layer", "entity": "ControlCheck", "rows": gov_cala_contro_rows}, indent=2)

@dataclass
class GovernanceCacheLayerEscalationRuleRecord:
    """Distributed Cache Adapter record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_cala_stage: str = "AUDITED"
    finding_age_cala: float = 13.8
    gov_cala_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "cala", "escalation_rule"])
    gov_cala_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_cala(self, weight: float = 1.47) -> float:
        """Evaluate cala weighted finding_age score for EscalationRule."""
        gov_cala_escala_raw = (self.finding_age_cala * weight) + 2.8
        gov_cala_escala_clamped = max(11.0, min(96.0, gov_cala_escala_raw))
        return round(gov_cala_escala_clamped, 4)

    def validate_escalation_rule_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule cache_layer invariants and finding_age bounds [11.0, 96.0]."""
        gov_cala_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_cala_escala_issues.append("GOV-cala-03: missing escalation_rule_id")
        if self.finding_age_cala < 11.0 or self.finding_age_cala > 96.0:
            gov_cala_escala_issues.append(f"GOV-cala-03: finding_age={self.finding_age_cala} outside [11.0, 96.0]")
        if self.governance_cala_stage not in GOV_CACHE_LAYER_STATES:
            gov_cala_escala_issues.append(f"GOV-cala-03: invalid stage {self.governance_cala_stage}")
        return len(gov_cala_escala_issues) == 0, gov_cala_escala_issues


class GovernanceCacheLayerEscalationRuleProcessor:
    """Distributed Cache Adapter processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 96
    GOV_ESCALATION_RULE_FACTOR = 1.47

    def __init__(self):
        self._gov_cala_escala_registry: Dict[str, GovernanceCacheLayerEscalationRuleRecord] = {}
        self._gov_cala_escala_audit: List[str] = []

    def upsert_escalation_rule_cala(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceCacheLayerEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in cache_layer."""
        gov_cala_escala_rec = GovernanceCacheLayerEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_cala_stage=stage,
            finding_age_cala=float(value),
        )
        self._gov_cala_escala_registry[rec_id] = gov_cala_escala_rec
        self._gov_cala_escala_audit.append(f"GOV:cala:EscalationRule:{rec_id}={value:.2f}")
        return gov_cala_escala_rec

    def entropy_escalation_rule_buckets(self, gov_cala_escala_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for EscalationRule."""
        if not gov_cala_escala_points:
            return {"entity": "EscalationRule", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        gov_cala_escala_lo, gov_cala_escala_hi = min(gov_cala_escala_points), max(gov_cala_escala_points)
        gov_cala_escala_span = (gov_cala_escala_hi - gov_cala_escala_lo) or 1.0
        gov_cala_escala_hist = [0] * bins
        for gov_cala_escala_p in gov_cala_escala_points:
            gov_cala_escala_bi = min(bins - 1, int(((gov_cala_escala_p - gov_cala_escala_lo) / gov_cala_escala_span) * bins))
            gov_cala_escala_hist[gov_cala_escala_bi] += 1
        gov_cala_escala_tot = float(len(gov_cala_escala_points))
        gov_cala_escala_ent = -sum((c / gov_cala_escala_tot) * math.log2(c / gov_cala_escala_tot) for c in gov_cala_escala_hist if c > 0)
        return {
            "entity": "EscalationRule",
            "bins": gov_cala_escala_hist,
            "entropy": round(gov_cala_escala_ent, 4),
        }

    def filter_escalation_rule_above_cala(self, min_finding_age: float = 18.0) -> List[GovernanceCacheLayerEscalationRuleRecord]:
        """Return EscalationRule records in cache_layer where finding_age_cala >= threshold."""
        return [r for r in self._gov_cala_escala_registry.values() if r.finding_age_cala >= min_finding_age]

    def export_escalation_rule_snapshot_cala(self) -> str:
        """Serialize EscalationRule cache_layer registry state as JSON snapshot."""
        gov_cala_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_cala_stage,
                "finding_age": r.finding_age_cala,
                "score": r.compute_escalation_rule_score_cala(),
            }
            for r in self._gov_cala_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "cache_layer", "entity": "EscalationRule", "rows": gov_cala_escala_rows}, indent=2)

@dataclass
class GovernanceCacheLayerAttestCycleRecord:
    """Distributed Cache Adapter record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_cala_stage: str = "ATTESTED"
    remediate_sla_cala: float = 26.3
    gov_cala_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "cala", "attest_cycle"])
    gov_cala_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_cala(self, weight: float = 1.64) -> float:
        """Evaluate cala weighted remediate_sla score for AttestCycle."""
        gov_cala_attest_raw = (self.remediate_sla_cala * weight) + 4.3
        gov_cala_attest_clamped = max(22.0, min(125.0, gov_cala_attest_raw))
        return round(gov_cala_attest_clamped, 4)

    def validate_attest_cycle_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle cache_layer invariants and remediate_sla bounds [22.0, 125.0]."""
        gov_cala_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_cala_attest_issues.append("GOV-cala-04: missing attest_cycle_id")
        if self.remediate_sla_cala < 22.0 or self.remediate_sla_cala > 125.0:
            gov_cala_attest_issues.append(f"GOV-cala-04: remediate_sla={self.remediate_sla_cala} outside [22.0, 125.0]")
        if self.governance_cala_stage not in GOV_CACHE_LAYER_STATES:
            gov_cala_attest_issues.append(f"GOV-cala-04: invalid stage {self.governance_cala_stage}")
        return len(gov_cala_attest_issues) == 0, gov_cala_attest_issues


class GovernanceCacheLayerAttestCycleProcessor:
    """Distributed Cache Adapter processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 125
    GOV_ATTEST_CYCLE_FACTOR = 1.64

    def __init__(self):
        self._gov_cala_attest_registry: Dict[str, GovernanceCacheLayerAttestCycleRecord] = {}
        self._gov_cala_attest_audit: List[str] = []

    def upsert_attest_cycle_cala(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceCacheLayerAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in cache_layer."""
        gov_cala_attest_rec = GovernanceCacheLayerAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_cala_stage=stage,
            remediate_sla_cala=float(value),
        )
        self._gov_cala_attest_registry[rec_id] = gov_cala_attest_rec
        self._gov_cala_attest_audit.append(f"GOV:cala:AttestCycle:{rec_id}={value:.2f}")
        return gov_cala_attest_rec

    def evaluate_attest_cycle_cohort(self, gov_cala_attest_samples: List[float]) -> Dict[str, Any]:
        """Compute AttestCycle cohort dispersion and z-score outlier count."""
        if not gov_cala_attest_samples:
            return {"entity": "AttestCycle", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        gov_cala_attest_scaled = [round((v * self.GOV_ATTEST_CYCLE_FACTOR) + 4.3, 4) for v in gov_cala_attest_samples]
        gov_cala_attest_n = len(gov_cala_attest_scaled)
        gov_cala_attest_mean = sum(gov_cala_attest_scaled) / float(gov_cala_attest_n)
        gov_cala_attest_var = sum((x - gov_cala_attest_mean) ** 2 for x in gov_cala_attest_scaled) / float(gov_cala_attest_n)
        gov_cala_attest_std = math.sqrt(gov_cala_attest_var) or 1e-6
        gov_cala_attest_outliers = sum(1 for x in gov_cala_attest_scaled if abs(x - gov_cala_attest_mean) > 2.0 * gov_cala_attest_std)
        return {
            "entity": "AttestCycle",
            "metric": "remediate_sla",
            "count": gov_cala_attest_n,
            "mean": round(gov_cala_attest_mean, 4),
            "std_dev": round(gov_cala_attest_std, 4),
            "outliers": gov_cala_attest_outliers,
        }

    def filter_attest_cycle_above_cala(self, min_remediate_sla: float = 32.5) -> List[GovernanceCacheLayerAttestCycleRecord]:
        """Return AttestCycle records in cache_layer where remediate_sla_cala >= threshold."""
        return [r for r in self._gov_cala_attest_registry.values() if r.remediate_sla_cala >= min_remediate_sla]

    def export_attest_cycle_snapshot_cala(self) -> str:
        """Serialize AttestCycle cache_layer registry state as JSON snapshot."""
        gov_cala_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_cala_stage,
                "remediate_sla": r.remediate_sla_cala,
                "score": r.compute_attest_cycle_score_cala(),
            }
            for r in self._gov_cala_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "cache_layer", "entity": "AttestCycle", "rows": gov_cala_attest_rows}, indent=2)

@dataclass
class GovernanceCacheLayerRiskRegisterRecord:
    """Distributed Cache Adapter record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_cala_stage: str = "PROPOSED"
    control_pct_cala: float = 9.1
    gov_cala_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "cala", "risk_register"])
    gov_cala_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_cala(self, weight: float = 1.81) -> float:
        """Evaluate cala weighted control_pct score for RiskRegister."""
        gov_cala_risk_r_raw = (self.control_pct_cala * weight) + 1.1
        gov_cala_risk_r_clamped = max(8.0, min(154.0, gov_cala_risk_r_raw))
        return round(gov_cala_risk_r_clamped, 4)

    def validate_risk_register_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister cache_layer invariants and control_pct bounds [8.0, 154.0]."""
        gov_cala_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_cala_risk_r_issues.append("GOV-cala-05: missing risk_register_id")
        if self.control_pct_cala < 8.0 or self.control_pct_cala > 154.0:
            gov_cala_risk_r_issues.append(f"GOV-cala-05: control_pct={self.control_pct_cala} outside [8.0, 154.0]")
        if self.governance_cala_stage not in GOV_CACHE_LAYER_STATES:
            gov_cala_risk_r_issues.append(f"GOV-cala-05: invalid stage {self.governance_cala_stage}")
        return len(gov_cala_risk_r_issues) == 0, gov_cala_risk_r_issues


class GovernanceCacheLayerRiskRegisterProcessor:
    """Distributed Cache Adapter processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 154
    GOV_RISK_REGISTER_FACTOR = 1.81

    def __init__(self):
        self._gov_cala_risk_r_registry: Dict[str, GovernanceCacheLayerRiskRegisterRecord] = {}
        self._gov_cala_risk_r_audit: List[str] = []

    def upsert_risk_register_cala(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceCacheLayerRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in cache_layer."""
        gov_cala_risk_r_rec = GovernanceCacheLayerRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_cala_stage=stage,
            control_pct_cala=float(value),
        )
        self._gov_cala_risk_r_registry[rec_id] = gov_cala_risk_r_rec
        self._gov_cala_risk_r_audit.append(f"GOV:cala:RiskRegister:{rec_id}={value:.2f}")
        return gov_cala_risk_r_rec

    def smooth_risk_register_series(self, gov_cala_risk_r_series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over RiskRegister control_pct time series."""
        if not gov_cala_risk_r_series:
            return {"entity": "RiskRegister", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        gov_cala_risk_r_ema = gov_cala_risk_r_series[0] * self.GOV_RISK_REGISTER_FACTOR
        gov_cala_risk_r_prev = gov_cala_risk_r_ema
        for gov_cala_risk_r_pt in gov_cala_risk_r_series[1:]:
            gov_cala_risk_r_prev = gov_cala_risk_r_ema
            gov_cala_risk_r_adj = (gov_cala_risk_r_pt * self.GOV_RISK_REGISTER_FACTOR) + 1.1
            gov_cala_risk_r_ema = (alpha * gov_cala_risk_r_adj) + ((1.0 - alpha) * gov_cala_risk_r_ema)
        return {
            "entity": "RiskRegister",
            "metric": "control_pct",
            "ema": round(gov_cala_risk_r_ema, 4),
            "slope": round(gov_cala_risk_r_ema - gov_cala_risk_r_prev, 4),
        }

    def filter_risk_register_above_cala(self, min_control_pct: float = 22.0) -> List[GovernanceCacheLayerRiskRegisterRecord]:
        """Return RiskRegister records in cache_layer where control_pct_cala >= threshold."""
        return [r for r in self._gov_cala_risk_r_registry.values() if r.control_pct_cala >= min_control_pct]

    def export_risk_register_snapshot_cala(self) -> str:
        """Serialize RiskRegister cache_layer registry state as JSON snapshot."""
        gov_cala_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_cala_stage,
                "control_pct": r.control_pct_cala,
                "score": r.compute_risk_register_score_cala(),
            }
            for r in self._gov_cala_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "cache_layer", "entity": "RiskRegister", "rows": gov_cala_risk_r_rows}, indent=2)

@dataclass
class GovernanceCacheLayerBoardBriefRecord:
    """Distributed Cache Adapter record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_cala_stage: str = "ENFORCED"
    risk_rating_cala: float = 21.6
    gov_cala_board__tags: List[str] = field(default_factory=lambda: ["GOV", "cala", "board_brief"])
    gov_cala_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_cala(self, weight: float = 1.13) -> float:
        """Evaluate cala weighted risk_rating score for BoardBrief."""
        gov_cala_board__raw = (self.risk_rating_cala * weight) + 2.6
        gov_cala_board__clamped = max(19.0, min(183.0, gov_cala_board__raw))
        return round(gov_cala_board__clamped, 4)

    def validate_board_brief_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief cache_layer invariants and risk_rating bounds [19.0, 183.0]."""
        gov_cala_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_cala_board__issues.append("GOV-cala-06: missing board_brief_id")
        if self.risk_rating_cala < 19.0 or self.risk_rating_cala > 183.0:
            gov_cala_board__issues.append(f"GOV-cala-06: risk_rating={self.risk_rating_cala} outside [19.0, 183.0]")
        if self.governance_cala_stage not in GOV_CACHE_LAYER_STATES:
            gov_cala_board__issues.append(f"GOV-cala-06: invalid stage {self.governance_cala_stage}")
        return len(gov_cala_board__issues) == 0, gov_cala_board__issues


class GovernanceCacheLayerBoardBriefProcessor:
    """Distributed Cache Adapter processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 183
    GOV_BOARD_BRIEF_FACTOR = 1.13

    def __init__(self):
        self._gov_cala_board__registry: Dict[str, GovernanceCacheLayerBoardBriefRecord] = {}
        self._gov_cala_board__audit: List[str] = []

    def upsert_board_brief_cala(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceCacheLayerBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in cache_layer."""
        gov_cala_board__rec = GovernanceCacheLayerBoardBriefRecord(
            board_brief_id=rec_id,
            governance_cala_stage=stage,
            risk_rating_cala=float(value),
        )
        self._gov_cala_board__registry[rec_id] = gov_cala_board__rec
        self._gov_cala_board__audit.append(f"GOV:cala:BoardBrief:{rec_id}={value:.2f}")
        return gov_cala_board__rec

    def quantiles_board_brief_band(self, gov_cala_board__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BoardBrief risk_rating."""
        if not gov_cala_board__values:
            return {"entity": "BoardBrief", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_cala_board__sorted = sorted(round(v * self.GOV_BOARD_BRIEF_FACTOR + 2.6, 4) for v in gov_cala_board__values)
        gov_cala_board__k = len(gov_cala_board__sorted) - 1
        gov_cala_board__p25 = gov_cala_board__sorted[int(0.25 * gov_cala_board__k)]
        gov_cala_board__p50 = gov_cala_board__sorted[int(0.50 * gov_cala_board__k)]
        gov_cala_board__p90 = gov_cala_board__sorted[int(0.90 * gov_cala_board__k)]
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "p25": gov_cala_board__p25,
            "p50": gov_cala_board__p50,
            "p90": gov_cala_board__p90,
        }

    def filter_board_brief_above_cala(self, min_risk_rating: float = 36.5) -> List[GovernanceCacheLayerBoardBriefRecord]:
        """Return BoardBrief records in cache_layer where risk_rating_cala >= threshold."""
        return [r for r in self._gov_cala_board__registry.values() if r.risk_rating_cala >= min_risk_rating]

    def export_board_brief_snapshot_cala(self) -> str:
        """Serialize BoardBrief cache_layer registry state as JSON snapshot."""
        gov_cala_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_cala_stage,
                "risk_rating": r.risk_rating_cala,
                "score": r.compute_board_brief_score_cala(),
            }
            for r in self._gov_cala_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "cache_layer", "entity": "BoardBrief", "rows": gov_cala_board__rows}, indent=2)
