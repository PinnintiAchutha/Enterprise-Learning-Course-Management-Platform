"""Enterprise LMS Governance: Full-Text Search Indexer.

Domain Code: GOV | Module: governance.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for PolicyCharter, ControlCheck, and EscalationRule.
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

GOV_SEARCH_INDEXER_VERSION = "2.6.4"
GOV_SEARCH_INDEXER_SEED = 494
GOV_SEARCH_INDEXER_STATES = ('PROPOSED', 'ENFORCED', 'AUDITED', 'ATTESTED')
GOV_SEARCH_INDEXER_METRICS = ('control_pct', 'risk_rating', 'finding_age', 'remediate_sla')


@dataclass
class GovernanceSearchIndexerDescriptor:
    """Typed descriptor for Governance PolicyCharter (GOV)."""
    governance_uid: str = field(default_factory=lambda: f"GOV-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PolicyCharter"
    lifecycle_state: str = "PROPOSED"
    control_pct: float = 0.69
    risk_rating: float = 1.7
    finding_age: float = 54.0
    remediate_sla: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["governance", "gov", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gov(self) -> str:
        """Generate deterministic SHA-256 signature for PolicyCharter."""
        raw_str = f"{self.governance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.control_pct:.4f}|gov_search_indexer_494"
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

class GovernanceSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Governance (GOV)."""

    def __init__(self):
        self._governance_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_gov(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_policy_charter(self, doc_id: str, text: str) -> int:
        """Index PolicyCharter document text into inverted postings."""
        tokens = self._tokenize_gov(text)
        self._governance_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_control_check(self, query: str, limit: int = 24) -> List[Tuple[str, float]]:
        """Rank matching ControlCheck documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_gov(query)
        n_docs = len(self._governance_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class GovernanceSearchIndexerPolicyCharterRecord:
    """Full-Text Search Indexer record for PolicyCharter in Governance (GOV)."""
    policy_charter_id: str
    governance_sein_stage: str = "PROPOSED"
    control_pct_sein: float = 22.5
    gov_sein_policy_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "policy_charter"])
    gov_sein_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_charter_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted control_pct score for PolicyCharter."""
        gov_sein_policy_raw = (self.control_pct_sein * weight) + 2.5
        gov_sein_policy_clamped = max(20.0, min(94.0, gov_sein_policy_raw))
        return round(gov_sein_policy_clamped, 4)

    def validate_policy_charter_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PolicyCharter search_indexer invariants and control_pct bounds [20.0, 94.0]."""
        gov_sein_policy_issues: List[str] = []
        if not self.policy_charter_id:
            gov_sein_policy_issues.append("GOV-sein-01: missing policy_charter_id")
        if self.control_pct_sein < 20.0 or self.control_pct_sein > 94.0:
            gov_sein_policy_issues.append(f"GOV-sein-01: control_pct={self.control_pct_sein} outside [20.0, 94.0]")
        if self.governance_sein_stage not in GOV_SEARCH_INDEXER_STATES:
            gov_sein_policy_issues.append(f"GOV-sein-01: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_policy_issues) == 0, gov_sein_policy_issues


class GovernanceSearchIndexerPolicyCharterProcessor:
    """Full-Text Search Indexer processor for PolicyCharter within Governance (GOV)."""

    GOV_POLICY_CHARTER_LIMIT = 94
    GOV_POLICY_CHARTER_FACTOR = 1.69

    def __init__(self):
        self._gov_sein_policy_registry: Dict[str, GovernanceSearchIndexerPolicyCharterRecord] = {}
        self._gov_sein_policy_audit: List[str] = []

    def upsert_policy_charter_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceSearchIndexerPolicyCharterRecord:
        """Create or update PolicyCharter record with control_pct in search_indexer."""
        gov_sein_policy_rec = GovernanceSearchIndexerPolicyCharterRecord(
            policy_charter_id=rec_id,
            governance_sein_stage=stage,
            control_pct_sein=float(value),
        )
        self._gov_sein_policy_registry[rec_id] = gov_sein_policy_rec
        self._gov_sein_policy_audit.append(f"GOV:sein:PolicyCharter:{rec_id}={value:.2f}")
        return gov_sein_policy_rec

    def evaluate_policy_charter_cohort(self, gov_sein_policy_samples: List[float]) -> Dict[str, Any]:
        """Compute PolicyCharter cohort dispersion and z-score outlier count."""
        if not gov_sein_policy_samples:
            return {"entity": "PolicyCharter", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        gov_sein_policy_scaled = [round((v * self.GOV_POLICY_CHARTER_FACTOR) + 2.5, 4) for v in gov_sein_policy_samples]
        gov_sein_policy_n = len(gov_sein_policy_scaled)
        gov_sein_policy_mean = sum(gov_sein_policy_scaled) / float(gov_sein_policy_n)
        gov_sein_policy_var = sum((x - gov_sein_policy_mean) ** 2 for x in gov_sein_policy_scaled) / float(gov_sein_policy_n)
        gov_sein_policy_std = math.sqrt(gov_sein_policy_var) or 1e-6
        gov_sein_policy_outliers = sum(1 for x in gov_sein_policy_scaled if abs(x - gov_sein_policy_mean) > 2.0 * gov_sein_policy_std)
        return {
            "entity": "PolicyCharter",
            "metric": "control_pct",
            "count": gov_sein_policy_n,
            "mean": round(gov_sein_policy_mean, 4),
            "std_dev": round(gov_sein_policy_std, 4),
            "outliers": gov_sein_policy_outliers,
        }

    def filter_policy_charter_above_sein(self, min_control_pct: float = 20.0) -> List[GovernanceSearchIndexerPolicyCharterRecord]:
        """Return PolicyCharter records in search_indexer where control_pct_sein >= threshold."""
        return [r for r in self._gov_sein_policy_registry.values() if r.control_pct_sein >= min_control_pct]

    def export_policy_charter_snapshot_sein(self) -> str:
        """Serialize PolicyCharter search_indexer registry state as JSON snapshot."""
        gov_sein_policy_rows = [
            {
                "id": r.policy_charter_id,
                "stage": r.governance_sein_stage,
                "control_pct": r.control_pct_sein,
                "score": r.compute_policy_charter_score_sein(),
            }
            for r in self._gov_sein_policy_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "search_indexer", "entity": "PolicyCharter", "rows": gov_sein_policy_rows}, indent=2)

@dataclass
class GovernanceSearchIndexerControlCheckRecord:
    """Full-Text Search Indexer record for ControlCheck in Governance (GOV)."""
    control_check_id: str
    governance_sein_stage: str = "ENFORCED"
    risk_rating_sein: float = 6.2
    gov_sein_contro_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "control_check"])
    gov_sein_contro_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_control_check_score_sein(self, weight: float = 1.01) -> float:
        """Evaluate sein weighted risk_rating score for ControlCheck."""
        gov_sein_contro_raw = (self.risk_rating_sein * weight) + 0.2
        gov_sein_contro_clamped = max(6.0, min(123.0, gov_sein_contro_raw))
        return round(gov_sein_contro_clamped, 4)

    def validate_control_check_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ControlCheck search_indexer invariants and risk_rating bounds [6.0, 123.0]."""
        gov_sein_contro_issues: List[str] = []
        if not self.control_check_id:
            gov_sein_contro_issues.append("GOV-sein-02: missing control_check_id")
        if self.risk_rating_sein < 6.0 or self.risk_rating_sein > 123.0:
            gov_sein_contro_issues.append(f"GOV-sein-02: risk_rating={self.risk_rating_sein} outside [6.0, 123.0]")
        if self.governance_sein_stage not in GOV_SEARCH_INDEXER_STATES:
            gov_sein_contro_issues.append(f"GOV-sein-02: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_contro_issues) == 0, gov_sein_contro_issues


class GovernanceSearchIndexerControlCheckProcessor:
    """Full-Text Search Indexer processor for ControlCheck within Governance (GOV)."""

    GOV_CONTROL_CHECK_LIMIT = 123
    GOV_CONTROL_CHECK_FACTOR = 1.01

    def __init__(self):
        self._gov_sein_contro_registry: Dict[str, GovernanceSearchIndexerControlCheckRecord] = {}
        self._gov_sein_contro_audit: List[str] = []

    def upsert_control_check_sein(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceSearchIndexerControlCheckRecord:
        """Create or update ControlCheck record with risk_rating in search_indexer."""
        gov_sein_contro_rec = GovernanceSearchIndexerControlCheckRecord(
            control_check_id=rec_id,
            governance_sein_stage=stage,
            risk_rating_sein=float(value),
        )
        self._gov_sein_contro_registry[rec_id] = gov_sein_contro_rec
        self._gov_sein_contro_audit.append(f"GOV:sein:ControlCheck:{rec_id}={value:.2f}")
        return gov_sein_contro_rec

    def smooth_control_check_series(self, gov_sein_contro_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over ControlCheck risk_rating time series."""
        if not gov_sein_contro_series:
            return {"entity": "ControlCheck", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        gov_sein_contro_ema = gov_sein_contro_series[0] * self.GOV_CONTROL_CHECK_FACTOR
        gov_sein_contro_prev = gov_sein_contro_ema
        for gov_sein_contro_pt in gov_sein_contro_series[1:]:
            gov_sein_contro_prev = gov_sein_contro_ema
            gov_sein_contro_adj = (gov_sein_contro_pt * self.GOV_CONTROL_CHECK_FACTOR) + 0.2
            gov_sein_contro_ema = (alpha * gov_sein_contro_adj) + ((1.0 - alpha) * gov_sein_contro_ema)
        return {
            "entity": "ControlCheck",
            "metric": "risk_rating",
            "ema": round(gov_sein_contro_ema, 4),
            "slope": round(gov_sein_contro_ema - gov_sein_contro_prev, 4),
        }

    def filter_control_check_above_sein(self, min_risk_rating: float = 9.5) -> List[GovernanceSearchIndexerControlCheckRecord]:
        """Return ControlCheck records in search_indexer where risk_rating_sein >= threshold."""
        return [r for r in self._gov_sein_contro_registry.values() if r.risk_rating_sein >= min_risk_rating]

    def export_control_check_snapshot_sein(self) -> str:
        """Serialize ControlCheck search_indexer registry state as JSON snapshot."""
        gov_sein_contro_rows = [
            {
                "id": r.control_check_id,
                "stage": r.governance_sein_stage,
                "risk_rating": r.risk_rating_sein,
                "score": r.compute_control_check_score_sein(),
            }
            for r in self._gov_sein_contro_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "search_indexer", "entity": "ControlCheck", "rows": gov_sein_contro_rows}, indent=2)

@dataclass
class GovernanceSearchIndexerEscalationRuleRecord:
    """Full-Text Search Indexer record for EscalationRule in Governance (GOV)."""
    escalation_rule_id: str
    governance_sein_stage: str = "AUDITED"
    finding_age_sein: float = 19.6
    gov_sein_escala_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "escalation_rule"])
    gov_sein_escala_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_escalation_rule_score_sein(self, weight: float = 1.18) -> float:
        """Evaluate sein weighted finding_age score for EscalationRule."""
        gov_sein_escala_raw = (self.finding_age_sein * weight) + 2.6
        gov_sein_escala_clamped = max(17.0, min(152.0, gov_sein_escala_raw))
        return round(gov_sein_escala_clamped, 4)

    def validate_escalation_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EscalationRule search_indexer invariants and finding_age bounds [17.0, 152.0]."""
        gov_sein_escala_issues: List[str] = []
        if not self.escalation_rule_id:
            gov_sein_escala_issues.append("GOV-sein-03: missing escalation_rule_id")
        if self.finding_age_sein < 17.0 or self.finding_age_sein > 152.0:
            gov_sein_escala_issues.append(f"GOV-sein-03: finding_age={self.finding_age_sein} outside [17.0, 152.0]")
        if self.governance_sein_stage not in GOV_SEARCH_INDEXER_STATES:
            gov_sein_escala_issues.append(f"GOV-sein-03: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_escala_issues) == 0, gov_sein_escala_issues


class GovernanceSearchIndexerEscalationRuleProcessor:
    """Full-Text Search Indexer processor for EscalationRule within Governance (GOV)."""

    GOV_ESCALATION_RULE_LIMIT = 152
    GOV_ESCALATION_RULE_FACTOR = 1.18

    def __init__(self):
        self._gov_sein_escala_registry: Dict[str, GovernanceSearchIndexerEscalationRuleRecord] = {}
        self._gov_sein_escala_audit: List[str] = []

    def upsert_escalation_rule_sein(self, rec_id: str, value: float, stage: str = "AUDITED") -> GovernanceSearchIndexerEscalationRuleRecord:
        """Create or update EscalationRule record with finding_age in search_indexer."""
        gov_sein_escala_rec = GovernanceSearchIndexerEscalationRuleRecord(
            escalation_rule_id=rec_id,
            governance_sein_stage=stage,
            finding_age_sein=float(value),
        )
        self._gov_sein_escala_registry[rec_id] = gov_sein_escala_rec
        self._gov_sein_escala_audit.append(f"GOV:sein:EscalationRule:{rec_id}={value:.2f}")
        return gov_sein_escala_rec

    def quantiles_escalation_rule_band(self, gov_sein_escala_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EscalationRule finding_age."""
        if not gov_sein_escala_values:
            return {"entity": "EscalationRule", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gov_sein_escala_sorted = sorted(round(v * self.GOV_ESCALATION_RULE_FACTOR + 2.6, 4) for v in gov_sein_escala_values)
        gov_sein_escala_k = len(gov_sein_escala_sorted) - 1
        gov_sein_escala_p25 = gov_sein_escala_sorted[int(0.25 * gov_sein_escala_k)]
        gov_sein_escala_p50 = gov_sein_escala_sorted[int(0.50 * gov_sein_escala_k)]
        gov_sein_escala_p90 = gov_sein_escala_sorted[int(0.90 * gov_sein_escala_k)]
        return {
            "entity": "EscalationRule",
            "metric": "finding_age",
            "p25": gov_sein_escala_p25,
            "p50": gov_sein_escala_p50,
            "p90": gov_sein_escala_p90,
        }

    def filter_escalation_rule_above_sein(self, min_finding_age: float = 24.0) -> List[GovernanceSearchIndexerEscalationRuleRecord]:
        """Return EscalationRule records in search_indexer where finding_age_sein >= threshold."""
        return [r for r in self._gov_sein_escala_registry.values() if r.finding_age_sein >= min_finding_age]

    def export_escalation_rule_snapshot_sein(self) -> str:
        """Serialize EscalationRule search_indexer registry state as JSON snapshot."""
        gov_sein_escala_rows = [
            {
                "id": r.escalation_rule_id,
                "stage": r.governance_sein_stage,
                "finding_age": r.finding_age_sein,
                "score": r.compute_escalation_rule_score_sein(),
            }
            for r in self._gov_sein_escala_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "search_indexer", "entity": "EscalationRule", "rows": gov_sein_escala_rows}, indent=2)

@dataclass
class GovernanceSearchIndexerAttestCycleRecord:
    """Full-Text Search Indexer record for AttestCycle in Governance (GOV)."""
    attest_cycle_id: str
    governance_sein_stage: str = "ATTESTED"
    remediate_sla_sein: float = 3.3
    gov_sein_attest_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "attest_cycle"])
    gov_sein_attest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_attest_cycle_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted remediate_sla score for AttestCycle."""
        gov_sein_attest_raw = (self.remediate_sla_sein * weight) + 0.3
        gov_sein_attest_clamped = max(3.0, min(181.0, gov_sein_attest_raw))
        return round(gov_sein_attest_clamped, 4)

    def validate_attest_cycle_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AttestCycle search_indexer invariants and remediate_sla bounds [3.0, 181.0]."""
        gov_sein_attest_issues: List[str] = []
        if not self.attest_cycle_id:
            gov_sein_attest_issues.append("GOV-sein-04: missing attest_cycle_id")
        if self.remediate_sla_sein < 3.0 or self.remediate_sla_sein > 181.0:
            gov_sein_attest_issues.append(f"GOV-sein-04: remediate_sla={self.remediate_sla_sein} outside [3.0, 181.0]")
        if self.governance_sein_stage not in GOV_SEARCH_INDEXER_STATES:
            gov_sein_attest_issues.append(f"GOV-sein-04: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_attest_issues) == 0, gov_sein_attest_issues


class GovernanceSearchIndexerAttestCycleProcessor:
    """Full-Text Search Indexer processor for AttestCycle within Governance (GOV)."""

    GOV_ATTEST_CYCLE_LIMIT = 181
    GOV_ATTEST_CYCLE_FACTOR = 1.35

    def __init__(self):
        self._gov_sein_attest_registry: Dict[str, GovernanceSearchIndexerAttestCycleRecord] = {}
        self._gov_sein_attest_audit: List[str] = []

    def upsert_attest_cycle_sein(self, rec_id: str, value: float, stage: str = "ATTESTED") -> GovernanceSearchIndexerAttestCycleRecord:
        """Create or update AttestCycle record with remediate_sla in search_indexer."""
        gov_sein_attest_rec = GovernanceSearchIndexerAttestCycleRecord(
            attest_cycle_id=rec_id,
            governance_sein_stage=stage,
            remediate_sla_sein=float(value),
        )
        self._gov_sein_attest_registry[rec_id] = gov_sein_attest_rec
        self._gov_sein_attest_audit.append(f"GOV:sein:AttestCycle:{rec_id}={value:.2f}")
        return gov_sein_attest_rec

    def audit_attest_cycle_drift(self, gov_sein_attest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AttestCycle threshold drift and integrity digest."""
        gov_sein_attest_breaches = [x for x in gov_sein_attest_obs if x < 3.0 or x > 181.0]
        gov_sein_attest_digest_src = f"GOV:sein:AttestCycle:{len(gov_sein_attest_obs)}:{len(gov_sein_attest_breaches)}"
        gov_sein_attest_digest = hashlib.sha256(gov_sein_attest_digest_src.encode("utf-8")).hexdigest()[:16]
        gov_sein_attest_ratio = round(len(gov_sein_attest_breaches) / float(len(gov_sein_attest_obs)), 4) if gov_sein_attest_obs else 0.0
        return {
            "entity": "AttestCycle",
            "total": len(gov_sein_attest_obs),
            "breaches": len(gov_sein_attest_breaches),
            "breach_ratio": gov_sein_attest_ratio,
            "digest": gov_sein_attest_digest,
        }

    def filter_attest_cycle_above_sein(self, min_remediate_sla: float = 13.5) -> List[GovernanceSearchIndexerAttestCycleRecord]:
        """Return AttestCycle records in search_indexer where remediate_sla_sein >= threshold."""
        return [r for r in self._gov_sein_attest_registry.values() if r.remediate_sla_sein >= min_remediate_sla]

    def export_attest_cycle_snapshot_sein(self) -> str:
        """Serialize AttestCycle search_indexer registry state as JSON snapshot."""
        gov_sein_attest_rows = [
            {
                "id": r.attest_cycle_id,
                "stage": r.governance_sein_stage,
                "remediate_sla": r.remediate_sla_sein,
                "score": r.compute_attest_cycle_score_sein(),
            }
            for r in self._gov_sein_attest_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "search_indexer", "entity": "AttestCycle", "rows": gov_sein_attest_rows}, indent=2)

@dataclass
class GovernanceSearchIndexerRiskRegisterRecord:
    """Full-Text Search Indexer record for RiskRegister in Governance (GOV)."""
    risk_register_id: str
    governance_sein_stage: str = "PROPOSED"
    control_pct_sein: float = 16.7
    gov_sein_risk_r_tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "risk_register"])
    gov_sein_risk_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_risk_register_score_sein(self, weight: float = 1.52) -> float:
        """Evaluate sein weighted control_pct score for RiskRegister."""
        gov_sein_risk_r_raw = (self.control_pct_sein * weight) + 2.7
        gov_sein_risk_r_clamped = max(14.0, min(60.0, gov_sein_risk_r_raw))
        return round(gov_sein_risk_r_clamped, 4)

    def validate_risk_register_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RiskRegister search_indexer invariants and control_pct bounds [14.0, 60.0]."""
        gov_sein_risk_r_issues: List[str] = []
        if not self.risk_register_id:
            gov_sein_risk_r_issues.append("GOV-sein-05: missing risk_register_id")
        if self.control_pct_sein < 14.0 or self.control_pct_sein > 60.0:
            gov_sein_risk_r_issues.append(f"GOV-sein-05: control_pct={self.control_pct_sein} outside [14.0, 60.0]")
        if self.governance_sein_stage not in GOV_SEARCH_INDEXER_STATES:
            gov_sein_risk_r_issues.append(f"GOV-sein-05: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_risk_r_issues) == 0, gov_sein_risk_r_issues


class GovernanceSearchIndexerRiskRegisterProcessor:
    """Full-Text Search Indexer processor for RiskRegister within Governance (GOV)."""

    GOV_RISK_REGISTER_LIMIT = 60
    GOV_RISK_REGISTER_FACTOR = 1.52

    def __init__(self):
        self._gov_sein_risk_r_registry: Dict[str, GovernanceSearchIndexerRiskRegisterRecord] = {}
        self._gov_sein_risk_r_audit: List[str] = []

    def upsert_risk_register_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> GovernanceSearchIndexerRiskRegisterRecord:
        """Create or update RiskRegister record with control_pct in search_indexer."""
        gov_sein_risk_r_rec = GovernanceSearchIndexerRiskRegisterRecord(
            risk_register_id=rec_id,
            governance_sein_stage=stage,
            control_pct_sein=float(value),
        )
        self._gov_sein_risk_r_registry[rec_id] = gov_sein_risk_r_rec
        self._gov_sein_risk_r_audit.append(f"GOV:sein:RiskRegister:{rec_id}={value:.2f}")
        return gov_sein_risk_r_rec

    def entropy_risk_register_buckets(self, gov_sein_risk_r_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RiskRegister."""
        if not gov_sein_risk_r_points:
            return {"entity": "RiskRegister", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        gov_sein_risk_r_lo, gov_sein_risk_r_hi = min(gov_sein_risk_r_points), max(gov_sein_risk_r_points)
        gov_sein_risk_r_span = (gov_sein_risk_r_hi - gov_sein_risk_r_lo) or 1.0
        gov_sein_risk_r_hist = [0] * bins
        for gov_sein_risk_r_p in gov_sein_risk_r_points:
            gov_sein_risk_r_bi = min(bins - 1, int(((gov_sein_risk_r_p - gov_sein_risk_r_lo) / gov_sein_risk_r_span) * bins))
            gov_sein_risk_r_hist[gov_sein_risk_r_bi] += 1
        gov_sein_risk_r_tot = float(len(gov_sein_risk_r_points))
        gov_sein_risk_r_ent = -sum((c / gov_sein_risk_r_tot) * math.log2(c / gov_sein_risk_r_tot) for c in gov_sein_risk_r_hist if c > 0)
        return {
            "entity": "RiskRegister",
            "bins": gov_sein_risk_r_hist,
            "entropy": round(gov_sein_risk_r_ent, 4),
        }

    def filter_risk_register_above_sein(self, min_control_pct: float = 28.0) -> List[GovernanceSearchIndexerRiskRegisterRecord]:
        """Return RiskRegister records in search_indexer where control_pct_sein >= threshold."""
        return [r for r in self._gov_sein_risk_r_registry.values() if r.control_pct_sein >= min_control_pct]

    def export_risk_register_snapshot_sein(self) -> str:
        """Serialize RiskRegister search_indexer registry state as JSON snapshot."""
        gov_sein_risk_r_rows = [
            {
                "id": r.risk_register_id,
                "stage": r.governance_sein_stage,
                "control_pct": r.control_pct_sein,
                "score": r.compute_risk_register_score_sein(),
            }
            for r in self._gov_sein_risk_r_registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "search_indexer", "entity": "RiskRegister", "rows": gov_sein_risk_r_rows}, indent=2)

@dataclass
class GovernanceSearchIndexerBoardBriefRecord:
    """Full-Text Search Indexer record for BoardBrief in Governance (GOV)."""
    board_brief_id: str
    governance_sein_stage: str = "ENFORCED"
    risk_rating_sein: float = 25.4
    gov_sein_board__tags: List[str] = field(default_factory=lambda: ["GOV", "sein", "board_brief"])
    gov_sein_board__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_board_brief_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted risk_rating score for BoardBrief."""
        gov_sein_board__raw = (self.risk_rating_sein * weight) + 0.4
        gov_sein_board__clamped = max(25.0, min(89.0, gov_sein_board__raw))
        return round(gov_sein_board__clamped, 4)

    def validate_board_brief_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BoardBrief search_indexer invariants and risk_rating bounds [25.0, 89.0]."""
        gov_sein_board__issues: List[str] = []
        if not self.board_brief_id:
            gov_sein_board__issues.append("GOV-sein-06: missing board_brief_id")
        if self.risk_rating_sein < 25.0 or self.risk_rating_sein > 89.0:
            gov_sein_board__issues.append(f"GOV-sein-06: risk_rating={self.risk_rating_sein} outside [25.0, 89.0]")
        if self.governance_sein_stage not in GOV_SEARCH_INDEXER_STATES:
            gov_sein_board__issues.append(f"GOV-sein-06: invalid stage {self.governance_sein_stage}")
        return len(gov_sein_board__issues) == 0, gov_sein_board__issues


class GovernanceSearchIndexerBoardBriefProcessor:
    """Full-Text Search Indexer processor for BoardBrief within Governance (GOV)."""

    GOV_BOARD_BRIEF_LIMIT = 89
    GOV_BOARD_BRIEF_FACTOR = 1.69

    def __init__(self):
        self._gov_sein_board__registry: Dict[str, GovernanceSearchIndexerBoardBriefRecord] = {}
        self._gov_sein_board__audit: List[str] = []

    def upsert_board_brief_sein(self, rec_id: str, value: float, stage: str = "ENFORCED") -> GovernanceSearchIndexerBoardBriefRecord:
        """Create or update BoardBrief record with risk_rating in search_indexer."""
        gov_sein_board__rec = GovernanceSearchIndexerBoardBriefRecord(
            board_brief_id=rec_id,
            governance_sein_stage=stage,
            risk_rating_sein=float(value),
        )
        self._gov_sein_board__registry[rec_id] = gov_sein_board__rec
        self._gov_sein_board__audit.append(f"GOV:sein:BoardBrief:{rec_id}={value:.2f}")
        return gov_sein_board__rec

    def evaluate_board_brief_cohort(self, gov_sein_board__samples: List[float]) -> Dict[str, Any]:
        """Compute BoardBrief cohort dispersion and z-score outlier count."""
        if not gov_sein_board__samples:
            return {"entity": "BoardBrief", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        gov_sein_board__scaled = [round((v * self.GOV_BOARD_BRIEF_FACTOR) + 0.4, 4) for v in gov_sein_board__samples]
        gov_sein_board__n = len(gov_sein_board__scaled)
        gov_sein_board__mean = sum(gov_sein_board__scaled) / float(gov_sein_board__n)
        gov_sein_board__var = sum((x - gov_sein_board__mean) ** 2 for x in gov_sein_board__scaled) / float(gov_sein_board__n)
        gov_sein_board__std = math.sqrt(gov_sein_board__var) or 1e-6
        gov_sein_board__outliers = sum(1 for x in gov_sein_board__scaled if abs(x - gov_sein_board__mean) > 2.0 * gov_sein_board__std)
        return {
            "entity": "BoardBrief",
            "metric": "risk_rating",
            "count": gov_sein_board__n,
            "mean": round(gov_sein_board__mean, 4),
            "std_dev": round(gov_sein_board__std, 4),
            "outliers": gov_sein_board__outliers,
        }

    def filter_board_brief_above_sein(self, min_risk_rating: float = 42.5) -> List[GovernanceSearchIndexerBoardBriefRecord]:
        """Return BoardBrief records in search_indexer where risk_rating_sein >= threshold."""
        return [r for r in self._gov_sein_board__registry.values() if r.risk_rating_sein >= min_risk_rating]

    def export_board_brief_snapshot_sein(self) -> str:
        """Serialize BoardBrief search_indexer registry state as JSON snapshot."""
        gov_sein_board__rows = [
            {
                "id": r.board_brief_id,
                "stage": r.governance_sein_stage,
                "risk_rating": r.risk_rating_sein,
                "score": r.compute_board_brief_score_sein(),
            }
            for r in self._gov_sein_board__registry.values()
        ]
        return json.dumps({"domain": "governance", "module": "search_indexer", "entity": "BoardBrief", "rows": gov_sein_board__rows}, indent=2)
