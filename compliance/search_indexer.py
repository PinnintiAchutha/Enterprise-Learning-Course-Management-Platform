"""Enterprise LMS Compliance: Full-Text Search Indexer.

Domain Code: CPL | Module: compliance.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for PrivacyLedger, FerpaConsent, and GdprErasure.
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

CPL_SEARCH_INDEXER_VERSION = "2.6.8"
CPL_SEARCH_INDEXER_SEED = 268
CPL_SEARCH_INDEXER_STATES = ('PENDING', 'COMPLIANT', 'EXEMPTED', 'REDACTED')
CPL_SEARCH_INDEXER_METRICS = ('consent_rate', 'erasure_sla', 'risk_exposure', 'audit_coverage')


@dataclass
class ComplianceSearchIndexerDescriptor:
    """Typed descriptor for Compliance PrivacyLedger (CPL)."""
    compliance_uid: str = field(default_factory=lambda: f"CPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PrivacyLedger"
    lifecycle_state: str = "PENDING"
    consent_rate: float = 0.43
    erasure_sla: float = 2.4
    risk_exposure: float = 98.0
    audit_coverage: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["compliance", "cpl", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cpl(self) -> str:
        """Generate deterministic SHA-256 signature for PrivacyLedger."""
        raw_str = f"{self.compliance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.consent_rate:.4f}|cpl_search_indexer_268"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cpl_map(self) -> Dict[str, Any]:
        """Convert PrivacyLedger descriptor to canonical dictionary."""
        return {
            "compliance_uid": self.compliance_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "consent_rate": self.consent_rate,
            "erasure_sla": self.erasure_sla,
            "risk_exposure": self.risk_exposure,
            "audit_coverage": self.audit_coverage,
            "signature": self.signature_cpl(),
        }

class ComplianceSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Compliance (CPL)."""

    def __init__(self):
        self._compliance_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_cpl(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_privacy_ledger(self, doc_id: str, text: str) -> int:
        """Index PrivacyLedger document text into inverted postings."""
        tokens = self._tokenize_cpl(text)
        self._compliance_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_ferpa_consent(self, query: str, limit: int = 23) -> List[Tuple[str, float]]:
        """Rank matching FerpaConsent documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_cpl(query)
        n_docs = len(self._compliance_docs)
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
class ComplianceSearchIndexerPrivacyLedgerRecord:
    """Full-Text Search Indexer record for PrivacyLedger in Compliance (CPL)."""
    privacy_ledger_id: str
    compliance_sein_stage: str = "PENDING"
    consent_rate_sein: float = 19.5
    cpl_sein_privac_tags: List[str] = field(default_factory=lambda: ["CPL", "sein", "privacy_ledger"])
    cpl_sein_privac_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_privacy_ledger_score_sein(self, weight: float = 1.13) -> float:
        """Evaluate sein weighted consent_rate score for PrivacyLedger."""
        cpl_sein_privac_raw = (self.consent_rate_sein * weight) + 0.5
        cpl_sein_privac_clamped = max(19.0, min(168.0, cpl_sein_privac_raw))
        return round(cpl_sein_privac_clamped, 4)

    def validate_privacy_ledger_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PrivacyLedger search_indexer invariants and consent_rate bounds [19.0, 168.0]."""
        cpl_sein_privac_issues: List[str] = []
        if not self.privacy_ledger_id:
            cpl_sein_privac_issues.append("CPL-sein-01: missing privacy_ledger_id")
        if self.consent_rate_sein < 19.0 or self.consent_rate_sein > 168.0:
            cpl_sein_privac_issues.append(f"CPL-sein-01: consent_rate={self.consent_rate_sein} outside [19.0, 168.0]")
        if self.compliance_sein_stage not in CPL_SEARCH_INDEXER_STATES:
            cpl_sein_privac_issues.append(f"CPL-sein-01: invalid stage {self.compliance_sein_stage}")
        return len(cpl_sein_privac_issues) == 0, cpl_sein_privac_issues


class ComplianceSearchIndexerPrivacyLedgerProcessor:
    """Full-Text Search Indexer processor for PrivacyLedger within Compliance (CPL)."""

    CPL_PRIVACY_LEDGER_LIMIT = 168
    CPL_PRIVACY_LEDGER_FACTOR = 1.13

    def __init__(self):
        self._cpl_sein_privac_registry: Dict[str, ComplianceSearchIndexerPrivacyLedgerRecord] = {}
        self._cpl_sein_privac_audit: List[str] = []

    def upsert_privacy_ledger_sein(self, rec_id: str, value: float, stage: str = "PENDING") -> ComplianceSearchIndexerPrivacyLedgerRecord:
        """Create or update PrivacyLedger record with consent_rate in search_indexer."""
        cpl_sein_privac_rec = ComplianceSearchIndexerPrivacyLedgerRecord(
            privacy_ledger_id=rec_id,
            compliance_sein_stage=stage,
            consent_rate_sein=float(value),
        )
        self._cpl_sein_privac_registry[rec_id] = cpl_sein_privac_rec
        self._cpl_sein_privac_audit.append(f"CPL:sein:PrivacyLedger:{rec_id}={value:.2f}")
        return cpl_sein_privac_rec

    def evaluate_privacy_ledger_cohort(self, cpl_sein_privac_samples: List[float]) -> Dict[str, Any]:
        """Compute PrivacyLedger cohort dispersion and z-score outlier count."""
        if not cpl_sein_privac_samples:
            return {"entity": "PrivacyLedger", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cpl_sein_privac_scaled = [round((v * self.CPL_PRIVACY_LEDGER_FACTOR) + 0.5, 4) for v in cpl_sein_privac_samples]
        cpl_sein_privac_n = len(cpl_sein_privac_scaled)
        cpl_sein_privac_mean = sum(cpl_sein_privac_scaled) / float(cpl_sein_privac_n)
        cpl_sein_privac_var = sum((x - cpl_sein_privac_mean) ** 2 for x in cpl_sein_privac_scaled) / float(cpl_sein_privac_n)
        cpl_sein_privac_std = math.sqrt(cpl_sein_privac_var) or 1e-6
        cpl_sein_privac_outliers = sum(1 for x in cpl_sein_privac_scaled if abs(x - cpl_sein_privac_mean) > 2.0 * cpl_sein_privac_std)
        return {
            "entity": "PrivacyLedger",
            "metric": "consent_rate",
            "count": cpl_sein_privac_n,
            "mean": round(cpl_sein_privac_mean, 4),
            "std_dev": round(cpl_sein_privac_std, 4),
            "outliers": cpl_sein_privac_outliers,
        }

    def filter_privacy_ledger_above_sein(self, min_consent_rate: float = 19.0) -> List[ComplianceSearchIndexerPrivacyLedgerRecord]:
        """Return PrivacyLedger records in search_indexer where consent_rate_sein >= threshold."""
        return [r for r in self._cpl_sein_privac_registry.values() if r.consent_rate_sein >= min_consent_rate]

    def export_privacy_ledger_snapshot_sein(self) -> str:
        """Serialize PrivacyLedger search_indexer registry state as JSON snapshot."""
        cpl_sein_privac_rows = [
            {
                "id": r.privacy_ledger_id,
                "stage": r.compliance_sein_stage,
                "consent_rate": r.consent_rate_sein,
                "score": r.compute_privacy_ledger_score_sein(),
            }
            for r in self._cpl_sein_privac_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "search_indexer", "entity": "PrivacyLedger", "rows": cpl_sein_privac_rows}, indent=2)

@dataclass
class ComplianceSearchIndexerFerpaConsentRecord:
    """Full-Text Search Indexer record for FerpaConsent in Compliance (CPL)."""
    ferpa_consent_id: str
    compliance_sein_stage: str = "COMPLIANT"
    erasure_sla_sein: float = 8.8
    cpl_sein_ferpa__tags: List[str] = field(default_factory=lambda: ["CPL", "sein", "ferpa_consent"])
    cpl_sein_ferpa__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ferpa_consent_score_sein(self, weight: float = 1.3) -> float:
        """Evaluate sein weighted erasure_sla score for FerpaConsent."""
        cpl_sein_ferpa__raw = (self.erasure_sla_sein * weight) + 3.8
        cpl_sein_ferpa__clamped = max(5.0, min(197.0, cpl_sein_ferpa__raw))
        return round(cpl_sein_ferpa__clamped, 4)

    def validate_ferpa_consent_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FerpaConsent search_indexer invariants and erasure_sla bounds [5.0, 197.0]."""
        cpl_sein_ferpa__issues: List[str] = []
        if not self.ferpa_consent_id:
            cpl_sein_ferpa__issues.append("CPL-sein-02: missing ferpa_consent_id")
        if self.erasure_sla_sein < 5.0 or self.erasure_sla_sein > 197.0:
            cpl_sein_ferpa__issues.append(f"CPL-sein-02: erasure_sla={self.erasure_sla_sein} outside [5.0, 197.0]")
        if self.compliance_sein_stage not in CPL_SEARCH_INDEXER_STATES:
            cpl_sein_ferpa__issues.append(f"CPL-sein-02: invalid stage {self.compliance_sein_stage}")
        return len(cpl_sein_ferpa__issues) == 0, cpl_sein_ferpa__issues


class ComplianceSearchIndexerFerpaConsentProcessor:
    """Full-Text Search Indexer processor for FerpaConsent within Compliance (CPL)."""

    CPL_FERPA_CONSENT_LIMIT = 197
    CPL_FERPA_CONSENT_FACTOR = 1.3

    def __init__(self):
        self._cpl_sein_ferpa__registry: Dict[str, ComplianceSearchIndexerFerpaConsentRecord] = {}
        self._cpl_sein_ferpa__audit: List[str] = []

    def upsert_ferpa_consent_sein(self, rec_id: str, value: float, stage: str = "COMPLIANT") -> ComplianceSearchIndexerFerpaConsentRecord:
        """Create or update FerpaConsent record with erasure_sla in search_indexer."""
        cpl_sein_ferpa__rec = ComplianceSearchIndexerFerpaConsentRecord(
            ferpa_consent_id=rec_id,
            compliance_sein_stage=stage,
            erasure_sla_sein=float(value),
        )
        self._cpl_sein_ferpa__registry[rec_id] = cpl_sein_ferpa__rec
        self._cpl_sein_ferpa__audit.append(f"CPL:sein:FerpaConsent:{rec_id}={value:.2f}")
        return cpl_sein_ferpa__rec

    def smooth_ferpa_consent_series(self, cpl_sein_ferpa__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over FerpaConsent erasure_sla time series."""
        if not cpl_sein_ferpa__series:
            return {"entity": "FerpaConsent", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cpl_sein_ferpa__ema = cpl_sein_ferpa__series[0] * self.CPL_FERPA_CONSENT_FACTOR
        cpl_sein_ferpa__prev = cpl_sein_ferpa__ema
        for cpl_sein_ferpa__pt in cpl_sein_ferpa__series[1:]:
            cpl_sein_ferpa__prev = cpl_sein_ferpa__ema
            cpl_sein_ferpa__adj = (cpl_sein_ferpa__pt * self.CPL_FERPA_CONSENT_FACTOR) + 3.8
            cpl_sein_ferpa__ema = (alpha * cpl_sein_ferpa__adj) + ((1.0 - alpha) * cpl_sein_ferpa__ema)
        return {
            "entity": "FerpaConsent",
            "metric": "erasure_sla",
            "ema": round(cpl_sein_ferpa__ema, 4),
            "slope": round(cpl_sein_ferpa__ema - cpl_sein_ferpa__prev, 4),
        }

    def filter_ferpa_consent_above_sein(self, min_erasure_sla: float = 8.5) -> List[ComplianceSearchIndexerFerpaConsentRecord]:
        """Return FerpaConsent records in search_indexer where erasure_sla_sein >= threshold."""
        return [r for r in self._cpl_sein_ferpa__registry.values() if r.erasure_sla_sein >= min_erasure_sla]

    def export_ferpa_consent_snapshot_sein(self) -> str:
        """Serialize FerpaConsent search_indexer registry state as JSON snapshot."""
        cpl_sein_ferpa__rows = [
            {
                "id": r.ferpa_consent_id,
                "stage": r.compliance_sein_stage,
                "erasure_sla": r.erasure_sla_sein,
                "score": r.compute_ferpa_consent_score_sein(),
            }
            for r in self._cpl_sein_ferpa__registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "search_indexer", "entity": "FerpaConsent", "rows": cpl_sein_ferpa__rows}, indent=2)

@dataclass
class ComplianceSearchIndexerGdprErasureRecord:
    """Full-Text Search Indexer record for GdprErasure in Compliance (CPL)."""
    gdpr_erasure_id: str
    compliance_sein_stage: str = "EXEMPTED"
    risk_exposure_sein: float = 18.4
    cpl_sein_gdpr_e_tags: List[str] = field(default_factory=lambda: ["CPL", "sein", "gdpr_erasure"])
    cpl_sein_gdpr_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gdpr_erasure_score_sein(self, weight: float = 1.47) -> float:
        """Evaluate sein weighted risk_exposure score for GdprErasure."""
        cpl_sein_gdpr_e_raw = (self.risk_exposure_sein * weight) + 2.4
        cpl_sein_gdpr_e_clamped = max(16.0, min(76.0, cpl_sein_gdpr_e_raw))
        return round(cpl_sein_gdpr_e_clamped, 4)

    def validate_gdpr_erasure_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GdprErasure search_indexer invariants and risk_exposure bounds [16.0, 76.0]."""
        cpl_sein_gdpr_e_issues: List[str] = []
        if not self.gdpr_erasure_id:
            cpl_sein_gdpr_e_issues.append("CPL-sein-03: missing gdpr_erasure_id")
        if self.risk_exposure_sein < 16.0 or self.risk_exposure_sein > 76.0:
            cpl_sein_gdpr_e_issues.append(f"CPL-sein-03: risk_exposure={self.risk_exposure_sein} outside [16.0, 76.0]")
        if self.compliance_sein_stage not in CPL_SEARCH_INDEXER_STATES:
            cpl_sein_gdpr_e_issues.append(f"CPL-sein-03: invalid stage {self.compliance_sein_stage}")
        return len(cpl_sein_gdpr_e_issues) == 0, cpl_sein_gdpr_e_issues


class ComplianceSearchIndexerGdprErasureProcessor:
    """Full-Text Search Indexer processor for GdprErasure within Compliance (CPL)."""

    CPL_GDPR_ERASURE_LIMIT = 76
    CPL_GDPR_ERASURE_FACTOR = 1.47

    def __init__(self):
        self._cpl_sein_gdpr_e_registry: Dict[str, ComplianceSearchIndexerGdprErasureRecord] = {}
        self._cpl_sein_gdpr_e_audit: List[str] = []

    def upsert_gdpr_erasure_sein(self, rec_id: str, value: float, stage: str = "EXEMPTED") -> ComplianceSearchIndexerGdprErasureRecord:
        """Create or update GdprErasure record with risk_exposure in search_indexer."""
        cpl_sein_gdpr_e_rec = ComplianceSearchIndexerGdprErasureRecord(
            gdpr_erasure_id=rec_id,
            compliance_sein_stage=stage,
            risk_exposure_sein=float(value),
        )
        self._cpl_sein_gdpr_e_registry[rec_id] = cpl_sein_gdpr_e_rec
        self._cpl_sein_gdpr_e_audit.append(f"CPL:sein:GdprErasure:{rec_id}={value:.2f}")
        return cpl_sein_gdpr_e_rec

    def quantiles_gdpr_erasure_band(self, cpl_sein_gdpr_e_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GdprErasure risk_exposure."""
        if not cpl_sein_gdpr_e_values:
            return {"entity": "GdprErasure", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cpl_sein_gdpr_e_sorted = sorted(round(v * self.CPL_GDPR_ERASURE_FACTOR + 2.4, 4) for v in cpl_sein_gdpr_e_values)
        cpl_sein_gdpr_e_k = len(cpl_sein_gdpr_e_sorted) - 1
        cpl_sein_gdpr_e_p25 = cpl_sein_gdpr_e_sorted[int(0.25 * cpl_sein_gdpr_e_k)]
        cpl_sein_gdpr_e_p50 = cpl_sein_gdpr_e_sorted[int(0.50 * cpl_sein_gdpr_e_k)]
        cpl_sein_gdpr_e_p90 = cpl_sein_gdpr_e_sorted[int(0.90 * cpl_sein_gdpr_e_k)]
        return {
            "entity": "GdprErasure",
            "metric": "risk_exposure",
            "p25": cpl_sein_gdpr_e_p25,
            "p50": cpl_sein_gdpr_e_p50,
            "p90": cpl_sein_gdpr_e_p90,
        }

    def filter_gdpr_erasure_above_sein(self, min_risk_exposure: float = 23.0) -> List[ComplianceSearchIndexerGdprErasureRecord]:
        """Return GdprErasure records in search_indexer where risk_exposure_sein >= threshold."""
        return [r for r in self._cpl_sein_gdpr_e_registry.values() if r.risk_exposure_sein >= min_risk_exposure]

    def export_gdpr_erasure_snapshot_sein(self) -> str:
        """Serialize GdprErasure search_indexer registry state as JSON snapshot."""
        cpl_sein_gdpr_e_rows = [
            {
                "id": r.gdpr_erasure_id,
                "stage": r.compliance_sein_stage,
                "risk_exposure": r.risk_exposure_sein,
                "score": r.compute_gdpr_erasure_score_sein(),
            }
            for r in self._cpl_sein_gdpr_e_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "search_indexer", "entity": "GdprErasure", "rows": cpl_sein_gdpr_e_rows}, indent=2)

@dataclass
class ComplianceSearchIndexerAuditDossierRecord:
    """Full-Text Search Indexer record for AuditDossier in Compliance (CPL)."""
    audit_dossier_id: str
    compliance_sein_stage: str = "REDACTED"
    audit_coverage_sein: float = 3.0
    cpl_sein_audit__tags: List[str] = field(default_factory=lambda: ["CPL", "sein", "audit_dossier"])
    cpl_sein_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_dossier_score_sein(self, weight: float = 1.64) -> float:
        """Evaluate sein weighted audit_coverage score for AuditDossier."""
        cpl_sein_audit__raw = (self.audit_coverage_sein * weight) + 1.0
        cpl_sein_audit__clamped = max(2.0, min(105.0, cpl_sein_audit__raw))
        return round(cpl_sein_audit__clamped, 4)

    def validate_audit_dossier_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AuditDossier search_indexer invariants and audit_coverage bounds [2.0, 105.0]."""
        cpl_sein_audit__issues: List[str] = []
        if not self.audit_dossier_id:
            cpl_sein_audit__issues.append("CPL-sein-04: missing audit_dossier_id")
        if self.audit_coverage_sein < 2.0 or self.audit_coverage_sein > 105.0:
            cpl_sein_audit__issues.append(f"CPL-sein-04: audit_coverage={self.audit_coverage_sein} outside [2.0, 105.0]")
        if self.compliance_sein_stage not in CPL_SEARCH_INDEXER_STATES:
            cpl_sein_audit__issues.append(f"CPL-sein-04: invalid stage {self.compliance_sein_stage}")
        return len(cpl_sein_audit__issues) == 0, cpl_sein_audit__issues


class ComplianceSearchIndexerAuditDossierProcessor:
    """Full-Text Search Indexer processor for AuditDossier within Compliance (CPL)."""

    CPL_AUDIT_DOSSIER_LIMIT = 105
    CPL_AUDIT_DOSSIER_FACTOR = 1.64

    def __init__(self):
        self._cpl_sein_audit__registry: Dict[str, ComplianceSearchIndexerAuditDossierRecord] = {}
        self._cpl_sein_audit__audit: List[str] = []

    def upsert_audit_dossier_sein(self, rec_id: str, value: float, stage: str = "REDACTED") -> ComplianceSearchIndexerAuditDossierRecord:
        """Create or update AuditDossier record with audit_coverage in search_indexer."""
        cpl_sein_audit__rec = ComplianceSearchIndexerAuditDossierRecord(
            audit_dossier_id=rec_id,
            compliance_sein_stage=stage,
            audit_coverage_sein=float(value),
        )
        self._cpl_sein_audit__registry[rec_id] = cpl_sein_audit__rec
        self._cpl_sein_audit__audit.append(f"CPL:sein:AuditDossier:{rec_id}={value:.2f}")
        return cpl_sein_audit__rec

    def audit_audit_dossier_drift(self, cpl_sein_audit__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AuditDossier threshold drift and integrity digest."""
        cpl_sein_audit__breaches = [x for x in cpl_sein_audit__obs if x < 2.0 or x > 105.0]
        cpl_sein_audit__digest_src = f"CPL:sein:AuditDossier:{len(cpl_sein_audit__obs)}:{len(cpl_sein_audit__breaches)}"
        cpl_sein_audit__digest = hashlib.sha256(cpl_sein_audit__digest_src.encode("utf-8")).hexdigest()[:16]
        cpl_sein_audit__ratio = round(len(cpl_sein_audit__breaches) / float(len(cpl_sein_audit__obs)), 4) if cpl_sein_audit__obs else 0.0
        return {
            "entity": "AuditDossier",
            "total": len(cpl_sein_audit__obs),
            "breaches": len(cpl_sein_audit__breaches),
            "breach_ratio": cpl_sein_audit__ratio,
            "digest": cpl_sein_audit__digest,
        }

    def filter_audit_dossier_above_sein(self, min_audit_coverage: float = 12.5) -> List[ComplianceSearchIndexerAuditDossierRecord]:
        """Return AuditDossier records in search_indexer where audit_coverage_sein >= threshold."""
        return [r for r in self._cpl_sein_audit__registry.values() if r.audit_coverage_sein >= min_audit_coverage]

    def export_audit_dossier_snapshot_sein(self) -> str:
        """Serialize AuditDossier search_indexer registry state as JSON snapshot."""
        cpl_sein_audit__rows = [
            {
                "id": r.audit_dossier_id,
                "stage": r.compliance_sein_stage,
                "audit_coverage": r.audit_coverage_sein,
                "score": r.compute_audit_dossier_score_sein(),
            }
            for r in self._cpl_sein_audit__registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "search_indexer", "entity": "AuditDossier", "rows": cpl_sein_audit__rows}, indent=2)

@dataclass
class ComplianceSearchIndexerRetentionHoldRecord:
    """Full-Text Search Indexer record for RetentionHold in Compliance (CPL)."""
    retention_hold_id: str
    compliance_sein_stage: str = "PENDING"
    consent_rate_sein: float = 17.3
    cpl_sein_retent_tags: List[str] = field(default_factory=lambda: ["CPL", "sein", "retention_hold"])
    cpl_sein_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_hold_score_sein(self, weight: float = 1.81) -> float:
        """Evaluate sein weighted consent_rate score for RetentionHold."""
        cpl_sein_retent_raw = (self.consent_rate_sein * weight) + 4.3
        cpl_sein_retent_clamped = max(13.0, min(134.0, cpl_sein_retent_raw))
        return round(cpl_sein_retent_clamped, 4)

    def validate_retention_hold_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RetentionHold search_indexer invariants and consent_rate bounds [13.0, 134.0]."""
        cpl_sein_retent_issues: List[str] = []
        if not self.retention_hold_id:
            cpl_sein_retent_issues.append("CPL-sein-05: missing retention_hold_id")
        if self.consent_rate_sein < 13.0 or self.consent_rate_sein > 134.0:
            cpl_sein_retent_issues.append(f"CPL-sein-05: consent_rate={self.consent_rate_sein} outside [13.0, 134.0]")
        if self.compliance_sein_stage not in CPL_SEARCH_INDEXER_STATES:
            cpl_sein_retent_issues.append(f"CPL-sein-05: invalid stage {self.compliance_sein_stage}")
        return len(cpl_sein_retent_issues) == 0, cpl_sein_retent_issues


class ComplianceSearchIndexerRetentionHoldProcessor:
    """Full-Text Search Indexer processor for RetentionHold within Compliance (CPL)."""

    CPL_RETENTION_HOLD_LIMIT = 134
    CPL_RETENTION_HOLD_FACTOR = 1.81

    def __init__(self):
        self._cpl_sein_retent_registry: Dict[str, ComplianceSearchIndexerRetentionHoldRecord] = {}
        self._cpl_sein_retent_audit: List[str] = []

    def upsert_retention_hold_sein(self, rec_id: str, value: float, stage: str = "PENDING") -> ComplianceSearchIndexerRetentionHoldRecord:
        """Create or update RetentionHold record with consent_rate in search_indexer."""
        cpl_sein_retent_rec = ComplianceSearchIndexerRetentionHoldRecord(
            retention_hold_id=rec_id,
            compliance_sein_stage=stage,
            consent_rate_sein=float(value),
        )
        self._cpl_sein_retent_registry[rec_id] = cpl_sein_retent_rec
        self._cpl_sein_retent_audit.append(f"CPL:sein:RetentionHold:{rec_id}={value:.2f}")
        return cpl_sein_retent_rec

    def entropy_retention_hold_buckets(self, cpl_sein_retent_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RetentionHold."""
        if not cpl_sein_retent_points:
            return {"entity": "RetentionHold", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cpl_sein_retent_lo, cpl_sein_retent_hi = min(cpl_sein_retent_points), max(cpl_sein_retent_points)
        cpl_sein_retent_span = (cpl_sein_retent_hi - cpl_sein_retent_lo) or 1.0
        cpl_sein_retent_hist = [0] * bins
        for cpl_sein_retent_p in cpl_sein_retent_points:
            cpl_sein_retent_bi = min(bins - 1, int(((cpl_sein_retent_p - cpl_sein_retent_lo) / cpl_sein_retent_span) * bins))
            cpl_sein_retent_hist[cpl_sein_retent_bi] += 1
        cpl_sein_retent_tot = float(len(cpl_sein_retent_points))
        cpl_sein_retent_ent = -sum((c / cpl_sein_retent_tot) * math.log2(c / cpl_sein_retent_tot) for c in cpl_sein_retent_hist if c > 0)
        return {
            "entity": "RetentionHold",
            "bins": cpl_sein_retent_hist,
            "entropy": round(cpl_sein_retent_ent, 4),
        }

    def filter_retention_hold_above_sein(self, min_consent_rate: float = 27.0) -> List[ComplianceSearchIndexerRetentionHoldRecord]:
        """Return RetentionHold records in search_indexer where consent_rate_sein >= threshold."""
        return [r for r in self._cpl_sein_retent_registry.values() if r.consent_rate_sein >= min_consent_rate]

    def export_retention_hold_snapshot_sein(self) -> str:
        """Serialize RetentionHold search_indexer registry state as JSON snapshot."""
        cpl_sein_retent_rows = [
            {
                "id": r.retention_hold_id,
                "stage": r.compliance_sein_stage,
                "consent_rate": r.consent_rate_sein,
                "score": r.compute_retention_hold_score_sein(),
            }
            for r in self._cpl_sein_retent_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "search_indexer", "entity": "RetentionHold", "rows": cpl_sein_retent_rows}, indent=2)

@dataclass
class ComplianceSearchIndexerPolicyAttestRecord:
    """Full-Text Search Indexer record for PolicyAttest in Compliance (CPL)."""
    policy_attest_id: str
    compliance_sein_stage: str = "COMPLIANT"
    erasure_sla_sein: float = 26.9
    cpl_sein_policy_tags: List[str] = field(default_factory=lambda: ["CPL", "sein", "policy_attest"])
    cpl_sein_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_attest_score_sein(self, weight: float = 1.13) -> float:
        """Evaluate sein weighted erasure_sla score for PolicyAttest."""
        cpl_sein_policy_raw = (self.erasure_sla_sein * weight) + 2.9
        cpl_sein_policy_clamped = max(24.0, min(163.0, cpl_sein_policy_raw))
        return round(cpl_sein_policy_clamped, 4)

    def validate_policy_attest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PolicyAttest search_indexer invariants and erasure_sla bounds [24.0, 163.0]."""
        cpl_sein_policy_issues: List[str] = []
        if not self.policy_attest_id:
            cpl_sein_policy_issues.append("CPL-sein-06: missing policy_attest_id")
        if self.erasure_sla_sein < 24.0 or self.erasure_sla_sein > 163.0:
            cpl_sein_policy_issues.append(f"CPL-sein-06: erasure_sla={self.erasure_sla_sein} outside [24.0, 163.0]")
        if self.compliance_sein_stage not in CPL_SEARCH_INDEXER_STATES:
            cpl_sein_policy_issues.append(f"CPL-sein-06: invalid stage {self.compliance_sein_stage}")
        return len(cpl_sein_policy_issues) == 0, cpl_sein_policy_issues


class ComplianceSearchIndexerPolicyAttestProcessor:
    """Full-Text Search Indexer processor for PolicyAttest within Compliance (CPL)."""

    CPL_POLICY_ATTEST_LIMIT = 163
    CPL_POLICY_ATTEST_FACTOR = 1.13

    def __init__(self):
        self._cpl_sein_policy_registry: Dict[str, ComplianceSearchIndexerPolicyAttestRecord] = {}
        self._cpl_sein_policy_audit: List[str] = []

    def upsert_policy_attest_sein(self, rec_id: str, value: float, stage: str = "COMPLIANT") -> ComplianceSearchIndexerPolicyAttestRecord:
        """Create or update PolicyAttest record with erasure_sla in search_indexer."""
        cpl_sein_policy_rec = ComplianceSearchIndexerPolicyAttestRecord(
            policy_attest_id=rec_id,
            compliance_sein_stage=stage,
            erasure_sla_sein=float(value),
        )
        self._cpl_sein_policy_registry[rec_id] = cpl_sein_policy_rec
        self._cpl_sein_policy_audit.append(f"CPL:sein:PolicyAttest:{rec_id}={value:.2f}")
        return cpl_sein_policy_rec

    def evaluate_policy_attest_cohort(self, cpl_sein_policy_samples: List[float]) -> Dict[str, Any]:
        """Compute PolicyAttest cohort dispersion and z-score outlier count."""
        if not cpl_sein_policy_samples:
            return {"entity": "PolicyAttest", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cpl_sein_policy_scaled = [round((v * self.CPL_POLICY_ATTEST_FACTOR) + 2.9, 4) for v in cpl_sein_policy_samples]
        cpl_sein_policy_n = len(cpl_sein_policy_scaled)
        cpl_sein_policy_mean = sum(cpl_sein_policy_scaled) / float(cpl_sein_policy_n)
        cpl_sein_policy_var = sum((x - cpl_sein_policy_mean) ** 2 for x in cpl_sein_policy_scaled) / float(cpl_sein_policy_n)
        cpl_sein_policy_std = math.sqrt(cpl_sein_policy_var) or 1e-6
        cpl_sein_policy_outliers = sum(1 for x in cpl_sein_policy_scaled if abs(x - cpl_sein_policy_mean) > 2.0 * cpl_sein_policy_std)
        return {
            "entity": "PolicyAttest",
            "metric": "erasure_sla",
            "count": cpl_sein_policy_n,
            "mean": round(cpl_sein_policy_mean, 4),
            "std_dev": round(cpl_sein_policy_std, 4),
            "outliers": cpl_sein_policy_outliers,
        }

    def filter_policy_attest_above_sein(self, min_erasure_sla: float = 41.5) -> List[ComplianceSearchIndexerPolicyAttestRecord]:
        """Return PolicyAttest records in search_indexer where erasure_sla_sein >= threshold."""
        return [r for r in self._cpl_sein_policy_registry.values() if r.erasure_sla_sein >= min_erasure_sla]

    def export_policy_attest_snapshot_sein(self) -> str:
        """Serialize PolicyAttest search_indexer registry state as JSON snapshot."""
        cpl_sein_policy_rows = [
            {
                "id": r.policy_attest_id,
                "stage": r.compliance_sein_stage,
                "erasure_sla": r.erasure_sla_sein,
                "score": r.compute_policy_attest_score_sein(),
            }
            for r in self._cpl_sein_policy_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "search_indexer", "entity": "PolicyAttest", "rows": cpl_sein_policy_rows}, indent=2)
