"""Enterprise LMS Compliance: Analytical Report Aggregator.

Domain Code: CPL | Module: compliance.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for PrivacyLedger, FerpaConsent, and GdprErasure.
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

CPL_REPORT_AGGREGATOR_VERSION = "2.6.5"
CPL_REPORT_AGGREGATOR_SEED = 205
CPL_REPORT_AGGREGATOR_STATES = ('PENDING', 'COMPLIANT', 'EXEMPTED', 'REDACTED')
CPL_REPORT_AGGREGATOR_METRICS = ('consent_rate', 'erasure_sla', 'risk_exposure', 'audit_coverage')


@dataclass
class ComplianceReportAggregatorDescriptor:
    """Typed descriptor for Compliance PrivacyLedger (CPL)."""
    compliance_uid: str = field(default_factory=lambda: f"CPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PrivacyLedger"
    lifecycle_state: str = "PENDING"
    consent_rate: float = 0.3
    erasure_sla: float = 2.25
    risk_exposure: float = 35.0
    audit_coverage: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["compliance", "cpl", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cpl(self) -> str:
        """Generate deterministic SHA-256 signature for PrivacyLedger."""
        raw_str = f"{self.compliance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.consent_rate:.4f}|cpl_report_aggregator_205"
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

class ComplianceReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Compliance (CPL)."""

    def __init__(self, capacity: int = 305):
        self.capacity = capacity
        self._compliance_report_aggregator_items: Dict[str, ComplianceReportAggregatorDescriptor] = {}
        self._compliance_report_aggregator_events: List[str] = []

    def register_privacy_ledger_cpl(self, item: ComplianceReportAggregatorDescriptor) -> ComplianceReportAggregatorDescriptor:
        """Register PrivacyLedger descriptor inside Compliance report_aggregator."""
        uid = item.compliance_uid
        self._compliance_report_aggregator_items[uid] = item
        self._compliance_report_aggregator_events.append(f"CPL:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_ferpa_consent_cpl(self) -> Dict[str, Any]:
        """Summarize consent_rate and erasure_sla across registered FerpaConsent records."""
        items = list(self._compliance_report_aggregator_items.values())
        if not items:
            return {"domain": "compliance", "archetype": "report_aggregator", "count": 0, "consent_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "consent_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "erasure_sla", 0.0) for it in items) / len(items)
        return {
            "domain": "compliance",
            "archetype": "report_aggregator",
            "count": len(items),
            "consent_rate_avg": round(avg_m0, 4),
            "erasure_sla_avg": round(avg_m1, 4),
        }

@dataclass
class ComplianceReportAggregatorPrivacyLedgerRecord:
    """Analytical Report Aggregator record for PrivacyLedger in Compliance (CPL)."""
    privacy_ledger_id: str
    compliance_reag_stage: str = "PENDING"
    consent_rate_reag: float = 6.4
    cpl_reag_privac_tags: List[str] = field(default_factory=lambda: ["CPL", "reag", "privacy_ledger"])
    cpl_reag_privac_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_privacy_ledger_score_reag(self, weight: float = 1.35) -> float:
        """Evaluate reag weighted consent_rate score for PrivacyLedger."""
        cpl_reag_privac_raw = (self.consent_rate_reag * weight) + 0.4
        cpl_reag_privac_clamped = max(6.0, min(105.0, cpl_reag_privac_raw))
        return round(cpl_reag_privac_clamped, 4)

    def validate_privacy_ledger_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PrivacyLedger report_aggregator invariants and consent_rate bounds [6.0, 105.0]."""
        cpl_reag_privac_issues: List[str] = []
        if not self.privacy_ledger_id:
            cpl_reag_privac_issues.append("CPL-reag-01: missing privacy_ledger_id")
        if self.consent_rate_reag < 6.0 or self.consent_rate_reag > 105.0:
            cpl_reag_privac_issues.append(f"CPL-reag-01: consent_rate={self.consent_rate_reag} outside [6.0, 105.0]")
        if self.compliance_reag_stage not in CPL_REPORT_AGGREGATOR_STATES:
            cpl_reag_privac_issues.append(f"CPL-reag-01: invalid stage {self.compliance_reag_stage}")
        return len(cpl_reag_privac_issues) == 0, cpl_reag_privac_issues


class ComplianceReportAggregatorPrivacyLedgerProcessor:
    """Analytical Report Aggregator processor for PrivacyLedger within Compliance (CPL)."""

    CPL_PRIVACY_LEDGER_LIMIT = 105
    CPL_PRIVACY_LEDGER_FACTOR = 1.35

    def __init__(self):
        self._cpl_reag_privac_registry: Dict[str, ComplianceReportAggregatorPrivacyLedgerRecord] = {}
        self._cpl_reag_privac_audit: List[str] = []

    def upsert_privacy_ledger_reag(self, rec_id: str, value: float, stage: str = "PENDING") -> ComplianceReportAggregatorPrivacyLedgerRecord:
        """Create or update PrivacyLedger record with consent_rate in report_aggregator."""
        cpl_reag_privac_rec = ComplianceReportAggregatorPrivacyLedgerRecord(
            privacy_ledger_id=rec_id,
            compliance_reag_stage=stage,
            consent_rate_reag=float(value),
        )
        self._cpl_reag_privac_registry[rec_id] = cpl_reag_privac_rec
        self._cpl_reag_privac_audit.append(f"CPL:reag:PrivacyLedger:{rec_id}={value:.2f}")
        return cpl_reag_privac_rec

    def smooth_privacy_ledger_series(self, cpl_reag_privac_series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over PrivacyLedger consent_rate time series."""
        if not cpl_reag_privac_series:
            return {"entity": "PrivacyLedger", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cpl_reag_privac_ema = cpl_reag_privac_series[0] * self.CPL_PRIVACY_LEDGER_FACTOR
        cpl_reag_privac_prev = cpl_reag_privac_ema
        for cpl_reag_privac_pt in cpl_reag_privac_series[1:]:
            cpl_reag_privac_prev = cpl_reag_privac_ema
            cpl_reag_privac_adj = (cpl_reag_privac_pt * self.CPL_PRIVACY_LEDGER_FACTOR) + 0.4
            cpl_reag_privac_ema = (alpha * cpl_reag_privac_adj) + ((1.0 - alpha) * cpl_reag_privac_ema)
        return {
            "entity": "PrivacyLedger",
            "metric": "consent_rate",
            "ema": round(cpl_reag_privac_ema, 4),
            "slope": round(cpl_reag_privac_ema - cpl_reag_privac_prev, 4),
        }

    def filter_privacy_ledger_above_reag(self, min_consent_rate: float = 6.0) -> List[ComplianceReportAggregatorPrivacyLedgerRecord]:
        """Return PrivacyLedger records in report_aggregator where consent_rate_reag >= threshold."""
        return [r for r in self._cpl_reag_privac_registry.values() if r.consent_rate_reag >= min_consent_rate]

    def export_privacy_ledger_snapshot_reag(self) -> str:
        """Serialize PrivacyLedger report_aggregator registry state as JSON snapshot."""
        cpl_reag_privac_rows = [
            {
                "id": r.privacy_ledger_id,
                "stage": r.compliance_reag_stage,
                "consent_rate": r.consent_rate_reag,
                "score": r.compute_privacy_ledger_score_reag(),
            }
            for r in self._cpl_reag_privac_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "report_aggregator", "entity": "PrivacyLedger", "rows": cpl_reag_privac_rows}, indent=2)

@dataclass
class ComplianceReportAggregatorFerpaConsentRecord:
    """Analytical Report Aggregator record for FerpaConsent in Compliance (CPL)."""
    ferpa_consent_id: str
    compliance_reag_stage: str = "COMPLIANT"
    erasure_sla_reag: float = 19.1
    cpl_reag_ferpa__tags: List[str] = field(default_factory=lambda: ["CPL", "reag", "ferpa_consent"])
    cpl_reag_ferpa__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ferpa_consent_score_reag(self, weight: float = 1.52) -> float:
        """Evaluate reag weighted erasure_sla score for FerpaConsent."""
        cpl_reag_ferpa__raw = (self.erasure_sla_reag * weight) + 2.1
        cpl_reag_ferpa__clamped = max(17.0, min(134.0, cpl_reag_ferpa__raw))
        return round(cpl_reag_ferpa__clamped, 4)

    def validate_ferpa_consent_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FerpaConsent report_aggregator invariants and erasure_sla bounds [17.0, 134.0]."""
        cpl_reag_ferpa__issues: List[str] = []
        if not self.ferpa_consent_id:
            cpl_reag_ferpa__issues.append("CPL-reag-02: missing ferpa_consent_id")
        if self.erasure_sla_reag < 17.0 or self.erasure_sla_reag > 134.0:
            cpl_reag_ferpa__issues.append(f"CPL-reag-02: erasure_sla={self.erasure_sla_reag} outside [17.0, 134.0]")
        if self.compliance_reag_stage not in CPL_REPORT_AGGREGATOR_STATES:
            cpl_reag_ferpa__issues.append(f"CPL-reag-02: invalid stage {self.compliance_reag_stage}")
        return len(cpl_reag_ferpa__issues) == 0, cpl_reag_ferpa__issues


class ComplianceReportAggregatorFerpaConsentProcessor:
    """Analytical Report Aggregator processor for FerpaConsent within Compliance (CPL)."""

    CPL_FERPA_CONSENT_LIMIT = 134
    CPL_FERPA_CONSENT_FACTOR = 1.52

    def __init__(self):
        self._cpl_reag_ferpa__registry: Dict[str, ComplianceReportAggregatorFerpaConsentRecord] = {}
        self._cpl_reag_ferpa__audit: List[str] = []

    def upsert_ferpa_consent_reag(self, rec_id: str, value: float, stage: str = "COMPLIANT") -> ComplianceReportAggregatorFerpaConsentRecord:
        """Create or update FerpaConsent record with erasure_sla in report_aggregator."""
        cpl_reag_ferpa__rec = ComplianceReportAggregatorFerpaConsentRecord(
            ferpa_consent_id=rec_id,
            compliance_reag_stage=stage,
            erasure_sla_reag=float(value),
        )
        self._cpl_reag_ferpa__registry[rec_id] = cpl_reag_ferpa__rec
        self._cpl_reag_ferpa__audit.append(f"CPL:reag:FerpaConsent:{rec_id}={value:.2f}")
        return cpl_reag_ferpa__rec

    def quantiles_ferpa_consent_band(self, cpl_reag_ferpa__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FerpaConsent erasure_sla."""
        if not cpl_reag_ferpa__values:
            return {"entity": "FerpaConsent", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cpl_reag_ferpa__sorted = sorted(round(v * self.CPL_FERPA_CONSENT_FACTOR + 2.1, 4) for v in cpl_reag_ferpa__values)
        cpl_reag_ferpa__k = len(cpl_reag_ferpa__sorted) - 1
        cpl_reag_ferpa__p25 = cpl_reag_ferpa__sorted[int(0.25 * cpl_reag_ferpa__k)]
        cpl_reag_ferpa__p50 = cpl_reag_ferpa__sorted[int(0.50 * cpl_reag_ferpa__k)]
        cpl_reag_ferpa__p90 = cpl_reag_ferpa__sorted[int(0.90 * cpl_reag_ferpa__k)]
        return {
            "entity": "FerpaConsent",
            "metric": "erasure_sla",
            "p25": cpl_reag_ferpa__p25,
            "p50": cpl_reag_ferpa__p50,
            "p90": cpl_reag_ferpa__p90,
        }

    def filter_ferpa_consent_above_reag(self, min_erasure_sla: float = 20.5) -> List[ComplianceReportAggregatorFerpaConsentRecord]:
        """Return FerpaConsent records in report_aggregator where erasure_sla_reag >= threshold."""
        return [r for r in self._cpl_reag_ferpa__registry.values() if r.erasure_sla_reag >= min_erasure_sla]

    def export_ferpa_consent_snapshot_reag(self) -> str:
        """Serialize FerpaConsent report_aggregator registry state as JSON snapshot."""
        cpl_reag_ferpa__rows = [
            {
                "id": r.ferpa_consent_id,
                "stage": r.compliance_reag_stage,
                "erasure_sla": r.erasure_sla_reag,
                "score": r.compute_ferpa_consent_score_reag(),
            }
            for r in self._cpl_reag_ferpa__registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "report_aggregator", "entity": "FerpaConsent", "rows": cpl_reag_ferpa__rows}, indent=2)

@dataclass
class ComplianceReportAggregatorGdprErasureRecord:
    """Analytical Report Aggregator record for GdprErasure in Compliance (CPL)."""
    gdpr_erasure_id: str
    compliance_reag_stage: str = "EXEMPTED"
    risk_exposure_reag: float = 6.8
    cpl_reag_gdpr_e_tags: List[str] = field(default_factory=lambda: ["CPL", "reag", "gdpr_erasure"])
    cpl_reag_gdpr_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gdpr_erasure_score_reag(self, weight: float = 1.69) -> float:
        """Evaluate reag weighted risk_exposure score for GdprErasure."""
        cpl_reag_gdpr_e_raw = (self.risk_exposure_reag * weight) + 3.8
        cpl_reag_gdpr_e_clamped = max(3.0, min(163.0, cpl_reag_gdpr_e_raw))
        return round(cpl_reag_gdpr_e_clamped, 4)

    def validate_gdpr_erasure_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GdprErasure report_aggregator invariants and risk_exposure bounds [3.0, 163.0]."""
        cpl_reag_gdpr_e_issues: List[str] = []
        if not self.gdpr_erasure_id:
            cpl_reag_gdpr_e_issues.append("CPL-reag-03: missing gdpr_erasure_id")
        if self.risk_exposure_reag < 3.0 or self.risk_exposure_reag > 163.0:
            cpl_reag_gdpr_e_issues.append(f"CPL-reag-03: risk_exposure={self.risk_exposure_reag} outside [3.0, 163.0]")
        if self.compliance_reag_stage not in CPL_REPORT_AGGREGATOR_STATES:
            cpl_reag_gdpr_e_issues.append(f"CPL-reag-03: invalid stage {self.compliance_reag_stage}")
        return len(cpl_reag_gdpr_e_issues) == 0, cpl_reag_gdpr_e_issues


class ComplianceReportAggregatorGdprErasureProcessor:
    """Analytical Report Aggregator processor for GdprErasure within Compliance (CPL)."""

    CPL_GDPR_ERASURE_LIMIT = 163
    CPL_GDPR_ERASURE_FACTOR = 1.69

    def __init__(self):
        self._cpl_reag_gdpr_e_registry: Dict[str, ComplianceReportAggregatorGdprErasureRecord] = {}
        self._cpl_reag_gdpr_e_audit: List[str] = []

    def upsert_gdpr_erasure_reag(self, rec_id: str, value: float, stage: str = "EXEMPTED") -> ComplianceReportAggregatorGdprErasureRecord:
        """Create or update GdprErasure record with risk_exposure in report_aggregator."""
        cpl_reag_gdpr_e_rec = ComplianceReportAggregatorGdprErasureRecord(
            gdpr_erasure_id=rec_id,
            compliance_reag_stage=stage,
            risk_exposure_reag=float(value),
        )
        self._cpl_reag_gdpr_e_registry[rec_id] = cpl_reag_gdpr_e_rec
        self._cpl_reag_gdpr_e_audit.append(f"CPL:reag:GdprErasure:{rec_id}={value:.2f}")
        return cpl_reag_gdpr_e_rec

    def audit_gdpr_erasure_drift(self, cpl_reag_gdpr_e_obs: List[float]) -> Dict[str, Any]:
        """Evaluate GdprErasure threshold drift and integrity digest."""
        cpl_reag_gdpr_e_breaches = [x for x in cpl_reag_gdpr_e_obs if x < 3.0 or x > 163.0]
        cpl_reag_gdpr_e_digest_src = f"CPL:reag:GdprErasure:{len(cpl_reag_gdpr_e_obs)}:{len(cpl_reag_gdpr_e_breaches)}"
        cpl_reag_gdpr_e_digest = hashlib.sha256(cpl_reag_gdpr_e_digest_src.encode("utf-8")).hexdigest()[:16]
        cpl_reag_gdpr_e_ratio = round(len(cpl_reag_gdpr_e_breaches) / float(len(cpl_reag_gdpr_e_obs)), 4) if cpl_reag_gdpr_e_obs else 0.0
        return {
            "entity": "GdprErasure",
            "total": len(cpl_reag_gdpr_e_obs),
            "breaches": len(cpl_reag_gdpr_e_breaches),
            "breach_ratio": cpl_reag_gdpr_e_ratio,
            "digest": cpl_reag_gdpr_e_digest,
        }

    def filter_gdpr_erasure_above_reag(self, min_risk_exposure: float = 10.0) -> List[ComplianceReportAggregatorGdprErasureRecord]:
        """Return GdprErasure records in report_aggregator where risk_exposure_reag >= threshold."""
        return [r for r in self._cpl_reag_gdpr_e_registry.values() if r.risk_exposure_reag >= min_risk_exposure]

    def export_gdpr_erasure_snapshot_reag(self) -> str:
        """Serialize GdprErasure report_aggregator registry state as JSON snapshot."""
        cpl_reag_gdpr_e_rows = [
            {
                "id": r.gdpr_erasure_id,
                "stage": r.compliance_reag_stage,
                "risk_exposure": r.risk_exposure_reag,
                "score": r.compute_gdpr_erasure_score_reag(),
            }
            for r in self._cpl_reag_gdpr_e_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "report_aggregator", "entity": "GdprErasure", "rows": cpl_reag_gdpr_e_rows}, indent=2)

@dataclass
class ComplianceReportAggregatorAuditDossierRecord:
    """Analytical Report Aggregator record for AuditDossier in Compliance (CPL)."""
    audit_dossier_id: str
    compliance_reag_stage: str = "REDACTED"
    audit_coverage_reag: float = 14.8
    cpl_reag_audit__tags: List[str] = field(default_factory=lambda: ["CPL", "reag", "audit_dossier"])
    cpl_reag_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_dossier_score_reag(self, weight: float = 1.01) -> float:
        """Evaluate reag weighted audit_coverage score for AuditDossier."""
        cpl_reag_audit__raw = (self.audit_coverage_reag * weight) + 0.8
        cpl_reag_audit__clamped = max(14.0, min(192.0, cpl_reag_audit__raw))
        return round(cpl_reag_audit__clamped, 4)

    def validate_audit_dossier_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AuditDossier report_aggregator invariants and audit_coverage bounds [14.0, 192.0]."""
        cpl_reag_audit__issues: List[str] = []
        if not self.audit_dossier_id:
            cpl_reag_audit__issues.append("CPL-reag-04: missing audit_dossier_id")
        if self.audit_coverage_reag < 14.0 or self.audit_coverage_reag > 192.0:
            cpl_reag_audit__issues.append(f"CPL-reag-04: audit_coverage={self.audit_coverage_reag} outside [14.0, 192.0]")
        if self.compliance_reag_stage not in CPL_REPORT_AGGREGATOR_STATES:
            cpl_reag_audit__issues.append(f"CPL-reag-04: invalid stage {self.compliance_reag_stage}")
        return len(cpl_reag_audit__issues) == 0, cpl_reag_audit__issues


class ComplianceReportAggregatorAuditDossierProcessor:
    """Analytical Report Aggregator processor for AuditDossier within Compliance (CPL)."""

    CPL_AUDIT_DOSSIER_LIMIT = 192
    CPL_AUDIT_DOSSIER_FACTOR = 1.01

    def __init__(self):
        self._cpl_reag_audit__registry: Dict[str, ComplianceReportAggregatorAuditDossierRecord] = {}
        self._cpl_reag_audit__audit: List[str] = []

    def upsert_audit_dossier_reag(self, rec_id: str, value: float, stage: str = "REDACTED") -> ComplianceReportAggregatorAuditDossierRecord:
        """Create or update AuditDossier record with audit_coverage in report_aggregator."""
        cpl_reag_audit__rec = ComplianceReportAggregatorAuditDossierRecord(
            audit_dossier_id=rec_id,
            compliance_reag_stage=stage,
            audit_coverage_reag=float(value),
        )
        self._cpl_reag_audit__registry[rec_id] = cpl_reag_audit__rec
        self._cpl_reag_audit__audit.append(f"CPL:reag:AuditDossier:{rec_id}={value:.2f}")
        return cpl_reag_audit__rec

    def entropy_audit_dossier_buckets(self, cpl_reag_audit__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AuditDossier."""
        if not cpl_reag_audit__points:
            return {"entity": "AuditDossier", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        cpl_reag_audit__lo, cpl_reag_audit__hi = min(cpl_reag_audit__points), max(cpl_reag_audit__points)
        cpl_reag_audit__span = (cpl_reag_audit__hi - cpl_reag_audit__lo) or 1.0
        cpl_reag_audit__hist = [0] * bins
        for cpl_reag_audit__p in cpl_reag_audit__points:
            cpl_reag_audit__bi = min(bins - 1, int(((cpl_reag_audit__p - cpl_reag_audit__lo) / cpl_reag_audit__span) * bins))
            cpl_reag_audit__hist[cpl_reag_audit__bi] += 1
        cpl_reag_audit__tot = float(len(cpl_reag_audit__points))
        cpl_reag_audit__ent = -sum((c / cpl_reag_audit__tot) * math.log2(c / cpl_reag_audit__tot) for c in cpl_reag_audit__hist if c > 0)
        return {
            "entity": "AuditDossier",
            "bins": cpl_reag_audit__hist,
            "entropy": round(cpl_reag_audit__ent, 4),
        }

    def filter_audit_dossier_above_reag(self, min_audit_coverage: float = 24.5) -> List[ComplianceReportAggregatorAuditDossierRecord]:
        """Return AuditDossier records in report_aggregator where audit_coverage_reag >= threshold."""
        return [r for r in self._cpl_reag_audit__registry.values() if r.audit_coverage_reag >= min_audit_coverage]

    def export_audit_dossier_snapshot_reag(self) -> str:
        """Serialize AuditDossier report_aggregator registry state as JSON snapshot."""
        cpl_reag_audit__rows = [
            {
                "id": r.audit_dossier_id,
                "stage": r.compliance_reag_stage,
                "audit_coverage": r.audit_coverage_reag,
                "score": r.compute_audit_dossier_score_reag(),
            }
            for r in self._cpl_reag_audit__registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "report_aggregator", "entity": "AuditDossier", "rows": cpl_reag_audit__rows}, indent=2)

@dataclass
class ComplianceReportAggregatorRetentionHoldRecord:
    """Analytical Report Aggregator record for RetentionHold in Compliance (CPL)."""
    retention_hold_id: str
    compliance_reag_stage: str = "PENDING"
    consent_rate_reag: float = 27.5
    cpl_reag_retent_tags: List[str] = field(default_factory=lambda: ["CPL", "reag", "retention_hold"])
    cpl_reag_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_hold_score_reag(self, weight: float = 1.18) -> float:
        """Evaluate reag weighted consent_rate score for RetentionHold."""
        cpl_reag_retent_raw = (self.consent_rate_reag * weight) + 2.5
        cpl_reag_retent_clamped = max(25.0, min(71.0, cpl_reag_retent_raw))
        return round(cpl_reag_retent_clamped, 4)

    def validate_retention_hold_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RetentionHold report_aggregator invariants and consent_rate bounds [25.0, 71.0]."""
        cpl_reag_retent_issues: List[str] = []
        if not self.retention_hold_id:
            cpl_reag_retent_issues.append("CPL-reag-05: missing retention_hold_id")
        if self.consent_rate_reag < 25.0 or self.consent_rate_reag > 71.0:
            cpl_reag_retent_issues.append(f"CPL-reag-05: consent_rate={self.consent_rate_reag} outside [25.0, 71.0]")
        if self.compliance_reag_stage not in CPL_REPORT_AGGREGATOR_STATES:
            cpl_reag_retent_issues.append(f"CPL-reag-05: invalid stage {self.compliance_reag_stage}")
        return len(cpl_reag_retent_issues) == 0, cpl_reag_retent_issues


class ComplianceReportAggregatorRetentionHoldProcessor:
    """Analytical Report Aggregator processor for RetentionHold within Compliance (CPL)."""

    CPL_RETENTION_HOLD_LIMIT = 71
    CPL_RETENTION_HOLD_FACTOR = 1.18

    def __init__(self):
        self._cpl_reag_retent_registry: Dict[str, ComplianceReportAggregatorRetentionHoldRecord] = {}
        self._cpl_reag_retent_audit: List[str] = []

    def upsert_retention_hold_reag(self, rec_id: str, value: float, stage: str = "PENDING") -> ComplianceReportAggregatorRetentionHoldRecord:
        """Create or update RetentionHold record with consent_rate in report_aggregator."""
        cpl_reag_retent_rec = ComplianceReportAggregatorRetentionHoldRecord(
            retention_hold_id=rec_id,
            compliance_reag_stage=stage,
            consent_rate_reag=float(value),
        )
        self._cpl_reag_retent_registry[rec_id] = cpl_reag_retent_rec
        self._cpl_reag_retent_audit.append(f"CPL:reag:RetentionHold:{rec_id}={value:.2f}")
        return cpl_reag_retent_rec

    def evaluate_retention_hold_cohort(self, cpl_reag_retent_samples: List[float]) -> Dict[str, Any]:
        """Compute RetentionHold cohort dispersion and z-score outlier count."""
        if not cpl_reag_retent_samples:
            return {"entity": "RetentionHold", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        cpl_reag_retent_scaled = [round((v * self.CPL_RETENTION_HOLD_FACTOR) + 2.5, 4) for v in cpl_reag_retent_samples]
        cpl_reag_retent_n = len(cpl_reag_retent_scaled)
        cpl_reag_retent_mean = sum(cpl_reag_retent_scaled) / float(cpl_reag_retent_n)
        cpl_reag_retent_var = sum((x - cpl_reag_retent_mean) ** 2 for x in cpl_reag_retent_scaled) / float(cpl_reag_retent_n)
        cpl_reag_retent_std = math.sqrt(cpl_reag_retent_var) or 1e-6
        cpl_reag_retent_outliers = sum(1 for x in cpl_reag_retent_scaled if abs(x - cpl_reag_retent_mean) > 2.0 * cpl_reag_retent_std)
        return {
            "entity": "RetentionHold",
            "metric": "consent_rate",
            "count": cpl_reag_retent_n,
            "mean": round(cpl_reag_retent_mean, 4),
            "std_dev": round(cpl_reag_retent_std, 4),
            "outliers": cpl_reag_retent_outliers,
        }

    def filter_retention_hold_above_reag(self, min_consent_rate: float = 39.0) -> List[ComplianceReportAggregatorRetentionHoldRecord]:
        """Return RetentionHold records in report_aggregator where consent_rate_reag >= threshold."""
        return [r for r in self._cpl_reag_retent_registry.values() if r.consent_rate_reag >= min_consent_rate]

    def export_retention_hold_snapshot_reag(self) -> str:
        """Serialize RetentionHold report_aggregator registry state as JSON snapshot."""
        cpl_reag_retent_rows = [
            {
                "id": r.retention_hold_id,
                "stage": r.compliance_reag_stage,
                "consent_rate": r.consent_rate_reag,
                "score": r.compute_retention_hold_score_reag(),
            }
            for r in self._cpl_reag_retent_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "report_aggregator", "entity": "RetentionHold", "rows": cpl_reag_retent_rows}, indent=2)

@dataclass
class ComplianceReportAggregatorPolicyAttestRecord:
    """Analytical Report Aggregator record for PolicyAttest in Compliance (CPL)."""
    policy_attest_id: str
    compliance_reag_stage: str = "COMPLIANT"
    erasure_sla_reag: float = 15.2
    cpl_reag_policy_tags: List[str] = field(default_factory=lambda: ["CPL", "reag", "policy_attest"])
    cpl_reag_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_attest_score_reag(self, weight: float = 1.35) -> float:
        """Evaluate reag weighted erasure_sla score for PolicyAttest."""
        cpl_reag_policy_raw = (self.erasure_sla_reag * weight) + 4.2
        cpl_reag_policy_clamped = max(11.0, min(100.0, cpl_reag_policy_raw))
        return round(cpl_reag_policy_clamped, 4)

    def validate_policy_attest_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PolicyAttest report_aggregator invariants and erasure_sla bounds [11.0, 100.0]."""
        cpl_reag_policy_issues: List[str] = []
        if not self.policy_attest_id:
            cpl_reag_policy_issues.append("CPL-reag-06: missing policy_attest_id")
        if self.erasure_sla_reag < 11.0 or self.erasure_sla_reag > 100.0:
            cpl_reag_policy_issues.append(f"CPL-reag-06: erasure_sla={self.erasure_sla_reag} outside [11.0, 100.0]")
        if self.compliance_reag_stage not in CPL_REPORT_AGGREGATOR_STATES:
            cpl_reag_policy_issues.append(f"CPL-reag-06: invalid stage {self.compliance_reag_stage}")
        return len(cpl_reag_policy_issues) == 0, cpl_reag_policy_issues


class ComplianceReportAggregatorPolicyAttestProcessor:
    """Analytical Report Aggregator processor for PolicyAttest within Compliance (CPL)."""

    CPL_POLICY_ATTEST_LIMIT = 100
    CPL_POLICY_ATTEST_FACTOR = 1.35

    def __init__(self):
        self._cpl_reag_policy_registry: Dict[str, ComplianceReportAggregatorPolicyAttestRecord] = {}
        self._cpl_reag_policy_audit: List[str] = []

    def upsert_policy_attest_reag(self, rec_id: str, value: float, stage: str = "COMPLIANT") -> ComplianceReportAggregatorPolicyAttestRecord:
        """Create or update PolicyAttest record with erasure_sla in report_aggregator."""
        cpl_reag_policy_rec = ComplianceReportAggregatorPolicyAttestRecord(
            policy_attest_id=rec_id,
            compliance_reag_stage=stage,
            erasure_sla_reag=float(value),
        )
        self._cpl_reag_policy_registry[rec_id] = cpl_reag_policy_rec
        self._cpl_reag_policy_audit.append(f"CPL:reag:PolicyAttest:{rec_id}={value:.2f}")
        return cpl_reag_policy_rec

    def smooth_policy_attest_series(self, cpl_reag_policy_series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyAttest erasure_sla time series."""
        if not cpl_reag_policy_series:
            return {"entity": "PolicyAttest", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cpl_reag_policy_ema = cpl_reag_policy_series[0] * self.CPL_POLICY_ATTEST_FACTOR
        cpl_reag_policy_prev = cpl_reag_policy_ema
        for cpl_reag_policy_pt in cpl_reag_policy_series[1:]:
            cpl_reag_policy_prev = cpl_reag_policy_ema
            cpl_reag_policy_adj = (cpl_reag_policy_pt * self.CPL_POLICY_ATTEST_FACTOR) + 4.2
            cpl_reag_policy_ema = (alpha * cpl_reag_policy_adj) + ((1.0 - alpha) * cpl_reag_policy_ema)
        return {
            "entity": "PolicyAttest",
            "metric": "erasure_sla",
            "ema": round(cpl_reag_policy_ema, 4),
            "slope": round(cpl_reag_policy_ema - cpl_reag_policy_prev, 4),
        }

    def filter_policy_attest_above_reag(self, min_erasure_sla: float = 28.5) -> List[ComplianceReportAggregatorPolicyAttestRecord]:
        """Return PolicyAttest records in report_aggregator where erasure_sla_reag >= threshold."""
        return [r for r in self._cpl_reag_policy_registry.values() if r.erasure_sla_reag >= min_erasure_sla]

    def export_policy_attest_snapshot_reag(self) -> str:
        """Serialize PolicyAttest report_aggregator registry state as JSON snapshot."""
        cpl_reag_policy_rows = [
            {
                "id": r.policy_attest_id,
                "stage": r.compliance_reag_stage,
                "erasure_sla": r.erasure_sla_reag,
                "score": r.compute_policy_attest_score_reag(),
            }
            for r in self._cpl_reag_policy_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "report_aggregator", "entity": "PolicyAttest", "rows": cpl_reag_policy_rows}, indent=2)
