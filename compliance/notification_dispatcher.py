"""Enterprise LMS Compliance: Alert & Notification Dispatcher.

Domain Code: CPL | Module: compliance.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for PrivacyLedger, FerpaConsent, and GdprErasure.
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

CPL_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
CPL_NOTIFICATION_DISPATCHER_SEED = 282
CPL_NOTIFICATION_DISPATCHER_STATES = ('PENDING', 'COMPLIANT', 'EXEMPTED', 'REDACTED')
CPL_NOTIFICATION_DISPATCHER_METRICS = ('consent_rate', 'erasure_sla', 'risk_exposure', 'audit_coverage')


@dataclass
class ComplianceNotificationDispatcherDescriptor:
    """Typed descriptor for Compliance PrivacyLedger (CPL)."""
    compliance_uid: str = field(default_factory=lambda: f"CPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "PrivacyLedger"
    lifecycle_state: str = "PENDING"
    consent_rate: float = 0.57
    erasure_sla: float = 1.6
    risk_exposure: float = 22.0
    audit_coverage: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["compliance", "cpl", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cpl(self) -> str:
        """Generate deterministic SHA-256 signature for PrivacyLedger."""
        raw_str = f"{self.compliance_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.consent_rate:.4f}|cpl_notification_dispatcher_282"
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

class ComplianceNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Compliance (CPL)."""

    def __init__(self, capacity: int = 382):
        self.capacity = capacity
        self._compliance_notification_dispatcher_items: Dict[str, ComplianceNotificationDispatcherDescriptor] = {}
        self._compliance_notification_dispatcher_events: List[str] = []

    def register_privacy_ledger_cpl(self, item: ComplianceNotificationDispatcherDescriptor) -> ComplianceNotificationDispatcherDescriptor:
        """Register PrivacyLedger descriptor inside Compliance notification_dispatcher."""
        uid = item.compliance_uid
        self._compliance_notification_dispatcher_items[uid] = item
        self._compliance_notification_dispatcher_events.append(f"CPL:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_ferpa_consent_cpl(self) -> Dict[str, Any]:
        """Summarize consent_rate and erasure_sla across registered FerpaConsent records."""
        items = list(self._compliance_notification_dispatcher_items.values())
        if not items:
            return {"domain": "compliance", "archetype": "notification_dispatcher", "count": 0, "consent_rate_avg": 0.0}
        avg_m0 = sum(getattr(it, "consent_rate", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "erasure_sla", 0.0) for it in items) / len(items)
        return {
            "domain": "compliance",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "consent_rate_avg": round(avg_m0, 4),
            "erasure_sla_avg": round(avg_m1, 4),
        }

@dataclass
class ComplianceNotificationDispatcherPrivacyLedgerRecord:
    """Alert & Notification Dispatcher record for PrivacyLedger in Compliance (CPL)."""
    privacy_ledger_id: str
    compliance_nodi_stage: str = "PENDING"
    consent_rate_nodi: float = 8.0
    cpl_nodi_privac_tags: List[str] = field(default_factory=lambda: ["CPL", "nodi", "privacy_ledger"])
    cpl_nodi_privac_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_privacy_ledger_score_nodi(self, weight: float = 1.27) -> float:
        """Evaluate nodi weighted consent_rate score for PrivacyLedger."""
        cpl_nodi_privac_raw = (self.consent_rate_nodi * weight) + 0.0
        cpl_nodi_privac_clamped = max(8.0, min(182.0, cpl_nodi_privac_raw))
        return round(cpl_nodi_privac_clamped, 4)

    def validate_privacy_ledger_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PrivacyLedger notification_dispatcher invariants and consent_rate bounds [8.0, 182.0]."""
        cpl_nodi_privac_issues: List[str] = []
        if not self.privacy_ledger_id:
            cpl_nodi_privac_issues.append("CPL-nodi-01: missing privacy_ledger_id")
        if self.consent_rate_nodi < 8.0 or self.consent_rate_nodi > 182.0:
            cpl_nodi_privac_issues.append(f"CPL-nodi-01: consent_rate={self.consent_rate_nodi} outside [8.0, 182.0]")
        if self.compliance_nodi_stage not in CPL_NOTIFICATION_DISPATCHER_STATES:
            cpl_nodi_privac_issues.append(f"CPL-nodi-01: invalid stage {self.compliance_nodi_stage}")
        return len(cpl_nodi_privac_issues) == 0, cpl_nodi_privac_issues


class ComplianceNotificationDispatcherPrivacyLedgerProcessor:
    """Alert & Notification Dispatcher processor for PrivacyLedger within Compliance (CPL)."""

    CPL_PRIVACY_LEDGER_LIMIT = 182
    CPL_PRIVACY_LEDGER_FACTOR = 1.27

    def __init__(self):
        self._cpl_nodi_privac_registry: Dict[str, ComplianceNotificationDispatcherPrivacyLedgerRecord] = {}
        self._cpl_nodi_privac_audit: List[str] = []

    def upsert_privacy_ledger_nodi(self, rec_id: str, value: float, stage: str = "PENDING") -> ComplianceNotificationDispatcherPrivacyLedgerRecord:
        """Create or update PrivacyLedger record with consent_rate in notification_dispatcher."""
        cpl_nodi_privac_rec = ComplianceNotificationDispatcherPrivacyLedgerRecord(
            privacy_ledger_id=rec_id,
            compliance_nodi_stage=stage,
            consent_rate_nodi=float(value),
        )
        self._cpl_nodi_privac_registry[rec_id] = cpl_nodi_privac_rec
        self._cpl_nodi_privac_audit.append(f"CPL:nodi:PrivacyLedger:{rec_id}={value:.2f}")
        return cpl_nodi_privac_rec

    def quantiles_privacy_ledger_band(self, cpl_nodi_privac_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PrivacyLedger consent_rate."""
        if not cpl_nodi_privac_values:
            return {"entity": "PrivacyLedger", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cpl_nodi_privac_sorted = sorted(round(v * self.CPL_PRIVACY_LEDGER_FACTOR + 0.0, 4) for v in cpl_nodi_privac_values)
        cpl_nodi_privac_k = len(cpl_nodi_privac_sorted) - 1
        cpl_nodi_privac_p25 = cpl_nodi_privac_sorted[int(0.25 * cpl_nodi_privac_k)]
        cpl_nodi_privac_p50 = cpl_nodi_privac_sorted[int(0.50 * cpl_nodi_privac_k)]
        cpl_nodi_privac_p90 = cpl_nodi_privac_sorted[int(0.90 * cpl_nodi_privac_k)]
        return {
            "entity": "PrivacyLedger",
            "metric": "consent_rate",
            "p25": cpl_nodi_privac_p25,
            "p50": cpl_nodi_privac_p50,
            "p90": cpl_nodi_privac_p90,
        }

    def filter_privacy_ledger_above_nodi(self, min_consent_rate: float = 8.0) -> List[ComplianceNotificationDispatcherPrivacyLedgerRecord]:
        """Return PrivacyLedger records in notification_dispatcher where consent_rate_nodi >= threshold."""
        return [r for r in self._cpl_nodi_privac_registry.values() if r.consent_rate_nodi >= min_consent_rate]

    def export_privacy_ledger_snapshot_nodi(self) -> str:
        """Serialize PrivacyLedger notification_dispatcher registry state as JSON snapshot."""
        cpl_nodi_privac_rows = [
            {
                "id": r.privacy_ledger_id,
                "stage": r.compliance_nodi_stage,
                "consent_rate": r.consent_rate_nodi,
                "score": r.compute_privacy_ledger_score_nodi(),
            }
            for r in self._cpl_nodi_privac_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "notification_dispatcher", "entity": "PrivacyLedger", "rows": cpl_nodi_privac_rows}, indent=2)

@dataclass
class ComplianceNotificationDispatcherFerpaConsentRecord:
    """Alert & Notification Dispatcher record for FerpaConsent in Compliance (CPL)."""
    ferpa_consent_id: str
    compliance_nodi_stage: str = "COMPLIANT"
    erasure_sla_nodi: float = 19.0
    cpl_nodi_ferpa__tags: List[str] = field(default_factory=lambda: ["CPL", "nodi", "ferpa_consent"])
    cpl_nodi_ferpa__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ferpa_consent_score_nodi(self, weight: float = 1.44) -> float:
        """Evaluate nodi weighted erasure_sla score for FerpaConsent."""
        cpl_nodi_ferpa__raw = (self.erasure_sla_nodi * weight) + 0.0
        cpl_nodi_ferpa__clamped = max(19.0, min(61.0, cpl_nodi_ferpa__raw))
        return round(cpl_nodi_ferpa__clamped, 4)

    def validate_ferpa_consent_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FerpaConsent notification_dispatcher invariants and erasure_sla bounds [19.0, 61.0]."""
        cpl_nodi_ferpa__issues: List[str] = []
        if not self.ferpa_consent_id:
            cpl_nodi_ferpa__issues.append("CPL-nodi-02: missing ferpa_consent_id")
        if self.erasure_sla_nodi < 19.0 or self.erasure_sla_nodi > 61.0:
            cpl_nodi_ferpa__issues.append(f"CPL-nodi-02: erasure_sla={self.erasure_sla_nodi} outside [19.0, 61.0]")
        if self.compliance_nodi_stage not in CPL_NOTIFICATION_DISPATCHER_STATES:
            cpl_nodi_ferpa__issues.append(f"CPL-nodi-02: invalid stage {self.compliance_nodi_stage}")
        return len(cpl_nodi_ferpa__issues) == 0, cpl_nodi_ferpa__issues


class ComplianceNotificationDispatcherFerpaConsentProcessor:
    """Alert & Notification Dispatcher processor for FerpaConsent within Compliance (CPL)."""

    CPL_FERPA_CONSENT_LIMIT = 61
    CPL_FERPA_CONSENT_FACTOR = 1.44

    def __init__(self):
        self._cpl_nodi_ferpa__registry: Dict[str, ComplianceNotificationDispatcherFerpaConsentRecord] = {}
        self._cpl_nodi_ferpa__audit: List[str] = []

    def upsert_ferpa_consent_nodi(self, rec_id: str, value: float, stage: str = "COMPLIANT") -> ComplianceNotificationDispatcherFerpaConsentRecord:
        """Create or update FerpaConsent record with erasure_sla in notification_dispatcher."""
        cpl_nodi_ferpa__rec = ComplianceNotificationDispatcherFerpaConsentRecord(
            ferpa_consent_id=rec_id,
            compliance_nodi_stage=stage,
            erasure_sla_nodi=float(value),
        )
        self._cpl_nodi_ferpa__registry[rec_id] = cpl_nodi_ferpa__rec
        self._cpl_nodi_ferpa__audit.append(f"CPL:nodi:FerpaConsent:{rec_id}={value:.2f}")
        return cpl_nodi_ferpa__rec

    def audit_ferpa_consent_drift(self, cpl_nodi_ferpa__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FerpaConsent threshold drift and integrity digest."""
        cpl_nodi_ferpa__breaches = [x for x in cpl_nodi_ferpa__obs if x < 19.0 or x > 61.0]
        cpl_nodi_ferpa__digest_src = f"CPL:nodi:FerpaConsent:{len(cpl_nodi_ferpa__obs)}:{len(cpl_nodi_ferpa__breaches)}"
        cpl_nodi_ferpa__digest = hashlib.sha256(cpl_nodi_ferpa__digest_src.encode("utf-8")).hexdigest()[:16]
        cpl_nodi_ferpa__ratio = round(len(cpl_nodi_ferpa__breaches) / float(len(cpl_nodi_ferpa__obs)), 4) if cpl_nodi_ferpa__obs else 0.0
        return {
            "entity": "FerpaConsent",
            "total": len(cpl_nodi_ferpa__obs),
            "breaches": len(cpl_nodi_ferpa__breaches),
            "breach_ratio": cpl_nodi_ferpa__ratio,
            "digest": cpl_nodi_ferpa__digest,
        }

    def filter_ferpa_consent_above_nodi(self, min_erasure_sla: float = 22.5) -> List[ComplianceNotificationDispatcherFerpaConsentRecord]:
        """Return FerpaConsent records in notification_dispatcher where erasure_sla_nodi >= threshold."""
        return [r for r in self._cpl_nodi_ferpa__registry.values() if r.erasure_sla_nodi >= min_erasure_sla]

    def export_ferpa_consent_snapshot_nodi(self) -> str:
        """Serialize FerpaConsent notification_dispatcher registry state as JSON snapshot."""
        cpl_nodi_ferpa__rows = [
            {
                "id": r.ferpa_consent_id,
                "stage": r.compliance_nodi_stage,
                "erasure_sla": r.erasure_sla_nodi,
                "score": r.compute_ferpa_consent_score_nodi(),
            }
            for r in self._cpl_nodi_ferpa__registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "notification_dispatcher", "entity": "FerpaConsent", "rows": cpl_nodi_ferpa__rows}, indent=2)

@dataclass
class ComplianceNotificationDispatcherGdprErasureRecord:
    """Alert & Notification Dispatcher record for GdprErasure in Compliance (CPL)."""
    gdpr_erasure_id: str
    compliance_nodi_stage: str = "EXEMPTED"
    risk_exposure_nodi: float = 5.0
    cpl_nodi_gdpr_e_tags: List[str] = field(default_factory=lambda: ["CPL", "nodi", "gdpr_erasure"])
    cpl_nodi_gdpr_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gdpr_erasure_score_nodi(self, weight: float = 1.61) -> float:
        """Evaluate nodi weighted risk_exposure score for GdprErasure."""
        cpl_nodi_gdpr_e_raw = (self.risk_exposure_nodi * weight) + 0.0
        cpl_nodi_gdpr_e_clamped = max(5.0, min(90.0, cpl_nodi_gdpr_e_raw))
        return round(cpl_nodi_gdpr_e_clamped, 4)

    def validate_gdpr_erasure_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GdprErasure notification_dispatcher invariants and risk_exposure bounds [5.0, 90.0]."""
        cpl_nodi_gdpr_e_issues: List[str] = []
        if not self.gdpr_erasure_id:
            cpl_nodi_gdpr_e_issues.append("CPL-nodi-03: missing gdpr_erasure_id")
        if self.risk_exposure_nodi < 5.0 or self.risk_exposure_nodi > 90.0:
            cpl_nodi_gdpr_e_issues.append(f"CPL-nodi-03: risk_exposure={self.risk_exposure_nodi} outside [5.0, 90.0]")
        if self.compliance_nodi_stage not in CPL_NOTIFICATION_DISPATCHER_STATES:
            cpl_nodi_gdpr_e_issues.append(f"CPL-nodi-03: invalid stage {self.compliance_nodi_stage}")
        return len(cpl_nodi_gdpr_e_issues) == 0, cpl_nodi_gdpr_e_issues


class ComplianceNotificationDispatcherGdprErasureProcessor:
    """Alert & Notification Dispatcher processor for GdprErasure within Compliance (CPL)."""

    CPL_GDPR_ERASURE_LIMIT = 90
    CPL_GDPR_ERASURE_FACTOR = 1.61

    def __init__(self):
        self._cpl_nodi_gdpr_e_registry: Dict[str, ComplianceNotificationDispatcherGdprErasureRecord] = {}
        self._cpl_nodi_gdpr_e_audit: List[str] = []

    def upsert_gdpr_erasure_nodi(self, rec_id: str, value: float, stage: str = "EXEMPTED") -> ComplianceNotificationDispatcherGdprErasureRecord:
        """Create or update GdprErasure record with risk_exposure in notification_dispatcher."""
        cpl_nodi_gdpr_e_rec = ComplianceNotificationDispatcherGdprErasureRecord(
            gdpr_erasure_id=rec_id,
            compliance_nodi_stage=stage,
            risk_exposure_nodi=float(value),
        )
        self._cpl_nodi_gdpr_e_registry[rec_id] = cpl_nodi_gdpr_e_rec
        self._cpl_nodi_gdpr_e_audit.append(f"CPL:nodi:GdprErasure:{rec_id}={value:.2f}")
        return cpl_nodi_gdpr_e_rec

    def entropy_gdpr_erasure_buckets(self, cpl_nodi_gdpr_e_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for GdprErasure."""
        if not cpl_nodi_gdpr_e_points:
            return {"entity": "GdprErasure", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        cpl_nodi_gdpr_e_lo, cpl_nodi_gdpr_e_hi = min(cpl_nodi_gdpr_e_points), max(cpl_nodi_gdpr_e_points)
        cpl_nodi_gdpr_e_span = (cpl_nodi_gdpr_e_hi - cpl_nodi_gdpr_e_lo) or 1.0
        cpl_nodi_gdpr_e_hist = [0] * bins
        for cpl_nodi_gdpr_e_p in cpl_nodi_gdpr_e_points:
            cpl_nodi_gdpr_e_bi = min(bins - 1, int(((cpl_nodi_gdpr_e_p - cpl_nodi_gdpr_e_lo) / cpl_nodi_gdpr_e_span) * bins))
            cpl_nodi_gdpr_e_hist[cpl_nodi_gdpr_e_bi] += 1
        cpl_nodi_gdpr_e_tot = float(len(cpl_nodi_gdpr_e_points))
        cpl_nodi_gdpr_e_ent = -sum((c / cpl_nodi_gdpr_e_tot) * math.log2(c / cpl_nodi_gdpr_e_tot) for c in cpl_nodi_gdpr_e_hist if c > 0)
        return {
            "entity": "GdprErasure",
            "bins": cpl_nodi_gdpr_e_hist,
            "entropy": round(cpl_nodi_gdpr_e_ent, 4),
        }

    def filter_gdpr_erasure_above_nodi(self, min_risk_exposure: float = 12.0) -> List[ComplianceNotificationDispatcherGdprErasureRecord]:
        """Return GdprErasure records in notification_dispatcher where risk_exposure_nodi >= threshold."""
        return [r for r in self._cpl_nodi_gdpr_e_registry.values() if r.risk_exposure_nodi >= min_risk_exposure]

    def export_gdpr_erasure_snapshot_nodi(self) -> str:
        """Serialize GdprErasure notification_dispatcher registry state as JSON snapshot."""
        cpl_nodi_gdpr_e_rows = [
            {
                "id": r.gdpr_erasure_id,
                "stage": r.compliance_nodi_stage,
                "risk_exposure": r.risk_exposure_nodi,
                "score": r.compute_gdpr_erasure_score_nodi(),
            }
            for r in self._cpl_nodi_gdpr_e_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "notification_dispatcher", "entity": "GdprErasure", "rows": cpl_nodi_gdpr_e_rows}, indent=2)

@dataclass
class ComplianceNotificationDispatcherAuditDossierRecord:
    """Alert & Notification Dispatcher record for AuditDossier in Compliance (CPL)."""
    audit_dossier_id: str
    compliance_nodi_stage: str = "REDACTED"
    audit_coverage_nodi: float = 16.0
    cpl_nodi_audit__tags: List[str] = field(default_factory=lambda: ["CPL", "nodi", "audit_dossier"])
    cpl_nodi_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_dossier_score_nodi(self, weight: float = 1.78) -> float:
        """Evaluate nodi weighted audit_coverage score for AuditDossier."""
        cpl_nodi_audit__raw = (self.audit_coverage_nodi * weight) + 0.0
        cpl_nodi_audit__clamped = max(16.0, min(119.0, cpl_nodi_audit__raw))
        return round(cpl_nodi_audit__clamped, 4)

    def validate_audit_dossier_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AuditDossier notification_dispatcher invariants and audit_coverage bounds [16.0, 119.0]."""
        cpl_nodi_audit__issues: List[str] = []
        if not self.audit_dossier_id:
            cpl_nodi_audit__issues.append("CPL-nodi-04: missing audit_dossier_id")
        if self.audit_coverage_nodi < 16.0 or self.audit_coverage_nodi > 119.0:
            cpl_nodi_audit__issues.append(f"CPL-nodi-04: audit_coverage={self.audit_coverage_nodi} outside [16.0, 119.0]")
        if self.compliance_nodi_stage not in CPL_NOTIFICATION_DISPATCHER_STATES:
            cpl_nodi_audit__issues.append(f"CPL-nodi-04: invalid stage {self.compliance_nodi_stage}")
        return len(cpl_nodi_audit__issues) == 0, cpl_nodi_audit__issues


class ComplianceNotificationDispatcherAuditDossierProcessor:
    """Alert & Notification Dispatcher processor for AuditDossier within Compliance (CPL)."""

    CPL_AUDIT_DOSSIER_LIMIT = 119
    CPL_AUDIT_DOSSIER_FACTOR = 1.78

    def __init__(self):
        self._cpl_nodi_audit__registry: Dict[str, ComplianceNotificationDispatcherAuditDossierRecord] = {}
        self._cpl_nodi_audit__audit: List[str] = []

    def upsert_audit_dossier_nodi(self, rec_id: str, value: float, stage: str = "REDACTED") -> ComplianceNotificationDispatcherAuditDossierRecord:
        """Create or update AuditDossier record with audit_coverage in notification_dispatcher."""
        cpl_nodi_audit__rec = ComplianceNotificationDispatcherAuditDossierRecord(
            audit_dossier_id=rec_id,
            compliance_nodi_stage=stage,
            audit_coverage_nodi=float(value),
        )
        self._cpl_nodi_audit__registry[rec_id] = cpl_nodi_audit__rec
        self._cpl_nodi_audit__audit.append(f"CPL:nodi:AuditDossier:{rec_id}={value:.2f}")
        return cpl_nodi_audit__rec

    def evaluate_audit_dossier_cohort(self, cpl_nodi_audit__samples: List[float]) -> Dict[str, Any]:
        """Compute AuditDossier cohort dispersion and z-score outlier count."""
        if not cpl_nodi_audit__samples:
            return {"entity": "AuditDossier", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        cpl_nodi_audit__scaled = [round((v * self.CPL_AUDIT_DOSSIER_FACTOR) + 0.0, 4) for v in cpl_nodi_audit__samples]
        cpl_nodi_audit__n = len(cpl_nodi_audit__scaled)
        cpl_nodi_audit__mean = sum(cpl_nodi_audit__scaled) / float(cpl_nodi_audit__n)
        cpl_nodi_audit__var = sum((x - cpl_nodi_audit__mean) ** 2 for x in cpl_nodi_audit__scaled) / float(cpl_nodi_audit__n)
        cpl_nodi_audit__std = math.sqrt(cpl_nodi_audit__var) or 1e-6
        cpl_nodi_audit__outliers = sum(1 for x in cpl_nodi_audit__scaled if abs(x - cpl_nodi_audit__mean) > 2.0 * cpl_nodi_audit__std)
        return {
            "entity": "AuditDossier",
            "metric": "audit_coverage",
            "count": cpl_nodi_audit__n,
            "mean": round(cpl_nodi_audit__mean, 4),
            "std_dev": round(cpl_nodi_audit__std, 4),
            "outliers": cpl_nodi_audit__outliers,
        }

    def filter_audit_dossier_above_nodi(self, min_audit_coverage: float = 26.5) -> List[ComplianceNotificationDispatcherAuditDossierRecord]:
        """Return AuditDossier records in notification_dispatcher where audit_coverage_nodi >= threshold."""
        return [r for r in self._cpl_nodi_audit__registry.values() if r.audit_coverage_nodi >= min_audit_coverage]

    def export_audit_dossier_snapshot_nodi(self) -> str:
        """Serialize AuditDossier notification_dispatcher registry state as JSON snapshot."""
        cpl_nodi_audit__rows = [
            {
                "id": r.audit_dossier_id,
                "stage": r.compliance_nodi_stage,
                "audit_coverage": r.audit_coverage_nodi,
                "score": r.compute_audit_dossier_score_nodi(),
            }
            for r in self._cpl_nodi_audit__registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "notification_dispatcher", "entity": "AuditDossier", "rows": cpl_nodi_audit__rows}, indent=2)

@dataclass
class ComplianceNotificationDispatcherRetentionHoldRecord:
    """Alert & Notification Dispatcher record for RetentionHold in Compliance (CPL)."""
    retention_hold_id: str
    compliance_nodi_stage: str = "PENDING"
    consent_rate_nodi: float = 2.0
    cpl_nodi_retent_tags: List[str] = field(default_factory=lambda: ["CPL", "nodi", "retention_hold"])
    cpl_nodi_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_hold_score_nodi(self, weight: float = 1.1) -> float:
        """Evaluate nodi weighted consent_rate score for RetentionHold."""
        cpl_nodi_retent_raw = (self.consent_rate_nodi * weight) + 0.0
        cpl_nodi_retent_clamped = max(2.0, min(148.0, cpl_nodi_retent_raw))
        return round(cpl_nodi_retent_clamped, 4)

    def validate_retention_hold_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RetentionHold notification_dispatcher invariants and consent_rate bounds [2.0, 148.0]."""
        cpl_nodi_retent_issues: List[str] = []
        if not self.retention_hold_id:
            cpl_nodi_retent_issues.append("CPL-nodi-05: missing retention_hold_id")
        if self.consent_rate_nodi < 2.0 or self.consent_rate_nodi > 148.0:
            cpl_nodi_retent_issues.append(f"CPL-nodi-05: consent_rate={self.consent_rate_nodi} outside [2.0, 148.0]")
        if self.compliance_nodi_stage not in CPL_NOTIFICATION_DISPATCHER_STATES:
            cpl_nodi_retent_issues.append(f"CPL-nodi-05: invalid stage {self.compliance_nodi_stage}")
        return len(cpl_nodi_retent_issues) == 0, cpl_nodi_retent_issues


class ComplianceNotificationDispatcherRetentionHoldProcessor:
    """Alert & Notification Dispatcher processor for RetentionHold within Compliance (CPL)."""

    CPL_RETENTION_HOLD_LIMIT = 148
    CPL_RETENTION_HOLD_FACTOR = 1.1

    def __init__(self):
        self._cpl_nodi_retent_registry: Dict[str, ComplianceNotificationDispatcherRetentionHoldRecord] = {}
        self._cpl_nodi_retent_audit: List[str] = []

    def upsert_retention_hold_nodi(self, rec_id: str, value: float, stage: str = "PENDING") -> ComplianceNotificationDispatcherRetentionHoldRecord:
        """Create or update RetentionHold record with consent_rate in notification_dispatcher."""
        cpl_nodi_retent_rec = ComplianceNotificationDispatcherRetentionHoldRecord(
            retention_hold_id=rec_id,
            compliance_nodi_stage=stage,
            consent_rate_nodi=float(value),
        )
        self._cpl_nodi_retent_registry[rec_id] = cpl_nodi_retent_rec
        self._cpl_nodi_retent_audit.append(f"CPL:nodi:RetentionHold:{rec_id}={value:.2f}")
        return cpl_nodi_retent_rec

    def smooth_retention_hold_series(self, cpl_nodi_retent_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over RetentionHold consent_rate time series."""
        if not cpl_nodi_retent_series:
            return {"entity": "RetentionHold", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        cpl_nodi_retent_ema = cpl_nodi_retent_series[0] * self.CPL_RETENTION_HOLD_FACTOR
        cpl_nodi_retent_prev = cpl_nodi_retent_ema
        for cpl_nodi_retent_pt in cpl_nodi_retent_series[1:]:
            cpl_nodi_retent_prev = cpl_nodi_retent_ema
            cpl_nodi_retent_adj = (cpl_nodi_retent_pt * self.CPL_RETENTION_HOLD_FACTOR) + 0.0
            cpl_nodi_retent_ema = (alpha * cpl_nodi_retent_adj) + ((1.0 - alpha) * cpl_nodi_retent_ema)
        return {
            "entity": "RetentionHold",
            "metric": "consent_rate",
            "ema": round(cpl_nodi_retent_ema, 4),
            "slope": round(cpl_nodi_retent_ema - cpl_nodi_retent_prev, 4),
        }

    def filter_retention_hold_above_nodi(self, min_consent_rate: float = 16.0) -> List[ComplianceNotificationDispatcherRetentionHoldRecord]:
        """Return RetentionHold records in notification_dispatcher where consent_rate_nodi >= threshold."""
        return [r for r in self._cpl_nodi_retent_registry.values() if r.consent_rate_nodi >= min_consent_rate]

    def export_retention_hold_snapshot_nodi(self) -> str:
        """Serialize RetentionHold notification_dispatcher registry state as JSON snapshot."""
        cpl_nodi_retent_rows = [
            {
                "id": r.retention_hold_id,
                "stage": r.compliance_nodi_stage,
                "consent_rate": r.consent_rate_nodi,
                "score": r.compute_retention_hold_score_nodi(),
            }
            for r in self._cpl_nodi_retent_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "notification_dispatcher", "entity": "RetentionHold", "rows": cpl_nodi_retent_rows}, indent=2)

@dataclass
class ComplianceNotificationDispatcherPolicyAttestRecord:
    """Alert & Notification Dispatcher record for PolicyAttest in Compliance (CPL)."""
    policy_attest_id: str
    compliance_nodi_stage: str = "COMPLIANT"
    erasure_sla_nodi: float = 13.0
    cpl_nodi_policy_tags: List[str] = field(default_factory=lambda: ["CPL", "nodi", "policy_attest"])
    cpl_nodi_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_attest_score_nodi(self, weight: float = 1.27) -> float:
        """Evaluate nodi weighted erasure_sla score for PolicyAttest."""
        cpl_nodi_policy_raw = (self.erasure_sla_nodi * weight) + 0.0
        cpl_nodi_policy_clamped = max(13.0, min(177.0, cpl_nodi_policy_raw))
        return round(cpl_nodi_policy_clamped, 4)

    def validate_policy_attest_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PolicyAttest notification_dispatcher invariants and erasure_sla bounds [13.0, 177.0]."""
        cpl_nodi_policy_issues: List[str] = []
        if not self.policy_attest_id:
            cpl_nodi_policy_issues.append("CPL-nodi-06: missing policy_attest_id")
        if self.erasure_sla_nodi < 13.0 or self.erasure_sla_nodi > 177.0:
            cpl_nodi_policy_issues.append(f"CPL-nodi-06: erasure_sla={self.erasure_sla_nodi} outside [13.0, 177.0]")
        if self.compliance_nodi_stage not in CPL_NOTIFICATION_DISPATCHER_STATES:
            cpl_nodi_policy_issues.append(f"CPL-nodi-06: invalid stage {self.compliance_nodi_stage}")
        return len(cpl_nodi_policy_issues) == 0, cpl_nodi_policy_issues


class ComplianceNotificationDispatcherPolicyAttestProcessor:
    """Alert & Notification Dispatcher processor for PolicyAttest within Compliance (CPL)."""

    CPL_POLICY_ATTEST_LIMIT = 177
    CPL_POLICY_ATTEST_FACTOR = 1.27

    def __init__(self):
        self._cpl_nodi_policy_registry: Dict[str, ComplianceNotificationDispatcherPolicyAttestRecord] = {}
        self._cpl_nodi_policy_audit: List[str] = []

    def upsert_policy_attest_nodi(self, rec_id: str, value: float, stage: str = "COMPLIANT") -> ComplianceNotificationDispatcherPolicyAttestRecord:
        """Create or update PolicyAttest record with erasure_sla in notification_dispatcher."""
        cpl_nodi_policy_rec = ComplianceNotificationDispatcherPolicyAttestRecord(
            policy_attest_id=rec_id,
            compliance_nodi_stage=stage,
            erasure_sla_nodi=float(value),
        )
        self._cpl_nodi_policy_registry[rec_id] = cpl_nodi_policy_rec
        self._cpl_nodi_policy_audit.append(f"CPL:nodi:PolicyAttest:{rec_id}={value:.2f}")
        return cpl_nodi_policy_rec

    def quantiles_policy_attest_band(self, cpl_nodi_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyAttest erasure_sla."""
        if not cpl_nodi_policy_values:
            return {"entity": "PolicyAttest", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cpl_nodi_policy_sorted = sorted(round(v * self.CPL_POLICY_ATTEST_FACTOR + 0.0, 4) for v in cpl_nodi_policy_values)
        cpl_nodi_policy_k = len(cpl_nodi_policy_sorted) - 1
        cpl_nodi_policy_p25 = cpl_nodi_policy_sorted[int(0.25 * cpl_nodi_policy_k)]
        cpl_nodi_policy_p50 = cpl_nodi_policy_sorted[int(0.50 * cpl_nodi_policy_k)]
        cpl_nodi_policy_p90 = cpl_nodi_policy_sorted[int(0.90 * cpl_nodi_policy_k)]
        return {
            "entity": "PolicyAttest",
            "metric": "erasure_sla",
            "p25": cpl_nodi_policy_p25,
            "p50": cpl_nodi_policy_p50,
            "p90": cpl_nodi_policy_p90,
        }

    def filter_policy_attest_above_nodi(self, min_erasure_sla: float = 30.5) -> List[ComplianceNotificationDispatcherPolicyAttestRecord]:
        """Return PolicyAttest records in notification_dispatcher where erasure_sla_nodi >= threshold."""
        return [r for r in self._cpl_nodi_policy_registry.values() if r.erasure_sla_nodi >= min_erasure_sla]

    def export_policy_attest_snapshot_nodi(self) -> str:
        """Serialize PolicyAttest notification_dispatcher registry state as JSON snapshot."""
        cpl_nodi_policy_rows = [
            {
                "id": r.policy_attest_id,
                "stage": r.compliance_nodi_stage,
                "erasure_sla": r.erasure_sla_nodi,
                "score": r.compute_policy_attest_score_nodi(),
            }
            for r in self._cpl_nodi_policy_registry.values()
        ]
        return json.dumps({"domain": "compliance", "module": "notification_dispatcher", "entity": "PolicyAttest", "rows": cpl_nodi_policy_rows}, indent=2)
