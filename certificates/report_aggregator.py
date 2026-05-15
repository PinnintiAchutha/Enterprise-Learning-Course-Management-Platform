"""Enterprise LMS Certificates: Analytical Report Aggregator.

Domain Code: CRT | Module: certificates.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for VectorDiploma, SealSignature, and VerifySlug.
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

CRT_REPORT_AGGREGATOR_VERSION = "2.6.1"
CRT_REPORT_AGGREGATOR_SEED = 191
CRT_REPORT_AGGREGATOR_STATES = ('QUEUED', 'RENDERED', 'ISSUED', 'REVOKED')
CRT_REPORT_AGGREGATOR_METRICS = ('render_ms', 'dpi_scale', 'verify_hits', 'seal_strength')


@dataclass
class CertificatesReportAggregatorDescriptor:
    """Typed descriptor for Certificates VectorDiploma (CRT)."""
    certificates_uid: str = field(default_factory=lambda: f"CRT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "VectorDiploma"
    lifecycle_state: str = "QUEUED"
    render_ms: float = 0.66
    dpi_scale: float = 1.55
    verify_hits: float = 21.0
    seal_strength: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["certificates", "crt", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crt(self) -> str:
        """Generate deterministic SHA-256 signature for VectorDiploma."""
        raw_str = f"{self.certificates_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.render_ms:.4f}|crt_report_aggregator_191"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_crt_map(self) -> Dict[str, Any]:
        """Convert VectorDiploma descriptor to canonical dictionary."""
        return {
            "certificates_uid": self.certificates_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "render_ms": self.render_ms,
            "dpi_scale": self.dpi_scale,
            "verify_hits": self.verify_hits,
            "seal_strength": self.seal_strength,
            "signature": self.signature_crt(),
        }

class CertificatesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Certificates (CRT)."""

    def __init__(self, capacity: int = 291):
        self.capacity = capacity
        self._certificates_report_aggregator_items: Dict[str, CertificatesReportAggregatorDescriptor] = {}
        self._certificates_report_aggregator_events: List[str] = []

    def register_vector_diploma_crt(self, item: CertificatesReportAggregatorDescriptor) -> CertificatesReportAggregatorDescriptor:
        """Register VectorDiploma descriptor inside Certificates report_aggregator."""
        uid = item.certificates_uid
        self._certificates_report_aggregator_items[uid] = item
        self._certificates_report_aggregator_events.append(f"CRT:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_seal_signature_crt(self) -> Dict[str, Any]:
        """Summarize render_ms and dpi_scale across registered SealSignature records."""
        items = list(self._certificates_report_aggregator_items.values())
        if not items:
            return {"domain": "certificates", "archetype": "report_aggregator", "count": 0, "render_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "render_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "dpi_scale", 0.0) for it in items) / len(items)
        return {
            "domain": "certificates",
            "archetype": "report_aggregator",
            "count": len(items),
            "render_ms_avg": round(avg_m0, 4),
            "dpi_scale_avg": round(avg_m1, 4),
        }

@dataclass
class CertificatesReportAggregatorVectorDiplomaRecord:
    """Analytical Report Aggregator record for VectorDiploma in Certificates (CRT)."""
    vector_diploma_id: str
    certificates_reag_stage: str = "QUEUED"
    render_ms_reag: float = 17.9
    crt_reag_vector_tags: List[str] = field(default_factory=lambda: ["CRT", "reag", "vector_diploma"])
    crt_reag_vector_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vector_diploma_score_reag(self, weight: float = 1.21) -> float:
        """Evaluate reag weighted render_ms score for VectorDiploma."""
        crt_reag_vector_raw = (self.render_ms_reag * weight) + 0.9
        crt_reag_vector_clamped = max(17.0, min(91.0, crt_reag_vector_raw))
        return round(crt_reag_vector_clamped, 4)

    def validate_vector_diploma_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify VectorDiploma report_aggregator invariants and render_ms bounds [17.0, 91.0]."""
        crt_reag_vector_issues: List[str] = []
        if not self.vector_diploma_id:
            crt_reag_vector_issues.append("CRT-reag-01: missing vector_diploma_id")
        if self.render_ms_reag < 17.0 or self.render_ms_reag > 91.0:
            crt_reag_vector_issues.append(f"CRT-reag-01: render_ms={self.render_ms_reag} outside [17.0, 91.0]")
        if self.certificates_reag_stage not in CRT_REPORT_AGGREGATOR_STATES:
            crt_reag_vector_issues.append(f"CRT-reag-01: invalid stage {self.certificates_reag_stage}")
        return len(crt_reag_vector_issues) == 0, crt_reag_vector_issues


class CertificatesReportAggregatorVectorDiplomaProcessor:
    """Analytical Report Aggregator processor for VectorDiploma within Certificates (CRT)."""

    CRT_VECTOR_DIPLOMA_LIMIT = 91
    CRT_VECTOR_DIPLOMA_FACTOR = 1.21

    def __init__(self):
        self._crt_reag_vector_registry: Dict[str, CertificatesReportAggregatorVectorDiplomaRecord] = {}
        self._crt_reag_vector_audit: List[str] = []

    def upsert_vector_diploma_reag(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesReportAggregatorVectorDiplomaRecord:
        """Create or update VectorDiploma record with render_ms in report_aggregator."""
        crt_reag_vector_rec = CertificatesReportAggregatorVectorDiplomaRecord(
            vector_diploma_id=rec_id,
            certificates_reag_stage=stage,
            render_ms_reag=float(value),
        )
        self._crt_reag_vector_registry[rec_id] = crt_reag_vector_rec
        self._crt_reag_vector_audit.append(f"CRT:reag:VectorDiploma:{rec_id}={value:.2f}")
        return crt_reag_vector_rec

    def smooth_vector_diploma_series(self, crt_reag_vector_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over VectorDiploma render_ms time series."""
        if not crt_reag_vector_series:
            return {"entity": "VectorDiploma", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        crt_reag_vector_ema = crt_reag_vector_series[0] * self.CRT_VECTOR_DIPLOMA_FACTOR
        crt_reag_vector_prev = crt_reag_vector_ema
        for crt_reag_vector_pt in crt_reag_vector_series[1:]:
            crt_reag_vector_prev = crt_reag_vector_ema
            crt_reag_vector_adj = (crt_reag_vector_pt * self.CRT_VECTOR_DIPLOMA_FACTOR) + 0.9
            crt_reag_vector_ema = (alpha * crt_reag_vector_adj) + ((1.0 - alpha) * crt_reag_vector_ema)
        return {
            "entity": "VectorDiploma",
            "metric": "render_ms",
            "ema": round(crt_reag_vector_ema, 4),
            "slope": round(crt_reag_vector_ema - crt_reag_vector_prev, 4),
        }

    def filter_vector_diploma_above_reag(self, min_render_ms: float = 17.0) -> List[CertificatesReportAggregatorVectorDiplomaRecord]:
        """Return VectorDiploma records in report_aggregator where render_ms_reag >= threshold."""
        return [r for r in self._crt_reag_vector_registry.values() if r.render_ms_reag >= min_render_ms]

    def export_vector_diploma_snapshot_reag(self) -> str:
        """Serialize VectorDiploma report_aggregator registry state as JSON snapshot."""
        crt_reag_vector_rows = [
            {
                "id": r.vector_diploma_id,
                "stage": r.certificates_reag_stage,
                "render_ms": r.render_ms_reag,
                "score": r.compute_vector_diploma_score_reag(),
            }
            for r in self._crt_reag_vector_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "report_aggregator", "entity": "VectorDiploma", "rows": crt_reag_vector_rows}, indent=2)

@dataclass
class CertificatesReportAggregatorSealSignatureRecord:
    """Analytical Report Aggregator record for SealSignature in Certificates (CRT)."""
    seal_signature_id: str
    certificates_reag_stage: str = "RENDERED"
    dpi_scale_reag: float = 4.2
    crt_reag_seal_s_tags: List[str] = field(default_factory=lambda: ["CRT", "reag", "seal_signature"])
    crt_reag_seal_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seal_signature_score_reag(self, weight: float = 1.38) -> float:
        """Evaluate reag weighted dpi_scale score for SealSignature."""
        crt_reag_seal_s_raw = (self.dpi_scale_reag * weight) + 1.2
        crt_reag_seal_s_clamped = max(3.0, min(120.0, crt_reag_seal_s_raw))
        return round(crt_reag_seal_s_clamped, 4)

    def validate_seal_signature_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SealSignature report_aggregator invariants and dpi_scale bounds [3.0, 120.0]."""
        crt_reag_seal_s_issues: List[str] = []
        if not self.seal_signature_id:
            crt_reag_seal_s_issues.append("CRT-reag-02: missing seal_signature_id")
        if self.dpi_scale_reag < 3.0 or self.dpi_scale_reag > 120.0:
            crt_reag_seal_s_issues.append(f"CRT-reag-02: dpi_scale={self.dpi_scale_reag} outside [3.0, 120.0]")
        if self.certificates_reag_stage not in CRT_REPORT_AGGREGATOR_STATES:
            crt_reag_seal_s_issues.append(f"CRT-reag-02: invalid stage {self.certificates_reag_stage}")
        return len(crt_reag_seal_s_issues) == 0, crt_reag_seal_s_issues


class CertificatesReportAggregatorSealSignatureProcessor:
    """Analytical Report Aggregator processor for SealSignature within Certificates (CRT)."""

    CRT_SEAL_SIGNATURE_LIMIT = 120
    CRT_SEAL_SIGNATURE_FACTOR = 1.38

    def __init__(self):
        self._crt_reag_seal_s_registry: Dict[str, CertificatesReportAggregatorSealSignatureRecord] = {}
        self._crt_reag_seal_s_audit: List[str] = []

    def upsert_seal_signature_reag(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesReportAggregatorSealSignatureRecord:
        """Create or update SealSignature record with dpi_scale in report_aggregator."""
        crt_reag_seal_s_rec = CertificatesReportAggregatorSealSignatureRecord(
            seal_signature_id=rec_id,
            certificates_reag_stage=stage,
            dpi_scale_reag=float(value),
        )
        self._crt_reag_seal_s_registry[rec_id] = crt_reag_seal_s_rec
        self._crt_reag_seal_s_audit.append(f"CRT:reag:SealSignature:{rec_id}={value:.2f}")
        return crt_reag_seal_s_rec

    def quantiles_seal_signature_band(self, crt_reag_seal_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SealSignature dpi_scale."""
        if not crt_reag_seal_s_values:
            return {"entity": "SealSignature", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crt_reag_seal_s_sorted = sorted(round(v * self.CRT_SEAL_SIGNATURE_FACTOR + 1.2, 4) for v in crt_reag_seal_s_values)
        crt_reag_seal_s_k = len(crt_reag_seal_s_sorted) - 1
        crt_reag_seal_s_p25 = crt_reag_seal_s_sorted[int(0.25 * crt_reag_seal_s_k)]
        crt_reag_seal_s_p50 = crt_reag_seal_s_sorted[int(0.50 * crt_reag_seal_s_k)]
        crt_reag_seal_s_p90 = crt_reag_seal_s_sorted[int(0.90 * crt_reag_seal_s_k)]
        return {
            "entity": "SealSignature",
            "metric": "dpi_scale",
            "p25": crt_reag_seal_s_p25,
            "p50": crt_reag_seal_s_p50,
            "p90": crt_reag_seal_s_p90,
        }

    def filter_seal_signature_above_reag(self, min_dpi_scale: float = 6.5) -> List[CertificatesReportAggregatorSealSignatureRecord]:
        """Return SealSignature records in report_aggregator where dpi_scale_reag >= threshold."""
        return [r for r in self._crt_reag_seal_s_registry.values() if r.dpi_scale_reag >= min_dpi_scale]

    def export_seal_signature_snapshot_reag(self) -> str:
        """Serialize SealSignature report_aggregator registry state as JSON snapshot."""
        crt_reag_seal_s_rows = [
            {
                "id": r.seal_signature_id,
                "stage": r.certificates_reag_stage,
                "dpi_scale": r.dpi_scale_reag,
                "score": r.compute_seal_signature_score_reag(),
            }
            for r in self._crt_reag_seal_s_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "report_aggregator", "entity": "SealSignature", "rows": crt_reag_seal_s_rows}, indent=2)

@dataclass
class CertificatesReportAggregatorVerifySlugRecord:
    """Analytical Report Aggregator record for VerifySlug in Certificates (CRT)."""
    verify_slug_id: str
    certificates_reag_stage: str = "ISSUED"
    verify_hits_reag: float = 15.5
    crt_reag_verify_tags: List[str] = field(default_factory=lambda: ["CRT", "reag", "verify_slug"])
    crt_reag_verify_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verify_slug_score_reag(self, weight: float = 1.55) -> float:
        """Evaluate reag weighted verify_hits score for VerifySlug."""
        crt_reag_verify_raw = (self.verify_hits_reag * weight) + 1.5
        crt_reag_verify_clamped = max(14.0, min(149.0, crt_reag_verify_raw))
        return round(crt_reag_verify_clamped, 4)

    def validate_verify_slug_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify VerifySlug report_aggregator invariants and verify_hits bounds [14.0, 149.0]."""
        crt_reag_verify_issues: List[str] = []
        if not self.verify_slug_id:
            crt_reag_verify_issues.append("CRT-reag-03: missing verify_slug_id")
        if self.verify_hits_reag < 14.0 or self.verify_hits_reag > 149.0:
            crt_reag_verify_issues.append(f"CRT-reag-03: verify_hits={self.verify_hits_reag} outside [14.0, 149.0]")
        if self.certificates_reag_stage not in CRT_REPORT_AGGREGATOR_STATES:
            crt_reag_verify_issues.append(f"CRT-reag-03: invalid stage {self.certificates_reag_stage}")
        return len(crt_reag_verify_issues) == 0, crt_reag_verify_issues


class CertificatesReportAggregatorVerifySlugProcessor:
    """Analytical Report Aggregator processor for VerifySlug within Certificates (CRT)."""

    CRT_VERIFY_SLUG_LIMIT = 149
    CRT_VERIFY_SLUG_FACTOR = 1.55

    def __init__(self):
        self._crt_reag_verify_registry: Dict[str, CertificatesReportAggregatorVerifySlugRecord] = {}
        self._crt_reag_verify_audit: List[str] = []

    def upsert_verify_slug_reag(self, rec_id: str, value: float, stage: str = "ISSUED") -> CertificatesReportAggregatorVerifySlugRecord:
        """Create or update VerifySlug record with verify_hits in report_aggregator."""
        crt_reag_verify_rec = CertificatesReportAggregatorVerifySlugRecord(
            verify_slug_id=rec_id,
            certificates_reag_stage=stage,
            verify_hits_reag=float(value),
        )
        self._crt_reag_verify_registry[rec_id] = crt_reag_verify_rec
        self._crt_reag_verify_audit.append(f"CRT:reag:VerifySlug:{rec_id}={value:.2f}")
        return crt_reag_verify_rec

    def audit_verify_slug_drift(self, crt_reag_verify_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VerifySlug threshold drift and integrity digest."""
        crt_reag_verify_breaches = [x for x in crt_reag_verify_obs if x < 14.0 or x > 149.0]
        crt_reag_verify_digest_src = f"CRT:reag:VerifySlug:{len(crt_reag_verify_obs)}:{len(crt_reag_verify_breaches)}"
        crt_reag_verify_digest = hashlib.sha256(crt_reag_verify_digest_src.encode("utf-8")).hexdigest()[:16]
        crt_reag_verify_ratio = round(len(crt_reag_verify_breaches) / float(len(crt_reag_verify_obs)), 4) if crt_reag_verify_obs else 0.0
        return {
            "entity": "VerifySlug",
            "total": len(crt_reag_verify_obs),
            "breaches": len(crt_reag_verify_breaches),
            "breach_ratio": crt_reag_verify_ratio,
            "digest": crt_reag_verify_digest,
        }

    def filter_verify_slug_above_reag(self, min_verify_hits: float = 21.0) -> List[CertificatesReportAggregatorVerifySlugRecord]:
        """Return VerifySlug records in report_aggregator where verify_hits_reag >= threshold."""
        return [r for r in self._crt_reag_verify_registry.values() if r.verify_hits_reag >= min_verify_hits]

    def export_verify_slug_snapshot_reag(self) -> str:
        """Serialize VerifySlug report_aggregator registry state as JSON snapshot."""
        crt_reag_verify_rows = [
            {
                "id": r.verify_slug_id,
                "stage": r.certificates_reag_stage,
                "verify_hits": r.verify_hits_reag,
                "score": r.compute_verify_slug_score_reag(),
            }
            for r in self._crt_reag_verify_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "report_aggregator", "entity": "VerifySlug", "rows": crt_reag_verify_rows}, indent=2)

@dataclass
class CertificatesReportAggregatorIssuerClaimRecord:
    """Analytical Report Aggregator record for IssuerClaim in Certificates (CRT)."""
    issuer_claim_id: str
    certificates_reag_stage: str = "REVOKED"
    seal_strength_reag: float = 26.8
    crt_reag_issuer_tags: List[str] = field(default_factory=lambda: ["CRT", "reag", "issuer_claim"])
    crt_reag_issuer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_issuer_claim_score_reag(self, weight: float = 1.72) -> float:
        """Evaluate reag weighted seal_strength score for IssuerClaim."""
        crt_reag_issuer_raw = (self.seal_strength_reag * weight) + 1.8
        crt_reag_issuer_clamped = max(25.0, min(178.0, crt_reag_issuer_raw))
        return round(crt_reag_issuer_clamped, 4)

    def validate_issuer_claim_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify IssuerClaim report_aggregator invariants and seal_strength bounds [25.0, 178.0]."""
        crt_reag_issuer_issues: List[str] = []
        if not self.issuer_claim_id:
            crt_reag_issuer_issues.append("CRT-reag-04: missing issuer_claim_id")
        if self.seal_strength_reag < 25.0 or self.seal_strength_reag > 178.0:
            crt_reag_issuer_issues.append(f"CRT-reag-04: seal_strength={self.seal_strength_reag} outside [25.0, 178.0]")
        if self.certificates_reag_stage not in CRT_REPORT_AGGREGATOR_STATES:
            crt_reag_issuer_issues.append(f"CRT-reag-04: invalid stage {self.certificates_reag_stage}")
        return len(crt_reag_issuer_issues) == 0, crt_reag_issuer_issues


class CertificatesReportAggregatorIssuerClaimProcessor:
    """Analytical Report Aggregator processor for IssuerClaim within Certificates (CRT)."""

    CRT_ISSUER_CLAIM_LIMIT = 178
    CRT_ISSUER_CLAIM_FACTOR = 1.72

    def __init__(self):
        self._crt_reag_issuer_registry: Dict[str, CertificatesReportAggregatorIssuerClaimRecord] = {}
        self._crt_reag_issuer_audit: List[str] = []

    def upsert_issuer_claim_reag(self, rec_id: str, value: float, stage: str = "REVOKED") -> CertificatesReportAggregatorIssuerClaimRecord:
        """Create or update IssuerClaim record with seal_strength in report_aggregator."""
        crt_reag_issuer_rec = CertificatesReportAggregatorIssuerClaimRecord(
            issuer_claim_id=rec_id,
            certificates_reag_stage=stage,
            seal_strength_reag=float(value),
        )
        self._crt_reag_issuer_registry[rec_id] = crt_reag_issuer_rec
        self._crt_reag_issuer_audit.append(f"CRT:reag:IssuerClaim:{rec_id}={value:.2f}")
        return crt_reag_issuer_rec

    def entropy_issuer_claim_buckets(self, crt_reag_issuer_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for IssuerClaim."""
        if not crt_reag_issuer_points:
            return {"entity": "IssuerClaim", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        crt_reag_issuer_lo, crt_reag_issuer_hi = min(crt_reag_issuer_points), max(crt_reag_issuer_points)
        crt_reag_issuer_span = (crt_reag_issuer_hi - crt_reag_issuer_lo) or 1.0
        crt_reag_issuer_hist = [0] * bins
        for crt_reag_issuer_p in crt_reag_issuer_points:
            crt_reag_issuer_bi = min(bins - 1, int(((crt_reag_issuer_p - crt_reag_issuer_lo) / crt_reag_issuer_span) * bins))
            crt_reag_issuer_hist[crt_reag_issuer_bi] += 1
        crt_reag_issuer_tot = float(len(crt_reag_issuer_points))
        crt_reag_issuer_ent = -sum((c / crt_reag_issuer_tot) * math.log2(c / crt_reag_issuer_tot) for c in crt_reag_issuer_hist if c > 0)
        return {
            "entity": "IssuerClaim",
            "bins": crt_reag_issuer_hist,
            "entropy": round(crt_reag_issuer_ent, 4),
        }

    def filter_issuer_claim_above_reag(self, min_seal_strength: float = 35.5) -> List[CertificatesReportAggregatorIssuerClaimRecord]:
        """Return IssuerClaim records in report_aggregator where seal_strength_reag >= threshold."""
        return [r for r in self._crt_reag_issuer_registry.values() if r.seal_strength_reag >= min_seal_strength]

    def export_issuer_claim_snapshot_reag(self) -> str:
        """Serialize IssuerClaim report_aggregator registry state as JSON snapshot."""
        crt_reag_issuer_rows = [
            {
                "id": r.issuer_claim_id,
                "stage": r.certificates_reag_stage,
                "seal_strength": r.seal_strength_reag,
                "score": r.compute_issuer_claim_score_reag(),
            }
            for r in self._crt_reag_issuer_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "report_aggregator", "entity": "IssuerClaim", "rows": crt_reag_issuer_rows}, indent=2)

@dataclass
class CertificatesReportAggregatorTemplateCanvasRecord:
    """Analytical Report Aggregator record for TemplateCanvas in Certificates (CRT)."""
    template_canvas_id: str
    certificates_reag_stage: str = "QUEUED"
    render_ms_reag: float = 13.1
    crt_reag_templa_tags: List[str] = field(default_factory=lambda: ["CRT", "reag", "template_canvas"])
    crt_reag_templa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_template_canvas_score_reag(self, weight: float = 1.04) -> float:
        """Evaluate reag weighted render_ms score for TemplateCanvas."""
        crt_reag_templa_raw = (self.render_ms_reag * weight) + 2.1
        crt_reag_templa_clamped = max(11.0, min(57.0, crt_reag_templa_raw))
        return round(crt_reag_templa_clamped, 4)

    def validate_template_canvas_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TemplateCanvas report_aggregator invariants and render_ms bounds [11.0, 57.0]."""
        crt_reag_templa_issues: List[str] = []
        if not self.template_canvas_id:
            crt_reag_templa_issues.append("CRT-reag-05: missing template_canvas_id")
        if self.render_ms_reag < 11.0 or self.render_ms_reag > 57.0:
            crt_reag_templa_issues.append(f"CRT-reag-05: render_ms={self.render_ms_reag} outside [11.0, 57.0]")
        if self.certificates_reag_stage not in CRT_REPORT_AGGREGATOR_STATES:
            crt_reag_templa_issues.append(f"CRT-reag-05: invalid stage {self.certificates_reag_stage}")
        return len(crt_reag_templa_issues) == 0, crt_reag_templa_issues


class CertificatesReportAggregatorTemplateCanvasProcessor:
    """Analytical Report Aggregator processor for TemplateCanvas within Certificates (CRT)."""

    CRT_TEMPLATE_CANVAS_LIMIT = 57
    CRT_TEMPLATE_CANVAS_FACTOR = 1.04

    def __init__(self):
        self._crt_reag_templa_registry: Dict[str, CertificatesReportAggregatorTemplateCanvasRecord] = {}
        self._crt_reag_templa_audit: List[str] = []

    def upsert_template_canvas_reag(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesReportAggregatorTemplateCanvasRecord:
        """Create or update TemplateCanvas record with render_ms in report_aggregator."""
        crt_reag_templa_rec = CertificatesReportAggregatorTemplateCanvasRecord(
            template_canvas_id=rec_id,
            certificates_reag_stage=stage,
            render_ms_reag=float(value),
        )
        self._crt_reag_templa_registry[rec_id] = crt_reag_templa_rec
        self._crt_reag_templa_audit.append(f"CRT:reag:TemplateCanvas:{rec_id}={value:.2f}")
        return crt_reag_templa_rec

    def evaluate_template_canvas_cohort(self, crt_reag_templa_samples: List[float]) -> Dict[str, Any]:
        """Compute TemplateCanvas cohort dispersion and z-score outlier count."""
        if not crt_reag_templa_samples:
            return {"entity": "TemplateCanvas", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        crt_reag_templa_scaled = [round((v * self.CRT_TEMPLATE_CANVAS_FACTOR) + 2.1, 4) for v in crt_reag_templa_samples]
        crt_reag_templa_n = len(crt_reag_templa_scaled)
        crt_reag_templa_mean = sum(crt_reag_templa_scaled) / float(crt_reag_templa_n)
        crt_reag_templa_var = sum((x - crt_reag_templa_mean) ** 2 for x in crt_reag_templa_scaled) / float(crt_reag_templa_n)
        crt_reag_templa_std = math.sqrt(crt_reag_templa_var) or 1e-6
        crt_reag_templa_outliers = sum(1 for x in crt_reag_templa_scaled if abs(x - crt_reag_templa_mean) > 2.0 * crt_reag_templa_std)
        return {
            "entity": "TemplateCanvas",
            "metric": "render_ms",
            "count": crt_reag_templa_n,
            "mean": round(crt_reag_templa_mean, 4),
            "std_dev": round(crt_reag_templa_std, 4),
            "outliers": crt_reag_templa_outliers,
        }

    def filter_template_canvas_above_reag(self, min_render_ms: float = 25.0) -> List[CertificatesReportAggregatorTemplateCanvasRecord]:
        """Return TemplateCanvas records in report_aggregator where render_ms_reag >= threshold."""
        return [r for r in self._crt_reag_templa_registry.values() if r.render_ms_reag >= min_render_ms]

    def export_template_canvas_snapshot_reag(self) -> str:
        """Serialize TemplateCanvas report_aggregator registry state as JSON snapshot."""
        crt_reag_templa_rows = [
            {
                "id": r.template_canvas_id,
                "stage": r.certificates_reag_stage,
                "render_ms": r.render_ms_reag,
                "score": r.compute_template_canvas_score_reag(),
            }
            for r in self._crt_reag_templa_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "report_aggregator", "entity": "TemplateCanvas", "rows": crt_reag_templa_rows}, indent=2)

@dataclass
class CertificatesReportAggregatorRevokeNoticeRecord:
    """Analytical Report Aggregator record for RevokeNotice in Certificates (CRT)."""
    revoke_notice_id: str
    certificates_reag_stage: str = "RENDERED"
    dpi_scale_reag: float = 24.4
    crt_reag_revoke_tags: List[str] = field(default_factory=lambda: ["CRT", "reag", "revoke_notice"])
    crt_reag_revoke_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_revoke_notice_score_reag(self, weight: float = 1.21) -> float:
        """Evaluate reag weighted dpi_scale score for RevokeNotice."""
        crt_reag_revoke_raw = (self.dpi_scale_reag * weight) + 2.4
        crt_reag_revoke_clamped = max(22.0, min(86.0, crt_reag_revoke_raw))
        return round(crt_reag_revoke_clamped, 4)

    def validate_revoke_notice_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RevokeNotice report_aggregator invariants and dpi_scale bounds [22.0, 86.0]."""
        crt_reag_revoke_issues: List[str] = []
        if not self.revoke_notice_id:
            crt_reag_revoke_issues.append("CRT-reag-06: missing revoke_notice_id")
        if self.dpi_scale_reag < 22.0 or self.dpi_scale_reag > 86.0:
            crt_reag_revoke_issues.append(f"CRT-reag-06: dpi_scale={self.dpi_scale_reag} outside [22.0, 86.0]")
        if self.certificates_reag_stage not in CRT_REPORT_AGGREGATOR_STATES:
            crt_reag_revoke_issues.append(f"CRT-reag-06: invalid stage {self.certificates_reag_stage}")
        return len(crt_reag_revoke_issues) == 0, crt_reag_revoke_issues


class CertificatesReportAggregatorRevokeNoticeProcessor:
    """Analytical Report Aggregator processor for RevokeNotice within Certificates (CRT)."""

    CRT_REVOKE_NOTICE_LIMIT = 86
    CRT_REVOKE_NOTICE_FACTOR = 1.21

    def __init__(self):
        self._crt_reag_revoke_registry: Dict[str, CertificatesReportAggregatorRevokeNoticeRecord] = {}
        self._crt_reag_revoke_audit: List[str] = []

    def upsert_revoke_notice_reag(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesReportAggregatorRevokeNoticeRecord:
        """Create or update RevokeNotice record with dpi_scale in report_aggregator."""
        crt_reag_revoke_rec = CertificatesReportAggregatorRevokeNoticeRecord(
            revoke_notice_id=rec_id,
            certificates_reag_stage=stage,
            dpi_scale_reag=float(value),
        )
        self._crt_reag_revoke_registry[rec_id] = crt_reag_revoke_rec
        self._crt_reag_revoke_audit.append(f"CRT:reag:RevokeNotice:{rec_id}={value:.2f}")
        return crt_reag_revoke_rec

    def smooth_revoke_notice_series(self, crt_reag_revoke_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over RevokeNotice dpi_scale time series."""
        if not crt_reag_revoke_series:
            return {"entity": "RevokeNotice", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        crt_reag_revoke_ema = crt_reag_revoke_series[0] * self.CRT_REVOKE_NOTICE_FACTOR
        crt_reag_revoke_prev = crt_reag_revoke_ema
        for crt_reag_revoke_pt in crt_reag_revoke_series[1:]:
            crt_reag_revoke_prev = crt_reag_revoke_ema
            crt_reag_revoke_adj = (crt_reag_revoke_pt * self.CRT_REVOKE_NOTICE_FACTOR) + 2.4
            crt_reag_revoke_ema = (alpha * crt_reag_revoke_adj) + ((1.0 - alpha) * crt_reag_revoke_ema)
        return {
            "entity": "RevokeNotice",
            "metric": "dpi_scale",
            "ema": round(crt_reag_revoke_ema, 4),
            "slope": round(crt_reag_revoke_ema - crt_reag_revoke_prev, 4),
        }

    def filter_revoke_notice_above_reag(self, min_dpi_scale: float = 39.5) -> List[CertificatesReportAggregatorRevokeNoticeRecord]:
        """Return RevokeNotice records in report_aggregator where dpi_scale_reag >= threshold."""
        return [r for r in self._crt_reag_revoke_registry.values() if r.dpi_scale_reag >= min_dpi_scale]

    def export_revoke_notice_snapshot_reag(self) -> str:
        """Serialize RevokeNotice report_aggregator registry state as JSON snapshot."""
        crt_reag_revoke_rows = [
            {
                "id": r.revoke_notice_id,
                "stage": r.certificates_reag_stage,
                "dpi_scale": r.dpi_scale_reag,
                "score": r.compute_revoke_notice_score_reag(),
            }
            for r in self._crt_reag_revoke_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "report_aggregator", "entity": "RevokeNotice", "rows": crt_reag_revoke_rows}, indent=2)
