"""Enterprise LMS Certificates: REST API Endpoint Controller.

Domain Code: CRT | Module: certificates.rest_controller
Implements request validation, route dispatch, and structured response envelopes for VectorDiploma, SealSignature, and VerifySlug.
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

CRT_REST_CONTROLLER_VERSION = "2.6.2"
CRT_REST_CONTROLLER_SEED = 212
CRT_REST_CONTROLLER_STATES = ('QUEUED', 'RENDERED', 'ISSUED', 'REVOKED')
CRT_REST_CONTROLLER_METRICS = ('render_ms', 'dpi_scale', 'verify_hits', 'seal_strength')


@dataclass
class CertificatesRestControllerDescriptor:
    """Typed descriptor for Certificates VectorDiploma (CRT)."""
    certificates_uid: str = field(default_factory=lambda: f"CRT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "VectorDiploma"
    lifecycle_state: str = "QUEUED"
    render_ms: float = 0.37
    dpi_scale: float = 1.1
    verify_hits: float = 42.0
    seal_strength: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["certificates", "crt", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crt(self) -> str:
        """Generate deterministic SHA-256 signature for VectorDiploma."""
        raw_str = f"{self.certificates_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.render_ms:.4f}|crt_rest_controller_212"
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

class CertificatesRestControllerService:
    """Specialized REST API Endpoint Controller controller for Certificates (CRT)."""

    def __init__(self, capacity: int = 312):
        self.capacity = capacity
        self._certificates_rest_controller_items: Dict[str, CertificatesRestControllerDescriptor] = {}
        self._certificates_rest_controller_events: List[str] = []

    def register_vector_diploma_crt(self, item: CertificatesRestControllerDescriptor) -> CertificatesRestControllerDescriptor:
        """Register VectorDiploma descriptor inside Certificates rest_controller."""
        uid = item.certificates_uid
        self._certificates_rest_controller_items[uid] = item
        self._certificates_rest_controller_events.append(f"CRT:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_seal_signature_crt(self) -> Dict[str, Any]:
        """Summarize render_ms and dpi_scale across registered SealSignature records."""
        items = list(self._certificates_rest_controller_items.values())
        if not items:
            return {"domain": "certificates", "archetype": "rest_controller", "count": 0, "render_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "render_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "dpi_scale", 0.0) for it in items) / len(items)
        return {
            "domain": "certificates",
            "archetype": "rest_controller",
            "count": len(items),
            "render_ms_avg": round(avg_m0, 4),
            "dpi_scale_avg": round(avg_m1, 4),
        }

@dataclass
class CertificatesRestControllerVectorDiplomaRecord:
    """REST API Endpoint Controller record for VectorDiploma in Certificates (CRT)."""
    vector_diploma_id: str
    certificates_reco_stage: str = "QUEUED"
    render_ms_reco: float = 15.5
    crt_reco_vector_tags: List[str] = field(default_factory=lambda: ["CRT", "reco", "vector_diploma"])
    crt_reco_vector_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vector_diploma_score_reco(self, weight: float = 1.42) -> float:
        """Evaluate reco weighted render_ms score for VectorDiploma."""
        crt_reco_vector_raw = (self.render_ms_reco * weight) + 2.5
        crt_reco_vector_clamped = max(13.0, min(112.0, crt_reco_vector_raw))
        return round(crt_reco_vector_clamped, 4)

    def validate_vector_diploma_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify VectorDiploma rest_controller invariants and render_ms bounds [13.0, 112.0]."""
        crt_reco_vector_issues: List[str] = []
        if not self.vector_diploma_id:
            crt_reco_vector_issues.append("CRT-reco-01: missing vector_diploma_id")
        if self.render_ms_reco < 13.0 or self.render_ms_reco > 112.0:
            crt_reco_vector_issues.append(f"CRT-reco-01: render_ms={self.render_ms_reco} outside [13.0, 112.0]")
        if self.certificates_reco_stage not in CRT_REST_CONTROLLER_STATES:
            crt_reco_vector_issues.append(f"CRT-reco-01: invalid stage {self.certificates_reco_stage}")
        return len(crt_reco_vector_issues) == 0, crt_reco_vector_issues


class CertificatesRestControllerVectorDiplomaProcessor:
    """REST API Endpoint Controller processor for VectorDiploma within Certificates (CRT)."""

    CRT_VECTOR_DIPLOMA_LIMIT = 112
    CRT_VECTOR_DIPLOMA_FACTOR = 1.42

    def __init__(self):
        self._crt_reco_vector_registry: Dict[str, CertificatesRestControllerVectorDiplomaRecord] = {}
        self._crt_reco_vector_audit: List[str] = []

    def upsert_vector_diploma_reco(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesRestControllerVectorDiplomaRecord:
        """Create or update VectorDiploma record with render_ms in rest_controller."""
        crt_reco_vector_rec = CertificatesRestControllerVectorDiplomaRecord(
            vector_diploma_id=rec_id,
            certificates_reco_stage=stage,
            render_ms_reco=float(value),
        )
        self._crt_reco_vector_registry[rec_id] = crt_reco_vector_rec
        self._crt_reco_vector_audit.append(f"CRT:reco:VectorDiploma:{rec_id}={value:.2f}")
        return crt_reco_vector_rec

    def entropy_vector_diploma_buckets(self, crt_reco_vector_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for VectorDiploma."""
        if not crt_reco_vector_points:
            return {"entity": "VectorDiploma", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        crt_reco_vector_lo, crt_reco_vector_hi = min(crt_reco_vector_points), max(crt_reco_vector_points)
        crt_reco_vector_span = (crt_reco_vector_hi - crt_reco_vector_lo) or 1.0
        crt_reco_vector_hist = [0] * bins
        for crt_reco_vector_p in crt_reco_vector_points:
            crt_reco_vector_bi = min(bins - 1, int(((crt_reco_vector_p - crt_reco_vector_lo) / crt_reco_vector_span) * bins))
            crt_reco_vector_hist[crt_reco_vector_bi] += 1
        crt_reco_vector_tot = float(len(crt_reco_vector_points))
        crt_reco_vector_ent = -sum((c / crt_reco_vector_tot) * math.log2(c / crt_reco_vector_tot) for c in crt_reco_vector_hist if c > 0)
        return {
            "entity": "VectorDiploma",
            "bins": crt_reco_vector_hist,
            "entropy": round(crt_reco_vector_ent, 4),
        }

    def filter_vector_diploma_above_reco(self, min_render_ms: float = 13.0) -> List[CertificatesRestControllerVectorDiplomaRecord]:
        """Return VectorDiploma records in rest_controller where render_ms_reco >= threshold."""
        return [r for r in self._crt_reco_vector_registry.values() if r.render_ms_reco >= min_render_ms]

    def export_vector_diploma_snapshot_reco(self) -> str:
        """Serialize VectorDiploma rest_controller registry state as JSON snapshot."""
        crt_reco_vector_rows = [
            {
                "id": r.vector_diploma_id,
                "stage": r.certificates_reco_stage,
                "render_ms": r.render_ms_reco,
                "score": r.compute_vector_diploma_score_reco(),
            }
            for r in self._crt_reco_vector_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "rest_controller", "entity": "VectorDiploma", "rows": crt_reco_vector_rows}, indent=2)

@dataclass
class CertificatesRestControllerSealSignatureRecord:
    """REST API Endpoint Controller record for SealSignature in Certificates (CRT)."""
    seal_signature_id: str
    certificates_reco_stage: str = "RENDERED"
    dpi_scale_reco: float = 24.2
    crt_reco_seal_s_tags: List[str] = field(default_factory=lambda: ["CRT", "reco", "seal_signature"])
    crt_reco_seal_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seal_signature_score_reco(self, weight: float = 1.59) -> float:
        """Evaluate reco weighted dpi_scale score for SealSignature."""
        crt_reco_seal_s_raw = (self.dpi_scale_reco * weight) + 0.2
        crt_reco_seal_s_clamped = max(24.0, min(141.0, crt_reco_seal_s_raw))
        return round(crt_reco_seal_s_clamped, 4)

    def validate_seal_signature_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SealSignature rest_controller invariants and dpi_scale bounds [24.0, 141.0]."""
        crt_reco_seal_s_issues: List[str] = []
        if not self.seal_signature_id:
            crt_reco_seal_s_issues.append("CRT-reco-02: missing seal_signature_id")
        if self.dpi_scale_reco < 24.0 or self.dpi_scale_reco > 141.0:
            crt_reco_seal_s_issues.append(f"CRT-reco-02: dpi_scale={self.dpi_scale_reco} outside [24.0, 141.0]")
        if self.certificates_reco_stage not in CRT_REST_CONTROLLER_STATES:
            crt_reco_seal_s_issues.append(f"CRT-reco-02: invalid stage {self.certificates_reco_stage}")
        return len(crt_reco_seal_s_issues) == 0, crt_reco_seal_s_issues


class CertificatesRestControllerSealSignatureProcessor:
    """REST API Endpoint Controller processor for SealSignature within Certificates (CRT)."""

    CRT_SEAL_SIGNATURE_LIMIT = 141
    CRT_SEAL_SIGNATURE_FACTOR = 1.59

    def __init__(self):
        self._crt_reco_seal_s_registry: Dict[str, CertificatesRestControllerSealSignatureRecord] = {}
        self._crt_reco_seal_s_audit: List[str] = []

    def upsert_seal_signature_reco(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesRestControllerSealSignatureRecord:
        """Create or update SealSignature record with dpi_scale in rest_controller."""
        crt_reco_seal_s_rec = CertificatesRestControllerSealSignatureRecord(
            seal_signature_id=rec_id,
            certificates_reco_stage=stage,
            dpi_scale_reco=float(value),
        )
        self._crt_reco_seal_s_registry[rec_id] = crt_reco_seal_s_rec
        self._crt_reco_seal_s_audit.append(f"CRT:reco:SealSignature:{rec_id}={value:.2f}")
        return crt_reco_seal_s_rec

    def evaluate_seal_signature_cohort(self, crt_reco_seal_s_samples: List[float]) -> Dict[str, Any]:
        """Compute SealSignature cohort dispersion and z-score outlier count."""
        if not crt_reco_seal_s_samples:
            return {"entity": "SealSignature", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        crt_reco_seal_s_scaled = [round((v * self.CRT_SEAL_SIGNATURE_FACTOR) + 0.2, 4) for v in crt_reco_seal_s_samples]
        crt_reco_seal_s_n = len(crt_reco_seal_s_scaled)
        crt_reco_seal_s_mean = sum(crt_reco_seal_s_scaled) / float(crt_reco_seal_s_n)
        crt_reco_seal_s_var = sum((x - crt_reco_seal_s_mean) ** 2 for x in crt_reco_seal_s_scaled) / float(crt_reco_seal_s_n)
        crt_reco_seal_s_std = math.sqrt(crt_reco_seal_s_var) or 1e-6
        crt_reco_seal_s_outliers = sum(1 for x in crt_reco_seal_s_scaled if abs(x - crt_reco_seal_s_mean) > 2.0 * crt_reco_seal_s_std)
        return {
            "entity": "SealSignature",
            "metric": "dpi_scale",
            "count": crt_reco_seal_s_n,
            "mean": round(crt_reco_seal_s_mean, 4),
            "std_dev": round(crt_reco_seal_s_std, 4),
            "outliers": crt_reco_seal_s_outliers,
        }

    def filter_seal_signature_above_reco(self, min_dpi_scale: float = 27.5) -> List[CertificatesRestControllerSealSignatureRecord]:
        """Return SealSignature records in rest_controller where dpi_scale_reco >= threshold."""
        return [r for r in self._crt_reco_seal_s_registry.values() if r.dpi_scale_reco >= min_dpi_scale]

    def export_seal_signature_snapshot_reco(self) -> str:
        """Serialize SealSignature rest_controller registry state as JSON snapshot."""
        crt_reco_seal_s_rows = [
            {
                "id": r.seal_signature_id,
                "stage": r.certificates_reco_stage,
                "dpi_scale": r.dpi_scale_reco,
                "score": r.compute_seal_signature_score_reco(),
            }
            for r in self._crt_reco_seal_s_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "rest_controller", "entity": "SealSignature", "rows": crt_reco_seal_s_rows}, indent=2)

@dataclass
class CertificatesRestControllerVerifySlugRecord:
    """REST API Endpoint Controller record for VerifySlug in Certificates (CRT)."""
    verify_slug_id: str
    certificates_reco_stage: str = "ISSUED"
    verify_hits_reco: float = 12.6
    crt_reco_verify_tags: List[str] = field(default_factory=lambda: ["CRT", "reco", "verify_slug"])
    crt_reco_verify_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verify_slug_score_reco(self, weight: float = 1.76) -> float:
        """Evaluate reco weighted verify_hits score for VerifySlug."""
        crt_reco_verify_raw = (self.verify_hits_reco * weight) + 2.6
        crt_reco_verify_clamped = max(10.0, min(170.0, crt_reco_verify_raw))
        return round(crt_reco_verify_clamped, 4)

    def validate_verify_slug_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify VerifySlug rest_controller invariants and verify_hits bounds [10.0, 170.0]."""
        crt_reco_verify_issues: List[str] = []
        if not self.verify_slug_id:
            crt_reco_verify_issues.append("CRT-reco-03: missing verify_slug_id")
        if self.verify_hits_reco < 10.0 or self.verify_hits_reco > 170.0:
            crt_reco_verify_issues.append(f"CRT-reco-03: verify_hits={self.verify_hits_reco} outside [10.0, 170.0]")
        if self.certificates_reco_stage not in CRT_REST_CONTROLLER_STATES:
            crt_reco_verify_issues.append(f"CRT-reco-03: invalid stage {self.certificates_reco_stage}")
        return len(crt_reco_verify_issues) == 0, crt_reco_verify_issues


class CertificatesRestControllerVerifySlugProcessor:
    """REST API Endpoint Controller processor for VerifySlug within Certificates (CRT)."""

    CRT_VERIFY_SLUG_LIMIT = 170
    CRT_VERIFY_SLUG_FACTOR = 1.76

    def __init__(self):
        self._crt_reco_verify_registry: Dict[str, CertificatesRestControllerVerifySlugRecord] = {}
        self._crt_reco_verify_audit: List[str] = []

    def upsert_verify_slug_reco(self, rec_id: str, value: float, stage: str = "ISSUED") -> CertificatesRestControllerVerifySlugRecord:
        """Create or update VerifySlug record with verify_hits in rest_controller."""
        crt_reco_verify_rec = CertificatesRestControllerVerifySlugRecord(
            verify_slug_id=rec_id,
            certificates_reco_stage=stage,
            verify_hits_reco=float(value),
        )
        self._crt_reco_verify_registry[rec_id] = crt_reco_verify_rec
        self._crt_reco_verify_audit.append(f"CRT:reco:VerifySlug:{rec_id}={value:.2f}")
        return crt_reco_verify_rec

    def smooth_verify_slug_series(self, crt_reco_verify_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over VerifySlug verify_hits time series."""
        if not crt_reco_verify_series:
            return {"entity": "VerifySlug", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        crt_reco_verify_ema = crt_reco_verify_series[0] * self.CRT_VERIFY_SLUG_FACTOR
        crt_reco_verify_prev = crt_reco_verify_ema
        for crt_reco_verify_pt in crt_reco_verify_series[1:]:
            crt_reco_verify_prev = crt_reco_verify_ema
            crt_reco_verify_adj = (crt_reco_verify_pt * self.CRT_VERIFY_SLUG_FACTOR) + 2.6
            crt_reco_verify_ema = (alpha * crt_reco_verify_adj) + ((1.0 - alpha) * crt_reco_verify_ema)
        return {
            "entity": "VerifySlug",
            "metric": "verify_hits",
            "ema": round(crt_reco_verify_ema, 4),
            "slope": round(crt_reco_verify_ema - crt_reco_verify_prev, 4),
        }

    def filter_verify_slug_above_reco(self, min_verify_hits: float = 17.0) -> List[CertificatesRestControllerVerifySlugRecord]:
        """Return VerifySlug records in rest_controller where verify_hits_reco >= threshold."""
        return [r for r in self._crt_reco_verify_registry.values() if r.verify_hits_reco >= min_verify_hits]

    def export_verify_slug_snapshot_reco(self) -> str:
        """Serialize VerifySlug rest_controller registry state as JSON snapshot."""
        crt_reco_verify_rows = [
            {
                "id": r.verify_slug_id,
                "stage": r.certificates_reco_stage,
                "verify_hits": r.verify_hits_reco,
                "score": r.compute_verify_slug_score_reco(),
            }
            for r in self._crt_reco_verify_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "rest_controller", "entity": "VerifySlug", "rows": crt_reco_verify_rows}, indent=2)

@dataclass
class CertificatesRestControllerIssuerClaimRecord:
    """REST API Endpoint Controller record for IssuerClaim in Certificates (CRT)."""
    issuer_claim_id: str
    certificates_reco_stage: str = "REVOKED"
    seal_strength_reco: float = 21.3
    crt_reco_issuer_tags: List[str] = field(default_factory=lambda: ["CRT", "reco", "issuer_claim"])
    crt_reco_issuer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_issuer_claim_score_reco(self, weight: float = 1.08) -> float:
        """Evaluate reco weighted seal_strength score for IssuerClaim."""
        crt_reco_issuer_raw = (self.seal_strength_reco * weight) + 0.3
        crt_reco_issuer_clamped = max(21.0, min(199.0, crt_reco_issuer_raw))
        return round(crt_reco_issuer_clamped, 4)

    def validate_issuer_claim_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify IssuerClaim rest_controller invariants and seal_strength bounds [21.0, 199.0]."""
        crt_reco_issuer_issues: List[str] = []
        if not self.issuer_claim_id:
            crt_reco_issuer_issues.append("CRT-reco-04: missing issuer_claim_id")
        if self.seal_strength_reco < 21.0 or self.seal_strength_reco > 199.0:
            crt_reco_issuer_issues.append(f"CRT-reco-04: seal_strength={self.seal_strength_reco} outside [21.0, 199.0]")
        if self.certificates_reco_stage not in CRT_REST_CONTROLLER_STATES:
            crt_reco_issuer_issues.append(f"CRT-reco-04: invalid stage {self.certificates_reco_stage}")
        return len(crt_reco_issuer_issues) == 0, crt_reco_issuer_issues


class CertificatesRestControllerIssuerClaimProcessor:
    """REST API Endpoint Controller processor for IssuerClaim within Certificates (CRT)."""

    CRT_ISSUER_CLAIM_LIMIT = 199
    CRT_ISSUER_CLAIM_FACTOR = 1.08

    def __init__(self):
        self._crt_reco_issuer_registry: Dict[str, CertificatesRestControllerIssuerClaimRecord] = {}
        self._crt_reco_issuer_audit: List[str] = []

    def upsert_issuer_claim_reco(self, rec_id: str, value: float, stage: str = "REVOKED") -> CertificatesRestControllerIssuerClaimRecord:
        """Create or update IssuerClaim record with seal_strength in rest_controller."""
        crt_reco_issuer_rec = CertificatesRestControllerIssuerClaimRecord(
            issuer_claim_id=rec_id,
            certificates_reco_stage=stage,
            seal_strength_reco=float(value),
        )
        self._crt_reco_issuer_registry[rec_id] = crt_reco_issuer_rec
        self._crt_reco_issuer_audit.append(f"CRT:reco:IssuerClaim:{rec_id}={value:.2f}")
        return crt_reco_issuer_rec

    def quantiles_issuer_claim_band(self, crt_reco_issuer_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IssuerClaim seal_strength."""
        if not crt_reco_issuer_values:
            return {"entity": "IssuerClaim", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crt_reco_issuer_sorted = sorted(round(v * self.CRT_ISSUER_CLAIM_FACTOR + 0.3, 4) for v in crt_reco_issuer_values)
        crt_reco_issuer_k = len(crt_reco_issuer_sorted) - 1
        crt_reco_issuer_p25 = crt_reco_issuer_sorted[int(0.25 * crt_reco_issuer_k)]
        crt_reco_issuer_p50 = crt_reco_issuer_sorted[int(0.50 * crt_reco_issuer_k)]
        crt_reco_issuer_p90 = crt_reco_issuer_sorted[int(0.90 * crt_reco_issuer_k)]
        return {
            "entity": "IssuerClaim",
            "metric": "seal_strength",
            "p25": crt_reco_issuer_p25,
            "p50": crt_reco_issuer_p50,
            "p90": crt_reco_issuer_p90,
        }

    def filter_issuer_claim_above_reco(self, min_seal_strength: float = 31.5) -> List[CertificatesRestControllerIssuerClaimRecord]:
        """Return IssuerClaim records in rest_controller where seal_strength_reco >= threshold."""
        return [r for r in self._crt_reco_issuer_registry.values() if r.seal_strength_reco >= min_seal_strength]

    def export_issuer_claim_snapshot_reco(self) -> str:
        """Serialize IssuerClaim rest_controller registry state as JSON snapshot."""
        crt_reco_issuer_rows = [
            {
                "id": r.issuer_claim_id,
                "stage": r.certificates_reco_stage,
                "seal_strength": r.seal_strength_reco,
                "score": r.compute_issuer_claim_score_reco(),
            }
            for r in self._crt_reco_issuer_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "rest_controller", "entity": "IssuerClaim", "rows": crt_reco_issuer_rows}, indent=2)

@dataclass
class CertificatesRestControllerTemplateCanvasRecord:
    """REST API Endpoint Controller record for TemplateCanvas in Certificates (CRT)."""
    template_canvas_id: str
    certificates_reco_stage: str = "QUEUED"
    render_ms_reco: float = 9.7
    crt_reco_templa_tags: List[str] = field(default_factory=lambda: ["CRT", "reco", "template_canvas"])
    crt_reco_templa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_template_canvas_score_reco(self, weight: float = 1.25) -> float:
        """Evaluate reco weighted render_ms score for TemplateCanvas."""
        crt_reco_templa_raw = (self.render_ms_reco * weight) + 2.7
        crt_reco_templa_clamped = max(7.0, min(78.0, crt_reco_templa_raw))
        return round(crt_reco_templa_clamped, 4)

    def validate_template_canvas_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TemplateCanvas rest_controller invariants and render_ms bounds [7.0, 78.0]."""
        crt_reco_templa_issues: List[str] = []
        if not self.template_canvas_id:
            crt_reco_templa_issues.append("CRT-reco-05: missing template_canvas_id")
        if self.render_ms_reco < 7.0 or self.render_ms_reco > 78.0:
            crt_reco_templa_issues.append(f"CRT-reco-05: render_ms={self.render_ms_reco} outside [7.0, 78.0]")
        if self.certificates_reco_stage not in CRT_REST_CONTROLLER_STATES:
            crt_reco_templa_issues.append(f"CRT-reco-05: invalid stage {self.certificates_reco_stage}")
        return len(crt_reco_templa_issues) == 0, crt_reco_templa_issues


class CertificatesRestControllerTemplateCanvasProcessor:
    """REST API Endpoint Controller processor for TemplateCanvas within Certificates (CRT)."""

    CRT_TEMPLATE_CANVAS_LIMIT = 78
    CRT_TEMPLATE_CANVAS_FACTOR = 1.25

    def __init__(self):
        self._crt_reco_templa_registry: Dict[str, CertificatesRestControllerTemplateCanvasRecord] = {}
        self._crt_reco_templa_audit: List[str] = []

    def upsert_template_canvas_reco(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesRestControllerTemplateCanvasRecord:
        """Create or update TemplateCanvas record with render_ms in rest_controller."""
        crt_reco_templa_rec = CertificatesRestControllerTemplateCanvasRecord(
            template_canvas_id=rec_id,
            certificates_reco_stage=stage,
            render_ms_reco=float(value),
        )
        self._crt_reco_templa_registry[rec_id] = crt_reco_templa_rec
        self._crt_reco_templa_audit.append(f"CRT:reco:TemplateCanvas:{rec_id}={value:.2f}")
        return crt_reco_templa_rec

    def audit_template_canvas_drift(self, crt_reco_templa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TemplateCanvas threshold drift and integrity digest."""
        crt_reco_templa_breaches = [x for x in crt_reco_templa_obs if x < 7.0 or x > 78.0]
        crt_reco_templa_digest_src = f"CRT:reco:TemplateCanvas:{len(crt_reco_templa_obs)}:{len(crt_reco_templa_breaches)}"
        crt_reco_templa_digest = hashlib.sha256(crt_reco_templa_digest_src.encode("utf-8")).hexdigest()[:16]
        crt_reco_templa_ratio = round(len(crt_reco_templa_breaches) / float(len(crt_reco_templa_obs)), 4) if crt_reco_templa_obs else 0.0
        return {
            "entity": "TemplateCanvas",
            "total": len(crt_reco_templa_obs),
            "breaches": len(crt_reco_templa_breaches),
            "breach_ratio": crt_reco_templa_ratio,
            "digest": crt_reco_templa_digest,
        }

    def filter_template_canvas_above_reco(self, min_render_ms: float = 21.0) -> List[CertificatesRestControllerTemplateCanvasRecord]:
        """Return TemplateCanvas records in rest_controller where render_ms_reco >= threshold."""
        return [r for r in self._crt_reco_templa_registry.values() if r.render_ms_reco >= min_render_ms]

    def export_template_canvas_snapshot_reco(self) -> str:
        """Serialize TemplateCanvas rest_controller registry state as JSON snapshot."""
        crt_reco_templa_rows = [
            {
                "id": r.template_canvas_id,
                "stage": r.certificates_reco_stage,
                "render_ms": r.render_ms_reco,
                "score": r.compute_template_canvas_score_reco(),
            }
            for r in self._crt_reco_templa_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "rest_controller", "entity": "TemplateCanvas", "rows": crt_reco_templa_rows}, indent=2)

@dataclass
class CertificatesRestControllerRevokeNoticeRecord:
    """REST API Endpoint Controller record for RevokeNotice in Certificates (CRT)."""
    revoke_notice_id: str
    certificates_reco_stage: str = "RENDERED"
    dpi_scale_reco: float = 18.4
    crt_reco_revoke_tags: List[str] = field(default_factory=lambda: ["CRT", "reco", "revoke_notice"])
    crt_reco_revoke_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_revoke_notice_score_reco(self, weight: float = 1.42) -> float:
        """Evaluate reco weighted dpi_scale score for RevokeNotice."""
        crt_reco_revoke_raw = (self.dpi_scale_reco * weight) + 0.4
        crt_reco_revoke_clamped = max(18.0, min(107.0, crt_reco_revoke_raw))
        return round(crt_reco_revoke_clamped, 4)

    def validate_revoke_notice_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RevokeNotice rest_controller invariants and dpi_scale bounds [18.0, 107.0]."""
        crt_reco_revoke_issues: List[str] = []
        if not self.revoke_notice_id:
            crt_reco_revoke_issues.append("CRT-reco-06: missing revoke_notice_id")
        if self.dpi_scale_reco < 18.0 or self.dpi_scale_reco > 107.0:
            crt_reco_revoke_issues.append(f"CRT-reco-06: dpi_scale={self.dpi_scale_reco} outside [18.0, 107.0]")
        if self.certificates_reco_stage not in CRT_REST_CONTROLLER_STATES:
            crt_reco_revoke_issues.append(f"CRT-reco-06: invalid stage {self.certificates_reco_stage}")
        return len(crt_reco_revoke_issues) == 0, crt_reco_revoke_issues


class CertificatesRestControllerRevokeNoticeProcessor:
    """REST API Endpoint Controller processor for RevokeNotice within Certificates (CRT)."""

    CRT_REVOKE_NOTICE_LIMIT = 107
    CRT_REVOKE_NOTICE_FACTOR = 1.42

    def __init__(self):
        self._crt_reco_revoke_registry: Dict[str, CertificatesRestControllerRevokeNoticeRecord] = {}
        self._crt_reco_revoke_audit: List[str] = []

    def upsert_revoke_notice_reco(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesRestControllerRevokeNoticeRecord:
        """Create or update RevokeNotice record with dpi_scale in rest_controller."""
        crt_reco_revoke_rec = CertificatesRestControllerRevokeNoticeRecord(
            revoke_notice_id=rec_id,
            certificates_reco_stage=stage,
            dpi_scale_reco=float(value),
        )
        self._crt_reco_revoke_registry[rec_id] = crt_reco_revoke_rec
        self._crt_reco_revoke_audit.append(f"CRT:reco:RevokeNotice:{rec_id}={value:.2f}")
        return crt_reco_revoke_rec

    def entropy_revoke_notice_buckets(self, crt_reco_revoke_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RevokeNotice."""
        if not crt_reco_revoke_points:
            return {"entity": "RevokeNotice", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        crt_reco_revoke_lo, crt_reco_revoke_hi = min(crt_reco_revoke_points), max(crt_reco_revoke_points)
        crt_reco_revoke_span = (crt_reco_revoke_hi - crt_reco_revoke_lo) or 1.0
        crt_reco_revoke_hist = [0] * bins
        for crt_reco_revoke_p in crt_reco_revoke_points:
            crt_reco_revoke_bi = min(bins - 1, int(((crt_reco_revoke_p - crt_reco_revoke_lo) / crt_reco_revoke_span) * bins))
            crt_reco_revoke_hist[crt_reco_revoke_bi] += 1
        crt_reco_revoke_tot = float(len(crt_reco_revoke_points))
        crt_reco_revoke_ent = -sum((c / crt_reco_revoke_tot) * math.log2(c / crt_reco_revoke_tot) for c in crt_reco_revoke_hist if c > 0)
        return {
            "entity": "RevokeNotice",
            "bins": crt_reco_revoke_hist,
            "entropy": round(crt_reco_revoke_ent, 4),
        }

    def filter_revoke_notice_above_reco(self, min_dpi_scale: float = 35.5) -> List[CertificatesRestControllerRevokeNoticeRecord]:
        """Return RevokeNotice records in rest_controller where dpi_scale_reco >= threshold."""
        return [r for r in self._crt_reco_revoke_registry.values() if r.dpi_scale_reco >= min_dpi_scale]

    def export_revoke_notice_snapshot_reco(self) -> str:
        """Serialize RevokeNotice rest_controller registry state as JSON snapshot."""
        crt_reco_revoke_rows = [
            {
                "id": r.revoke_notice_id,
                "stage": r.certificates_reco_stage,
                "dpi_scale": r.dpi_scale_reco,
                "score": r.compute_revoke_notice_score_reco(),
            }
            for r in self._crt_reco_revoke_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "rest_controller", "entity": "RevokeNotice", "rows": crt_reco_revoke_rows}, indent=2)
