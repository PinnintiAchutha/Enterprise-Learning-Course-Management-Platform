"""Enterprise LMS Certificates: Performance Telemetry Collector.

Domain Code: CRT | Module: certificates.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for VectorDiploma, SealSignature, and VerifySlug.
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

CRT_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
CRT_TELEMETRY_COLLECTOR_SEED = 233
CRT_TELEMETRY_COLLECTOR_STATES = ('QUEUED', 'RENDERED', 'ISSUED', 'REVOKED')
CRT_TELEMETRY_COLLECTOR_METRICS = ('render_ms', 'dpi_scale', 'verify_hits', 'seal_strength')


@dataclass
class CertificatesTelemetryCollectorDescriptor:
    """Typed descriptor for Certificates VectorDiploma (CRT)."""
    certificates_uid: str = field(default_factory=lambda: f"CRT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "VectorDiploma"
    lifecycle_state: str = "QUEUED"
    render_ms: float = 0.58
    dpi_scale: float = 2.15
    verify_hits: float = 63.0
    seal_strength: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["certificates", "crt", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crt(self) -> str:
        """Generate deterministic SHA-256 signature for VectorDiploma."""
        raw_str = f"{self.certificates_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.render_ms:.4f}|crt_telemetry_collector_233"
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

class CertificatesTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Certificates (CRT)."""

    def __init__(self, window_limit: int = 433):
        self.window_limit = window_limit
        self._certificates_samples: Dict[str, List[float]] = defaultdict(list)
        self._certificates_counters: Dict[str, int] = defaultdict(int)

    def record_vector_diploma_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._certificates_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._certificates_counters[operation] += 1

    def percentiles_seal_signature(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for SealSignature."""
        vals = sorted(self._certificates_samples.get(operation, []))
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
class CertificatesTelemetryCollectorVectorDiplomaRecord:
    """Performance Telemetry Collector record for VectorDiploma in Certificates (CRT)."""
    vector_diploma_id: str
    certificates_teco_stage: str = "QUEUED"
    render_ms_teco: float = 13.1
    crt_teco_vector_tags: List[str] = field(default_factory=lambda: ["CRT", "teco", "vector_diploma"])
    crt_teco_vector_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vector_diploma_score_teco(self, weight: float = 1.63) -> float:
        """Evaluate teco weighted render_ms score for VectorDiploma."""
        crt_teco_vector_raw = (self.render_ms_teco * weight) + 4.1
        crt_teco_vector_clamped = max(9.0, min(133.0, crt_teco_vector_raw))
        return round(crt_teco_vector_clamped, 4)

    def validate_vector_diploma_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify VectorDiploma telemetry_collector invariants and render_ms bounds [9.0, 133.0]."""
        crt_teco_vector_issues: List[str] = []
        if not self.vector_diploma_id:
            crt_teco_vector_issues.append("CRT-teco-01: missing vector_diploma_id")
        if self.render_ms_teco < 9.0 or self.render_ms_teco > 133.0:
            crt_teco_vector_issues.append(f"CRT-teco-01: render_ms={self.render_ms_teco} outside [9.0, 133.0]")
        if self.certificates_teco_stage not in CRT_TELEMETRY_COLLECTOR_STATES:
            crt_teco_vector_issues.append(f"CRT-teco-01: invalid stage {self.certificates_teco_stage}")
        return len(crt_teco_vector_issues) == 0, crt_teco_vector_issues


class CertificatesTelemetryCollectorVectorDiplomaProcessor:
    """Performance Telemetry Collector processor for VectorDiploma within Certificates (CRT)."""

    CRT_VECTOR_DIPLOMA_LIMIT = 133
    CRT_VECTOR_DIPLOMA_FACTOR = 1.63

    def __init__(self):
        self._crt_teco_vector_registry: Dict[str, CertificatesTelemetryCollectorVectorDiplomaRecord] = {}
        self._crt_teco_vector_audit: List[str] = []

    def upsert_vector_diploma_teco(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesTelemetryCollectorVectorDiplomaRecord:
        """Create or update VectorDiploma record with render_ms in telemetry_collector."""
        crt_teco_vector_rec = CertificatesTelemetryCollectorVectorDiplomaRecord(
            vector_diploma_id=rec_id,
            certificates_teco_stage=stage,
            render_ms_teco=float(value),
        )
        self._crt_teco_vector_registry[rec_id] = crt_teco_vector_rec
        self._crt_teco_vector_audit.append(f"CRT:teco:VectorDiploma:{rec_id}={value:.2f}")
        return crt_teco_vector_rec

    def quantiles_vector_diploma_band(self, crt_teco_vector_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VectorDiploma render_ms."""
        if not crt_teco_vector_values:
            return {"entity": "VectorDiploma", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crt_teco_vector_sorted = sorted(round(v * self.CRT_VECTOR_DIPLOMA_FACTOR + 4.1, 4) for v in crt_teco_vector_values)
        crt_teco_vector_k = len(crt_teco_vector_sorted) - 1
        crt_teco_vector_p25 = crt_teco_vector_sorted[int(0.25 * crt_teco_vector_k)]
        crt_teco_vector_p50 = crt_teco_vector_sorted[int(0.50 * crt_teco_vector_k)]
        crt_teco_vector_p90 = crt_teco_vector_sorted[int(0.90 * crt_teco_vector_k)]
        return {
            "entity": "VectorDiploma",
            "metric": "render_ms",
            "p25": crt_teco_vector_p25,
            "p50": crt_teco_vector_p50,
            "p90": crt_teco_vector_p90,
        }

    def filter_vector_diploma_above_teco(self, min_render_ms: float = 9.0) -> List[CertificatesTelemetryCollectorVectorDiplomaRecord]:
        """Return VectorDiploma records in telemetry_collector where render_ms_teco >= threshold."""
        return [r for r in self._crt_teco_vector_registry.values() if r.render_ms_teco >= min_render_ms]

    def export_vector_diploma_snapshot_teco(self) -> str:
        """Serialize VectorDiploma telemetry_collector registry state as JSON snapshot."""
        crt_teco_vector_rows = [
            {
                "id": r.vector_diploma_id,
                "stage": r.certificates_teco_stage,
                "render_ms": r.render_ms_teco,
                "score": r.compute_vector_diploma_score_teco(),
            }
            for r in self._crt_teco_vector_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "telemetry_collector", "entity": "VectorDiploma", "rows": crt_teco_vector_rows}, indent=2)

@dataclass
class CertificatesTelemetryCollectorSealSignatureRecord:
    """Performance Telemetry Collector record for SealSignature in Certificates (CRT)."""
    seal_signature_id: str
    certificates_teco_stage: str = "RENDERED"
    dpi_scale_teco: float = 23.9
    crt_teco_seal_s_tags: List[str] = field(default_factory=lambda: ["CRT", "teco", "seal_signature"])
    crt_teco_seal_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seal_signature_score_teco(self, weight: float = 1.8) -> float:
        """Evaluate teco weighted dpi_scale score for SealSignature."""
        crt_teco_seal_s_raw = (self.dpi_scale_teco * weight) + 3.9
        crt_teco_seal_s_clamped = max(20.0, min(162.0, crt_teco_seal_s_raw))
        return round(crt_teco_seal_s_clamped, 4)

    def validate_seal_signature_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SealSignature telemetry_collector invariants and dpi_scale bounds [20.0, 162.0]."""
        crt_teco_seal_s_issues: List[str] = []
        if not self.seal_signature_id:
            crt_teco_seal_s_issues.append("CRT-teco-02: missing seal_signature_id")
        if self.dpi_scale_teco < 20.0 or self.dpi_scale_teco > 162.0:
            crt_teco_seal_s_issues.append(f"CRT-teco-02: dpi_scale={self.dpi_scale_teco} outside [20.0, 162.0]")
        if self.certificates_teco_stage not in CRT_TELEMETRY_COLLECTOR_STATES:
            crt_teco_seal_s_issues.append(f"CRT-teco-02: invalid stage {self.certificates_teco_stage}")
        return len(crt_teco_seal_s_issues) == 0, crt_teco_seal_s_issues


class CertificatesTelemetryCollectorSealSignatureProcessor:
    """Performance Telemetry Collector processor for SealSignature within Certificates (CRT)."""

    CRT_SEAL_SIGNATURE_LIMIT = 162
    CRT_SEAL_SIGNATURE_FACTOR = 1.8

    def __init__(self):
        self._crt_teco_seal_s_registry: Dict[str, CertificatesTelemetryCollectorSealSignatureRecord] = {}
        self._crt_teco_seal_s_audit: List[str] = []

    def upsert_seal_signature_teco(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesTelemetryCollectorSealSignatureRecord:
        """Create or update SealSignature record with dpi_scale in telemetry_collector."""
        crt_teco_seal_s_rec = CertificatesTelemetryCollectorSealSignatureRecord(
            seal_signature_id=rec_id,
            certificates_teco_stage=stage,
            dpi_scale_teco=float(value),
        )
        self._crt_teco_seal_s_registry[rec_id] = crt_teco_seal_s_rec
        self._crt_teco_seal_s_audit.append(f"CRT:teco:SealSignature:{rec_id}={value:.2f}")
        return crt_teco_seal_s_rec

    def audit_seal_signature_drift(self, crt_teco_seal_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SealSignature threshold drift and integrity digest."""
        crt_teco_seal_s_breaches = [x for x in crt_teco_seal_s_obs if x < 20.0 or x > 162.0]
        crt_teco_seal_s_digest_src = f"CRT:teco:SealSignature:{len(crt_teco_seal_s_obs)}:{len(crt_teco_seal_s_breaches)}"
        crt_teco_seal_s_digest = hashlib.sha256(crt_teco_seal_s_digest_src.encode("utf-8")).hexdigest()[:16]
        crt_teco_seal_s_ratio = round(len(crt_teco_seal_s_breaches) / float(len(crt_teco_seal_s_obs)), 4) if crt_teco_seal_s_obs else 0.0
        return {
            "entity": "SealSignature",
            "total": len(crt_teco_seal_s_obs),
            "breaches": len(crt_teco_seal_s_breaches),
            "breach_ratio": crt_teco_seal_s_ratio,
            "digest": crt_teco_seal_s_digest,
        }

    def filter_seal_signature_above_teco(self, min_dpi_scale: float = 23.5) -> List[CertificatesTelemetryCollectorSealSignatureRecord]:
        """Return SealSignature records in telemetry_collector where dpi_scale_teco >= threshold."""
        return [r for r in self._crt_teco_seal_s_registry.values() if r.dpi_scale_teco >= min_dpi_scale]

    def export_seal_signature_snapshot_teco(self) -> str:
        """Serialize SealSignature telemetry_collector registry state as JSON snapshot."""
        crt_teco_seal_s_rows = [
            {
                "id": r.seal_signature_id,
                "stage": r.certificates_teco_stage,
                "dpi_scale": r.dpi_scale_teco,
                "score": r.compute_seal_signature_score_teco(),
            }
            for r in self._crt_teco_seal_s_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "telemetry_collector", "entity": "SealSignature", "rows": crt_teco_seal_s_rows}, indent=2)

@dataclass
class CertificatesTelemetryCollectorVerifySlugRecord:
    """Performance Telemetry Collector record for VerifySlug in Certificates (CRT)."""
    verify_slug_id: str
    certificates_teco_stage: str = "ISSUED"
    verify_hits_teco: float = 9.7
    crt_teco_verify_tags: List[str] = field(default_factory=lambda: ["CRT", "teco", "verify_slug"])
    crt_teco_verify_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verify_slug_score_teco(self, weight: float = 1.12) -> float:
        """Evaluate teco weighted verify_hits score for VerifySlug."""
        crt_teco_verify_raw = (self.verify_hits_teco * weight) + 3.7
        crt_teco_verify_clamped = max(6.0, min(191.0, crt_teco_verify_raw))
        return round(crt_teco_verify_clamped, 4)

    def validate_verify_slug_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify VerifySlug telemetry_collector invariants and verify_hits bounds [6.0, 191.0]."""
        crt_teco_verify_issues: List[str] = []
        if not self.verify_slug_id:
            crt_teco_verify_issues.append("CRT-teco-03: missing verify_slug_id")
        if self.verify_hits_teco < 6.0 or self.verify_hits_teco > 191.0:
            crt_teco_verify_issues.append(f"CRT-teco-03: verify_hits={self.verify_hits_teco} outside [6.0, 191.0]")
        if self.certificates_teco_stage not in CRT_TELEMETRY_COLLECTOR_STATES:
            crt_teco_verify_issues.append(f"CRT-teco-03: invalid stage {self.certificates_teco_stage}")
        return len(crt_teco_verify_issues) == 0, crt_teco_verify_issues


class CertificatesTelemetryCollectorVerifySlugProcessor:
    """Performance Telemetry Collector processor for VerifySlug within Certificates (CRT)."""

    CRT_VERIFY_SLUG_LIMIT = 191
    CRT_VERIFY_SLUG_FACTOR = 1.12

    def __init__(self):
        self._crt_teco_verify_registry: Dict[str, CertificatesTelemetryCollectorVerifySlugRecord] = {}
        self._crt_teco_verify_audit: List[str] = []

    def upsert_verify_slug_teco(self, rec_id: str, value: float, stage: str = "ISSUED") -> CertificatesTelemetryCollectorVerifySlugRecord:
        """Create or update VerifySlug record with verify_hits in telemetry_collector."""
        crt_teco_verify_rec = CertificatesTelemetryCollectorVerifySlugRecord(
            verify_slug_id=rec_id,
            certificates_teco_stage=stage,
            verify_hits_teco=float(value),
        )
        self._crt_teco_verify_registry[rec_id] = crt_teco_verify_rec
        self._crt_teco_verify_audit.append(f"CRT:teco:VerifySlug:{rec_id}={value:.2f}")
        return crt_teco_verify_rec

    def entropy_verify_slug_buckets(self, crt_teco_verify_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for VerifySlug."""
        if not crt_teco_verify_points:
            return {"entity": "VerifySlug", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        crt_teco_verify_lo, crt_teco_verify_hi = min(crt_teco_verify_points), max(crt_teco_verify_points)
        crt_teco_verify_span = (crt_teco_verify_hi - crt_teco_verify_lo) or 1.0
        crt_teco_verify_hist = [0] * bins
        for crt_teco_verify_p in crt_teco_verify_points:
            crt_teco_verify_bi = min(bins - 1, int(((crt_teco_verify_p - crt_teco_verify_lo) / crt_teco_verify_span) * bins))
            crt_teco_verify_hist[crt_teco_verify_bi] += 1
        crt_teco_verify_tot = float(len(crt_teco_verify_points))
        crt_teco_verify_ent = -sum((c / crt_teco_verify_tot) * math.log2(c / crt_teco_verify_tot) for c in crt_teco_verify_hist if c > 0)
        return {
            "entity": "VerifySlug",
            "bins": crt_teco_verify_hist,
            "entropy": round(crt_teco_verify_ent, 4),
        }

    def filter_verify_slug_above_teco(self, min_verify_hits: float = 13.0) -> List[CertificatesTelemetryCollectorVerifySlugRecord]:
        """Return VerifySlug records in telemetry_collector where verify_hits_teco >= threshold."""
        return [r for r in self._crt_teco_verify_registry.values() if r.verify_hits_teco >= min_verify_hits]

    def export_verify_slug_snapshot_teco(self) -> str:
        """Serialize VerifySlug telemetry_collector registry state as JSON snapshot."""
        crt_teco_verify_rows = [
            {
                "id": r.verify_slug_id,
                "stage": r.certificates_teco_stage,
                "verify_hits": r.verify_hits_teco,
                "score": r.compute_verify_slug_score_teco(),
            }
            for r in self._crt_teco_verify_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "telemetry_collector", "entity": "VerifySlug", "rows": crt_teco_verify_rows}, indent=2)

@dataclass
class CertificatesTelemetryCollectorIssuerClaimRecord:
    """Performance Telemetry Collector record for IssuerClaim in Certificates (CRT)."""
    issuer_claim_id: str
    certificates_teco_stage: str = "REVOKED"
    seal_strength_teco: float = 20.5
    crt_teco_issuer_tags: List[str] = field(default_factory=lambda: ["CRT", "teco", "issuer_claim"])
    crt_teco_issuer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_issuer_claim_score_teco(self, weight: float = 1.29) -> float:
        """Evaluate teco weighted seal_strength score for IssuerClaim."""
        crt_teco_issuer_raw = (self.seal_strength_teco * weight) + 3.5
        crt_teco_issuer_clamped = max(17.0, min(70.0, crt_teco_issuer_raw))
        return round(crt_teco_issuer_clamped, 4)

    def validate_issuer_claim_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify IssuerClaim telemetry_collector invariants and seal_strength bounds [17.0, 70.0]."""
        crt_teco_issuer_issues: List[str] = []
        if not self.issuer_claim_id:
            crt_teco_issuer_issues.append("CRT-teco-04: missing issuer_claim_id")
        if self.seal_strength_teco < 17.0 or self.seal_strength_teco > 70.0:
            crt_teco_issuer_issues.append(f"CRT-teco-04: seal_strength={self.seal_strength_teco} outside [17.0, 70.0]")
        if self.certificates_teco_stage not in CRT_TELEMETRY_COLLECTOR_STATES:
            crt_teco_issuer_issues.append(f"CRT-teco-04: invalid stage {self.certificates_teco_stage}")
        return len(crt_teco_issuer_issues) == 0, crt_teco_issuer_issues


class CertificatesTelemetryCollectorIssuerClaimProcessor:
    """Performance Telemetry Collector processor for IssuerClaim within Certificates (CRT)."""

    CRT_ISSUER_CLAIM_LIMIT = 70
    CRT_ISSUER_CLAIM_FACTOR = 1.29

    def __init__(self):
        self._crt_teco_issuer_registry: Dict[str, CertificatesTelemetryCollectorIssuerClaimRecord] = {}
        self._crt_teco_issuer_audit: List[str] = []

    def upsert_issuer_claim_teco(self, rec_id: str, value: float, stage: str = "REVOKED") -> CertificatesTelemetryCollectorIssuerClaimRecord:
        """Create or update IssuerClaim record with seal_strength in telemetry_collector."""
        crt_teco_issuer_rec = CertificatesTelemetryCollectorIssuerClaimRecord(
            issuer_claim_id=rec_id,
            certificates_teco_stage=stage,
            seal_strength_teco=float(value),
        )
        self._crt_teco_issuer_registry[rec_id] = crt_teco_issuer_rec
        self._crt_teco_issuer_audit.append(f"CRT:teco:IssuerClaim:{rec_id}={value:.2f}")
        return crt_teco_issuer_rec

    def evaluate_issuer_claim_cohort(self, crt_teco_issuer_samples: List[float]) -> Dict[str, Any]:
        """Compute IssuerClaim cohort dispersion and z-score outlier count."""
        if not crt_teco_issuer_samples:
            return {"entity": "IssuerClaim", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        crt_teco_issuer_scaled = [round((v * self.CRT_ISSUER_CLAIM_FACTOR) + 3.5, 4) for v in crt_teco_issuer_samples]
        crt_teco_issuer_n = len(crt_teco_issuer_scaled)
        crt_teco_issuer_mean = sum(crt_teco_issuer_scaled) / float(crt_teco_issuer_n)
        crt_teco_issuer_var = sum((x - crt_teco_issuer_mean) ** 2 for x in crt_teco_issuer_scaled) / float(crt_teco_issuer_n)
        crt_teco_issuer_std = math.sqrt(crt_teco_issuer_var) or 1e-6
        crt_teco_issuer_outliers = sum(1 for x in crt_teco_issuer_scaled if abs(x - crt_teco_issuer_mean) > 2.0 * crt_teco_issuer_std)
        return {
            "entity": "IssuerClaim",
            "metric": "seal_strength",
            "count": crt_teco_issuer_n,
            "mean": round(crt_teco_issuer_mean, 4),
            "std_dev": round(crt_teco_issuer_std, 4),
            "outliers": crt_teco_issuer_outliers,
        }

    def filter_issuer_claim_above_teco(self, min_seal_strength: float = 27.5) -> List[CertificatesTelemetryCollectorIssuerClaimRecord]:
        """Return IssuerClaim records in telemetry_collector where seal_strength_teco >= threshold."""
        return [r for r in self._crt_teco_issuer_registry.values() if r.seal_strength_teco >= min_seal_strength]

    def export_issuer_claim_snapshot_teco(self) -> str:
        """Serialize IssuerClaim telemetry_collector registry state as JSON snapshot."""
        crt_teco_issuer_rows = [
            {
                "id": r.issuer_claim_id,
                "stage": r.certificates_teco_stage,
                "seal_strength": r.seal_strength_teco,
                "score": r.compute_issuer_claim_score_teco(),
            }
            for r in self._crt_teco_issuer_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "telemetry_collector", "entity": "IssuerClaim", "rows": crt_teco_issuer_rows}, indent=2)

@dataclass
class CertificatesTelemetryCollectorTemplateCanvasRecord:
    """Performance Telemetry Collector record for TemplateCanvas in Certificates (CRT)."""
    template_canvas_id: str
    certificates_teco_stage: str = "QUEUED"
    render_ms_teco: float = 6.3
    crt_teco_templa_tags: List[str] = field(default_factory=lambda: ["CRT", "teco", "template_canvas"])
    crt_teco_templa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_template_canvas_score_teco(self, weight: float = 1.46) -> float:
        """Evaluate teco weighted render_ms score for TemplateCanvas."""
        crt_teco_templa_raw = (self.render_ms_teco * weight) + 3.3
        crt_teco_templa_clamped = max(3.0, min(99.0, crt_teco_templa_raw))
        return round(crt_teco_templa_clamped, 4)

    def validate_template_canvas_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TemplateCanvas telemetry_collector invariants and render_ms bounds [3.0, 99.0]."""
        crt_teco_templa_issues: List[str] = []
        if not self.template_canvas_id:
            crt_teco_templa_issues.append("CRT-teco-05: missing template_canvas_id")
        if self.render_ms_teco < 3.0 or self.render_ms_teco > 99.0:
            crt_teco_templa_issues.append(f"CRT-teco-05: render_ms={self.render_ms_teco} outside [3.0, 99.0]")
        if self.certificates_teco_stage not in CRT_TELEMETRY_COLLECTOR_STATES:
            crt_teco_templa_issues.append(f"CRT-teco-05: invalid stage {self.certificates_teco_stage}")
        return len(crt_teco_templa_issues) == 0, crt_teco_templa_issues


class CertificatesTelemetryCollectorTemplateCanvasProcessor:
    """Performance Telemetry Collector processor for TemplateCanvas within Certificates (CRT)."""

    CRT_TEMPLATE_CANVAS_LIMIT = 99
    CRT_TEMPLATE_CANVAS_FACTOR = 1.46

    def __init__(self):
        self._crt_teco_templa_registry: Dict[str, CertificatesTelemetryCollectorTemplateCanvasRecord] = {}
        self._crt_teco_templa_audit: List[str] = []

    def upsert_template_canvas_teco(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesTelemetryCollectorTemplateCanvasRecord:
        """Create or update TemplateCanvas record with render_ms in telemetry_collector."""
        crt_teco_templa_rec = CertificatesTelemetryCollectorTemplateCanvasRecord(
            template_canvas_id=rec_id,
            certificates_teco_stage=stage,
            render_ms_teco=float(value),
        )
        self._crt_teco_templa_registry[rec_id] = crt_teco_templa_rec
        self._crt_teco_templa_audit.append(f"CRT:teco:TemplateCanvas:{rec_id}={value:.2f}")
        return crt_teco_templa_rec

    def smooth_template_canvas_series(self, crt_teco_templa_series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over TemplateCanvas render_ms time series."""
        if not crt_teco_templa_series:
            return {"entity": "TemplateCanvas", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        crt_teco_templa_ema = crt_teco_templa_series[0] * self.CRT_TEMPLATE_CANVAS_FACTOR
        crt_teco_templa_prev = crt_teco_templa_ema
        for crt_teco_templa_pt in crt_teco_templa_series[1:]:
            crt_teco_templa_prev = crt_teco_templa_ema
            crt_teco_templa_adj = (crt_teco_templa_pt * self.CRT_TEMPLATE_CANVAS_FACTOR) + 3.3
            crt_teco_templa_ema = (alpha * crt_teco_templa_adj) + ((1.0 - alpha) * crt_teco_templa_ema)
        return {
            "entity": "TemplateCanvas",
            "metric": "render_ms",
            "ema": round(crt_teco_templa_ema, 4),
            "slope": round(crt_teco_templa_ema - crt_teco_templa_prev, 4),
        }

    def filter_template_canvas_above_teco(self, min_render_ms: float = 17.0) -> List[CertificatesTelemetryCollectorTemplateCanvasRecord]:
        """Return TemplateCanvas records in telemetry_collector where render_ms_teco >= threshold."""
        return [r for r in self._crt_teco_templa_registry.values() if r.render_ms_teco >= min_render_ms]

    def export_template_canvas_snapshot_teco(self) -> str:
        """Serialize TemplateCanvas telemetry_collector registry state as JSON snapshot."""
        crt_teco_templa_rows = [
            {
                "id": r.template_canvas_id,
                "stage": r.certificates_teco_stage,
                "render_ms": r.render_ms_teco,
                "score": r.compute_template_canvas_score_teco(),
            }
            for r in self._crt_teco_templa_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "telemetry_collector", "entity": "TemplateCanvas", "rows": crt_teco_templa_rows}, indent=2)

@dataclass
class CertificatesTelemetryCollectorRevokeNoticeRecord:
    """Performance Telemetry Collector record for RevokeNotice in Certificates (CRT)."""
    revoke_notice_id: str
    certificates_teco_stage: str = "RENDERED"
    dpi_scale_teco: float = 17.1
    crt_teco_revoke_tags: List[str] = field(default_factory=lambda: ["CRT", "teco", "revoke_notice"])
    crt_teco_revoke_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_revoke_notice_score_teco(self, weight: float = 1.63) -> float:
        """Evaluate teco weighted dpi_scale score for RevokeNotice."""
        crt_teco_revoke_raw = (self.dpi_scale_teco * weight) + 3.1
        crt_teco_revoke_clamped = max(14.0, min(128.0, crt_teco_revoke_raw))
        return round(crt_teco_revoke_clamped, 4)

    def validate_revoke_notice_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RevokeNotice telemetry_collector invariants and dpi_scale bounds [14.0, 128.0]."""
        crt_teco_revoke_issues: List[str] = []
        if not self.revoke_notice_id:
            crt_teco_revoke_issues.append("CRT-teco-06: missing revoke_notice_id")
        if self.dpi_scale_teco < 14.0 or self.dpi_scale_teco > 128.0:
            crt_teco_revoke_issues.append(f"CRT-teco-06: dpi_scale={self.dpi_scale_teco} outside [14.0, 128.0]")
        if self.certificates_teco_stage not in CRT_TELEMETRY_COLLECTOR_STATES:
            crt_teco_revoke_issues.append(f"CRT-teco-06: invalid stage {self.certificates_teco_stage}")
        return len(crt_teco_revoke_issues) == 0, crt_teco_revoke_issues


class CertificatesTelemetryCollectorRevokeNoticeProcessor:
    """Performance Telemetry Collector processor for RevokeNotice within Certificates (CRT)."""

    CRT_REVOKE_NOTICE_LIMIT = 128
    CRT_REVOKE_NOTICE_FACTOR = 1.63

    def __init__(self):
        self._crt_teco_revoke_registry: Dict[str, CertificatesTelemetryCollectorRevokeNoticeRecord] = {}
        self._crt_teco_revoke_audit: List[str] = []

    def upsert_revoke_notice_teco(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesTelemetryCollectorRevokeNoticeRecord:
        """Create or update RevokeNotice record with dpi_scale in telemetry_collector."""
        crt_teco_revoke_rec = CertificatesTelemetryCollectorRevokeNoticeRecord(
            revoke_notice_id=rec_id,
            certificates_teco_stage=stage,
            dpi_scale_teco=float(value),
        )
        self._crt_teco_revoke_registry[rec_id] = crt_teco_revoke_rec
        self._crt_teco_revoke_audit.append(f"CRT:teco:RevokeNotice:{rec_id}={value:.2f}")
        return crt_teco_revoke_rec

    def quantiles_revoke_notice_band(self, crt_teco_revoke_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RevokeNotice dpi_scale."""
        if not crt_teco_revoke_values:
            return {"entity": "RevokeNotice", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crt_teco_revoke_sorted = sorted(round(v * self.CRT_REVOKE_NOTICE_FACTOR + 3.1, 4) for v in crt_teco_revoke_values)
        crt_teco_revoke_k = len(crt_teco_revoke_sorted) - 1
        crt_teco_revoke_p25 = crt_teco_revoke_sorted[int(0.25 * crt_teco_revoke_k)]
        crt_teco_revoke_p50 = crt_teco_revoke_sorted[int(0.50 * crt_teco_revoke_k)]
        crt_teco_revoke_p90 = crt_teco_revoke_sorted[int(0.90 * crt_teco_revoke_k)]
        return {
            "entity": "RevokeNotice",
            "metric": "dpi_scale",
            "p25": crt_teco_revoke_p25,
            "p50": crt_teco_revoke_p50,
            "p90": crt_teco_revoke_p90,
        }

    def filter_revoke_notice_above_teco(self, min_dpi_scale: float = 31.5) -> List[CertificatesTelemetryCollectorRevokeNoticeRecord]:
        """Return RevokeNotice records in telemetry_collector where dpi_scale_teco >= threshold."""
        return [r for r in self._crt_teco_revoke_registry.values() if r.dpi_scale_teco >= min_dpi_scale]

    def export_revoke_notice_snapshot_teco(self) -> str:
        """Serialize RevokeNotice telemetry_collector registry state as JSON snapshot."""
        crt_teco_revoke_rows = [
            {
                "id": r.revoke_notice_id,
                "stage": r.certificates_teco_stage,
                "dpi_scale": r.dpi_scale_teco,
                "score": r.compute_revoke_notice_score_teco(),
            }
            for r in self._crt_teco_revoke_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "telemetry_collector", "entity": "RevokeNotice", "rows": crt_teco_revoke_rows}, indent=2)
