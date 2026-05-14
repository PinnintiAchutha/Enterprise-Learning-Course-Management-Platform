"""Enterprise LMS Certificates: Domain Event Bus Subscriber.

Domain Code: CRT | Module: certificates.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for VectorDiploma, SealSignature, and VerifySlug.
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

CRT_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
CRT_EVENT_BUS_SUBSCRIBER_SEED = 170
CRT_EVENT_BUS_SUBSCRIBER_STATES = ('QUEUED', 'RENDERED', 'ISSUED', 'REVOKED')
CRT_EVENT_BUS_SUBSCRIBER_METRICS = ('render_ms', 'dpi_scale', 'verify_hits', 'seal_strength')


@dataclass
class CertificatesEventBusSubscriberDescriptor:
    """Typed descriptor for Certificates VectorDiploma (CRT)."""
    certificates_uid: str = field(default_factory=lambda: f"CRT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "VectorDiploma"
    lifecycle_state: str = "QUEUED"
    render_ms: float = 0.45
    dpi_scale: float = 2.0
    verify_hits: float = 90.0
    seal_strength: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["certificates", "crt", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crt(self) -> str:
        """Generate deterministic SHA-256 signature for VectorDiploma."""
        raw_str = f"{self.certificates_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.render_ms:.4f}|crt_event_bus_subscriber_170"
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

class CertificatesEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Certificates (CRT)."""

    def __init__(self, capacity: int = 270):
        self.capacity = capacity
        self._certificates_event_bus_subscriber_items: Dict[str, CertificatesEventBusSubscriberDescriptor] = {}
        self._certificates_event_bus_subscriber_events: List[str] = []

    def register_vector_diploma_crt(self, item: CertificatesEventBusSubscriberDescriptor) -> CertificatesEventBusSubscriberDescriptor:
        """Register VectorDiploma descriptor inside Certificates event_bus_subscriber."""
        uid = item.certificates_uid
        self._certificates_event_bus_subscriber_items[uid] = item
        self._certificates_event_bus_subscriber_events.append(f"CRT:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_seal_signature_crt(self) -> Dict[str, Any]:
        """Summarize render_ms and dpi_scale across registered SealSignature records."""
        items = list(self._certificates_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "certificates", "archetype": "event_bus_subscriber", "count": 0, "render_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "render_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "dpi_scale", 0.0) for it in items) / len(items)
        return {
            "domain": "certificates",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "render_ms_avg": round(avg_m0, 4),
            "dpi_scale_avg": round(avg_m1, 4),
        }

@dataclass
class CertificatesEventBusSubscriberVectorDiplomaRecord:
    """Domain Event Bus Subscriber record for VectorDiploma in Certificates (CRT)."""
    vector_diploma_id: str
    certificates_evbusu_stage: str = "QUEUED"
    render_ms_evbusu: float = 25.0
    crt_evbusu_vector_tags: List[str] = field(default_factory=lambda: ["CRT", "evbusu", "vector_diploma"])
    crt_evbusu_vector_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vector_diploma_score_evbusu(self, weight: float = 1.0) -> float:
        """Evaluate evbusu weighted render_ms score for VectorDiploma."""
        crt_evbusu_vector_raw = (self.render_ms_evbusu * weight) + 4.0
        crt_evbusu_vector_clamped = max(21.0, min(70.0, crt_evbusu_vector_raw))
        return round(crt_evbusu_vector_clamped, 4)

    def validate_vector_diploma_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify VectorDiploma event_bus_subscriber invariants and render_ms bounds [21.0, 70.0]."""
        crt_evbusu_vector_issues: List[str] = []
        if not self.vector_diploma_id:
            crt_evbusu_vector_issues.append("CRT-evbusu-01: missing vector_diploma_id")
        if self.render_ms_evbusu < 21.0 or self.render_ms_evbusu > 70.0:
            crt_evbusu_vector_issues.append(f"CRT-evbusu-01: render_ms={self.render_ms_evbusu} outside [21.0, 70.0]")
        if self.certificates_evbusu_stage not in CRT_EVENT_BUS_SUBSCRIBER_STATES:
            crt_evbusu_vector_issues.append(f"CRT-evbusu-01: invalid stage {self.certificates_evbusu_stage}")
        return len(crt_evbusu_vector_issues) == 0, crt_evbusu_vector_issues


class CertificatesEventBusSubscriberVectorDiplomaProcessor:
    """Domain Event Bus Subscriber processor for VectorDiploma within Certificates (CRT)."""

    CRT_VECTOR_DIPLOMA_LIMIT = 70
    CRT_VECTOR_DIPLOMA_FACTOR = 1.0

    def __init__(self):
        self._crt_evbusu_vector_registry: Dict[str, CertificatesEventBusSubscriberVectorDiplomaRecord] = {}
        self._crt_evbusu_vector_audit: List[str] = []

    def upsert_vector_diploma_evbusu(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesEventBusSubscriberVectorDiplomaRecord:
        """Create or update VectorDiploma record with render_ms in event_bus_subscriber."""
        crt_evbusu_vector_rec = CertificatesEventBusSubscriberVectorDiplomaRecord(
            vector_diploma_id=rec_id,
            certificates_evbusu_stage=stage,
            render_ms_evbusu=float(value),
        )
        self._crt_evbusu_vector_registry[rec_id] = crt_evbusu_vector_rec
        self._crt_evbusu_vector_audit.append(f"CRT:evbusu:VectorDiploma:{rec_id}={value:.2f}")
        return crt_evbusu_vector_rec

    def audit_vector_diploma_drift(self, crt_evbusu_vector_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VectorDiploma threshold drift and integrity digest."""
        crt_evbusu_vector_breaches = [x for x in crt_evbusu_vector_obs if x < 21.0 or x > 70.0]
        crt_evbusu_vector_digest_src = f"CRT:evbusu:VectorDiploma:{len(crt_evbusu_vector_obs)}:{len(crt_evbusu_vector_breaches)}"
        crt_evbusu_vector_digest = hashlib.sha256(crt_evbusu_vector_digest_src.encode("utf-8")).hexdigest()[:16]
        crt_evbusu_vector_ratio = round(len(crt_evbusu_vector_breaches) / float(len(crt_evbusu_vector_obs)), 4) if crt_evbusu_vector_obs else 0.0
        return {
            "entity": "VectorDiploma",
            "total": len(crt_evbusu_vector_obs),
            "breaches": len(crt_evbusu_vector_breaches),
            "breach_ratio": crt_evbusu_vector_ratio,
            "digest": crt_evbusu_vector_digest,
        }

    def filter_vector_diploma_above_evbusu(self, min_render_ms: float = 21.0) -> List[CertificatesEventBusSubscriberVectorDiplomaRecord]:
        """Return VectorDiploma records in event_bus_subscriber where render_ms_evbusu >= threshold."""
        return [r for r in self._crt_evbusu_vector_registry.values() if r.render_ms_evbusu >= min_render_ms]

    def export_vector_diploma_snapshot_evbusu(self) -> str:
        """Serialize VectorDiploma event_bus_subscriber registry state as JSON snapshot."""
        crt_evbusu_vector_rows = [
            {
                "id": r.vector_diploma_id,
                "stage": r.certificates_evbusu_stage,
                "render_ms": r.render_ms_evbusu,
                "score": r.compute_vector_diploma_score_evbusu(),
            }
            for r in self._crt_evbusu_vector_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "event_bus_subscriber", "entity": "VectorDiploma", "rows": crt_evbusu_vector_rows}, indent=2)

@dataclass
class CertificatesEventBusSubscriberSealSignatureRecord:
    """Domain Event Bus Subscriber record for SealSignature in Certificates (CRT)."""
    seal_signature_id: str
    certificates_evbusu_stage: str = "RENDERED"
    dpi_scale_evbusu: float = 9.2
    crt_evbusu_seal_s_tags: List[str] = field(default_factory=lambda: ["CRT", "evbusu", "seal_signature"])
    crt_evbusu_seal_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seal_signature_score_evbusu(self, weight: float = 1.17) -> float:
        """Evaluate evbusu weighted dpi_scale score for SealSignature."""
        crt_evbusu_seal_s_raw = (self.dpi_scale_evbusu * weight) + 2.2
        crt_evbusu_seal_s_clamped = max(7.0, min(99.0, crt_evbusu_seal_s_raw))
        return round(crt_evbusu_seal_s_clamped, 4)

    def validate_seal_signature_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SealSignature event_bus_subscriber invariants and dpi_scale bounds [7.0, 99.0]."""
        crt_evbusu_seal_s_issues: List[str] = []
        if not self.seal_signature_id:
            crt_evbusu_seal_s_issues.append("CRT-evbusu-02: missing seal_signature_id")
        if self.dpi_scale_evbusu < 7.0 or self.dpi_scale_evbusu > 99.0:
            crt_evbusu_seal_s_issues.append(f"CRT-evbusu-02: dpi_scale={self.dpi_scale_evbusu} outside [7.0, 99.0]")
        if self.certificates_evbusu_stage not in CRT_EVENT_BUS_SUBSCRIBER_STATES:
            crt_evbusu_seal_s_issues.append(f"CRT-evbusu-02: invalid stage {self.certificates_evbusu_stage}")
        return len(crt_evbusu_seal_s_issues) == 0, crt_evbusu_seal_s_issues


class CertificatesEventBusSubscriberSealSignatureProcessor:
    """Domain Event Bus Subscriber processor for SealSignature within Certificates (CRT)."""

    CRT_SEAL_SIGNATURE_LIMIT = 99
    CRT_SEAL_SIGNATURE_FACTOR = 1.17

    def __init__(self):
        self._crt_evbusu_seal_s_registry: Dict[str, CertificatesEventBusSubscriberSealSignatureRecord] = {}
        self._crt_evbusu_seal_s_audit: List[str] = []

    def upsert_seal_signature_evbusu(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesEventBusSubscriberSealSignatureRecord:
        """Create or update SealSignature record with dpi_scale in event_bus_subscriber."""
        crt_evbusu_seal_s_rec = CertificatesEventBusSubscriberSealSignatureRecord(
            seal_signature_id=rec_id,
            certificates_evbusu_stage=stage,
            dpi_scale_evbusu=float(value),
        )
        self._crt_evbusu_seal_s_registry[rec_id] = crt_evbusu_seal_s_rec
        self._crt_evbusu_seal_s_audit.append(f"CRT:evbusu:SealSignature:{rec_id}={value:.2f}")
        return crt_evbusu_seal_s_rec

    def entropy_seal_signature_buckets(self, crt_evbusu_seal_s_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SealSignature."""
        if not crt_evbusu_seal_s_points:
            return {"entity": "SealSignature", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        crt_evbusu_seal_s_lo, crt_evbusu_seal_s_hi = min(crt_evbusu_seal_s_points), max(crt_evbusu_seal_s_points)
        crt_evbusu_seal_s_span = (crt_evbusu_seal_s_hi - crt_evbusu_seal_s_lo) or 1.0
        crt_evbusu_seal_s_hist = [0] * bins
        for crt_evbusu_seal_s_p in crt_evbusu_seal_s_points:
            crt_evbusu_seal_s_bi = min(bins - 1, int(((crt_evbusu_seal_s_p - crt_evbusu_seal_s_lo) / crt_evbusu_seal_s_span) * bins))
            crt_evbusu_seal_s_hist[crt_evbusu_seal_s_bi] += 1
        crt_evbusu_seal_s_tot = float(len(crt_evbusu_seal_s_points))
        crt_evbusu_seal_s_ent = -sum((c / crt_evbusu_seal_s_tot) * math.log2(c / crt_evbusu_seal_s_tot) for c in crt_evbusu_seal_s_hist if c > 0)
        return {
            "entity": "SealSignature",
            "bins": crt_evbusu_seal_s_hist,
            "entropy": round(crt_evbusu_seal_s_ent, 4),
        }

    def filter_seal_signature_above_evbusu(self, min_dpi_scale: float = 10.5) -> List[CertificatesEventBusSubscriberSealSignatureRecord]:
        """Return SealSignature records in event_bus_subscriber where dpi_scale_evbusu >= threshold."""
        return [r for r in self._crt_evbusu_seal_s_registry.values() if r.dpi_scale_evbusu >= min_dpi_scale]

    def export_seal_signature_snapshot_evbusu(self) -> str:
        """Serialize SealSignature event_bus_subscriber registry state as JSON snapshot."""
        crt_evbusu_seal_s_rows = [
            {
                "id": r.seal_signature_id,
                "stage": r.certificates_evbusu_stage,
                "dpi_scale": r.dpi_scale_evbusu,
                "score": r.compute_seal_signature_score_evbusu(),
            }
            for r in self._crt_evbusu_seal_s_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "event_bus_subscriber", "entity": "SealSignature", "rows": crt_evbusu_seal_s_rows}, indent=2)

@dataclass
class CertificatesEventBusSubscriberVerifySlugRecord:
    """Domain Event Bus Subscriber record for VerifySlug in Certificates (CRT)."""
    verify_slug_id: str
    certificates_evbusu_stage: str = "ISSUED"
    verify_hits_evbusu: float = 18.4
    crt_evbusu_verify_tags: List[str] = field(default_factory=lambda: ["CRT", "evbusu", "verify_slug"])
    crt_evbusu_verify_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verify_slug_score_evbusu(self, weight: float = 1.34) -> float:
        """Evaluate evbusu weighted verify_hits score for VerifySlug."""
        crt_evbusu_verify_raw = (self.verify_hits_evbusu * weight) + 0.4
        crt_evbusu_verify_clamped = max(18.0, min(128.0, crt_evbusu_verify_raw))
        return round(crt_evbusu_verify_clamped, 4)

    def validate_verify_slug_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify VerifySlug event_bus_subscriber invariants and verify_hits bounds [18.0, 128.0]."""
        crt_evbusu_verify_issues: List[str] = []
        if not self.verify_slug_id:
            crt_evbusu_verify_issues.append("CRT-evbusu-03: missing verify_slug_id")
        if self.verify_hits_evbusu < 18.0 or self.verify_hits_evbusu > 128.0:
            crt_evbusu_verify_issues.append(f"CRT-evbusu-03: verify_hits={self.verify_hits_evbusu} outside [18.0, 128.0]")
        if self.certificates_evbusu_stage not in CRT_EVENT_BUS_SUBSCRIBER_STATES:
            crt_evbusu_verify_issues.append(f"CRT-evbusu-03: invalid stage {self.certificates_evbusu_stage}")
        return len(crt_evbusu_verify_issues) == 0, crt_evbusu_verify_issues


class CertificatesEventBusSubscriberVerifySlugProcessor:
    """Domain Event Bus Subscriber processor for VerifySlug within Certificates (CRT)."""

    CRT_VERIFY_SLUG_LIMIT = 128
    CRT_VERIFY_SLUG_FACTOR = 1.34

    def __init__(self):
        self._crt_evbusu_verify_registry: Dict[str, CertificatesEventBusSubscriberVerifySlugRecord] = {}
        self._crt_evbusu_verify_audit: List[str] = []

    def upsert_verify_slug_evbusu(self, rec_id: str, value: float, stage: str = "ISSUED") -> CertificatesEventBusSubscriberVerifySlugRecord:
        """Create or update VerifySlug record with verify_hits in event_bus_subscriber."""
        crt_evbusu_verify_rec = CertificatesEventBusSubscriberVerifySlugRecord(
            verify_slug_id=rec_id,
            certificates_evbusu_stage=stage,
            verify_hits_evbusu=float(value),
        )
        self._crt_evbusu_verify_registry[rec_id] = crt_evbusu_verify_rec
        self._crt_evbusu_verify_audit.append(f"CRT:evbusu:VerifySlug:{rec_id}={value:.2f}")
        return crt_evbusu_verify_rec

    def evaluate_verify_slug_cohort(self, crt_evbusu_verify_samples: List[float]) -> Dict[str, Any]:
        """Compute VerifySlug cohort dispersion and z-score outlier count."""
        if not crt_evbusu_verify_samples:
            return {"entity": "VerifySlug", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        crt_evbusu_verify_scaled = [round((v * self.CRT_VERIFY_SLUG_FACTOR) + 0.4, 4) for v in crt_evbusu_verify_samples]
        crt_evbusu_verify_n = len(crt_evbusu_verify_scaled)
        crt_evbusu_verify_mean = sum(crt_evbusu_verify_scaled) / float(crt_evbusu_verify_n)
        crt_evbusu_verify_var = sum((x - crt_evbusu_verify_mean) ** 2 for x in crt_evbusu_verify_scaled) / float(crt_evbusu_verify_n)
        crt_evbusu_verify_std = math.sqrt(crt_evbusu_verify_var) or 1e-6
        crt_evbusu_verify_outliers = sum(1 for x in crt_evbusu_verify_scaled if abs(x - crt_evbusu_verify_mean) > 2.0 * crt_evbusu_verify_std)
        return {
            "entity": "VerifySlug",
            "metric": "verify_hits",
            "count": crt_evbusu_verify_n,
            "mean": round(crt_evbusu_verify_mean, 4),
            "std_dev": round(crt_evbusu_verify_std, 4),
            "outliers": crt_evbusu_verify_outliers,
        }

    def filter_verify_slug_above_evbusu(self, min_verify_hits: float = 25.0) -> List[CertificatesEventBusSubscriberVerifySlugRecord]:
        """Return VerifySlug records in event_bus_subscriber where verify_hits_evbusu >= threshold."""
        return [r for r in self._crt_evbusu_verify_registry.values() if r.verify_hits_evbusu >= min_verify_hits]

    def export_verify_slug_snapshot_evbusu(self) -> str:
        """Serialize VerifySlug event_bus_subscriber registry state as JSON snapshot."""
        crt_evbusu_verify_rows = [
            {
                "id": r.verify_slug_id,
                "stage": r.certificates_evbusu_stage,
                "verify_hits": r.verify_hits_evbusu,
                "score": r.compute_verify_slug_score_evbusu(),
            }
            for r in self._crt_evbusu_verify_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "event_bus_subscriber", "entity": "VerifySlug", "rows": crt_evbusu_verify_rows}, indent=2)

@dataclass
class CertificatesEventBusSubscriberIssuerClaimRecord:
    """Domain Event Bus Subscriber record for IssuerClaim in Certificates (CRT)."""
    issuer_claim_id: str
    certificates_evbusu_stage: str = "REVOKED"
    seal_strength_evbusu: float = 7.3
    crt_evbusu_issuer_tags: List[str] = field(default_factory=lambda: ["CRT", "evbusu", "issuer_claim"])
    crt_evbusu_issuer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_issuer_claim_score_evbusu(self, weight: float = 1.51) -> float:
        """Evaluate evbusu weighted seal_strength score for IssuerClaim."""
        crt_evbusu_issuer_raw = (self.seal_strength_evbusu * weight) + 3.3
        crt_evbusu_issuer_clamped = max(4.0, min(157.0, crt_evbusu_issuer_raw))
        return round(crt_evbusu_issuer_clamped, 4)

    def validate_issuer_claim_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify IssuerClaim event_bus_subscriber invariants and seal_strength bounds [4.0, 157.0]."""
        crt_evbusu_issuer_issues: List[str] = []
        if not self.issuer_claim_id:
            crt_evbusu_issuer_issues.append("CRT-evbusu-04: missing issuer_claim_id")
        if self.seal_strength_evbusu < 4.0 or self.seal_strength_evbusu > 157.0:
            crt_evbusu_issuer_issues.append(f"CRT-evbusu-04: seal_strength={self.seal_strength_evbusu} outside [4.0, 157.0]")
        if self.certificates_evbusu_stage not in CRT_EVENT_BUS_SUBSCRIBER_STATES:
            crt_evbusu_issuer_issues.append(f"CRT-evbusu-04: invalid stage {self.certificates_evbusu_stage}")
        return len(crt_evbusu_issuer_issues) == 0, crt_evbusu_issuer_issues


class CertificatesEventBusSubscriberIssuerClaimProcessor:
    """Domain Event Bus Subscriber processor for IssuerClaim within Certificates (CRT)."""

    CRT_ISSUER_CLAIM_LIMIT = 157
    CRT_ISSUER_CLAIM_FACTOR = 1.51

    def __init__(self):
        self._crt_evbusu_issuer_registry: Dict[str, CertificatesEventBusSubscriberIssuerClaimRecord] = {}
        self._crt_evbusu_issuer_audit: List[str] = []

    def upsert_issuer_claim_evbusu(self, rec_id: str, value: float, stage: str = "REVOKED") -> CertificatesEventBusSubscriberIssuerClaimRecord:
        """Create or update IssuerClaim record with seal_strength in event_bus_subscriber."""
        crt_evbusu_issuer_rec = CertificatesEventBusSubscriberIssuerClaimRecord(
            issuer_claim_id=rec_id,
            certificates_evbusu_stage=stage,
            seal_strength_evbusu=float(value),
        )
        self._crt_evbusu_issuer_registry[rec_id] = crt_evbusu_issuer_rec
        self._crt_evbusu_issuer_audit.append(f"CRT:evbusu:IssuerClaim:{rec_id}={value:.2f}")
        return crt_evbusu_issuer_rec

    def smooth_issuer_claim_series(self, crt_evbusu_issuer_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over IssuerClaim seal_strength time series."""
        if not crt_evbusu_issuer_series:
            return {"entity": "IssuerClaim", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        crt_evbusu_issuer_ema = crt_evbusu_issuer_series[0] * self.CRT_ISSUER_CLAIM_FACTOR
        crt_evbusu_issuer_prev = crt_evbusu_issuer_ema
        for crt_evbusu_issuer_pt in crt_evbusu_issuer_series[1:]:
            crt_evbusu_issuer_prev = crt_evbusu_issuer_ema
            crt_evbusu_issuer_adj = (crt_evbusu_issuer_pt * self.CRT_ISSUER_CLAIM_FACTOR) + 3.3
            crt_evbusu_issuer_ema = (alpha * crt_evbusu_issuer_adj) + ((1.0 - alpha) * crt_evbusu_issuer_ema)
        return {
            "entity": "IssuerClaim",
            "metric": "seal_strength",
            "ema": round(crt_evbusu_issuer_ema, 4),
            "slope": round(crt_evbusu_issuer_ema - crt_evbusu_issuer_prev, 4),
        }

    def filter_issuer_claim_above_evbusu(self, min_seal_strength: float = 14.5) -> List[CertificatesEventBusSubscriberIssuerClaimRecord]:
        """Return IssuerClaim records in event_bus_subscriber where seal_strength_evbusu >= threshold."""
        return [r for r in self._crt_evbusu_issuer_registry.values() if r.seal_strength_evbusu >= min_seal_strength]

    def export_issuer_claim_snapshot_evbusu(self) -> str:
        """Serialize IssuerClaim event_bus_subscriber registry state as JSON snapshot."""
        crt_evbusu_issuer_rows = [
            {
                "id": r.issuer_claim_id,
                "stage": r.certificates_evbusu_stage,
                "seal_strength": r.seal_strength_evbusu,
                "score": r.compute_issuer_claim_score_evbusu(),
            }
            for r in self._crt_evbusu_issuer_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "event_bus_subscriber", "entity": "IssuerClaim", "rows": crt_evbusu_issuer_rows}, indent=2)

@dataclass
class CertificatesEventBusSubscriberTemplateCanvasRecord:
    """Domain Event Bus Subscriber record for TemplateCanvas in Certificates (CRT)."""
    template_canvas_id: str
    certificates_evbusu_stage: str = "QUEUED"
    render_ms_evbusu: float = 16.5
    crt_evbusu_templa_tags: List[str] = field(default_factory=lambda: ["CRT", "evbusu", "template_canvas"])
    crt_evbusu_templa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_template_canvas_score_evbusu(self, weight: float = 1.68) -> float:
        """Evaluate evbusu weighted render_ms score for TemplateCanvas."""
        crt_evbusu_templa_raw = (self.render_ms_evbusu * weight) + 1.5
        crt_evbusu_templa_clamped = max(15.0, min(186.0, crt_evbusu_templa_raw))
        return round(crt_evbusu_templa_clamped, 4)

    def validate_template_canvas_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TemplateCanvas event_bus_subscriber invariants and render_ms bounds [15.0, 186.0]."""
        crt_evbusu_templa_issues: List[str] = []
        if not self.template_canvas_id:
            crt_evbusu_templa_issues.append("CRT-evbusu-05: missing template_canvas_id")
        if self.render_ms_evbusu < 15.0 or self.render_ms_evbusu > 186.0:
            crt_evbusu_templa_issues.append(f"CRT-evbusu-05: render_ms={self.render_ms_evbusu} outside [15.0, 186.0]")
        if self.certificates_evbusu_stage not in CRT_EVENT_BUS_SUBSCRIBER_STATES:
            crt_evbusu_templa_issues.append(f"CRT-evbusu-05: invalid stage {self.certificates_evbusu_stage}")
        return len(crt_evbusu_templa_issues) == 0, crt_evbusu_templa_issues


class CertificatesEventBusSubscriberTemplateCanvasProcessor:
    """Domain Event Bus Subscriber processor for TemplateCanvas within Certificates (CRT)."""

    CRT_TEMPLATE_CANVAS_LIMIT = 186
    CRT_TEMPLATE_CANVAS_FACTOR = 1.68

    def __init__(self):
        self._crt_evbusu_templa_registry: Dict[str, CertificatesEventBusSubscriberTemplateCanvasRecord] = {}
        self._crt_evbusu_templa_audit: List[str] = []

    def upsert_template_canvas_evbusu(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesEventBusSubscriberTemplateCanvasRecord:
        """Create or update TemplateCanvas record with render_ms in event_bus_subscriber."""
        crt_evbusu_templa_rec = CertificatesEventBusSubscriberTemplateCanvasRecord(
            template_canvas_id=rec_id,
            certificates_evbusu_stage=stage,
            render_ms_evbusu=float(value),
        )
        self._crt_evbusu_templa_registry[rec_id] = crt_evbusu_templa_rec
        self._crt_evbusu_templa_audit.append(f"CRT:evbusu:TemplateCanvas:{rec_id}={value:.2f}")
        return crt_evbusu_templa_rec

    def quantiles_template_canvas_band(self, crt_evbusu_templa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TemplateCanvas render_ms."""
        if not crt_evbusu_templa_values:
            return {"entity": "TemplateCanvas", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crt_evbusu_templa_sorted = sorted(round(v * self.CRT_TEMPLATE_CANVAS_FACTOR + 1.5, 4) for v in crt_evbusu_templa_values)
        crt_evbusu_templa_k = len(crt_evbusu_templa_sorted) - 1
        crt_evbusu_templa_p25 = crt_evbusu_templa_sorted[int(0.25 * crt_evbusu_templa_k)]
        crt_evbusu_templa_p50 = crt_evbusu_templa_sorted[int(0.50 * crt_evbusu_templa_k)]
        crt_evbusu_templa_p90 = crt_evbusu_templa_sorted[int(0.90 * crt_evbusu_templa_k)]
        return {
            "entity": "TemplateCanvas",
            "metric": "render_ms",
            "p25": crt_evbusu_templa_p25,
            "p50": crt_evbusu_templa_p50,
            "p90": crt_evbusu_templa_p90,
        }

    def filter_template_canvas_above_evbusu(self, min_render_ms: float = 29.0) -> List[CertificatesEventBusSubscriberTemplateCanvasRecord]:
        """Return TemplateCanvas records in event_bus_subscriber where render_ms_evbusu >= threshold."""
        return [r for r in self._crt_evbusu_templa_registry.values() if r.render_ms_evbusu >= min_render_ms]

    def export_template_canvas_snapshot_evbusu(self) -> str:
        """Serialize TemplateCanvas event_bus_subscriber registry state as JSON snapshot."""
        crt_evbusu_templa_rows = [
            {
                "id": r.template_canvas_id,
                "stage": r.certificates_evbusu_stage,
                "render_ms": r.render_ms_evbusu,
                "score": r.compute_template_canvas_score_evbusu(),
            }
            for r in self._crt_evbusu_templa_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "event_bus_subscriber", "entity": "TemplateCanvas", "rows": crt_evbusu_templa_rows}, indent=2)

@dataclass
class CertificatesEventBusSubscriberRevokeNoticeRecord:
    """Domain Event Bus Subscriber record for RevokeNotice in Certificates (CRT)."""
    revoke_notice_id: str
    certificates_evbusu_stage: str = "RENDERED"
    dpi_scale_evbusu: float = 5.4
    crt_evbusu_revoke_tags: List[str] = field(default_factory=lambda: ["CRT", "evbusu", "revoke_notice"])
    crt_evbusu_revoke_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_revoke_notice_score_evbusu(self, weight: float = 1.0) -> float:
        """Evaluate evbusu weighted dpi_scale score for RevokeNotice."""
        crt_evbusu_revoke_raw = (self.dpi_scale_evbusu * weight) + 4.4
        crt_evbusu_revoke_clamped = max(1.0, min(65.0, crt_evbusu_revoke_raw))
        return round(crt_evbusu_revoke_clamped, 4)

    def validate_revoke_notice_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RevokeNotice event_bus_subscriber invariants and dpi_scale bounds [1.0, 65.0]."""
        crt_evbusu_revoke_issues: List[str] = []
        if not self.revoke_notice_id:
            crt_evbusu_revoke_issues.append("CRT-evbusu-06: missing revoke_notice_id")
        if self.dpi_scale_evbusu < 1.0 or self.dpi_scale_evbusu > 65.0:
            crt_evbusu_revoke_issues.append(f"CRT-evbusu-06: dpi_scale={self.dpi_scale_evbusu} outside [1.0, 65.0]")
        if self.certificates_evbusu_stage not in CRT_EVENT_BUS_SUBSCRIBER_STATES:
            crt_evbusu_revoke_issues.append(f"CRT-evbusu-06: invalid stage {self.certificates_evbusu_stage}")
        return len(crt_evbusu_revoke_issues) == 0, crt_evbusu_revoke_issues


class CertificatesEventBusSubscriberRevokeNoticeProcessor:
    """Domain Event Bus Subscriber processor for RevokeNotice within Certificates (CRT)."""

    CRT_REVOKE_NOTICE_LIMIT = 65
    CRT_REVOKE_NOTICE_FACTOR = 1.0

    def __init__(self):
        self._crt_evbusu_revoke_registry: Dict[str, CertificatesEventBusSubscriberRevokeNoticeRecord] = {}
        self._crt_evbusu_revoke_audit: List[str] = []

    def upsert_revoke_notice_evbusu(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesEventBusSubscriberRevokeNoticeRecord:
        """Create or update RevokeNotice record with dpi_scale in event_bus_subscriber."""
        crt_evbusu_revoke_rec = CertificatesEventBusSubscriberRevokeNoticeRecord(
            revoke_notice_id=rec_id,
            certificates_evbusu_stage=stage,
            dpi_scale_evbusu=float(value),
        )
        self._crt_evbusu_revoke_registry[rec_id] = crt_evbusu_revoke_rec
        self._crt_evbusu_revoke_audit.append(f"CRT:evbusu:RevokeNotice:{rec_id}={value:.2f}")
        return crt_evbusu_revoke_rec

    def audit_revoke_notice_drift(self, crt_evbusu_revoke_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RevokeNotice threshold drift and integrity digest."""
        crt_evbusu_revoke_breaches = [x for x in crt_evbusu_revoke_obs if x < 1.0 or x > 65.0]
        crt_evbusu_revoke_digest_src = f"CRT:evbusu:RevokeNotice:{len(crt_evbusu_revoke_obs)}:{len(crt_evbusu_revoke_breaches)}"
        crt_evbusu_revoke_digest = hashlib.sha256(crt_evbusu_revoke_digest_src.encode("utf-8")).hexdigest()[:16]
        crt_evbusu_revoke_ratio = round(len(crt_evbusu_revoke_breaches) / float(len(crt_evbusu_revoke_obs)), 4) if crt_evbusu_revoke_obs else 0.0
        return {
            "entity": "RevokeNotice",
            "total": len(crt_evbusu_revoke_obs),
            "breaches": len(crt_evbusu_revoke_breaches),
            "breach_ratio": crt_evbusu_revoke_ratio,
            "digest": crt_evbusu_revoke_digest,
        }

    def filter_revoke_notice_above_evbusu(self, min_dpi_scale: float = 18.5) -> List[CertificatesEventBusSubscriberRevokeNoticeRecord]:
        """Return RevokeNotice records in event_bus_subscriber where dpi_scale_evbusu >= threshold."""
        return [r for r in self._crt_evbusu_revoke_registry.values() if r.dpi_scale_evbusu >= min_dpi_scale]

    def export_revoke_notice_snapshot_evbusu(self) -> str:
        """Serialize RevokeNotice event_bus_subscriber registry state as JSON snapshot."""
        crt_evbusu_revoke_rows = [
            {
                "id": r.revoke_notice_id,
                "stage": r.certificates_evbusu_stage,
                "dpi_scale": r.dpi_scale_evbusu,
                "score": r.compute_revoke_notice_score_evbusu(),
            }
            for r in self._crt_evbusu_revoke_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "event_bus_subscriber", "entity": "RevokeNotice", "rows": crt_evbusu_revoke_rows}, indent=2)
