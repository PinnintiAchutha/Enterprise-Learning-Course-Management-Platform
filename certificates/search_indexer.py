"""Enterprise LMS Certificates: Full-Text Search Indexer.

Domain Code: CRT | Module: certificates.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for VectorDiploma, SealSignature, and VerifySlug.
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

CRT_SEARCH_INDEXER_VERSION = "2.6.4"
CRT_SEARCH_INDEXER_SEED = 254
CRT_SEARCH_INDEXER_STATES = ('QUEUED', 'RENDERED', 'ISSUED', 'REVOKED')
CRT_SEARCH_INDEXER_METRICS = ('render_ms', 'dpi_scale', 'verify_hits', 'seal_strength')


@dataclass
class CertificatesSearchIndexerDescriptor:
    """Typed descriptor for Certificates VectorDiploma (CRT)."""
    certificates_uid: str = field(default_factory=lambda: f"CRT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "VectorDiploma"
    lifecycle_state: str = "QUEUED"
    render_ms: float = 0.29
    dpi_scale: float = 1.7
    verify_hits: float = 84.0
    seal_strength: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["certificates", "crt", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crt(self) -> str:
        """Generate deterministic SHA-256 signature for VectorDiploma."""
        raw_str = f"{self.certificates_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.render_ms:.4f}|crt_search_indexer_254"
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

class CertificatesSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Certificates (CRT)."""

    def __init__(self):
        self._certificates_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_crt(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_vector_diploma(self, doc_id: str, text: str) -> int:
        """Index VectorDiploma document text into inverted postings."""
        tokens = self._tokenize_crt(text)
        self._certificates_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_seal_signature(self, query: str, limit: int = 24) -> List[Tuple[str, float]]:
        """Rank matching SealSignature documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_crt(query)
        n_docs = len(self._certificates_docs)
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
class CertificatesSearchIndexerVectorDiplomaRecord:
    """Full-Text Search Indexer record for VectorDiploma in Certificates (CRT)."""
    vector_diploma_id: str
    certificates_sein_stage: str = "QUEUED"
    render_ms_sein: float = 6.0
    crt_sein_vector_tags: List[str] = field(default_factory=lambda: ["CRT", "sein", "vector_diploma"])
    crt_sein_vector_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vector_diploma_score_sein(self, weight: float = 1.84) -> float:
        """Evaluate sein weighted render_ms score for VectorDiploma."""
        crt_sein_vector_raw = (self.render_ms_sein * weight) + 1.0
        crt_sein_vector_clamped = max(5.0, min(154.0, crt_sein_vector_raw))
        return round(crt_sein_vector_clamped, 4)

    def validate_vector_diploma_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VectorDiploma search_indexer invariants and render_ms bounds [5.0, 154.0]."""
        crt_sein_vector_issues: List[str] = []
        if not self.vector_diploma_id:
            crt_sein_vector_issues.append("CRT-sein-01: missing vector_diploma_id")
        if self.render_ms_sein < 5.0 or self.render_ms_sein > 154.0:
            crt_sein_vector_issues.append(f"CRT-sein-01: render_ms={self.render_ms_sein} outside [5.0, 154.0]")
        if self.certificates_sein_stage not in CRT_SEARCH_INDEXER_STATES:
            crt_sein_vector_issues.append(f"CRT-sein-01: invalid stage {self.certificates_sein_stage}")
        return len(crt_sein_vector_issues) == 0, crt_sein_vector_issues


class CertificatesSearchIndexerVectorDiplomaProcessor:
    """Full-Text Search Indexer processor for VectorDiploma within Certificates (CRT)."""

    CRT_VECTOR_DIPLOMA_LIMIT = 154
    CRT_VECTOR_DIPLOMA_FACTOR = 1.84

    def __init__(self):
        self._crt_sein_vector_registry: Dict[str, CertificatesSearchIndexerVectorDiplomaRecord] = {}
        self._crt_sein_vector_audit: List[str] = []

    def upsert_vector_diploma_sein(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesSearchIndexerVectorDiplomaRecord:
        """Create or update VectorDiploma record with render_ms in search_indexer."""
        crt_sein_vector_rec = CertificatesSearchIndexerVectorDiplomaRecord(
            vector_diploma_id=rec_id,
            certificates_sein_stage=stage,
            render_ms_sein=float(value),
        )
        self._crt_sein_vector_registry[rec_id] = crt_sein_vector_rec
        self._crt_sein_vector_audit.append(f"CRT:sein:VectorDiploma:{rec_id}={value:.2f}")
        return crt_sein_vector_rec

    def evaluate_vector_diploma_cohort(self, crt_sein_vector_samples: List[float]) -> Dict[str, Any]:
        """Compute VectorDiploma cohort dispersion and z-score outlier count."""
        if not crt_sein_vector_samples:
            return {"entity": "VectorDiploma", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        crt_sein_vector_scaled = [round((v * self.CRT_VECTOR_DIPLOMA_FACTOR) + 1.0, 4) for v in crt_sein_vector_samples]
        crt_sein_vector_n = len(crt_sein_vector_scaled)
        crt_sein_vector_mean = sum(crt_sein_vector_scaled) / float(crt_sein_vector_n)
        crt_sein_vector_var = sum((x - crt_sein_vector_mean) ** 2 for x in crt_sein_vector_scaled) / float(crt_sein_vector_n)
        crt_sein_vector_std = math.sqrt(crt_sein_vector_var) or 1e-6
        crt_sein_vector_outliers = sum(1 for x in crt_sein_vector_scaled if abs(x - crt_sein_vector_mean) > 2.0 * crt_sein_vector_std)
        return {
            "entity": "VectorDiploma",
            "metric": "render_ms",
            "count": crt_sein_vector_n,
            "mean": round(crt_sein_vector_mean, 4),
            "std_dev": round(crt_sein_vector_std, 4),
            "outliers": crt_sein_vector_outliers,
        }

    def filter_vector_diploma_above_sein(self, min_render_ms: float = 5.0) -> List[CertificatesSearchIndexerVectorDiplomaRecord]:
        """Return VectorDiploma records in search_indexer where render_ms_sein >= threshold."""
        return [r for r in self._crt_sein_vector_registry.values() if r.render_ms_sein >= min_render_ms]

    def export_vector_diploma_snapshot_sein(self) -> str:
        """Serialize VectorDiploma search_indexer registry state as JSON snapshot."""
        crt_sein_vector_rows = [
            {
                "id": r.vector_diploma_id,
                "stage": r.certificates_sein_stage,
                "render_ms": r.render_ms_sein,
                "score": r.compute_vector_diploma_score_sein(),
            }
            for r in self._crt_sein_vector_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "search_indexer", "entity": "VectorDiploma", "rows": crt_sein_vector_rows}, indent=2)

@dataclass
class CertificatesSearchIndexerSealSignatureRecord:
    """Full-Text Search Indexer record for SealSignature in Certificates (CRT)."""
    seal_signature_id: str
    certificates_sein_stage: str = "RENDERED"
    dpi_scale_sein: float = 18.9
    crt_sein_seal_s_tags: List[str] = field(default_factory=lambda: ["CRT", "sein", "seal_signature"])
    crt_sein_seal_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seal_signature_score_sein(self, weight: float = 1.16) -> float:
        """Evaluate sein weighted dpi_scale score for SealSignature."""
        crt_sein_seal_s_raw = (self.dpi_scale_sein * weight) + 2.9
        crt_sein_seal_s_clamped = max(16.0, min(183.0, crt_sein_seal_s_raw))
        return round(crt_sein_seal_s_clamped, 4)

    def validate_seal_signature_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SealSignature search_indexer invariants and dpi_scale bounds [16.0, 183.0]."""
        crt_sein_seal_s_issues: List[str] = []
        if not self.seal_signature_id:
            crt_sein_seal_s_issues.append("CRT-sein-02: missing seal_signature_id")
        if self.dpi_scale_sein < 16.0 or self.dpi_scale_sein > 183.0:
            crt_sein_seal_s_issues.append(f"CRT-sein-02: dpi_scale={self.dpi_scale_sein} outside [16.0, 183.0]")
        if self.certificates_sein_stage not in CRT_SEARCH_INDEXER_STATES:
            crt_sein_seal_s_issues.append(f"CRT-sein-02: invalid stage {self.certificates_sein_stage}")
        return len(crt_sein_seal_s_issues) == 0, crt_sein_seal_s_issues


class CertificatesSearchIndexerSealSignatureProcessor:
    """Full-Text Search Indexer processor for SealSignature within Certificates (CRT)."""

    CRT_SEAL_SIGNATURE_LIMIT = 183
    CRT_SEAL_SIGNATURE_FACTOR = 1.16

    def __init__(self):
        self._crt_sein_seal_s_registry: Dict[str, CertificatesSearchIndexerSealSignatureRecord] = {}
        self._crt_sein_seal_s_audit: List[str] = []

    def upsert_seal_signature_sein(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesSearchIndexerSealSignatureRecord:
        """Create or update SealSignature record with dpi_scale in search_indexer."""
        crt_sein_seal_s_rec = CertificatesSearchIndexerSealSignatureRecord(
            seal_signature_id=rec_id,
            certificates_sein_stage=stage,
            dpi_scale_sein=float(value),
        )
        self._crt_sein_seal_s_registry[rec_id] = crt_sein_seal_s_rec
        self._crt_sein_seal_s_audit.append(f"CRT:sein:SealSignature:{rec_id}={value:.2f}")
        return crt_sein_seal_s_rec

    def smooth_seal_signature_series(self, crt_sein_seal_s_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over SealSignature dpi_scale time series."""
        if not crt_sein_seal_s_series:
            return {"entity": "SealSignature", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        crt_sein_seal_s_ema = crt_sein_seal_s_series[0] * self.CRT_SEAL_SIGNATURE_FACTOR
        crt_sein_seal_s_prev = crt_sein_seal_s_ema
        for crt_sein_seal_s_pt in crt_sein_seal_s_series[1:]:
            crt_sein_seal_s_prev = crt_sein_seal_s_ema
            crt_sein_seal_s_adj = (crt_sein_seal_s_pt * self.CRT_SEAL_SIGNATURE_FACTOR) + 2.9
            crt_sein_seal_s_ema = (alpha * crt_sein_seal_s_adj) + ((1.0 - alpha) * crt_sein_seal_s_ema)
        return {
            "entity": "SealSignature",
            "metric": "dpi_scale",
            "ema": round(crt_sein_seal_s_ema, 4),
            "slope": round(crt_sein_seal_s_ema - crt_sein_seal_s_prev, 4),
        }

    def filter_seal_signature_above_sein(self, min_dpi_scale: float = 19.5) -> List[CertificatesSearchIndexerSealSignatureRecord]:
        """Return SealSignature records in search_indexer where dpi_scale_sein >= threshold."""
        return [r for r in self._crt_sein_seal_s_registry.values() if r.dpi_scale_sein >= min_dpi_scale]

    def export_seal_signature_snapshot_sein(self) -> str:
        """Serialize SealSignature search_indexer registry state as JSON snapshot."""
        crt_sein_seal_s_rows = [
            {
                "id": r.seal_signature_id,
                "stage": r.certificates_sein_stage,
                "dpi_scale": r.dpi_scale_sein,
                "score": r.compute_seal_signature_score_sein(),
            }
            for r in self._crt_sein_seal_s_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "search_indexer", "entity": "SealSignature", "rows": crt_sein_seal_s_rows}, indent=2)

@dataclass
class CertificatesSearchIndexerVerifySlugRecord:
    """Full-Text Search Indexer record for VerifySlug in Certificates (CRT)."""
    verify_slug_id: str
    certificates_sein_stage: str = "ISSUED"
    verify_hits_sein: float = 2.1
    crt_sein_verify_tags: List[str] = field(default_factory=lambda: ["CRT", "sein", "verify_slug"])
    crt_sein_verify_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verify_slug_score_sein(self, weight: float = 1.33) -> float:
        """Evaluate sein weighted verify_hits score for VerifySlug."""
        crt_sein_verify_raw = (self.verify_hits_sein * weight) + 0.1
        crt_sein_verify_clamped = max(2.0, min(62.0, crt_sein_verify_raw))
        return round(crt_sein_verify_clamped, 4)

    def validate_verify_slug_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VerifySlug search_indexer invariants and verify_hits bounds [2.0, 62.0]."""
        crt_sein_verify_issues: List[str] = []
        if not self.verify_slug_id:
            crt_sein_verify_issues.append("CRT-sein-03: missing verify_slug_id")
        if self.verify_hits_sein < 2.0 or self.verify_hits_sein > 62.0:
            crt_sein_verify_issues.append(f"CRT-sein-03: verify_hits={self.verify_hits_sein} outside [2.0, 62.0]")
        if self.certificates_sein_stage not in CRT_SEARCH_INDEXER_STATES:
            crt_sein_verify_issues.append(f"CRT-sein-03: invalid stage {self.certificates_sein_stage}")
        return len(crt_sein_verify_issues) == 0, crt_sein_verify_issues


class CertificatesSearchIndexerVerifySlugProcessor:
    """Full-Text Search Indexer processor for VerifySlug within Certificates (CRT)."""

    CRT_VERIFY_SLUG_LIMIT = 62
    CRT_VERIFY_SLUG_FACTOR = 1.33

    def __init__(self):
        self._crt_sein_verify_registry: Dict[str, CertificatesSearchIndexerVerifySlugRecord] = {}
        self._crt_sein_verify_audit: List[str] = []

    def upsert_verify_slug_sein(self, rec_id: str, value: float, stage: str = "ISSUED") -> CertificatesSearchIndexerVerifySlugRecord:
        """Create or update VerifySlug record with verify_hits in search_indexer."""
        crt_sein_verify_rec = CertificatesSearchIndexerVerifySlugRecord(
            verify_slug_id=rec_id,
            certificates_sein_stage=stage,
            verify_hits_sein=float(value),
        )
        self._crt_sein_verify_registry[rec_id] = crt_sein_verify_rec
        self._crt_sein_verify_audit.append(f"CRT:sein:VerifySlug:{rec_id}={value:.2f}")
        return crt_sein_verify_rec

    def quantiles_verify_slug_band(self, crt_sein_verify_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VerifySlug verify_hits."""
        if not crt_sein_verify_values:
            return {"entity": "VerifySlug", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crt_sein_verify_sorted = sorted(round(v * self.CRT_VERIFY_SLUG_FACTOR + 0.1, 4) for v in crt_sein_verify_values)
        crt_sein_verify_k = len(crt_sein_verify_sorted) - 1
        crt_sein_verify_p25 = crt_sein_verify_sorted[int(0.25 * crt_sein_verify_k)]
        crt_sein_verify_p50 = crt_sein_verify_sorted[int(0.50 * crt_sein_verify_k)]
        crt_sein_verify_p90 = crt_sein_verify_sorted[int(0.90 * crt_sein_verify_k)]
        return {
            "entity": "VerifySlug",
            "metric": "verify_hits",
            "p25": crt_sein_verify_p25,
            "p50": crt_sein_verify_p50,
            "p90": crt_sein_verify_p90,
        }

    def filter_verify_slug_above_sein(self, min_verify_hits: float = 9.0) -> List[CertificatesSearchIndexerVerifySlugRecord]:
        """Return VerifySlug records in search_indexer where verify_hits_sein >= threshold."""
        return [r for r in self._crt_sein_verify_registry.values() if r.verify_hits_sein >= min_verify_hits]

    def export_verify_slug_snapshot_sein(self) -> str:
        """Serialize VerifySlug search_indexer registry state as JSON snapshot."""
        crt_sein_verify_rows = [
            {
                "id": r.verify_slug_id,
                "stage": r.certificates_sein_stage,
                "verify_hits": r.verify_hits_sein,
                "score": r.compute_verify_slug_score_sein(),
            }
            for r in self._crt_sein_verify_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "search_indexer", "entity": "VerifySlug", "rows": crt_sein_verify_rows}, indent=2)

@dataclass
class CertificatesSearchIndexerIssuerClaimRecord:
    """Full-Text Search Indexer record for IssuerClaim in Certificates (CRT)."""
    issuer_claim_id: str
    certificates_sein_stage: str = "REVOKED"
    seal_strength_sein: float = 15.0
    crt_sein_issuer_tags: List[str] = field(default_factory=lambda: ["CRT", "sein", "issuer_claim"])
    crt_sein_issuer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_issuer_claim_score_sein(self, weight: float = 1.5) -> float:
        """Evaluate sein weighted seal_strength score for IssuerClaim."""
        crt_sein_issuer_raw = (self.seal_strength_sein * weight) + 2.0
        crt_sein_issuer_clamped = max(13.0, min(91.0, crt_sein_issuer_raw))
        return round(crt_sein_issuer_clamped, 4)

    def validate_issuer_claim_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify IssuerClaim search_indexer invariants and seal_strength bounds [13.0, 91.0]."""
        crt_sein_issuer_issues: List[str] = []
        if not self.issuer_claim_id:
            crt_sein_issuer_issues.append("CRT-sein-04: missing issuer_claim_id")
        if self.seal_strength_sein < 13.0 or self.seal_strength_sein > 91.0:
            crt_sein_issuer_issues.append(f"CRT-sein-04: seal_strength={self.seal_strength_sein} outside [13.0, 91.0]")
        if self.certificates_sein_stage not in CRT_SEARCH_INDEXER_STATES:
            crt_sein_issuer_issues.append(f"CRT-sein-04: invalid stage {self.certificates_sein_stage}")
        return len(crt_sein_issuer_issues) == 0, crt_sein_issuer_issues


class CertificatesSearchIndexerIssuerClaimProcessor:
    """Full-Text Search Indexer processor for IssuerClaim within Certificates (CRT)."""

    CRT_ISSUER_CLAIM_LIMIT = 91
    CRT_ISSUER_CLAIM_FACTOR = 1.5

    def __init__(self):
        self._crt_sein_issuer_registry: Dict[str, CertificatesSearchIndexerIssuerClaimRecord] = {}
        self._crt_sein_issuer_audit: List[str] = []

    def upsert_issuer_claim_sein(self, rec_id: str, value: float, stage: str = "REVOKED") -> CertificatesSearchIndexerIssuerClaimRecord:
        """Create or update IssuerClaim record with seal_strength in search_indexer."""
        crt_sein_issuer_rec = CertificatesSearchIndexerIssuerClaimRecord(
            issuer_claim_id=rec_id,
            certificates_sein_stage=stage,
            seal_strength_sein=float(value),
        )
        self._crt_sein_issuer_registry[rec_id] = crt_sein_issuer_rec
        self._crt_sein_issuer_audit.append(f"CRT:sein:IssuerClaim:{rec_id}={value:.2f}")
        return crt_sein_issuer_rec

    def audit_issuer_claim_drift(self, crt_sein_issuer_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IssuerClaim threshold drift and integrity digest."""
        crt_sein_issuer_breaches = [x for x in crt_sein_issuer_obs if x < 13.0 or x > 91.0]
        crt_sein_issuer_digest_src = f"CRT:sein:IssuerClaim:{len(crt_sein_issuer_obs)}:{len(crt_sein_issuer_breaches)}"
        crt_sein_issuer_digest = hashlib.sha256(crt_sein_issuer_digest_src.encode("utf-8")).hexdigest()[:16]
        crt_sein_issuer_ratio = round(len(crt_sein_issuer_breaches) / float(len(crt_sein_issuer_obs)), 4) if crt_sein_issuer_obs else 0.0
        return {
            "entity": "IssuerClaim",
            "total": len(crt_sein_issuer_obs),
            "breaches": len(crt_sein_issuer_breaches),
            "breach_ratio": crt_sein_issuer_ratio,
            "digest": crt_sein_issuer_digest,
        }

    def filter_issuer_claim_above_sein(self, min_seal_strength: float = 23.5) -> List[CertificatesSearchIndexerIssuerClaimRecord]:
        """Return IssuerClaim records in search_indexer where seal_strength_sein >= threshold."""
        return [r for r in self._crt_sein_issuer_registry.values() if r.seal_strength_sein >= min_seal_strength]

    def export_issuer_claim_snapshot_sein(self) -> str:
        """Serialize IssuerClaim search_indexer registry state as JSON snapshot."""
        crt_sein_issuer_rows = [
            {
                "id": r.issuer_claim_id,
                "stage": r.certificates_sein_stage,
                "seal_strength": r.seal_strength_sein,
                "score": r.compute_issuer_claim_score_sein(),
            }
            for r in self._crt_sein_issuer_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "search_indexer", "entity": "IssuerClaim", "rows": crt_sein_issuer_rows}, indent=2)

@dataclass
class CertificatesSearchIndexerTemplateCanvasRecord:
    """Full-Text Search Indexer record for TemplateCanvas in Certificates (CRT)."""
    template_canvas_id: str
    certificates_sein_stage: str = "QUEUED"
    render_ms_sein: float = 27.9
    crt_sein_templa_tags: List[str] = field(default_factory=lambda: ["CRT", "sein", "template_canvas"])
    crt_sein_templa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_template_canvas_score_sein(self, weight: float = 1.67) -> float:
        """Evaluate sein weighted render_ms score for TemplateCanvas."""
        crt_sein_templa_raw = (self.render_ms_sein * weight) + 3.9
        crt_sein_templa_clamped = max(24.0, min(120.0, crt_sein_templa_raw))
        return round(crt_sein_templa_clamped, 4)

    def validate_template_canvas_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TemplateCanvas search_indexer invariants and render_ms bounds [24.0, 120.0]."""
        crt_sein_templa_issues: List[str] = []
        if not self.template_canvas_id:
            crt_sein_templa_issues.append("CRT-sein-05: missing template_canvas_id")
        if self.render_ms_sein < 24.0 or self.render_ms_sein > 120.0:
            crt_sein_templa_issues.append(f"CRT-sein-05: render_ms={self.render_ms_sein} outside [24.0, 120.0]")
        if self.certificates_sein_stage not in CRT_SEARCH_INDEXER_STATES:
            crt_sein_templa_issues.append(f"CRT-sein-05: invalid stage {self.certificates_sein_stage}")
        return len(crt_sein_templa_issues) == 0, crt_sein_templa_issues


class CertificatesSearchIndexerTemplateCanvasProcessor:
    """Full-Text Search Indexer processor for TemplateCanvas within Certificates (CRT)."""

    CRT_TEMPLATE_CANVAS_LIMIT = 120
    CRT_TEMPLATE_CANVAS_FACTOR = 1.67

    def __init__(self):
        self._crt_sein_templa_registry: Dict[str, CertificatesSearchIndexerTemplateCanvasRecord] = {}
        self._crt_sein_templa_audit: List[str] = []

    def upsert_template_canvas_sein(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesSearchIndexerTemplateCanvasRecord:
        """Create or update TemplateCanvas record with render_ms in search_indexer."""
        crt_sein_templa_rec = CertificatesSearchIndexerTemplateCanvasRecord(
            template_canvas_id=rec_id,
            certificates_sein_stage=stage,
            render_ms_sein=float(value),
        )
        self._crt_sein_templa_registry[rec_id] = crt_sein_templa_rec
        self._crt_sein_templa_audit.append(f"CRT:sein:TemplateCanvas:{rec_id}={value:.2f}")
        return crt_sein_templa_rec

    def entropy_template_canvas_buckets(self, crt_sein_templa_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TemplateCanvas."""
        if not crt_sein_templa_points:
            return {"entity": "TemplateCanvas", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        crt_sein_templa_lo, crt_sein_templa_hi = min(crt_sein_templa_points), max(crt_sein_templa_points)
        crt_sein_templa_span = (crt_sein_templa_hi - crt_sein_templa_lo) or 1.0
        crt_sein_templa_hist = [0] * bins
        for crt_sein_templa_p in crt_sein_templa_points:
            crt_sein_templa_bi = min(bins - 1, int(((crt_sein_templa_p - crt_sein_templa_lo) / crt_sein_templa_span) * bins))
            crt_sein_templa_hist[crt_sein_templa_bi] += 1
        crt_sein_templa_tot = float(len(crt_sein_templa_points))
        crt_sein_templa_ent = -sum((c / crt_sein_templa_tot) * math.log2(c / crt_sein_templa_tot) for c in crt_sein_templa_hist if c > 0)
        return {
            "entity": "TemplateCanvas",
            "bins": crt_sein_templa_hist,
            "entropy": round(crt_sein_templa_ent, 4),
        }

    def filter_template_canvas_above_sein(self, min_render_ms: float = 38.0) -> List[CertificatesSearchIndexerTemplateCanvasRecord]:
        """Return TemplateCanvas records in search_indexer where render_ms_sein >= threshold."""
        return [r for r in self._crt_sein_templa_registry.values() if r.render_ms_sein >= min_render_ms]

    def export_template_canvas_snapshot_sein(self) -> str:
        """Serialize TemplateCanvas search_indexer registry state as JSON snapshot."""
        crt_sein_templa_rows = [
            {
                "id": r.template_canvas_id,
                "stage": r.certificates_sein_stage,
                "render_ms": r.render_ms_sein,
                "score": r.compute_template_canvas_score_sein(),
            }
            for r in self._crt_sein_templa_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "search_indexer", "entity": "TemplateCanvas", "rows": crt_sein_templa_rows}, indent=2)

@dataclass
class CertificatesSearchIndexerRevokeNoticeRecord:
    """Full-Text Search Indexer record for RevokeNotice in Certificates (CRT)."""
    revoke_notice_id: str
    certificates_sein_stage: str = "RENDERED"
    dpi_scale_sein: float = 11.1
    crt_sein_revoke_tags: List[str] = field(default_factory=lambda: ["CRT", "sein", "revoke_notice"])
    crt_sein_revoke_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_revoke_notice_score_sein(self, weight: float = 1.84) -> float:
        """Evaluate sein weighted dpi_scale score for RevokeNotice."""
        crt_sein_revoke_raw = (self.dpi_scale_sein * weight) + 1.1
        crt_sein_revoke_clamped = max(10.0, min(149.0, crt_sein_revoke_raw))
        return round(crt_sein_revoke_clamped, 4)

    def validate_revoke_notice_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RevokeNotice search_indexer invariants and dpi_scale bounds [10.0, 149.0]."""
        crt_sein_revoke_issues: List[str] = []
        if not self.revoke_notice_id:
            crt_sein_revoke_issues.append("CRT-sein-06: missing revoke_notice_id")
        if self.dpi_scale_sein < 10.0 or self.dpi_scale_sein > 149.0:
            crt_sein_revoke_issues.append(f"CRT-sein-06: dpi_scale={self.dpi_scale_sein} outside [10.0, 149.0]")
        if self.certificates_sein_stage not in CRT_SEARCH_INDEXER_STATES:
            crt_sein_revoke_issues.append(f"CRT-sein-06: invalid stage {self.certificates_sein_stage}")
        return len(crt_sein_revoke_issues) == 0, crt_sein_revoke_issues


class CertificatesSearchIndexerRevokeNoticeProcessor:
    """Full-Text Search Indexer processor for RevokeNotice within Certificates (CRT)."""

    CRT_REVOKE_NOTICE_LIMIT = 149
    CRT_REVOKE_NOTICE_FACTOR = 1.84

    def __init__(self):
        self._crt_sein_revoke_registry: Dict[str, CertificatesSearchIndexerRevokeNoticeRecord] = {}
        self._crt_sein_revoke_audit: List[str] = []

    def upsert_revoke_notice_sein(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesSearchIndexerRevokeNoticeRecord:
        """Create or update RevokeNotice record with dpi_scale in search_indexer."""
        crt_sein_revoke_rec = CertificatesSearchIndexerRevokeNoticeRecord(
            revoke_notice_id=rec_id,
            certificates_sein_stage=stage,
            dpi_scale_sein=float(value),
        )
        self._crt_sein_revoke_registry[rec_id] = crt_sein_revoke_rec
        self._crt_sein_revoke_audit.append(f"CRT:sein:RevokeNotice:{rec_id}={value:.2f}")
        return crt_sein_revoke_rec

    def evaluate_revoke_notice_cohort(self, crt_sein_revoke_samples: List[float]) -> Dict[str, Any]:
        """Compute RevokeNotice cohort dispersion and z-score outlier count."""
        if not crt_sein_revoke_samples:
            return {"entity": "RevokeNotice", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        crt_sein_revoke_scaled = [round((v * self.CRT_REVOKE_NOTICE_FACTOR) + 1.1, 4) for v in crt_sein_revoke_samples]
        crt_sein_revoke_n = len(crt_sein_revoke_scaled)
        crt_sein_revoke_mean = sum(crt_sein_revoke_scaled) / float(crt_sein_revoke_n)
        crt_sein_revoke_var = sum((x - crt_sein_revoke_mean) ** 2 for x in crt_sein_revoke_scaled) / float(crt_sein_revoke_n)
        crt_sein_revoke_std = math.sqrt(crt_sein_revoke_var) or 1e-6
        crt_sein_revoke_outliers = sum(1 for x in crt_sein_revoke_scaled if abs(x - crt_sein_revoke_mean) > 2.0 * crt_sein_revoke_std)
        return {
            "entity": "RevokeNotice",
            "metric": "dpi_scale",
            "count": crt_sein_revoke_n,
            "mean": round(crt_sein_revoke_mean, 4),
            "std_dev": round(crt_sein_revoke_std, 4),
            "outliers": crt_sein_revoke_outliers,
        }

    def filter_revoke_notice_above_sein(self, min_dpi_scale: float = 27.5) -> List[CertificatesSearchIndexerRevokeNoticeRecord]:
        """Return RevokeNotice records in search_indexer where dpi_scale_sein >= threshold."""
        return [r for r in self._crt_sein_revoke_registry.values() if r.dpi_scale_sein >= min_dpi_scale]

    def export_revoke_notice_snapshot_sein(self) -> str:
        """Serialize RevokeNotice search_indexer registry state as JSON snapshot."""
        crt_sein_revoke_rows = [
            {
                "id": r.revoke_notice_id,
                "stage": r.certificates_sein_stage,
                "dpi_scale": r.dpi_scale_sein,
                "score": r.compute_revoke_notice_score_sein(),
            }
            for r in self._crt_sein_revoke_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "search_indexer", "entity": "RevokeNotice", "rows": crt_sein_revoke_rows}, indent=2)
