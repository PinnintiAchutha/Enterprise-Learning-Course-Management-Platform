"""Enterprise LMS Certificates: Finite State Machine Engine.

Domain Code: CRT | Module: certificates.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for VectorDiploma, SealSignature, and VerifySlug.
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

CRT_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
CRT_WORKFLOW_STATE_MACHINE_SEED = 261
CRT_WORKFLOW_STATE_MACHINE_STATES = ('QUEUED', 'RENDERED', 'ISSUED', 'REVOKED')
CRT_WORKFLOW_STATE_MACHINE_METRICS = ('render_ms', 'dpi_scale', 'verify_hits', 'seal_strength')


@dataclass
class CertificatesWorkflowStateMachineDescriptor:
    """Typed descriptor for Certificates VectorDiploma (CRT)."""
    certificates_uid: str = field(default_factory=lambda: f"CRT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "VectorDiploma"
    lifecycle_state: str = "QUEUED"
    render_ms: float = 0.36
    dpi_scale: float = 2.05
    verify_hits: float = 91.0
    seal_strength: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["certificates", "crt", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crt(self) -> str:
        """Generate deterministic SHA-256 signature for VectorDiploma."""
        raw_str = f"{self.certificates_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.render_ms:.4f}|crt_workflow_state_machine_261"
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

class CertificatesWorkflowStateMachineMachine:
    """Deterministic finite state machine for Certificates (CRT)."""

    TRANSITIONS_CRT: Dict[str, Set[str]] = {
        "QUEUED": {"RENDERED", "REVOKED"},
        "RENDERED": {"ISSUED", "REVOKED"},
        "ISSUED": {"REVOKED", "RENDERED"},
        "REVOKED": set(),
    }

    def __init__(self):
        self._certificates_states: Dict[str, str] = {}
        self._certificates_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_vector_diploma_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_seal_signature(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for SealSignature to target_state."""
        current = self._certificates_states.get(entity_id, "QUEUED")
        allowed = self.TRANSITIONS_CRT.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed certificates transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked certificates transition {current} -> {target_state}"
        self._certificates_states[entity_id] = target_state
        self._certificates_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CertificatesWorkflowStateMachineVectorDiplomaRecord:
    """Finite State Machine Engine record for VectorDiploma in Certificates (CRT)."""
    vector_diploma_id: str
    certificates_wostma_stage: str = "QUEUED"
    render_ms_wostma: float = 15.1
    crt_wostma_vector_tags: List[str] = field(default_factory=lambda: ["CRT", "wostma", "vector_diploma"])
    crt_wostma_vector_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vector_diploma_score_wostma(self, weight: float = 1.06) -> float:
        """Evaluate wostma weighted render_ms score for VectorDiploma."""
        crt_wostma_vector_raw = (self.render_ms_wostma * weight) + 3.1
        crt_wostma_vector_clamped = max(12.0, min(161.0, crt_wostma_vector_raw))
        return round(crt_wostma_vector_clamped, 4)

    def validate_vector_diploma_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify VectorDiploma workflow_state_machine invariants and render_ms bounds [12.0, 161.0]."""
        crt_wostma_vector_issues: List[str] = []
        if not self.vector_diploma_id:
            crt_wostma_vector_issues.append("CRT-wostma-01: missing vector_diploma_id")
        if self.render_ms_wostma < 12.0 or self.render_ms_wostma > 161.0:
            crt_wostma_vector_issues.append(f"CRT-wostma-01: render_ms={self.render_ms_wostma} outside [12.0, 161.0]")
        if self.certificates_wostma_stage not in CRT_WORKFLOW_STATE_MACHINE_STATES:
            crt_wostma_vector_issues.append(f"CRT-wostma-01: invalid stage {self.certificates_wostma_stage}")
        return len(crt_wostma_vector_issues) == 0, crt_wostma_vector_issues


class CertificatesWorkflowStateMachineVectorDiplomaProcessor:
    """Finite State Machine Engine processor for VectorDiploma within Certificates (CRT)."""

    CRT_VECTOR_DIPLOMA_LIMIT = 161
    CRT_VECTOR_DIPLOMA_FACTOR = 1.06

    def __init__(self):
        self._crt_wostma_vector_registry: Dict[str, CertificatesWorkflowStateMachineVectorDiplomaRecord] = {}
        self._crt_wostma_vector_audit: List[str] = []

    def upsert_vector_diploma_wostma(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesWorkflowStateMachineVectorDiplomaRecord:
        """Create or update VectorDiploma record with render_ms in workflow_state_machine."""
        crt_wostma_vector_rec = CertificatesWorkflowStateMachineVectorDiplomaRecord(
            vector_diploma_id=rec_id,
            certificates_wostma_stage=stage,
            render_ms_wostma=float(value),
        )
        self._crt_wostma_vector_registry[rec_id] = crt_wostma_vector_rec
        self._crt_wostma_vector_audit.append(f"CRT:wostma:VectorDiploma:{rec_id}={value:.2f}")
        return crt_wostma_vector_rec

    def smooth_vector_diploma_series(self, crt_wostma_vector_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over VectorDiploma render_ms time series."""
        if not crt_wostma_vector_series:
            return {"entity": "VectorDiploma", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        crt_wostma_vector_ema = crt_wostma_vector_series[0] * self.CRT_VECTOR_DIPLOMA_FACTOR
        crt_wostma_vector_prev = crt_wostma_vector_ema
        for crt_wostma_vector_pt in crt_wostma_vector_series[1:]:
            crt_wostma_vector_prev = crt_wostma_vector_ema
            crt_wostma_vector_adj = (crt_wostma_vector_pt * self.CRT_VECTOR_DIPLOMA_FACTOR) + 3.1
            crt_wostma_vector_ema = (alpha * crt_wostma_vector_adj) + ((1.0 - alpha) * crt_wostma_vector_ema)
        return {
            "entity": "VectorDiploma",
            "metric": "render_ms",
            "ema": round(crt_wostma_vector_ema, 4),
            "slope": round(crt_wostma_vector_ema - crt_wostma_vector_prev, 4),
        }

    def filter_vector_diploma_above_wostma(self, min_render_ms: float = 12.0) -> List[CertificatesWorkflowStateMachineVectorDiplomaRecord]:
        """Return VectorDiploma records in workflow_state_machine where render_ms_wostma >= threshold."""
        return [r for r in self._crt_wostma_vector_registry.values() if r.render_ms_wostma >= min_render_ms]

    def export_vector_diploma_snapshot_wostma(self) -> str:
        """Serialize VectorDiploma workflow_state_machine registry state as JSON snapshot."""
        crt_wostma_vector_rows = [
            {
                "id": r.vector_diploma_id,
                "stage": r.certificates_wostma_stage,
                "render_ms": r.render_ms_wostma,
                "score": r.compute_vector_diploma_score_wostma(),
            }
            for r in self._crt_wostma_vector_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "workflow_state_machine", "entity": "VectorDiploma", "rows": crt_wostma_vector_rows}, indent=2)

@dataclass
class CertificatesWorkflowStateMachineSealSignatureRecord:
    """Finite State Machine Engine record for SealSignature in Certificates (CRT)."""
    seal_signature_id: str
    certificates_wostma_stage: str = "RENDERED"
    dpi_scale_wostma: float = 24.0
    crt_wostma_seal_s_tags: List[str] = field(default_factory=lambda: ["CRT", "wostma", "seal_signature"])
    crt_wostma_seal_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seal_signature_score_wostma(self, weight: float = 1.23) -> float:
        """Evaluate wostma weighted dpi_scale score for SealSignature."""
        crt_wostma_seal_s_raw = (self.dpi_scale_wostma * weight) + 1.0
        crt_wostma_seal_s_clamped = max(23.0, min(190.0, crt_wostma_seal_s_raw))
        return round(crt_wostma_seal_s_clamped, 4)

    def validate_seal_signature_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SealSignature workflow_state_machine invariants and dpi_scale bounds [23.0, 190.0]."""
        crt_wostma_seal_s_issues: List[str] = []
        if not self.seal_signature_id:
            crt_wostma_seal_s_issues.append("CRT-wostma-02: missing seal_signature_id")
        if self.dpi_scale_wostma < 23.0 or self.dpi_scale_wostma > 190.0:
            crt_wostma_seal_s_issues.append(f"CRT-wostma-02: dpi_scale={self.dpi_scale_wostma} outside [23.0, 190.0]")
        if self.certificates_wostma_stage not in CRT_WORKFLOW_STATE_MACHINE_STATES:
            crt_wostma_seal_s_issues.append(f"CRT-wostma-02: invalid stage {self.certificates_wostma_stage}")
        return len(crt_wostma_seal_s_issues) == 0, crt_wostma_seal_s_issues


class CertificatesWorkflowStateMachineSealSignatureProcessor:
    """Finite State Machine Engine processor for SealSignature within Certificates (CRT)."""

    CRT_SEAL_SIGNATURE_LIMIT = 190
    CRT_SEAL_SIGNATURE_FACTOR = 1.23

    def __init__(self):
        self._crt_wostma_seal_s_registry: Dict[str, CertificatesWorkflowStateMachineSealSignatureRecord] = {}
        self._crt_wostma_seal_s_audit: List[str] = []

    def upsert_seal_signature_wostma(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesWorkflowStateMachineSealSignatureRecord:
        """Create or update SealSignature record with dpi_scale in workflow_state_machine."""
        crt_wostma_seal_s_rec = CertificatesWorkflowStateMachineSealSignatureRecord(
            seal_signature_id=rec_id,
            certificates_wostma_stage=stage,
            dpi_scale_wostma=float(value),
        )
        self._crt_wostma_seal_s_registry[rec_id] = crt_wostma_seal_s_rec
        self._crt_wostma_seal_s_audit.append(f"CRT:wostma:SealSignature:{rec_id}={value:.2f}")
        return crt_wostma_seal_s_rec

    def quantiles_seal_signature_band(self, crt_wostma_seal_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SealSignature dpi_scale."""
        if not crt_wostma_seal_s_values:
            return {"entity": "SealSignature", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crt_wostma_seal_s_sorted = sorted(round(v * self.CRT_SEAL_SIGNATURE_FACTOR + 1.0, 4) for v in crt_wostma_seal_s_values)
        crt_wostma_seal_s_k = len(crt_wostma_seal_s_sorted) - 1
        crt_wostma_seal_s_p25 = crt_wostma_seal_s_sorted[int(0.25 * crt_wostma_seal_s_k)]
        crt_wostma_seal_s_p50 = crt_wostma_seal_s_sorted[int(0.50 * crt_wostma_seal_s_k)]
        crt_wostma_seal_s_p90 = crt_wostma_seal_s_sorted[int(0.90 * crt_wostma_seal_s_k)]
        return {
            "entity": "SealSignature",
            "metric": "dpi_scale",
            "p25": crt_wostma_seal_s_p25,
            "p50": crt_wostma_seal_s_p50,
            "p90": crt_wostma_seal_s_p90,
        }

    def filter_seal_signature_above_wostma(self, min_dpi_scale: float = 26.5) -> List[CertificatesWorkflowStateMachineSealSignatureRecord]:
        """Return SealSignature records in workflow_state_machine where dpi_scale_wostma >= threshold."""
        return [r for r in self._crt_wostma_seal_s_registry.values() if r.dpi_scale_wostma >= min_dpi_scale]

    def export_seal_signature_snapshot_wostma(self) -> str:
        """Serialize SealSignature workflow_state_machine registry state as JSON snapshot."""
        crt_wostma_seal_s_rows = [
            {
                "id": r.seal_signature_id,
                "stage": r.certificates_wostma_stage,
                "dpi_scale": r.dpi_scale_wostma,
                "score": r.compute_seal_signature_score_wostma(),
            }
            for r in self._crt_wostma_seal_s_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "workflow_state_machine", "entity": "SealSignature", "rows": crt_wostma_seal_s_rows}, indent=2)

@dataclass
class CertificatesWorkflowStateMachineVerifySlugRecord:
    """Finite State Machine Engine record for VerifySlug in Certificates (CRT)."""
    verify_slug_id: str
    certificates_wostma_stage: str = "ISSUED"
    verify_hits_wostma: float = 12.6
    crt_wostma_verify_tags: List[str] = field(default_factory=lambda: ["CRT", "wostma", "verify_slug"])
    crt_wostma_verify_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verify_slug_score_wostma(self, weight: float = 1.4) -> float:
        """Evaluate wostma weighted verify_hits score for VerifySlug."""
        crt_wostma_verify_raw = (self.verify_hits_wostma * weight) + 3.6
        crt_wostma_verify_clamped = max(9.0, min(69.0, crt_wostma_verify_raw))
        return round(crt_wostma_verify_clamped, 4)

    def validate_verify_slug_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify VerifySlug workflow_state_machine invariants and verify_hits bounds [9.0, 69.0]."""
        crt_wostma_verify_issues: List[str] = []
        if not self.verify_slug_id:
            crt_wostma_verify_issues.append("CRT-wostma-03: missing verify_slug_id")
        if self.verify_hits_wostma < 9.0 or self.verify_hits_wostma > 69.0:
            crt_wostma_verify_issues.append(f"CRT-wostma-03: verify_hits={self.verify_hits_wostma} outside [9.0, 69.0]")
        if self.certificates_wostma_stage not in CRT_WORKFLOW_STATE_MACHINE_STATES:
            crt_wostma_verify_issues.append(f"CRT-wostma-03: invalid stage {self.certificates_wostma_stage}")
        return len(crt_wostma_verify_issues) == 0, crt_wostma_verify_issues


class CertificatesWorkflowStateMachineVerifySlugProcessor:
    """Finite State Machine Engine processor for VerifySlug within Certificates (CRT)."""

    CRT_VERIFY_SLUG_LIMIT = 69
    CRT_VERIFY_SLUG_FACTOR = 1.4

    def __init__(self):
        self._crt_wostma_verify_registry: Dict[str, CertificatesWorkflowStateMachineVerifySlugRecord] = {}
        self._crt_wostma_verify_audit: List[str] = []

    def upsert_verify_slug_wostma(self, rec_id: str, value: float, stage: str = "ISSUED") -> CertificatesWorkflowStateMachineVerifySlugRecord:
        """Create or update VerifySlug record with verify_hits in workflow_state_machine."""
        crt_wostma_verify_rec = CertificatesWorkflowStateMachineVerifySlugRecord(
            verify_slug_id=rec_id,
            certificates_wostma_stage=stage,
            verify_hits_wostma=float(value),
        )
        self._crt_wostma_verify_registry[rec_id] = crt_wostma_verify_rec
        self._crt_wostma_verify_audit.append(f"CRT:wostma:VerifySlug:{rec_id}={value:.2f}")
        return crt_wostma_verify_rec

    def audit_verify_slug_drift(self, crt_wostma_verify_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VerifySlug threshold drift and integrity digest."""
        crt_wostma_verify_breaches = [x for x in crt_wostma_verify_obs if x < 9.0 or x > 69.0]
        crt_wostma_verify_digest_src = f"CRT:wostma:VerifySlug:{len(crt_wostma_verify_obs)}:{len(crt_wostma_verify_breaches)}"
        crt_wostma_verify_digest = hashlib.sha256(crt_wostma_verify_digest_src.encode("utf-8")).hexdigest()[:16]
        crt_wostma_verify_ratio = round(len(crt_wostma_verify_breaches) / float(len(crt_wostma_verify_obs)), 4) if crt_wostma_verify_obs else 0.0
        return {
            "entity": "VerifySlug",
            "total": len(crt_wostma_verify_obs),
            "breaches": len(crt_wostma_verify_breaches),
            "breach_ratio": crt_wostma_verify_ratio,
            "digest": crt_wostma_verify_digest,
        }

    def filter_verify_slug_above_wostma(self, min_verify_hits: float = 16.0) -> List[CertificatesWorkflowStateMachineVerifySlugRecord]:
        """Return VerifySlug records in workflow_state_machine where verify_hits_wostma >= threshold."""
        return [r for r in self._crt_wostma_verify_registry.values() if r.verify_hits_wostma >= min_verify_hits]

    def export_verify_slug_snapshot_wostma(self) -> str:
        """Serialize VerifySlug workflow_state_machine registry state as JSON snapshot."""
        crt_wostma_verify_rows = [
            {
                "id": r.verify_slug_id,
                "stage": r.certificates_wostma_stage,
                "verify_hits": r.verify_hits_wostma,
                "score": r.compute_verify_slug_score_wostma(),
            }
            for r in self._crt_wostma_verify_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "workflow_state_machine", "entity": "VerifySlug", "rows": crt_wostma_verify_rows}, indent=2)

@dataclass
class CertificatesWorkflowStateMachineIssuerClaimRecord:
    """Finite State Machine Engine record for IssuerClaim in Certificates (CRT)."""
    issuer_claim_id: str
    certificates_wostma_stage: str = "REVOKED"
    seal_strength_wostma: float = 21.5
    crt_wostma_issuer_tags: List[str] = field(default_factory=lambda: ["CRT", "wostma", "issuer_claim"])
    crt_wostma_issuer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_issuer_claim_score_wostma(self, weight: float = 1.57) -> float:
        """Evaluate wostma weighted seal_strength score for IssuerClaim."""
        crt_wostma_issuer_raw = (self.seal_strength_wostma * weight) + 1.5
        crt_wostma_issuer_clamped = max(20.0, min(98.0, crt_wostma_issuer_raw))
        return round(crt_wostma_issuer_clamped, 4)

    def validate_issuer_claim_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify IssuerClaim workflow_state_machine invariants and seal_strength bounds [20.0, 98.0]."""
        crt_wostma_issuer_issues: List[str] = []
        if not self.issuer_claim_id:
            crt_wostma_issuer_issues.append("CRT-wostma-04: missing issuer_claim_id")
        if self.seal_strength_wostma < 20.0 or self.seal_strength_wostma > 98.0:
            crt_wostma_issuer_issues.append(f"CRT-wostma-04: seal_strength={self.seal_strength_wostma} outside [20.0, 98.0]")
        if self.certificates_wostma_stage not in CRT_WORKFLOW_STATE_MACHINE_STATES:
            crt_wostma_issuer_issues.append(f"CRT-wostma-04: invalid stage {self.certificates_wostma_stage}")
        return len(crt_wostma_issuer_issues) == 0, crt_wostma_issuer_issues


class CertificatesWorkflowStateMachineIssuerClaimProcessor:
    """Finite State Machine Engine processor for IssuerClaim within Certificates (CRT)."""

    CRT_ISSUER_CLAIM_LIMIT = 98
    CRT_ISSUER_CLAIM_FACTOR = 1.57

    def __init__(self):
        self._crt_wostma_issuer_registry: Dict[str, CertificatesWorkflowStateMachineIssuerClaimRecord] = {}
        self._crt_wostma_issuer_audit: List[str] = []

    def upsert_issuer_claim_wostma(self, rec_id: str, value: float, stage: str = "REVOKED") -> CertificatesWorkflowStateMachineIssuerClaimRecord:
        """Create or update IssuerClaim record with seal_strength in workflow_state_machine."""
        crt_wostma_issuer_rec = CertificatesWorkflowStateMachineIssuerClaimRecord(
            issuer_claim_id=rec_id,
            certificates_wostma_stage=stage,
            seal_strength_wostma=float(value),
        )
        self._crt_wostma_issuer_registry[rec_id] = crt_wostma_issuer_rec
        self._crt_wostma_issuer_audit.append(f"CRT:wostma:IssuerClaim:{rec_id}={value:.2f}")
        return crt_wostma_issuer_rec

    def entropy_issuer_claim_buckets(self, crt_wostma_issuer_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for IssuerClaim."""
        if not crt_wostma_issuer_points:
            return {"entity": "IssuerClaim", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        crt_wostma_issuer_lo, crt_wostma_issuer_hi = min(crt_wostma_issuer_points), max(crt_wostma_issuer_points)
        crt_wostma_issuer_span = (crt_wostma_issuer_hi - crt_wostma_issuer_lo) or 1.0
        crt_wostma_issuer_hist = [0] * bins
        for crt_wostma_issuer_p in crt_wostma_issuer_points:
            crt_wostma_issuer_bi = min(bins - 1, int(((crt_wostma_issuer_p - crt_wostma_issuer_lo) / crt_wostma_issuer_span) * bins))
            crt_wostma_issuer_hist[crt_wostma_issuer_bi] += 1
        crt_wostma_issuer_tot = float(len(crt_wostma_issuer_points))
        crt_wostma_issuer_ent = -sum((c / crt_wostma_issuer_tot) * math.log2(c / crt_wostma_issuer_tot) for c in crt_wostma_issuer_hist if c > 0)
        return {
            "entity": "IssuerClaim",
            "bins": crt_wostma_issuer_hist,
            "entropy": round(crt_wostma_issuer_ent, 4),
        }

    def filter_issuer_claim_above_wostma(self, min_seal_strength: float = 30.5) -> List[CertificatesWorkflowStateMachineIssuerClaimRecord]:
        """Return IssuerClaim records in workflow_state_machine where seal_strength_wostma >= threshold."""
        return [r for r in self._crt_wostma_issuer_registry.values() if r.seal_strength_wostma >= min_seal_strength]

    def export_issuer_claim_snapshot_wostma(self) -> str:
        """Serialize IssuerClaim workflow_state_machine registry state as JSON snapshot."""
        crt_wostma_issuer_rows = [
            {
                "id": r.issuer_claim_id,
                "stage": r.certificates_wostma_stage,
                "seal_strength": r.seal_strength_wostma,
                "score": r.compute_issuer_claim_score_wostma(),
            }
            for r in self._crt_wostma_issuer_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "workflow_state_machine", "entity": "IssuerClaim", "rows": crt_wostma_issuer_rows}, indent=2)

@dataclass
class CertificatesWorkflowStateMachineTemplateCanvasRecord:
    """Finite State Machine Engine record for TemplateCanvas in Certificates (CRT)."""
    template_canvas_id: str
    certificates_wostma_stage: str = "QUEUED"
    render_ms_wostma: float = 10.1
    crt_wostma_templa_tags: List[str] = field(default_factory=lambda: ["CRT", "wostma", "template_canvas"])
    crt_wostma_templa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_template_canvas_score_wostma(self, weight: float = 1.74) -> float:
        """Evaluate wostma weighted render_ms score for TemplateCanvas."""
        crt_wostma_templa_raw = (self.render_ms_wostma * weight) + 4.1
        crt_wostma_templa_clamped = max(6.0, min(127.0, crt_wostma_templa_raw))
        return round(crt_wostma_templa_clamped, 4)

    def validate_template_canvas_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TemplateCanvas workflow_state_machine invariants and render_ms bounds [6.0, 127.0]."""
        crt_wostma_templa_issues: List[str] = []
        if not self.template_canvas_id:
            crt_wostma_templa_issues.append("CRT-wostma-05: missing template_canvas_id")
        if self.render_ms_wostma < 6.0 or self.render_ms_wostma > 127.0:
            crt_wostma_templa_issues.append(f"CRT-wostma-05: render_ms={self.render_ms_wostma} outside [6.0, 127.0]")
        if self.certificates_wostma_stage not in CRT_WORKFLOW_STATE_MACHINE_STATES:
            crt_wostma_templa_issues.append(f"CRT-wostma-05: invalid stage {self.certificates_wostma_stage}")
        return len(crt_wostma_templa_issues) == 0, crt_wostma_templa_issues


class CertificatesWorkflowStateMachineTemplateCanvasProcessor:
    """Finite State Machine Engine processor for TemplateCanvas within Certificates (CRT)."""

    CRT_TEMPLATE_CANVAS_LIMIT = 127
    CRT_TEMPLATE_CANVAS_FACTOR = 1.74

    def __init__(self):
        self._crt_wostma_templa_registry: Dict[str, CertificatesWorkflowStateMachineTemplateCanvasRecord] = {}
        self._crt_wostma_templa_audit: List[str] = []

    def upsert_template_canvas_wostma(self, rec_id: str, value: float, stage: str = "QUEUED") -> CertificatesWorkflowStateMachineTemplateCanvasRecord:
        """Create or update TemplateCanvas record with render_ms in workflow_state_machine."""
        crt_wostma_templa_rec = CertificatesWorkflowStateMachineTemplateCanvasRecord(
            template_canvas_id=rec_id,
            certificates_wostma_stage=stage,
            render_ms_wostma=float(value),
        )
        self._crt_wostma_templa_registry[rec_id] = crt_wostma_templa_rec
        self._crt_wostma_templa_audit.append(f"CRT:wostma:TemplateCanvas:{rec_id}={value:.2f}")
        return crt_wostma_templa_rec

    def evaluate_template_canvas_cohort(self, crt_wostma_templa_samples: List[float]) -> Dict[str, Any]:
        """Compute TemplateCanvas cohort dispersion and z-score outlier count."""
        if not crt_wostma_templa_samples:
            return {"entity": "TemplateCanvas", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        crt_wostma_templa_scaled = [round((v * self.CRT_TEMPLATE_CANVAS_FACTOR) + 4.1, 4) for v in crt_wostma_templa_samples]
        crt_wostma_templa_n = len(crt_wostma_templa_scaled)
        crt_wostma_templa_mean = sum(crt_wostma_templa_scaled) / float(crt_wostma_templa_n)
        crt_wostma_templa_var = sum((x - crt_wostma_templa_mean) ** 2 for x in crt_wostma_templa_scaled) / float(crt_wostma_templa_n)
        crt_wostma_templa_std = math.sqrt(crt_wostma_templa_var) or 1e-6
        crt_wostma_templa_outliers = sum(1 for x in crt_wostma_templa_scaled if abs(x - crt_wostma_templa_mean) > 2.0 * crt_wostma_templa_std)
        return {
            "entity": "TemplateCanvas",
            "metric": "render_ms",
            "count": crt_wostma_templa_n,
            "mean": round(crt_wostma_templa_mean, 4),
            "std_dev": round(crt_wostma_templa_std, 4),
            "outliers": crt_wostma_templa_outliers,
        }

    def filter_template_canvas_above_wostma(self, min_render_ms: float = 20.0) -> List[CertificatesWorkflowStateMachineTemplateCanvasRecord]:
        """Return TemplateCanvas records in workflow_state_machine where render_ms_wostma >= threshold."""
        return [r for r in self._crt_wostma_templa_registry.values() if r.render_ms_wostma >= min_render_ms]

    def export_template_canvas_snapshot_wostma(self) -> str:
        """Serialize TemplateCanvas workflow_state_machine registry state as JSON snapshot."""
        crt_wostma_templa_rows = [
            {
                "id": r.template_canvas_id,
                "stage": r.certificates_wostma_stage,
                "render_ms": r.render_ms_wostma,
                "score": r.compute_template_canvas_score_wostma(),
            }
            for r in self._crt_wostma_templa_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "workflow_state_machine", "entity": "TemplateCanvas", "rows": crt_wostma_templa_rows}, indent=2)

@dataclass
class CertificatesWorkflowStateMachineRevokeNoticeRecord:
    """Finite State Machine Engine record for RevokeNotice in Certificates (CRT)."""
    revoke_notice_id: str
    certificates_wostma_stage: str = "RENDERED"
    dpi_scale_wostma: float = 19.0
    crt_wostma_revoke_tags: List[str] = field(default_factory=lambda: ["CRT", "wostma", "revoke_notice"])
    crt_wostma_revoke_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_revoke_notice_score_wostma(self, weight: float = 1.06) -> float:
        """Evaluate wostma weighted dpi_scale score for RevokeNotice."""
        crt_wostma_revoke_raw = (self.dpi_scale_wostma * weight) + 2.0
        crt_wostma_revoke_clamped = max(17.0, min(156.0, crt_wostma_revoke_raw))
        return round(crt_wostma_revoke_clamped, 4)

    def validate_revoke_notice_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RevokeNotice workflow_state_machine invariants and dpi_scale bounds [17.0, 156.0]."""
        crt_wostma_revoke_issues: List[str] = []
        if not self.revoke_notice_id:
            crt_wostma_revoke_issues.append("CRT-wostma-06: missing revoke_notice_id")
        if self.dpi_scale_wostma < 17.0 or self.dpi_scale_wostma > 156.0:
            crt_wostma_revoke_issues.append(f"CRT-wostma-06: dpi_scale={self.dpi_scale_wostma} outside [17.0, 156.0]")
        if self.certificates_wostma_stage not in CRT_WORKFLOW_STATE_MACHINE_STATES:
            crt_wostma_revoke_issues.append(f"CRT-wostma-06: invalid stage {self.certificates_wostma_stage}")
        return len(crt_wostma_revoke_issues) == 0, crt_wostma_revoke_issues


class CertificatesWorkflowStateMachineRevokeNoticeProcessor:
    """Finite State Machine Engine processor for RevokeNotice within Certificates (CRT)."""

    CRT_REVOKE_NOTICE_LIMIT = 156
    CRT_REVOKE_NOTICE_FACTOR = 1.06

    def __init__(self):
        self._crt_wostma_revoke_registry: Dict[str, CertificatesWorkflowStateMachineRevokeNoticeRecord] = {}
        self._crt_wostma_revoke_audit: List[str] = []

    def upsert_revoke_notice_wostma(self, rec_id: str, value: float, stage: str = "RENDERED") -> CertificatesWorkflowStateMachineRevokeNoticeRecord:
        """Create or update RevokeNotice record with dpi_scale in workflow_state_machine."""
        crt_wostma_revoke_rec = CertificatesWorkflowStateMachineRevokeNoticeRecord(
            revoke_notice_id=rec_id,
            certificates_wostma_stage=stage,
            dpi_scale_wostma=float(value),
        )
        self._crt_wostma_revoke_registry[rec_id] = crt_wostma_revoke_rec
        self._crt_wostma_revoke_audit.append(f"CRT:wostma:RevokeNotice:{rec_id}={value:.2f}")
        return crt_wostma_revoke_rec

    def smooth_revoke_notice_series(self, crt_wostma_revoke_series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over RevokeNotice dpi_scale time series."""
        if not crt_wostma_revoke_series:
            return {"entity": "RevokeNotice", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        crt_wostma_revoke_ema = crt_wostma_revoke_series[0] * self.CRT_REVOKE_NOTICE_FACTOR
        crt_wostma_revoke_prev = crt_wostma_revoke_ema
        for crt_wostma_revoke_pt in crt_wostma_revoke_series[1:]:
            crt_wostma_revoke_prev = crt_wostma_revoke_ema
            crt_wostma_revoke_adj = (crt_wostma_revoke_pt * self.CRT_REVOKE_NOTICE_FACTOR) + 2.0
            crt_wostma_revoke_ema = (alpha * crt_wostma_revoke_adj) + ((1.0 - alpha) * crt_wostma_revoke_ema)
        return {
            "entity": "RevokeNotice",
            "metric": "dpi_scale",
            "ema": round(crt_wostma_revoke_ema, 4),
            "slope": round(crt_wostma_revoke_ema - crt_wostma_revoke_prev, 4),
        }

    def filter_revoke_notice_above_wostma(self, min_dpi_scale: float = 34.5) -> List[CertificatesWorkflowStateMachineRevokeNoticeRecord]:
        """Return RevokeNotice records in workflow_state_machine where dpi_scale_wostma >= threshold."""
        return [r for r in self._crt_wostma_revoke_registry.values() if r.dpi_scale_wostma >= min_dpi_scale]

    def export_revoke_notice_snapshot_wostma(self) -> str:
        """Serialize RevokeNotice workflow_state_machine registry state as JSON snapshot."""
        crt_wostma_revoke_rows = [
            {
                "id": r.revoke_notice_id,
                "stage": r.certificates_wostma_stage,
                "dpi_scale": r.dpi_scale_wostma,
                "score": r.compute_revoke_notice_score_wostma(),
            }
            for r in self._crt_wostma_revoke_registry.values()
        ]
        return json.dumps({"domain": "certificates", "module": "workflow_state_machine", "entity": "RevokeNotice", "rows": crt_wostma_revoke_rows}, indent=2)
