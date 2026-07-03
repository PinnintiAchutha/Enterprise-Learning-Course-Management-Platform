"""Enterprise LMS Plagiarism: Cryptographic Audit Recorder.

Domain Code: PLG | Module: plagiarism.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_AUDIT_RECORDER_VERSION = "2.6.3"
PLG_AUDIT_RECORDER_SEED = 313
PLG_AUDIT_RECORDER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_AUDIT_RECORDER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismAuditRecorderDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.38
    kgram_overlap: float = 1.65
    ast_distance: float = 53.0
    match_tokens: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_audit_recorder_313"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_plg_map(self) -> Dict[str, Any]:
        """Convert WinnowHash descriptor to canonical dictionary."""
        return {
            "plagiarism_uid": self.plagiarism_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "jaccard_sim": self.jaccard_sim,
            "kgram_overlap": self.kgram_overlap,
            "ast_distance": self.ast_distance,
            "match_tokens": self.match_tokens,
            "signature": self.signature_plg(),
        }

class PlagiarismAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Plagiarism (PLG)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"plg_audit_recorder_313_genesis").hexdigest()
        self._plagiarism_blocks: List[Dict[str, Any]] = []

    def append_winnow_hash_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable WinnowHash audit block linked to previous SHA-256 digest."""
        prev = self._plagiarism_blocks[-1]["block_hash"] if self._plagiarism_blocks else self._genesis
        seq = len(self._plagiarism_blocks) + 1
        body = {
            "seq": seq,
            "domain": "plagiarism",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._plagiarism_blocks.append(body)
        return body

    def verify_ast_fingerprint_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full AstFingerprint ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._plagiarism_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class PlagiarismAuditRecorderWinnowHashRecord:
    """Cryptographic Audit Recorder record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_aure_stage: str = "SCANNED"
    jaccard_sim_aure: float = 18.6
    plg_aure_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "aure", "winnow_hash"])
    plg_aure_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_aure(self, weight: float = 1.58) -> float:
        """Evaluate aure weighted jaccard_sim score for WinnowHash."""
        plg_aure_winnow_raw = (self.jaccard_sim_aure * weight) + 4.6
        plg_aure_winnow_clamped = max(14.0, min(63.0, plg_aure_winnow_raw))
        return round(plg_aure_winnow_clamped, 4)

    def validate_winnow_hash_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash audit_recorder invariants and jaccard_sim bounds [14.0, 63.0]."""
        plg_aure_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_aure_winnow_issues.append("PLG-aure-01: missing winnow_hash_id")
        if self.jaccard_sim_aure < 14.0 or self.jaccard_sim_aure > 63.0:
            plg_aure_winnow_issues.append(f"PLG-aure-01: jaccard_sim={self.jaccard_sim_aure} outside [14.0, 63.0]")
        if self.plagiarism_aure_stage not in PLG_AUDIT_RECORDER_STATES:
            plg_aure_winnow_issues.append(f"PLG-aure-01: invalid stage {self.plagiarism_aure_stage}")
        return len(plg_aure_winnow_issues) == 0, plg_aure_winnow_issues


class PlagiarismAuditRecorderWinnowHashProcessor:
    """Cryptographic Audit Recorder processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 63
    PLG_WINNOW_HASH_FACTOR = 1.58

    def __init__(self):
        self._plg_aure_winnow_registry: Dict[str, PlagiarismAuditRecorderWinnowHashRecord] = {}
        self._plg_aure_winnow_audit: List[str] = []

    def upsert_winnow_hash_aure(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismAuditRecorderWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in audit_recorder."""
        plg_aure_winnow_rec = PlagiarismAuditRecorderWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_aure_stage=stage,
            jaccard_sim_aure=float(value),
        )
        self._plg_aure_winnow_registry[rec_id] = plg_aure_winnow_rec
        self._plg_aure_winnow_audit.append(f"PLG:aure:WinnowHash:{rec_id}={value:.2f}")
        return plg_aure_winnow_rec

    def audit_winnow_hash_drift(self, plg_aure_winnow_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WinnowHash threshold drift and integrity digest."""
        plg_aure_winnow_breaches = [x for x in plg_aure_winnow_obs if x < 14.0 or x > 63.0]
        plg_aure_winnow_digest_src = f"PLG:aure:WinnowHash:{len(plg_aure_winnow_obs)}:{len(plg_aure_winnow_breaches)}"
        plg_aure_winnow_digest = hashlib.sha256(plg_aure_winnow_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_aure_winnow_ratio = round(len(plg_aure_winnow_breaches) / float(len(plg_aure_winnow_obs)), 4) if plg_aure_winnow_obs else 0.0
        return {
            "entity": "WinnowHash",
            "total": len(plg_aure_winnow_obs),
            "breaches": len(plg_aure_winnow_breaches),
            "breach_ratio": plg_aure_winnow_ratio,
            "digest": plg_aure_winnow_digest,
        }

    def filter_winnow_hash_above_aure(self, min_jaccard_sim: float = 14.0) -> List[PlagiarismAuditRecorderWinnowHashRecord]:
        """Return WinnowHash records in audit_recorder where jaccard_sim_aure >= threshold."""
        return [r for r in self._plg_aure_winnow_registry.values() if r.jaccard_sim_aure >= min_jaccard_sim]

    def export_winnow_hash_snapshot_aure(self) -> str:
        """Serialize WinnowHash audit_recorder registry state as JSON snapshot."""
        plg_aure_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_aure_stage,
                "jaccard_sim": r.jaccard_sim_aure,
                "score": r.compute_winnow_hash_score_aure(),
            }
            for r in self._plg_aure_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "audit_recorder", "entity": "WinnowHash", "rows": plg_aure_winnow_rows}, indent=2)

@dataclass
class PlagiarismAuditRecorderAstFingerprintRecord:
    """Cryptographic Audit Recorder record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_aure_stage: str = "COMPARED"
    kgram_overlap_aure: float = 28.0
    plg_aure_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "aure", "ast_fingerprint"])
    plg_aure_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_aure(self, weight: float = 1.75) -> float:
        """Evaluate aure weighted kgram_overlap score for AstFingerprint."""
        plg_aure_ast_fi_raw = (self.kgram_overlap_aure * weight) + 3.0
        plg_aure_ast_fi_clamped = max(25.0, min(92.0, plg_aure_ast_fi_raw))
        return round(plg_aure_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint audit_recorder invariants and kgram_overlap bounds [25.0, 92.0]."""
        plg_aure_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_aure_ast_fi_issues.append("PLG-aure-02: missing ast_fingerprint_id")
        if self.kgram_overlap_aure < 25.0 or self.kgram_overlap_aure > 92.0:
            plg_aure_ast_fi_issues.append(f"PLG-aure-02: kgram_overlap={self.kgram_overlap_aure} outside [25.0, 92.0]")
        if self.plagiarism_aure_stage not in PLG_AUDIT_RECORDER_STATES:
            plg_aure_ast_fi_issues.append(f"PLG-aure-02: invalid stage {self.plagiarism_aure_stage}")
        return len(plg_aure_ast_fi_issues) == 0, plg_aure_ast_fi_issues


class PlagiarismAuditRecorderAstFingerprintProcessor:
    """Cryptographic Audit Recorder processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 92
    PLG_AST_FINGERPRINT_FACTOR = 1.75

    def __init__(self):
        self._plg_aure_ast_fi_registry: Dict[str, PlagiarismAuditRecorderAstFingerprintRecord] = {}
        self._plg_aure_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_aure(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismAuditRecorderAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in audit_recorder."""
        plg_aure_ast_fi_rec = PlagiarismAuditRecorderAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_aure_stage=stage,
            kgram_overlap_aure=float(value),
        )
        self._plg_aure_ast_fi_registry[rec_id] = plg_aure_ast_fi_rec
        self._plg_aure_ast_fi_audit.append(f"PLG:aure:AstFingerprint:{rec_id}={value:.2f}")
        return plg_aure_ast_fi_rec

    def entropy_ast_fingerprint_buckets(self, plg_aure_ast_fi_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AstFingerprint."""
        if not plg_aure_ast_fi_points:
            return {"entity": "AstFingerprint", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        plg_aure_ast_fi_lo, plg_aure_ast_fi_hi = min(plg_aure_ast_fi_points), max(plg_aure_ast_fi_points)
        plg_aure_ast_fi_span = (plg_aure_ast_fi_hi - plg_aure_ast_fi_lo) or 1.0
        plg_aure_ast_fi_hist = [0] * bins
        for plg_aure_ast_fi_p in plg_aure_ast_fi_points:
            plg_aure_ast_fi_bi = min(bins - 1, int(((plg_aure_ast_fi_p - plg_aure_ast_fi_lo) / plg_aure_ast_fi_span) * bins))
            plg_aure_ast_fi_hist[plg_aure_ast_fi_bi] += 1
        plg_aure_ast_fi_tot = float(len(plg_aure_ast_fi_points))
        plg_aure_ast_fi_ent = -sum((c / plg_aure_ast_fi_tot) * math.log2(c / plg_aure_ast_fi_tot) for c in plg_aure_ast_fi_hist if c > 0)
        return {
            "entity": "AstFingerprint",
            "bins": plg_aure_ast_fi_hist,
            "entropy": round(plg_aure_ast_fi_ent, 4),
        }

    def filter_ast_fingerprint_above_aure(self, min_kgram_overlap: float = 28.5) -> List[PlagiarismAuditRecorderAstFingerprintRecord]:
        """Return AstFingerprint records in audit_recorder where kgram_overlap_aure >= threshold."""
        return [r for r in self._plg_aure_ast_fi_registry.values() if r.kgram_overlap_aure >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_aure(self) -> str:
        """Serialize AstFingerprint audit_recorder registry state as JSON snapshot."""
        plg_aure_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_aure_stage,
                "kgram_overlap": r.kgram_overlap_aure,
                "score": r.compute_ast_fingerprint_score_aure(),
            }
            for r in self._plg_aure_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "audit_recorder", "entity": "AstFingerprint", "rows": plg_aure_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismAuditRecorderNgramWindowRecord:
    """Cryptographic Audit Recorder record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_aure_stage: str = "FLAGGED"
    ast_distance_aure: float = 12.4
    plg_aure_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "aure", "ngram_window"])
    plg_aure_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_aure(self, weight: float = 1.07) -> float:
        """Evaluate aure weighted ast_distance score for NgramWindow."""
        plg_aure_ngram__raw = (self.ast_distance_aure * weight) + 1.4
        plg_aure_ngram__clamped = max(11.0, min(121.0, plg_aure_ngram__raw))
        return round(plg_aure_ngram__clamped, 4)

    def validate_ngram_window_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow audit_recorder invariants and ast_distance bounds [11.0, 121.0]."""
        plg_aure_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_aure_ngram__issues.append("PLG-aure-03: missing ngram_window_id")
        if self.ast_distance_aure < 11.0 or self.ast_distance_aure > 121.0:
            plg_aure_ngram__issues.append(f"PLG-aure-03: ast_distance={self.ast_distance_aure} outside [11.0, 121.0]")
        if self.plagiarism_aure_stage not in PLG_AUDIT_RECORDER_STATES:
            plg_aure_ngram__issues.append(f"PLG-aure-03: invalid stage {self.plagiarism_aure_stage}")
        return len(plg_aure_ngram__issues) == 0, plg_aure_ngram__issues


class PlagiarismAuditRecorderNgramWindowProcessor:
    """Cryptographic Audit Recorder processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 121
    PLG_NGRAM_WINDOW_FACTOR = 1.07

    def __init__(self):
        self._plg_aure_ngram__registry: Dict[str, PlagiarismAuditRecorderNgramWindowRecord] = {}
        self._plg_aure_ngram__audit: List[str] = []

    def upsert_ngram_window_aure(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismAuditRecorderNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in audit_recorder."""
        plg_aure_ngram__rec = PlagiarismAuditRecorderNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_aure_stage=stage,
            ast_distance_aure=float(value),
        )
        self._plg_aure_ngram__registry[rec_id] = plg_aure_ngram__rec
        self._plg_aure_ngram__audit.append(f"PLG:aure:NgramWindow:{rec_id}={value:.2f}")
        return plg_aure_ngram__rec

    def evaluate_ngram_window_cohort(self, plg_aure_ngram__samples: List[float]) -> Dict[str, Any]:
        """Compute NgramWindow cohort dispersion and z-score outlier count."""
        if not plg_aure_ngram__samples:
            return {"entity": "NgramWindow", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        plg_aure_ngram__scaled = [round((v * self.PLG_NGRAM_WINDOW_FACTOR) + 1.4, 4) for v in plg_aure_ngram__samples]
        plg_aure_ngram__n = len(plg_aure_ngram__scaled)
        plg_aure_ngram__mean = sum(plg_aure_ngram__scaled) / float(plg_aure_ngram__n)
        plg_aure_ngram__var = sum((x - plg_aure_ngram__mean) ** 2 for x in plg_aure_ngram__scaled) / float(plg_aure_ngram__n)
        plg_aure_ngram__std = math.sqrt(plg_aure_ngram__var) or 1e-6
        plg_aure_ngram__outliers = sum(1 for x in plg_aure_ngram__scaled if abs(x - plg_aure_ngram__mean) > 2.0 * plg_aure_ngram__std)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "count": plg_aure_ngram__n,
            "mean": round(plg_aure_ngram__mean, 4),
            "std_dev": round(plg_aure_ngram__std, 4),
            "outliers": plg_aure_ngram__outliers,
        }

    def filter_ngram_window_above_aure(self, min_ast_distance: float = 18.0) -> List[PlagiarismAuditRecorderNgramWindowRecord]:
        """Return NgramWindow records in audit_recorder where ast_distance_aure >= threshold."""
        return [r for r in self._plg_aure_ngram__registry.values() if r.ast_distance_aure >= min_ast_distance]

    def export_ngram_window_snapshot_aure(self) -> str:
        """Serialize NgramWindow audit_recorder registry state as JSON snapshot."""
        plg_aure_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_aure_stage,
                "ast_distance": r.ast_distance_aure,
                "score": r.compute_ngram_window_score_aure(),
            }
            for r in self._plg_aure_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "audit_recorder", "entity": "NgramWindow", "rows": plg_aure_ngram__rows}, indent=2)

@dataclass
class PlagiarismAuditRecorderSimilarityPairRecord:
    """Cryptographic Audit Recorder record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_aure_stage: str = "CLEARED"
    match_tokens_aure: float = 26.5
    plg_aure_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "aure", "similarity_pair"])
    plg_aure_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_aure(self, weight: float = 1.24) -> float:
        """Evaluate aure weighted match_tokens score for SimilarityPair."""
        plg_aure_simila_raw = (self.match_tokens_aure * weight) + 4.5
        plg_aure_simila_clamped = max(22.0, min(150.0, plg_aure_simila_raw))
        return round(plg_aure_simila_clamped, 4)

    def validate_similarity_pair_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair audit_recorder invariants and match_tokens bounds [22.0, 150.0]."""
        plg_aure_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_aure_simila_issues.append("PLG-aure-04: missing similarity_pair_id")
        if self.match_tokens_aure < 22.0 or self.match_tokens_aure > 150.0:
            plg_aure_simila_issues.append(f"PLG-aure-04: match_tokens={self.match_tokens_aure} outside [22.0, 150.0]")
        if self.plagiarism_aure_stage not in PLG_AUDIT_RECORDER_STATES:
            plg_aure_simila_issues.append(f"PLG-aure-04: invalid stage {self.plagiarism_aure_stage}")
        return len(plg_aure_simila_issues) == 0, plg_aure_simila_issues


class PlagiarismAuditRecorderSimilarityPairProcessor:
    """Cryptographic Audit Recorder processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 150
    PLG_SIMILARITY_PAIR_FACTOR = 1.24

    def __init__(self):
        self._plg_aure_simila_registry: Dict[str, PlagiarismAuditRecorderSimilarityPairRecord] = {}
        self._plg_aure_simila_audit: List[str] = []

    def upsert_similarity_pair_aure(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismAuditRecorderSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in audit_recorder."""
        plg_aure_simila_rec = PlagiarismAuditRecorderSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_aure_stage=stage,
            match_tokens_aure=float(value),
        )
        self._plg_aure_simila_registry[rec_id] = plg_aure_simila_rec
        self._plg_aure_simila_audit.append(f"PLG:aure:SimilarityPair:{rec_id}={value:.2f}")
        return plg_aure_simila_rec

    def smooth_similarity_pair_series(self, plg_aure_simila_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over SimilarityPair match_tokens time series."""
        if not plg_aure_simila_series:
            return {"entity": "SimilarityPair", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        plg_aure_simila_ema = plg_aure_simila_series[0] * self.PLG_SIMILARITY_PAIR_FACTOR
        plg_aure_simila_prev = plg_aure_simila_ema
        for plg_aure_simila_pt in plg_aure_simila_series[1:]:
            plg_aure_simila_prev = plg_aure_simila_ema
            plg_aure_simila_adj = (plg_aure_simila_pt * self.PLG_SIMILARITY_PAIR_FACTOR) + 4.5
            plg_aure_simila_ema = (alpha * plg_aure_simila_adj) + ((1.0 - alpha) * plg_aure_simila_ema)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "ema": round(plg_aure_simila_ema, 4),
            "slope": round(plg_aure_simila_ema - plg_aure_simila_prev, 4),
        }

    def filter_similarity_pair_above_aure(self, min_match_tokens: float = 32.5) -> List[PlagiarismAuditRecorderSimilarityPairRecord]:
        """Return SimilarityPair records in audit_recorder where match_tokens_aure >= threshold."""
        return [r for r in self._plg_aure_simila_registry.values() if r.match_tokens_aure >= min_match_tokens]

    def export_similarity_pair_snapshot_aure(self) -> str:
        """Serialize SimilarityPair audit_recorder registry state as JSON snapshot."""
        plg_aure_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_aure_stage,
                "match_tokens": r.match_tokens_aure,
                "score": r.compute_similarity_pair_score_aure(),
            }
            for r in self._plg_aure_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "audit_recorder", "entity": "SimilarityPair", "rows": plg_aure_simila_rows}, indent=2)

@dataclass
class PlagiarismAuditRecorderExclusionMaskRecord:
    """Cryptographic Audit Recorder record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_aure_stage: str = "SCANNED"
    jaccard_sim_aure: float = 10.9
    plg_aure_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "aure", "exclusion_mask"])
    plg_aure_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_aure(self, weight: float = 1.41) -> float:
        """Evaluate aure weighted jaccard_sim score for ExclusionMask."""
        plg_aure_exclus_raw = (self.jaccard_sim_aure * weight) + 2.9
        plg_aure_exclus_clamped = max(8.0, min(179.0, plg_aure_exclus_raw))
        return round(plg_aure_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask audit_recorder invariants and jaccard_sim bounds [8.0, 179.0]."""
        plg_aure_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_aure_exclus_issues.append("PLG-aure-05: missing exclusion_mask_id")
        if self.jaccard_sim_aure < 8.0 or self.jaccard_sim_aure > 179.0:
            plg_aure_exclus_issues.append(f"PLG-aure-05: jaccard_sim={self.jaccard_sim_aure} outside [8.0, 179.0]")
        if self.plagiarism_aure_stage not in PLG_AUDIT_RECORDER_STATES:
            plg_aure_exclus_issues.append(f"PLG-aure-05: invalid stage {self.plagiarism_aure_stage}")
        return len(plg_aure_exclus_issues) == 0, plg_aure_exclus_issues


class PlagiarismAuditRecorderExclusionMaskProcessor:
    """Cryptographic Audit Recorder processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 179
    PLG_EXCLUSION_MASK_FACTOR = 1.41

    def __init__(self):
        self._plg_aure_exclus_registry: Dict[str, PlagiarismAuditRecorderExclusionMaskRecord] = {}
        self._plg_aure_exclus_audit: List[str] = []

    def upsert_exclusion_mask_aure(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismAuditRecorderExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in audit_recorder."""
        plg_aure_exclus_rec = PlagiarismAuditRecorderExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_aure_stage=stage,
            jaccard_sim_aure=float(value),
        )
        self._plg_aure_exclus_registry[rec_id] = plg_aure_exclus_rec
        self._plg_aure_exclus_audit.append(f"PLG:aure:ExclusionMask:{rec_id}={value:.2f}")
        return plg_aure_exclus_rec

    def quantiles_exclusion_mask_band(self, plg_aure_exclus_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExclusionMask jaccard_sim."""
        if not plg_aure_exclus_values:
            return {"entity": "ExclusionMask", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_aure_exclus_sorted = sorted(round(v * self.PLG_EXCLUSION_MASK_FACTOR + 2.9, 4) for v in plg_aure_exclus_values)
        plg_aure_exclus_k = len(plg_aure_exclus_sorted) - 1
        plg_aure_exclus_p25 = plg_aure_exclus_sorted[int(0.25 * plg_aure_exclus_k)]
        plg_aure_exclus_p50 = plg_aure_exclus_sorted[int(0.50 * plg_aure_exclus_k)]
        plg_aure_exclus_p90 = plg_aure_exclus_sorted[int(0.90 * plg_aure_exclus_k)]
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "p25": plg_aure_exclus_p25,
            "p50": plg_aure_exclus_p50,
            "p90": plg_aure_exclus_p90,
        }

    def filter_exclusion_mask_above_aure(self, min_jaccard_sim: float = 22.0) -> List[PlagiarismAuditRecorderExclusionMaskRecord]:
        """Return ExclusionMask records in audit_recorder where jaccard_sim_aure >= threshold."""
        return [r for r in self._plg_aure_exclus_registry.values() if r.jaccard_sim_aure >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_aure(self) -> str:
        """Serialize ExclusionMask audit_recorder registry state as JSON snapshot."""
        plg_aure_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_aure_stage,
                "jaccard_sim": r.jaccard_sim_aure,
                "score": r.compute_exclusion_mask_score_aure(),
            }
            for r in self._plg_aure_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "audit_recorder", "entity": "ExclusionMask", "rows": plg_aure_exclus_rows}, indent=2)

@dataclass
class PlagiarismAuditRecorderCaseReportRecord:
    """Cryptographic Audit Recorder record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_aure_stage: str = "COMPARED"
    kgram_overlap_aure: float = 20.3
    plg_aure_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "aure", "case_report"])
    plg_aure_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_aure(self, weight: float = 1.58) -> float:
        """Evaluate aure weighted kgram_overlap score for CaseReport."""
        plg_aure_case_r_raw = (self.kgram_overlap_aure * weight) + 1.3
        plg_aure_case_r_clamped = max(19.0, min(58.0, plg_aure_case_r_raw))
        return round(plg_aure_case_r_clamped, 4)

    def validate_case_report_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport audit_recorder invariants and kgram_overlap bounds [19.0, 58.0]."""
        plg_aure_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_aure_case_r_issues.append("PLG-aure-06: missing case_report_id")
        if self.kgram_overlap_aure < 19.0 or self.kgram_overlap_aure > 58.0:
            plg_aure_case_r_issues.append(f"PLG-aure-06: kgram_overlap={self.kgram_overlap_aure} outside [19.0, 58.0]")
        if self.plagiarism_aure_stage not in PLG_AUDIT_RECORDER_STATES:
            plg_aure_case_r_issues.append(f"PLG-aure-06: invalid stage {self.plagiarism_aure_stage}")
        return len(plg_aure_case_r_issues) == 0, plg_aure_case_r_issues


class PlagiarismAuditRecorderCaseReportProcessor:
    """Cryptographic Audit Recorder processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 58
    PLG_CASE_REPORT_FACTOR = 1.58

    def __init__(self):
        self._plg_aure_case_r_registry: Dict[str, PlagiarismAuditRecorderCaseReportRecord] = {}
        self._plg_aure_case_r_audit: List[str] = []

    def upsert_case_report_aure(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismAuditRecorderCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in audit_recorder."""
        plg_aure_case_r_rec = PlagiarismAuditRecorderCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_aure_stage=stage,
            kgram_overlap_aure=float(value),
        )
        self._plg_aure_case_r_registry[rec_id] = plg_aure_case_r_rec
        self._plg_aure_case_r_audit.append(f"PLG:aure:CaseReport:{rec_id}={value:.2f}")
        return plg_aure_case_r_rec

    def audit_case_report_drift(self, plg_aure_case_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CaseReport threshold drift and integrity digest."""
        plg_aure_case_r_breaches = [x for x in plg_aure_case_r_obs if x < 19.0 or x > 58.0]
        plg_aure_case_r_digest_src = f"PLG:aure:CaseReport:{len(plg_aure_case_r_obs)}:{len(plg_aure_case_r_breaches)}"
        plg_aure_case_r_digest = hashlib.sha256(plg_aure_case_r_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_aure_case_r_ratio = round(len(plg_aure_case_r_breaches) / float(len(plg_aure_case_r_obs)), 4) if plg_aure_case_r_obs else 0.0
        return {
            "entity": "CaseReport",
            "total": len(plg_aure_case_r_obs),
            "breaches": len(plg_aure_case_r_breaches),
            "breach_ratio": plg_aure_case_r_ratio,
            "digest": plg_aure_case_r_digest,
        }

    def filter_case_report_above_aure(self, min_kgram_overlap: float = 36.5) -> List[PlagiarismAuditRecorderCaseReportRecord]:
        """Return CaseReport records in audit_recorder where kgram_overlap_aure >= threshold."""
        return [r for r in self._plg_aure_case_r_registry.values() if r.kgram_overlap_aure >= min_kgram_overlap]

    def export_case_report_snapshot_aure(self) -> str:
        """Serialize CaseReport audit_recorder registry state as JSON snapshot."""
        plg_aure_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_aure_stage,
                "kgram_overlap": r.kgram_overlap_aure,
                "score": r.compute_case_report_score_aure(),
            }
            for r in self._plg_aure_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "audit_recorder", "entity": "CaseReport", "rows": plg_aure_case_r_rows}, indent=2)
