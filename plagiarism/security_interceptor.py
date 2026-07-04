"""Enterprise LMS Plagiarism: Security Boundary Interceptor.

Domain Code: PLG | Module: plagiarism.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
PLG_SECURITY_INTERCEPTOR_SEED = 355
PLG_SECURITY_INTERCEPTOR_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_SECURITY_INTERCEPTOR_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismSecurityInterceptorDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.3
    kgram_overlap: float = 2.25
    ast_distance: float = 95.0
    match_tokens: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_security_interceptor_355"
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

class PlagiarismSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Plagiarism (PLG)."""

    def __init__(self, capacity: float = 55.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._plagiarism_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_winnow_hash_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for WinnowHash actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._plagiarism_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._plagiarism_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._plagiarism_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_ast_fingerprint_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from AstFingerprint input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class PlagiarismSecurityInterceptorWinnowHashRecord:
    """Security Boundary Interceptor record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_sein_stage: str = "SCANNED"
    jaccard_sim_sein: float = 9.1
    plg_sein_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "winnow_hash"])
    plg_sein_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_sein(self, weight: float = 1.15) -> float:
        """Evaluate sein weighted jaccard_sim score for WinnowHash."""
        plg_sein_winnow_raw = (self.jaccard_sim_sein * weight) + 3.1
        plg_sein_winnow_clamped = max(6.0, min(105.0, plg_sein_winnow_raw))
        return round(plg_sein_winnow_clamped, 4)

    def validate_winnow_hash_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash security_interceptor invariants and jaccard_sim bounds [6.0, 105.0]."""
        plg_sein_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_sein_winnow_issues.append("PLG-sein-01: missing winnow_hash_id")
        if self.jaccard_sim_sein < 6.0 or self.jaccard_sim_sein > 105.0:
            plg_sein_winnow_issues.append(f"PLG-sein-01: jaccard_sim={self.jaccard_sim_sein} outside [6.0, 105.0]")
        if self.plagiarism_sein_stage not in PLG_SECURITY_INTERCEPTOR_STATES:
            plg_sein_winnow_issues.append(f"PLG-sein-01: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_winnow_issues) == 0, plg_sein_winnow_issues


class PlagiarismSecurityInterceptorWinnowHashProcessor:
    """Security Boundary Interceptor processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 105
    PLG_WINNOW_HASH_FACTOR = 1.15

    def __init__(self):
        self._plg_sein_winnow_registry: Dict[str, PlagiarismSecurityInterceptorWinnowHashRecord] = {}
        self._plg_sein_winnow_audit: List[str] = []

    def upsert_winnow_hash_sein(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismSecurityInterceptorWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in security_interceptor."""
        plg_sein_winnow_rec = PlagiarismSecurityInterceptorWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_sein_stage=stage,
            jaccard_sim_sein=float(value),
        )
        self._plg_sein_winnow_registry[rec_id] = plg_sein_winnow_rec
        self._plg_sein_winnow_audit.append(f"PLG:sein:WinnowHash:{rec_id}={value:.2f}")
        return plg_sein_winnow_rec

    def entropy_winnow_hash_buckets(self, plg_sein_winnow_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for WinnowHash."""
        if not plg_sein_winnow_points:
            return {"entity": "WinnowHash", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        plg_sein_winnow_lo, plg_sein_winnow_hi = min(plg_sein_winnow_points), max(plg_sein_winnow_points)
        plg_sein_winnow_span = (plg_sein_winnow_hi - plg_sein_winnow_lo) or 1.0
        plg_sein_winnow_hist = [0] * bins
        for plg_sein_winnow_p in plg_sein_winnow_points:
            plg_sein_winnow_bi = min(bins - 1, int(((plg_sein_winnow_p - plg_sein_winnow_lo) / plg_sein_winnow_span) * bins))
            plg_sein_winnow_hist[plg_sein_winnow_bi] += 1
        plg_sein_winnow_tot = float(len(plg_sein_winnow_points))
        plg_sein_winnow_ent = -sum((c / plg_sein_winnow_tot) * math.log2(c / plg_sein_winnow_tot) for c in plg_sein_winnow_hist if c > 0)
        return {
            "entity": "WinnowHash",
            "bins": plg_sein_winnow_hist,
            "entropy": round(plg_sein_winnow_ent, 4),
        }

    def filter_winnow_hash_above_sein(self, min_jaccard_sim: float = 6.0) -> List[PlagiarismSecurityInterceptorWinnowHashRecord]:
        """Return WinnowHash records in security_interceptor where jaccard_sim_sein >= threshold."""
        return [r for r in self._plg_sein_winnow_registry.values() if r.jaccard_sim_sein >= min_jaccard_sim]

    def export_winnow_hash_snapshot_sein(self) -> str:
        """Serialize WinnowHash security_interceptor registry state as JSON snapshot."""
        plg_sein_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_sein_stage,
                "jaccard_sim": r.jaccard_sim_sein,
                "score": r.compute_winnow_hash_score_sein(),
            }
            for r in self._plg_sein_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "security_interceptor", "entity": "WinnowHash", "rows": plg_sein_winnow_rows}, indent=2)

@dataclass
class PlagiarismSecurityInterceptorAstFingerprintRecord:
    """Security Boundary Interceptor record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_sein_stage: str = "COMPARED"
    kgram_overlap_sein: float = 18.0
    plg_sein_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "ast_fingerprint"])
    plg_sein_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_sein(self, weight: float = 1.32) -> float:
        """Evaluate sein weighted kgram_overlap score for AstFingerprint."""
        plg_sein_ast_fi_raw = (self.kgram_overlap_sein * weight) + 1.0
        plg_sein_ast_fi_clamped = max(17.0, min(134.0, plg_sein_ast_fi_raw))
        return round(plg_sein_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint security_interceptor invariants and kgram_overlap bounds [17.0, 134.0]."""
        plg_sein_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_sein_ast_fi_issues.append("PLG-sein-02: missing ast_fingerprint_id")
        if self.kgram_overlap_sein < 17.0 or self.kgram_overlap_sein > 134.0:
            plg_sein_ast_fi_issues.append(f"PLG-sein-02: kgram_overlap={self.kgram_overlap_sein} outside [17.0, 134.0]")
        if self.plagiarism_sein_stage not in PLG_SECURITY_INTERCEPTOR_STATES:
            plg_sein_ast_fi_issues.append(f"PLG-sein-02: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_ast_fi_issues) == 0, plg_sein_ast_fi_issues


class PlagiarismSecurityInterceptorAstFingerprintProcessor:
    """Security Boundary Interceptor processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 134
    PLG_AST_FINGERPRINT_FACTOR = 1.32

    def __init__(self):
        self._plg_sein_ast_fi_registry: Dict[str, PlagiarismSecurityInterceptorAstFingerprintRecord] = {}
        self._plg_sein_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_sein(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismSecurityInterceptorAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in security_interceptor."""
        plg_sein_ast_fi_rec = PlagiarismSecurityInterceptorAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_sein_stage=stage,
            kgram_overlap_sein=float(value),
        )
        self._plg_sein_ast_fi_registry[rec_id] = plg_sein_ast_fi_rec
        self._plg_sein_ast_fi_audit.append(f"PLG:sein:AstFingerprint:{rec_id}={value:.2f}")
        return plg_sein_ast_fi_rec

    def evaluate_ast_fingerprint_cohort(self, plg_sein_ast_fi_samples: List[float]) -> Dict[str, Any]:
        """Compute AstFingerprint cohort dispersion and z-score outlier count."""
        if not plg_sein_ast_fi_samples:
            return {"entity": "AstFingerprint", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        plg_sein_ast_fi_scaled = [round((v * self.PLG_AST_FINGERPRINT_FACTOR) + 1.0, 4) for v in plg_sein_ast_fi_samples]
        plg_sein_ast_fi_n = len(plg_sein_ast_fi_scaled)
        plg_sein_ast_fi_mean = sum(plg_sein_ast_fi_scaled) / float(plg_sein_ast_fi_n)
        plg_sein_ast_fi_var = sum((x - plg_sein_ast_fi_mean) ** 2 for x in plg_sein_ast_fi_scaled) / float(plg_sein_ast_fi_n)
        plg_sein_ast_fi_std = math.sqrt(plg_sein_ast_fi_var) or 1e-6
        plg_sein_ast_fi_outliers = sum(1 for x in plg_sein_ast_fi_scaled if abs(x - plg_sein_ast_fi_mean) > 2.0 * plg_sein_ast_fi_std)
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "count": plg_sein_ast_fi_n,
            "mean": round(plg_sein_ast_fi_mean, 4),
            "std_dev": round(plg_sein_ast_fi_std, 4),
            "outliers": plg_sein_ast_fi_outliers,
        }

    def filter_ast_fingerprint_above_sein(self, min_kgram_overlap: float = 20.5) -> List[PlagiarismSecurityInterceptorAstFingerprintRecord]:
        """Return AstFingerprint records in security_interceptor where kgram_overlap_sein >= threshold."""
        return [r for r in self._plg_sein_ast_fi_registry.values() if r.kgram_overlap_sein >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_sein(self) -> str:
        """Serialize AstFingerprint security_interceptor registry state as JSON snapshot."""
        plg_sein_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_sein_stage,
                "kgram_overlap": r.kgram_overlap_sein,
                "score": r.compute_ast_fingerprint_score_sein(),
            }
            for r in self._plg_sein_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "security_interceptor", "entity": "AstFingerprint", "rows": plg_sein_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismSecurityInterceptorNgramWindowRecord:
    """Security Boundary Interceptor record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_sein_stage: str = "FLAGGED"
    ast_distance_sein: float = 6.6
    plg_sein_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "ngram_window"])
    plg_sein_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_sein(self, weight: float = 1.49) -> float:
        """Evaluate sein weighted ast_distance score for NgramWindow."""
        plg_sein_ngram__raw = (self.ast_distance_sein * weight) + 3.6
        plg_sein_ngram__clamped = max(3.0, min(163.0, plg_sein_ngram__raw))
        return round(plg_sein_ngram__clamped, 4)

    def validate_ngram_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow security_interceptor invariants and ast_distance bounds [3.0, 163.0]."""
        plg_sein_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_sein_ngram__issues.append("PLG-sein-03: missing ngram_window_id")
        if self.ast_distance_sein < 3.0 or self.ast_distance_sein > 163.0:
            plg_sein_ngram__issues.append(f"PLG-sein-03: ast_distance={self.ast_distance_sein} outside [3.0, 163.0]")
        if self.plagiarism_sein_stage not in PLG_SECURITY_INTERCEPTOR_STATES:
            plg_sein_ngram__issues.append(f"PLG-sein-03: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_ngram__issues) == 0, plg_sein_ngram__issues


class PlagiarismSecurityInterceptorNgramWindowProcessor:
    """Security Boundary Interceptor processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 163
    PLG_NGRAM_WINDOW_FACTOR = 1.49

    def __init__(self):
        self._plg_sein_ngram__registry: Dict[str, PlagiarismSecurityInterceptorNgramWindowRecord] = {}
        self._plg_sein_ngram__audit: List[str] = []

    def upsert_ngram_window_sein(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismSecurityInterceptorNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in security_interceptor."""
        plg_sein_ngram__rec = PlagiarismSecurityInterceptorNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_sein_stage=stage,
            ast_distance_sein=float(value),
        )
        self._plg_sein_ngram__registry[rec_id] = plg_sein_ngram__rec
        self._plg_sein_ngram__audit.append(f"PLG:sein:NgramWindow:{rec_id}={value:.2f}")
        return plg_sein_ngram__rec

    def smooth_ngram_window_series(self, plg_sein_ngram__series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over NgramWindow ast_distance time series."""
        if not plg_sein_ngram__series:
            return {"entity": "NgramWindow", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        plg_sein_ngram__ema = plg_sein_ngram__series[0] * self.PLG_NGRAM_WINDOW_FACTOR
        plg_sein_ngram__prev = plg_sein_ngram__ema
        for plg_sein_ngram__pt in plg_sein_ngram__series[1:]:
            plg_sein_ngram__prev = plg_sein_ngram__ema
            plg_sein_ngram__adj = (plg_sein_ngram__pt * self.PLG_NGRAM_WINDOW_FACTOR) + 3.6
            plg_sein_ngram__ema = (alpha * plg_sein_ngram__adj) + ((1.0 - alpha) * plg_sein_ngram__ema)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "ema": round(plg_sein_ngram__ema, 4),
            "slope": round(plg_sein_ngram__ema - plg_sein_ngram__prev, 4),
        }

    def filter_ngram_window_above_sein(self, min_ast_distance: float = 10.0) -> List[PlagiarismSecurityInterceptorNgramWindowRecord]:
        """Return NgramWindow records in security_interceptor where ast_distance_sein >= threshold."""
        return [r for r in self._plg_sein_ngram__registry.values() if r.ast_distance_sein >= min_ast_distance]

    def export_ngram_window_snapshot_sein(self) -> str:
        """Serialize NgramWindow security_interceptor registry state as JSON snapshot."""
        plg_sein_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_sein_stage,
                "ast_distance": r.ast_distance_sein,
                "score": r.compute_ngram_window_score_sein(),
            }
            for r in self._plg_sein_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "security_interceptor", "entity": "NgramWindow", "rows": plg_sein_ngram__rows}, indent=2)

@dataclass
class PlagiarismSecurityInterceptorSimilarityPairRecord:
    """Security Boundary Interceptor record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_sein_stage: str = "CLEARED"
    match_tokens_sein: float = 15.5
    plg_sein_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "similarity_pair"])
    plg_sein_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_sein(self, weight: float = 1.66) -> float:
        """Evaluate sein weighted match_tokens score for SimilarityPair."""
        plg_sein_simila_raw = (self.match_tokens_sein * weight) + 1.5
        plg_sein_simila_clamped = max(14.0, min(192.0, plg_sein_simila_raw))
        return round(plg_sein_simila_clamped, 4)

    def validate_similarity_pair_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair security_interceptor invariants and match_tokens bounds [14.0, 192.0]."""
        plg_sein_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_sein_simila_issues.append("PLG-sein-04: missing similarity_pair_id")
        if self.match_tokens_sein < 14.0 or self.match_tokens_sein > 192.0:
            plg_sein_simila_issues.append(f"PLG-sein-04: match_tokens={self.match_tokens_sein} outside [14.0, 192.0]")
        if self.plagiarism_sein_stage not in PLG_SECURITY_INTERCEPTOR_STATES:
            plg_sein_simila_issues.append(f"PLG-sein-04: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_simila_issues) == 0, plg_sein_simila_issues


class PlagiarismSecurityInterceptorSimilarityPairProcessor:
    """Security Boundary Interceptor processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 192
    PLG_SIMILARITY_PAIR_FACTOR = 1.66

    def __init__(self):
        self._plg_sein_simila_registry: Dict[str, PlagiarismSecurityInterceptorSimilarityPairRecord] = {}
        self._plg_sein_simila_audit: List[str] = []

    def upsert_similarity_pair_sein(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismSecurityInterceptorSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in security_interceptor."""
        plg_sein_simila_rec = PlagiarismSecurityInterceptorSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_sein_stage=stage,
            match_tokens_sein=float(value),
        )
        self._plg_sein_simila_registry[rec_id] = plg_sein_simila_rec
        self._plg_sein_simila_audit.append(f"PLG:sein:SimilarityPair:{rec_id}={value:.2f}")
        return plg_sein_simila_rec

    def quantiles_similarity_pair_band(self, plg_sein_simila_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SimilarityPair match_tokens."""
        if not plg_sein_simila_values:
            return {"entity": "SimilarityPair", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_sein_simila_sorted = sorted(round(v * self.PLG_SIMILARITY_PAIR_FACTOR + 1.5, 4) for v in plg_sein_simila_values)
        plg_sein_simila_k = len(plg_sein_simila_sorted) - 1
        plg_sein_simila_p25 = plg_sein_simila_sorted[int(0.25 * plg_sein_simila_k)]
        plg_sein_simila_p50 = plg_sein_simila_sorted[int(0.50 * plg_sein_simila_k)]
        plg_sein_simila_p90 = plg_sein_simila_sorted[int(0.90 * plg_sein_simila_k)]
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "p25": plg_sein_simila_p25,
            "p50": plg_sein_simila_p50,
            "p90": plg_sein_simila_p90,
        }

    def filter_similarity_pair_above_sein(self, min_match_tokens: float = 24.5) -> List[PlagiarismSecurityInterceptorSimilarityPairRecord]:
        """Return SimilarityPair records in security_interceptor where match_tokens_sein >= threshold."""
        return [r for r in self._plg_sein_simila_registry.values() if r.match_tokens_sein >= min_match_tokens]

    def export_similarity_pair_snapshot_sein(self) -> str:
        """Serialize SimilarityPair security_interceptor registry state as JSON snapshot."""
        plg_sein_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_sein_stage,
                "match_tokens": r.match_tokens_sein,
                "score": r.compute_similarity_pair_score_sein(),
            }
            for r in self._plg_sein_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "security_interceptor", "entity": "SimilarityPair", "rows": plg_sein_simila_rows}, indent=2)

@dataclass
class PlagiarismSecurityInterceptorExclusionMaskRecord:
    """Security Boundary Interceptor record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_sein_stage: str = "SCANNED"
    jaccard_sim_sein: float = 29.1
    plg_sein_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "exclusion_mask"])
    plg_sein_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_sein(self, weight: float = 1.83) -> float:
        """Evaluate sein weighted jaccard_sim score for ExclusionMask."""
        plg_sein_exclus_raw = (self.jaccard_sim_sein * weight) + 4.1
        plg_sein_exclus_clamped = max(25.0, min(71.0, plg_sein_exclus_raw))
        return round(plg_sein_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask security_interceptor invariants and jaccard_sim bounds [25.0, 71.0]."""
        plg_sein_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_sein_exclus_issues.append("PLG-sein-05: missing exclusion_mask_id")
        if self.jaccard_sim_sein < 25.0 or self.jaccard_sim_sein > 71.0:
            plg_sein_exclus_issues.append(f"PLG-sein-05: jaccard_sim={self.jaccard_sim_sein} outside [25.0, 71.0]")
        if self.plagiarism_sein_stage not in PLG_SECURITY_INTERCEPTOR_STATES:
            plg_sein_exclus_issues.append(f"PLG-sein-05: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_exclus_issues) == 0, plg_sein_exclus_issues


class PlagiarismSecurityInterceptorExclusionMaskProcessor:
    """Security Boundary Interceptor processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 71
    PLG_EXCLUSION_MASK_FACTOR = 1.83

    def __init__(self):
        self._plg_sein_exclus_registry: Dict[str, PlagiarismSecurityInterceptorExclusionMaskRecord] = {}
        self._plg_sein_exclus_audit: List[str] = []

    def upsert_exclusion_mask_sein(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismSecurityInterceptorExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in security_interceptor."""
        plg_sein_exclus_rec = PlagiarismSecurityInterceptorExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_sein_stage=stage,
            jaccard_sim_sein=float(value),
        )
        self._plg_sein_exclus_registry[rec_id] = plg_sein_exclus_rec
        self._plg_sein_exclus_audit.append(f"PLG:sein:ExclusionMask:{rec_id}={value:.2f}")
        return plg_sein_exclus_rec

    def audit_exclusion_mask_drift(self, plg_sein_exclus_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExclusionMask threshold drift and integrity digest."""
        plg_sein_exclus_breaches = [x for x in plg_sein_exclus_obs if x < 25.0 or x > 71.0]
        plg_sein_exclus_digest_src = f"PLG:sein:ExclusionMask:{len(plg_sein_exclus_obs)}:{len(plg_sein_exclus_breaches)}"
        plg_sein_exclus_digest = hashlib.sha256(plg_sein_exclus_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_sein_exclus_ratio = round(len(plg_sein_exclus_breaches) / float(len(plg_sein_exclus_obs)), 4) if plg_sein_exclus_obs else 0.0
        return {
            "entity": "ExclusionMask",
            "total": len(plg_sein_exclus_obs),
            "breaches": len(plg_sein_exclus_breaches),
            "breach_ratio": plg_sein_exclus_ratio,
            "digest": plg_sein_exclus_digest,
        }

    def filter_exclusion_mask_above_sein(self, min_jaccard_sim: float = 39.0) -> List[PlagiarismSecurityInterceptorExclusionMaskRecord]:
        """Return ExclusionMask records in security_interceptor where jaccard_sim_sein >= threshold."""
        return [r for r in self._plg_sein_exclus_registry.values() if r.jaccard_sim_sein >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_sein(self) -> str:
        """Serialize ExclusionMask security_interceptor registry state as JSON snapshot."""
        plg_sein_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_sein_stage,
                "jaccard_sim": r.jaccard_sim_sein,
                "score": r.compute_exclusion_mask_score_sein(),
            }
            for r in self._plg_sein_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "security_interceptor", "entity": "ExclusionMask", "rows": plg_sein_exclus_rows}, indent=2)

@dataclass
class PlagiarismSecurityInterceptorCaseReportRecord:
    """Security Boundary Interceptor record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_sein_stage: str = "COMPARED"
    kgram_overlap_sein: float = 13.0
    plg_sein_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "case_report"])
    plg_sein_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_sein(self, weight: float = 1.15) -> float:
        """Evaluate sein weighted kgram_overlap score for CaseReport."""
        plg_sein_case_r_raw = (self.kgram_overlap_sein * weight) + 2.0
        plg_sein_case_r_clamped = max(11.0, min(100.0, plg_sein_case_r_raw))
        return round(plg_sein_case_r_clamped, 4)

    def validate_case_report_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport security_interceptor invariants and kgram_overlap bounds [11.0, 100.0]."""
        plg_sein_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_sein_case_r_issues.append("PLG-sein-06: missing case_report_id")
        if self.kgram_overlap_sein < 11.0 or self.kgram_overlap_sein > 100.0:
            plg_sein_case_r_issues.append(f"PLG-sein-06: kgram_overlap={self.kgram_overlap_sein} outside [11.0, 100.0]")
        if self.plagiarism_sein_stage not in PLG_SECURITY_INTERCEPTOR_STATES:
            plg_sein_case_r_issues.append(f"PLG-sein-06: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_case_r_issues) == 0, plg_sein_case_r_issues


class PlagiarismSecurityInterceptorCaseReportProcessor:
    """Security Boundary Interceptor processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 100
    PLG_CASE_REPORT_FACTOR = 1.15

    def __init__(self):
        self._plg_sein_case_r_registry: Dict[str, PlagiarismSecurityInterceptorCaseReportRecord] = {}
        self._plg_sein_case_r_audit: List[str] = []

    def upsert_case_report_sein(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismSecurityInterceptorCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in security_interceptor."""
        plg_sein_case_r_rec = PlagiarismSecurityInterceptorCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_sein_stage=stage,
            kgram_overlap_sein=float(value),
        )
        self._plg_sein_case_r_registry[rec_id] = plg_sein_case_r_rec
        self._plg_sein_case_r_audit.append(f"PLG:sein:CaseReport:{rec_id}={value:.2f}")
        return plg_sein_case_r_rec

    def entropy_case_report_buckets(self, plg_sein_case_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CaseReport."""
        if not plg_sein_case_r_points:
            return {"entity": "CaseReport", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        plg_sein_case_r_lo, plg_sein_case_r_hi = min(plg_sein_case_r_points), max(plg_sein_case_r_points)
        plg_sein_case_r_span = (plg_sein_case_r_hi - plg_sein_case_r_lo) or 1.0
        plg_sein_case_r_hist = [0] * bins
        for plg_sein_case_r_p in plg_sein_case_r_points:
            plg_sein_case_r_bi = min(bins - 1, int(((plg_sein_case_r_p - plg_sein_case_r_lo) / plg_sein_case_r_span) * bins))
            plg_sein_case_r_hist[plg_sein_case_r_bi] += 1
        plg_sein_case_r_tot = float(len(plg_sein_case_r_points))
        plg_sein_case_r_ent = -sum((c / plg_sein_case_r_tot) * math.log2(c / plg_sein_case_r_tot) for c in plg_sein_case_r_hist if c > 0)
        return {
            "entity": "CaseReport",
            "bins": plg_sein_case_r_hist,
            "entropy": round(plg_sein_case_r_ent, 4),
        }

    def filter_case_report_above_sein(self, min_kgram_overlap: float = 28.5) -> List[PlagiarismSecurityInterceptorCaseReportRecord]:
        """Return CaseReport records in security_interceptor where kgram_overlap_sein >= threshold."""
        return [r for r in self._plg_sein_case_r_registry.values() if r.kgram_overlap_sein >= min_kgram_overlap]

    def export_case_report_snapshot_sein(self) -> str:
        """Serialize CaseReport security_interceptor registry state as JSON snapshot."""
        plg_sein_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_sein_stage,
                "kgram_overlap": r.kgram_overlap_sein,
                "score": r.compute_case_report_score_sein(),
            }
            for r in self._plg_sein_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "security_interceptor", "entity": "CaseReport", "rows": plg_sein_case_r_rows}, indent=2)
