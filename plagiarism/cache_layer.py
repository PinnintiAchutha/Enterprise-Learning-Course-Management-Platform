"""Enterprise LMS Plagiarism: Distributed Cache Adapter.

Domain Code: PLG | Module: plagiarism.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_CACHE_LAYER_VERSION = "2.6.6"
PLG_CACHE_LAYER_SEED = 306
PLG_CACHE_LAYER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_CACHE_LAYER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismCacheLayerDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.31
    kgram_overlap: float = 1.3
    ast_distance: float = 46.0
    match_tokens: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_cache_layer_306"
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

class PlagiarismCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Plagiarism (PLG)."""

    def __init__(self, max_entries: int = 562, default_ttl: float = 246.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._plagiarism_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_winnow_hash(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store WinnowHash payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._plagiarism_store:
            self._plagiarism_store.move_to_end(key)
        self._plagiarism_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._plagiarism_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._plagiarism_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_winnow_hash(self, key: str, default: Any = None) -> Any:
        """Fetch cached WinnowHash entry if present and unexpired."""
        entry = self._plagiarism_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._plagiarism_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._plagiarism_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_ast_fingerprint_tag(self, tag: str) -> int:
        """Invalidate all AstFingerprint keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._plagiarism_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_plg(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "plagiarism",
            "entries": len(self._plagiarism_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class PlagiarismCacheLayerWinnowHashRecord:
    """Distributed Cache Adapter record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_cala_stage: str = "SCANNED"
    jaccard_sim_cala: float = 9.5
    plg_cala_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "cala", "winnow_hash"])
    plg_cala_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_cala(self, weight: float = 1.51) -> float:
        """Evaluate cala weighted jaccard_sim score for WinnowHash."""
        plg_cala_winnow_raw = (self.jaccard_sim_cala * weight) + 2.5
        plg_cala_winnow_clamped = max(7.0, min(56.0, plg_cala_winnow_raw))
        return round(plg_cala_winnow_clamped, 4)

    def validate_winnow_hash_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash cache_layer invariants and jaccard_sim bounds [7.0, 56.0]."""
        plg_cala_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_cala_winnow_issues.append("PLG-cala-01: missing winnow_hash_id")
        if self.jaccard_sim_cala < 7.0 or self.jaccard_sim_cala > 56.0:
            plg_cala_winnow_issues.append(f"PLG-cala-01: jaccard_sim={self.jaccard_sim_cala} outside [7.0, 56.0]")
        if self.plagiarism_cala_stage not in PLG_CACHE_LAYER_STATES:
            plg_cala_winnow_issues.append(f"PLG-cala-01: invalid stage {self.plagiarism_cala_stage}")
        return len(plg_cala_winnow_issues) == 0, plg_cala_winnow_issues


class PlagiarismCacheLayerWinnowHashProcessor:
    """Distributed Cache Adapter processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 56
    PLG_WINNOW_HASH_FACTOR = 1.51

    def __init__(self):
        self._plg_cala_winnow_registry: Dict[str, PlagiarismCacheLayerWinnowHashRecord] = {}
        self._plg_cala_winnow_audit: List[str] = []

    def upsert_winnow_hash_cala(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismCacheLayerWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in cache_layer."""
        plg_cala_winnow_rec = PlagiarismCacheLayerWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_cala_stage=stage,
            jaccard_sim_cala=float(value),
        )
        self._plg_cala_winnow_registry[rec_id] = plg_cala_winnow_rec
        self._plg_cala_winnow_audit.append(f"PLG:cala:WinnowHash:{rec_id}={value:.2f}")
        return plg_cala_winnow_rec

    def quantiles_winnow_hash_band(self, plg_cala_winnow_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WinnowHash jaccard_sim."""
        if not plg_cala_winnow_values:
            return {"entity": "WinnowHash", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_cala_winnow_sorted = sorted(round(v * self.PLG_WINNOW_HASH_FACTOR + 2.5, 4) for v in plg_cala_winnow_values)
        plg_cala_winnow_k = len(plg_cala_winnow_sorted) - 1
        plg_cala_winnow_p25 = plg_cala_winnow_sorted[int(0.25 * plg_cala_winnow_k)]
        plg_cala_winnow_p50 = plg_cala_winnow_sorted[int(0.50 * plg_cala_winnow_k)]
        plg_cala_winnow_p90 = plg_cala_winnow_sorted[int(0.90 * plg_cala_winnow_k)]
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "p25": plg_cala_winnow_p25,
            "p50": plg_cala_winnow_p50,
            "p90": plg_cala_winnow_p90,
        }

    def filter_winnow_hash_above_cala(self, min_jaccard_sim: float = 7.0) -> List[PlagiarismCacheLayerWinnowHashRecord]:
        """Return WinnowHash records in cache_layer where jaccard_sim_cala >= threshold."""
        return [r for r in self._plg_cala_winnow_registry.values() if r.jaccard_sim_cala >= min_jaccard_sim]

    def export_winnow_hash_snapshot_cala(self) -> str:
        """Serialize WinnowHash cache_layer registry state as JSON snapshot."""
        plg_cala_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_cala_stage,
                "jaccard_sim": r.jaccard_sim_cala,
                "score": r.compute_winnow_hash_score_cala(),
            }
            for r in self._plg_cala_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "cache_layer", "entity": "WinnowHash", "rows": plg_cala_winnow_rows}, indent=2)

@dataclass
class PlagiarismCacheLayerAstFingerprintRecord:
    """Distributed Cache Adapter record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_cala_stage: str = "COMPARED"
    kgram_overlap_cala: float = 18.2
    plg_cala_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "cala", "ast_fingerprint"])
    plg_cala_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_cala(self, weight: float = 1.68) -> float:
        """Evaluate cala weighted kgram_overlap score for AstFingerprint."""
        plg_cala_ast_fi_raw = (self.kgram_overlap_cala * weight) + 0.2
        plg_cala_ast_fi_clamped = max(18.0, min(85.0, plg_cala_ast_fi_raw))
        return round(plg_cala_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint cache_layer invariants and kgram_overlap bounds [18.0, 85.0]."""
        plg_cala_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_cala_ast_fi_issues.append("PLG-cala-02: missing ast_fingerprint_id")
        if self.kgram_overlap_cala < 18.0 or self.kgram_overlap_cala > 85.0:
            plg_cala_ast_fi_issues.append(f"PLG-cala-02: kgram_overlap={self.kgram_overlap_cala} outside [18.0, 85.0]")
        if self.plagiarism_cala_stage not in PLG_CACHE_LAYER_STATES:
            plg_cala_ast_fi_issues.append(f"PLG-cala-02: invalid stage {self.plagiarism_cala_stage}")
        return len(plg_cala_ast_fi_issues) == 0, plg_cala_ast_fi_issues


class PlagiarismCacheLayerAstFingerprintProcessor:
    """Distributed Cache Adapter processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 85
    PLG_AST_FINGERPRINT_FACTOR = 1.68

    def __init__(self):
        self._plg_cala_ast_fi_registry: Dict[str, PlagiarismCacheLayerAstFingerprintRecord] = {}
        self._plg_cala_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_cala(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismCacheLayerAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in cache_layer."""
        plg_cala_ast_fi_rec = PlagiarismCacheLayerAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_cala_stage=stage,
            kgram_overlap_cala=float(value),
        )
        self._plg_cala_ast_fi_registry[rec_id] = plg_cala_ast_fi_rec
        self._plg_cala_ast_fi_audit.append(f"PLG:cala:AstFingerprint:{rec_id}={value:.2f}")
        return plg_cala_ast_fi_rec

    def audit_ast_fingerprint_drift(self, plg_cala_ast_fi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AstFingerprint threshold drift and integrity digest."""
        plg_cala_ast_fi_breaches = [x for x in plg_cala_ast_fi_obs if x < 18.0 or x > 85.0]
        plg_cala_ast_fi_digest_src = f"PLG:cala:AstFingerprint:{len(plg_cala_ast_fi_obs)}:{len(plg_cala_ast_fi_breaches)}"
        plg_cala_ast_fi_digest = hashlib.sha256(plg_cala_ast_fi_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_cala_ast_fi_ratio = round(len(plg_cala_ast_fi_breaches) / float(len(plg_cala_ast_fi_obs)), 4) if plg_cala_ast_fi_obs else 0.0
        return {
            "entity": "AstFingerprint",
            "total": len(plg_cala_ast_fi_obs),
            "breaches": len(plg_cala_ast_fi_breaches),
            "breach_ratio": plg_cala_ast_fi_ratio,
            "digest": plg_cala_ast_fi_digest,
        }

    def filter_ast_fingerprint_above_cala(self, min_kgram_overlap: float = 21.5) -> List[PlagiarismCacheLayerAstFingerprintRecord]:
        """Return AstFingerprint records in cache_layer where kgram_overlap_cala >= threshold."""
        return [r for r in self._plg_cala_ast_fi_registry.values() if r.kgram_overlap_cala >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_cala(self) -> str:
        """Serialize AstFingerprint cache_layer registry state as JSON snapshot."""
        plg_cala_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_cala_stage,
                "kgram_overlap": r.kgram_overlap_cala,
                "score": r.compute_ast_fingerprint_score_cala(),
            }
            for r in self._plg_cala_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "cache_layer", "entity": "AstFingerprint", "rows": plg_cala_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismCacheLayerNgramWindowRecord:
    """Distributed Cache Adapter record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_cala_stage: str = "FLAGGED"
    ast_distance_cala: float = 6.6
    plg_cala_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "cala", "ngram_window"])
    plg_cala_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_cala(self, weight: float = 1.0) -> float:
        """Evaluate cala weighted ast_distance score for NgramWindow."""
        plg_cala_ngram__raw = (self.ast_distance_cala * weight) + 2.6
        plg_cala_ngram__clamped = max(4.0, min(114.0, plg_cala_ngram__raw))
        return round(plg_cala_ngram__clamped, 4)

    def validate_ngram_window_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow cache_layer invariants and ast_distance bounds [4.0, 114.0]."""
        plg_cala_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_cala_ngram__issues.append("PLG-cala-03: missing ngram_window_id")
        if self.ast_distance_cala < 4.0 or self.ast_distance_cala > 114.0:
            plg_cala_ngram__issues.append(f"PLG-cala-03: ast_distance={self.ast_distance_cala} outside [4.0, 114.0]")
        if self.plagiarism_cala_stage not in PLG_CACHE_LAYER_STATES:
            plg_cala_ngram__issues.append(f"PLG-cala-03: invalid stage {self.plagiarism_cala_stage}")
        return len(plg_cala_ngram__issues) == 0, plg_cala_ngram__issues


class PlagiarismCacheLayerNgramWindowProcessor:
    """Distributed Cache Adapter processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 114
    PLG_NGRAM_WINDOW_FACTOR = 1.0

    def __init__(self):
        self._plg_cala_ngram__registry: Dict[str, PlagiarismCacheLayerNgramWindowRecord] = {}
        self._plg_cala_ngram__audit: List[str] = []

    def upsert_ngram_window_cala(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismCacheLayerNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in cache_layer."""
        plg_cala_ngram__rec = PlagiarismCacheLayerNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_cala_stage=stage,
            ast_distance_cala=float(value),
        )
        self._plg_cala_ngram__registry[rec_id] = plg_cala_ngram__rec
        self._plg_cala_ngram__audit.append(f"PLG:cala:NgramWindow:{rec_id}={value:.2f}")
        return plg_cala_ngram__rec

    def entropy_ngram_window_buckets(self, plg_cala_ngram__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for NgramWindow."""
        if not plg_cala_ngram__points:
            return {"entity": "NgramWindow", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        plg_cala_ngram__lo, plg_cala_ngram__hi = min(plg_cala_ngram__points), max(plg_cala_ngram__points)
        plg_cala_ngram__span = (plg_cala_ngram__hi - plg_cala_ngram__lo) or 1.0
        plg_cala_ngram__hist = [0] * bins
        for plg_cala_ngram__p in plg_cala_ngram__points:
            plg_cala_ngram__bi = min(bins - 1, int(((plg_cala_ngram__p - plg_cala_ngram__lo) / plg_cala_ngram__span) * bins))
            plg_cala_ngram__hist[plg_cala_ngram__bi] += 1
        plg_cala_ngram__tot = float(len(plg_cala_ngram__points))
        plg_cala_ngram__ent = -sum((c / plg_cala_ngram__tot) * math.log2(c / plg_cala_ngram__tot) for c in plg_cala_ngram__hist if c > 0)
        return {
            "entity": "NgramWindow",
            "bins": plg_cala_ngram__hist,
            "entropy": round(plg_cala_ngram__ent, 4),
        }

    def filter_ngram_window_above_cala(self, min_ast_distance: float = 11.0) -> List[PlagiarismCacheLayerNgramWindowRecord]:
        """Return NgramWindow records in cache_layer where ast_distance_cala >= threshold."""
        return [r for r in self._plg_cala_ngram__registry.values() if r.ast_distance_cala >= min_ast_distance]

    def export_ngram_window_snapshot_cala(self) -> str:
        """Serialize NgramWindow cache_layer registry state as JSON snapshot."""
        plg_cala_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_cala_stage,
                "ast_distance": r.ast_distance_cala,
                "score": r.compute_ngram_window_score_cala(),
            }
            for r in self._plg_cala_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "cache_layer", "entity": "NgramWindow", "rows": plg_cala_ngram__rows}, indent=2)

@dataclass
class PlagiarismCacheLayerSimilarityPairRecord:
    """Distributed Cache Adapter record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_cala_stage: str = "CLEARED"
    match_tokens_cala: float = 15.3
    plg_cala_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "cala", "similarity_pair"])
    plg_cala_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_cala(self, weight: float = 1.17) -> float:
        """Evaluate cala weighted match_tokens score for SimilarityPair."""
        plg_cala_simila_raw = (self.match_tokens_cala * weight) + 0.3
        plg_cala_simila_clamped = max(15.0, min(143.0, plg_cala_simila_raw))
        return round(plg_cala_simila_clamped, 4)

    def validate_similarity_pair_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair cache_layer invariants and match_tokens bounds [15.0, 143.0]."""
        plg_cala_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_cala_simila_issues.append("PLG-cala-04: missing similarity_pair_id")
        if self.match_tokens_cala < 15.0 or self.match_tokens_cala > 143.0:
            plg_cala_simila_issues.append(f"PLG-cala-04: match_tokens={self.match_tokens_cala} outside [15.0, 143.0]")
        if self.plagiarism_cala_stage not in PLG_CACHE_LAYER_STATES:
            plg_cala_simila_issues.append(f"PLG-cala-04: invalid stage {self.plagiarism_cala_stage}")
        return len(plg_cala_simila_issues) == 0, plg_cala_simila_issues


class PlagiarismCacheLayerSimilarityPairProcessor:
    """Distributed Cache Adapter processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 143
    PLG_SIMILARITY_PAIR_FACTOR = 1.17

    def __init__(self):
        self._plg_cala_simila_registry: Dict[str, PlagiarismCacheLayerSimilarityPairRecord] = {}
        self._plg_cala_simila_audit: List[str] = []

    def upsert_similarity_pair_cala(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismCacheLayerSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in cache_layer."""
        plg_cala_simila_rec = PlagiarismCacheLayerSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_cala_stage=stage,
            match_tokens_cala=float(value),
        )
        self._plg_cala_simila_registry[rec_id] = plg_cala_simila_rec
        self._plg_cala_simila_audit.append(f"PLG:cala:SimilarityPair:{rec_id}={value:.2f}")
        return plg_cala_simila_rec

    def evaluate_similarity_pair_cohort(self, plg_cala_simila_samples: List[float]) -> Dict[str, Any]:
        """Compute SimilarityPair cohort dispersion and z-score outlier count."""
        if not plg_cala_simila_samples:
            return {"entity": "SimilarityPair", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        plg_cala_simila_scaled = [round((v * self.PLG_SIMILARITY_PAIR_FACTOR) + 0.3, 4) for v in plg_cala_simila_samples]
        plg_cala_simila_n = len(plg_cala_simila_scaled)
        plg_cala_simila_mean = sum(plg_cala_simila_scaled) / float(plg_cala_simila_n)
        plg_cala_simila_var = sum((x - plg_cala_simila_mean) ** 2 for x in plg_cala_simila_scaled) / float(plg_cala_simila_n)
        plg_cala_simila_std = math.sqrt(plg_cala_simila_var) or 1e-6
        plg_cala_simila_outliers = sum(1 for x in plg_cala_simila_scaled if abs(x - plg_cala_simila_mean) > 2.0 * plg_cala_simila_std)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "count": plg_cala_simila_n,
            "mean": round(plg_cala_simila_mean, 4),
            "std_dev": round(plg_cala_simila_std, 4),
            "outliers": plg_cala_simila_outliers,
        }

    def filter_similarity_pair_above_cala(self, min_match_tokens: float = 25.5) -> List[PlagiarismCacheLayerSimilarityPairRecord]:
        """Return SimilarityPair records in cache_layer where match_tokens_cala >= threshold."""
        return [r for r in self._plg_cala_simila_registry.values() if r.match_tokens_cala >= min_match_tokens]

    def export_similarity_pair_snapshot_cala(self) -> str:
        """Serialize SimilarityPair cache_layer registry state as JSON snapshot."""
        plg_cala_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_cala_stage,
                "match_tokens": r.match_tokens_cala,
                "score": r.compute_similarity_pair_score_cala(),
            }
            for r in self._plg_cala_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "cache_layer", "entity": "SimilarityPair", "rows": plg_cala_simila_rows}, indent=2)

@dataclass
class PlagiarismCacheLayerExclusionMaskRecord:
    """Distributed Cache Adapter record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_cala_stage: str = "SCANNED"
    jaccard_sim_cala: float = 3.7
    plg_cala_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "cala", "exclusion_mask"])
    plg_cala_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_cala(self, weight: float = 1.34) -> float:
        """Evaluate cala weighted jaccard_sim score for ExclusionMask."""
        plg_cala_exclus_raw = (self.jaccard_sim_cala * weight) + 2.7
        plg_cala_exclus_clamped = max(1.0, min(172.0, plg_cala_exclus_raw))
        return round(plg_cala_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask cache_layer invariants and jaccard_sim bounds [1.0, 172.0]."""
        plg_cala_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_cala_exclus_issues.append("PLG-cala-05: missing exclusion_mask_id")
        if self.jaccard_sim_cala < 1.0 or self.jaccard_sim_cala > 172.0:
            plg_cala_exclus_issues.append(f"PLG-cala-05: jaccard_sim={self.jaccard_sim_cala} outside [1.0, 172.0]")
        if self.plagiarism_cala_stage not in PLG_CACHE_LAYER_STATES:
            plg_cala_exclus_issues.append(f"PLG-cala-05: invalid stage {self.plagiarism_cala_stage}")
        return len(plg_cala_exclus_issues) == 0, plg_cala_exclus_issues


class PlagiarismCacheLayerExclusionMaskProcessor:
    """Distributed Cache Adapter processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 172
    PLG_EXCLUSION_MASK_FACTOR = 1.34

    def __init__(self):
        self._plg_cala_exclus_registry: Dict[str, PlagiarismCacheLayerExclusionMaskRecord] = {}
        self._plg_cala_exclus_audit: List[str] = []

    def upsert_exclusion_mask_cala(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismCacheLayerExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in cache_layer."""
        plg_cala_exclus_rec = PlagiarismCacheLayerExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_cala_stage=stage,
            jaccard_sim_cala=float(value),
        )
        self._plg_cala_exclus_registry[rec_id] = plg_cala_exclus_rec
        self._plg_cala_exclus_audit.append(f"PLG:cala:ExclusionMask:{rec_id}={value:.2f}")
        return plg_cala_exclus_rec

    def smooth_exclusion_mask_series(self, plg_cala_exclus_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over ExclusionMask jaccard_sim time series."""
        if not plg_cala_exclus_series:
            return {"entity": "ExclusionMask", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        plg_cala_exclus_ema = plg_cala_exclus_series[0] * self.PLG_EXCLUSION_MASK_FACTOR
        plg_cala_exclus_prev = plg_cala_exclus_ema
        for plg_cala_exclus_pt in plg_cala_exclus_series[1:]:
            plg_cala_exclus_prev = plg_cala_exclus_ema
            plg_cala_exclus_adj = (plg_cala_exclus_pt * self.PLG_EXCLUSION_MASK_FACTOR) + 2.7
            plg_cala_exclus_ema = (alpha * plg_cala_exclus_adj) + ((1.0 - alpha) * plg_cala_exclus_ema)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "ema": round(plg_cala_exclus_ema, 4),
            "slope": round(plg_cala_exclus_ema - plg_cala_exclus_prev, 4),
        }

    def filter_exclusion_mask_above_cala(self, min_jaccard_sim: float = 15.0) -> List[PlagiarismCacheLayerExclusionMaskRecord]:
        """Return ExclusionMask records in cache_layer where jaccard_sim_cala >= threshold."""
        return [r for r in self._plg_cala_exclus_registry.values() if r.jaccard_sim_cala >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_cala(self) -> str:
        """Serialize ExclusionMask cache_layer registry state as JSON snapshot."""
        plg_cala_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_cala_stage,
                "jaccard_sim": r.jaccard_sim_cala,
                "score": r.compute_exclusion_mask_score_cala(),
            }
            for r in self._plg_cala_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "cache_layer", "entity": "ExclusionMask", "rows": plg_cala_exclus_rows}, indent=2)

@dataclass
class PlagiarismCacheLayerCaseReportRecord:
    """Distributed Cache Adapter record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_cala_stage: str = "COMPARED"
    kgram_overlap_cala: float = 12.4
    plg_cala_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "cala", "case_report"])
    plg_cala_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_cala(self, weight: float = 1.51) -> float:
        """Evaluate cala weighted kgram_overlap score for CaseReport."""
        plg_cala_case_r_raw = (self.kgram_overlap_cala * weight) + 0.4
        plg_cala_case_r_clamped = max(12.0, min(51.0, plg_cala_case_r_raw))
        return round(plg_cala_case_r_clamped, 4)

    def validate_case_report_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport cache_layer invariants and kgram_overlap bounds [12.0, 51.0]."""
        plg_cala_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_cala_case_r_issues.append("PLG-cala-06: missing case_report_id")
        if self.kgram_overlap_cala < 12.0 or self.kgram_overlap_cala > 51.0:
            plg_cala_case_r_issues.append(f"PLG-cala-06: kgram_overlap={self.kgram_overlap_cala} outside [12.0, 51.0]")
        if self.plagiarism_cala_stage not in PLG_CACHE_LAYER_STATES:
            plg_cala_case_r_issues.append(f"PLG-cala-06: invalid stage {self.plagiarism_cala_stage}")
        return len(plg_cala_case_r_issues) == 0, plg_cala_case_r_issues


class PlagiarismCacheLayerCaseReportProcessor:
    """Distributed Cache Adapter processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 51
    PLG_CASE_REPORT_FACTOR = 1.51

    def __init__(self):
        self._plg_cala_case_r_registry: Dict[str, PlagiarismCacheLayerCaseReportRecord] = {}
        self._plg_cala_case_r_audit: List[str] = []

    def upsert_case_report_cala(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismCacheLayerCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in cache_layer."""
        plg_cala_case_r_rec = PlagiarismCacheLayerCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_cala_stage=stage,
            kgram_overlap_cala=float(value),
        )
        self._plg_cala_case_r_registry[rec_id] = plg_cala_case_r_rec
        self._plg_cala_case_r_audit.append(f"PLG:cala:CaseReport:{rec_id}={value:.2f}")
        return plg_cala_case_r_rec

    def quantiles_case_report_band(self, plg_cala_case_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CaseReport kgram_overlap."""
        if not plg_cala_case_r_values:
            return {"entity": "CaseReport", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_cala_case_r_sorted = sorted(round(v * self.PLG_CASE_REPORT_FACTOR + 0.4, 4) for v in plg_cala_case_r_values)
        plg_cala_case_r_k = len(plg_cala_case_r_sorted) - 1
        plg_cala_case_r_p25 = plg_cala_case_r_sorted[int(0.25 * plg_cala_case_r_k)]
        plg_cala_case_r_p50 = plg_cala_case_r_sorted[int(0.50 * plg_cala_case_r_k)]
        plg_cala_case_r_p90 = plg_cala_case_r_sorted[int(0.90 * plg_cala_case_r_k)]
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "p25": plg_cala_case_r_p25,
            "p50": plg_cala_case_r_p50,
            "p90": plg_cala_case_r_p90,
        }

    def filter_case_report_above_cala(self, min_kgram_overlap: float = 29.5) -> List[PlagiarismCacheLayerCaseReportRecord]:
        """Return CaseReport records in cache_layer where kgram_overlap_cala >= threshold."""
        return [r for r in self._plg_cala_case_r_registry.values() if r.kgram_overlap_cala >= min_kgram_overlap]

    def export_case_report_snapshot_cala(self) -> str:
        """Serialize CaseReport cache_layer registry state as JSON snapshot."""
        plg_cala_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_cala_stage,
                "kgram_overlap": r.kgram_overlap_cala,
                "score": r.compute_case_report_score_cala(),
            }
            for r in self._plg_cala_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "cache_layer", "entity": "CaseReport", "rows": plg_cala_case_r_rows}, indent=2)
