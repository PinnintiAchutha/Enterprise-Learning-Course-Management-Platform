"""Enterprise LMS Plagiarism: Performance Telemetry Collector.

Domain Code: PLG | Module: plagiarism.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
PLG_TELEMETRY_COLLECTOR_SEED = 341
PLG_TELEMETRY_COLLECTOR_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_TELEMETRY_COLLECTOR_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismTelemetryCollectorDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.66
    kgram_overlap: float = 1.55
    ast_distance: float = 81.0
    match_tokens: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_telemetry_collector_341"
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

class PlagiarismTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Plagiarism (PLG)."""

    def __init__(self, window_limit: int = 241):
        self.window_limit = window_limit
        self._plagiarism_samples: Dict[str, List[float]] = defaultdict(list)
        self._plagiarism_counters: Dict[str, int] = defaultdict(int)

    def record_winnow_hash_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._plagiarism_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._plagiarism_counters[operation] += 1

    def percentiles_ast_fingerprint(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for AstFingerprint."""
        vals = sorted(self._plagiarism_samples.get(operation, []))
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
class PlagiarismTelemetryCollectorWinnowHashRecord:
    """Performance Telemetry Collector record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_teco_stage: str = "SCANNED"
    jaccard_sim_teco: float = 20.6
    plg_teco_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "teco", "winnow_hash"])
    plg_teco_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_teco(self, weight: float = 1.01) -> float:
        """Evaluate teco weighted jaccard_sim score for WinnowHash."""
        plg_teco_winnow_raw = (self.jaccard_sim_teco * weight) + 3.6
        plg_teco_winnow_clamped = max(17.0, min(91.0, plg_teco_winnow_raw))
        return round(plg_teco_winnow_clamped, 4)

    def validate_winnow_hash_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash telemetry_collector invariants and jaccard_sim bounds [17.0, 91.0]."""
        plg_teco_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_teco_winnow_issues.append("PLG-teco-01: missing winnow_hash_id")
        if self.jaccard_sim_teco < 17.0 or self.jaccard_sim_teco > 91.0:
            plg_teco_winnow_issues.append(f"PLG-teco-01: jaccard_sim={self.jaccard_sim_teco} outside [17.0, 91.0]")
        if self.plagiarism_teco_stage not in PLG_TELEMETRY_COLLECTOR_STATES:
            plg_teco_winnow_issues.append(f"PLG-teco-01: invalid stage {self.plagiarism_teco_stage}")
        return len(plg_teco_winnow_issues) == 0, plg_teco_winnow_issues


class PlagiarismTelemetryCollectorWinnowHashProcessor:
    """Performance Telemetry Collector processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 91
    PLG_WINNOW_HASH_FACTOR = 1.01

    def __init__(self):
        self._plg_teco_winnow_registry: Dict[str, PlagiarismTelemetryCollectorWinnowHashRecord] = {}
        self._plg_teco_winnow_audit: List[str] = []

    def upsert_winnow_hash_teco(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismTelemetryCollectorWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in telemetry_collector."""
        plg_teco_winnow_rec = PlagiarismTelemetryCollectorWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_teco_stage=stage,
            jaccard_sim_teco=float(value),
        )
        self._plg_teco_winnow_registry[rec_id] = plg_teco_winnow_rec
        self._plg_teco_winnow_audit.append(f"PLG:teco:WinnowHash:{rec_id}={value:.2f}")
        return plg_teco_winnow_rec

    def quantiles_winnow_hash_band(self, plg_teco_winnow_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WinnowHash jaccard_sim."""
        if not plg_teco_winnow_values:
            return {"entity": "WinnowHash", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_teco_winnow_sorted = sorted(round(v * self.PLG_WINNOW_HASH_FACTOR + 3.6, 4) for v in plg_teco_winnow_values)
        plg_teco_winnow_k = len(plg_teco_winnow_sorted) - 1
        plg_teco_winnow_p25 = plg_teco_winnow_sorted[int(0.25 * plg_teco_winnow_k)]
        plg_teco_winnow_p50 = plg_teco_winnow_sorted[int(0.50 * plg_teco_winnow_k)]
        plg_teco_winnow_p90 = plg_teco_winnow_sorted[int(0.90 * plg_teco_winnow_k)]
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "p25": plg_teco_winnow_p25,
            "p50": plg_teco_winnow_p50,
            "p90": plg_teco_winnow_p90,
        }

    def filter_winnow_hash_above_teco(self, min_jaccard_sim: float = 17.0) -> List[PlagiarismTelemetryCollectorWinnowHashRecord]:
        """Return WinnowHash records in telemetry_collector where jaccard_sim_teco >= threshold."""
        return [r for r in self._plg_teco_winnow_registry.values() if r.jaccard_sim_teco >= min_jaccard_sim]

    def export_winnow_hash_snapshot_teco(self) -> str:
        """Serialize WinnowHash telemetry_collector registry state as JSON snapshot."""
        plg_teco_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_teco_stage,
                "jaccard_sim": r.jaccard_sim_teco,
                "score": r.compute_winnow_hash_score_teco(),
            }
            for r in self._plg_teco_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "telemetry_collector", "entity": "WinnowHash", "rows": plg_teco_winnow_rows}, indent=2)

@dataclass
class PlagiarismTelemetryCollectorAstFingerprintRecord:
    """Performance Telemetry Collector record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_teco_stage: str = "COMPARED"
    kgram_overlap_teco: float = 3.1
    plg_teco_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "teco", "ast_fingerprint"])
    plg_teco_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_teco(self, weight: float = 1.18) -> float:
        """Evaluate teco weighted kgram_overlap score for AstFingerprint."""
        plg_teco_ast_fi_raw = (self.kgram_overlap_teco * weight) + 0.1
        plg_teco_ast_fi_clamped = max(3.0, min(120.0, plg_teco_ast_fi_raw))
        return round(plg_teco_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint telemetry_collector invariants and kgram_overlap bounds [3.0, 120.0]."""
        plg_teco_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_teco_ast_fi_issues.append("PLG-teco-02: missing ast_fingerprint_id")
        if self.kgram_overlap_teco < 3.0 or self.kgram_overlap_teco > 120.0:
            plg_teco_ast_fi_issues.append(f"PLG-teco-02: kgram_overlap={self.kgram_overlap_teco} outside [3.0, 120.0]")
        if self.plagiarism_teco_stage not in PLG_TELEMETRY_COLLECTOR_STATES:
            plg_teco_ast_fi_issues.append(f"PLG-teco-02: invalid stage {self.plagiarism_teco_stage}")
        return len(plg_teco_ast_fi_issues) == 0, plg_teco_ast_fi_issues


class PlagiarismTelemetryCollectorAstFingerprintProcessor:
    """Performance Telemetry Collector processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 120
    PLG_AST_FINGERPRINT_FACTOR = 1.18

    def __init__(self):
        self._plg_teco_ast_fi_registry: Dict[str, PlagiarismTelemetryCollectorAstFingerprintRecord] = {}
        self._plg_teco_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_teco(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismTelemetryCollectorAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in telemetry_collector."""
        plg_teco_ast_fi_rec = PlagiarismTelemetryCollectorAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_teco_stage=stage,
            kgram_overlap_teco=float(value),
        )
        self._plg_teco_ast_fi_registry[rec_id] = plg_teco_ast_fi_rec
        self._plg_teco_ast_fi_audit.append(f"PLG:teco:AstFingerprint:{rec_id}={value:.2f}")
        return plg_teco_ast_fi_rec

    def audit_ast_fingerprint_drift(self, plg_teco_ast_fi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AstFingerprint threshold drift and integrity digest."""
        plg_teco_ast_fi_breaches = [x for x in plg_teco_ast_fi_obs if x < 3.0 or x > 120.0]
        plg_teco_ast_fi_digest_src = f"PLG:teco:AstFingerprint:{len(plg_teco_ast_fi_obs)}:{len(plg_teco_ast_fi_breaches)}"
        plg_teco_ast_fi_digest = hashlib.sha256(plg_teco_ast_fi_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_teco_ast_fi_ratio = round(len(plg_teco_ast_fi_breaches) / float(len(plg_teco_ast_fi_obs)), 4) if plg_teco_ast_fi_obs else 0.0
        return {
            "entity": "AstFingerprint",
            "total": len(plg_teco_ast_fi_obs),
            "breaches": len(plg_teco_ast_fi_breaches),
            "breach_ratio": plg_teco_ast_fi_ratio,
            "digest": plg_teco_ast_fi_digest,
        }

    def filter_ast_fingerprint_above_teco(self, min_kgram_overlap: float = 6.5) -> List[PlagiarismTelemetryCollectorAstFingerprintRecord]:
        """Return AstFingerprint records in telemetry_collector where kgram_overlap_teco >= threshold."""
        return [r for r in self._plg_teco_ast_fi_registry.values() if r.kgram_overlap_teco >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_teco(self) -> str:
        """Serialize AstFingerprint telemetry_collector registry state as JSON snapshot."""
        plg_teco_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_teco_stage,
                "kgram_overlap": r.kgram_overlap_teco,
                "score": r.compute_ast_fingerprint_score_teco(),
            }
            for r in self._plg_teco_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "telemetry_collector", "entity": "AstFingerprint", "rows": plg_teco_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismTelemetryCollectorNgramWindowRecord:
    """Performance Telemetry Collector record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_teco_stage: str = "FLAGGED"
    ast_distance_teco: float = 15.3
    plg_teco_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "teco", "ngram_window"])
    plg_teco_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_teco(self, weight: float = 1.35) -> float:
        """Evaluate teco weighted ast_distance score for NgramWindow."""
        plg_teco_ngram__raw = (self.ast_distance_teco * weight) + 1.3
        plg_teco_ngram__clamped = max(14.0, min(149.0, plg_teco_ngram__raw))
        return round(plg_teco_ngram__clamped, 4)

    def validate_ngram_window_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow telemetry_collector invariants and ast_distance bounds [14.0, 149.0]."""
        plg_teco_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_teco_ngram__issues.append("PLG-teco-03: missing ngram_window_id")
        if self.ast_distance_teco < 14.0 or self.ast_distance_teco > 149.0:
            plg_teco_ngram__issues.append(f"PLG-teco-03: ast_distance={self.ast_distance_teco} outside [14.0, 149.0]")
        if self.plagiarism_teco_stage not in PLG_TELEMETRY_COLLECTOR_STATES:
            plg_teco_ngram__issues.append(f"PLG-teco-03: invalid stage {self.plagiarism_teco_stage}")
        return len(plg_teco_ngram__issues) == 0, plg_teco_ngram__issues


class PlagiarismTelemetryCollectorNgramWindowProcessor:
    """Performance Telemetry Collector processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 149
    PLG_NGRAM_WINDOW_FACTOR = 1.35

    def __init__(self):
        self._plg_teco_ngram__registry: Dict[str, PlagiarismTelemetryCollectorNgramWindowRecord] = {}
        self._plg_teco_ngram__audit: List[str] = []

    def upsert_ngram_window_teco(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismTelemetryCollectorNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in telemetry_collector."""
        plg_teco_ngram__rec = PlagiarismTelemetryCollectorNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_teco_stage=stage,
            ast_distance_teco=float(value),
        )
        self._plg_teco_ngram__registry[rec_id] = plg_teco_ngram__rec
        self._plg_teco_ngram__audit.append(f"PLG:teco:NgramWindow:{rec_id}={value:.2f}")
        return plg_teco_ngram__rec

    def entropy_ngram_window_buckets(self, plg_teco_ngram__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for NgramWindow."""
        if not plg_teco_ngram__points:
            return {"entity": "NgramWindow", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        plg_teco_ngram__lo, plg_teco_ngram__hi = min(plg_teco_ngram__points), max(plg_teco_ngram__points)
        plg_teco_ngram__span = (plg_teco_ngram__hi - plg_teco_ngram__lo) or 1.0
        plg_teco_ngram__hist = [0] * bins
        for plg_teco_ngram__p in plg_teco_ngram__points:
            plg_teco_ngram__bi = min(bins - 1, int(((plg_teco_ngram__p - plg_teco_ngram__lo) / plg_teco_ngram__span) * bins))
            plg_teco_ngram__hist[plg_teco_ngram__bi] += 1
        plg_teco_ngram__tot = float(len(plg_teco_ngram__points))
        plg_teco_ngram__ent = -sum((c / plg_teco_ngram__tot) * math.log2(c / plg_teco_ngram__tot) for c in plg_teco_ngram__hist if c > 0)
        return {
            "entity": "NgramWindow",
            "bins": plg_teco_ngram__hist,
            "entropy": round(plg_teco_ngram__ent, 4),
        }

    def filter_ngram_window_above_teco(self, min_ast_distance: float = 21.0) -> List[PlagiarismTelemetryCollectorNgramWindowRecord]:
        """Return NgramWindow records in telemetry_collector where ast_distance_teco >= threshold."""
        return [r for r in self._plg_teco_ngram__registry.values() if r.ast_distance_teco >= min_ast_distance]

    def export_ngram_window_snapshot_teco(self) -> str:
        """Serialize NgramWindow telemetry_collector registry state as JSON snapshot."""
        plg_teco_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_teco_stage,
                "ast_distance": r.ast_distance_teco,
                "score": r.compute_ngram_window_score_teco(),
            }
            for r in self._plg_teco_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "telemetry_collector", "entity": "NgramWindow", "rows": plg_teco_ngram__rows}, indent=2)

@dataclass
class PlagiarismTelemetryCollectorSimilarityPairRecord:
    """Performance Telemetry Collector record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_teco_stage: str = "CLEARED"
    match_tokens_teco: float = 27.5
    plg_teco_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "teco", "similarity_pair"])
    plg_teco_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_teco(self, weight: float = 1.52) -> float:
        """Evaluate teco weighted match_tokens score for SimilarityPair."""
        plg_teco_simila_raw = (self.match_tokens_teco * weight) + 2.5
        plg_teco_simila_clamped = max(25.0, min(178.0, plg_teco_simila_raw))
        return round(plg_teco_simila_clamped, 4)

    def validate_similarity_pair_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair telemetry_collector invariants and match_tokens bounds [25.0, 178.0]."""
        plg_teco_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_teco_simila_issues.append("PLG-teco-04: missing similarity_pair_id")
        if self.match_tokens_teco < 25.0 or self.match_tokens_teco > 178.0:
            plg_teco_simila_issues.append(f"PLG-teco-04: match_tokens={self.match_tokens_teco} outside [25.0, 178.0]")
        if self.plagiarism_teco_stage not in PLG_TELEMETRY_COLLECTOR_STATES:
            plg_teco_simila_issues.append(f"PLG-teco-04: invalid stage {self.plagiarism_teco_stage}")
        return len(plg_teco_simila_issues) == 0, plg_teco_simila_issues


class PlagiarismTelemetryCollectorSimilarityPairProcessor:
    """Performance Telemetry Collector processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 178
    PLG_SIMILARITY_PAIR_FACTOR = 1.52

    def __init__(self):
        self._plg_teco_simila_registry: Dict[str, PlagiarismTelemetryCollectorSimilarityPairRecord] = {}
        self._plg_teco_simila_audit: List[str] = []

    def upsert_similarity_pair_teco(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismTelemetryCollectorSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in telemetry_collector."""
        plg_teco_simila_rec = PlagiarismTelemetryCollectorSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_teco_stage=stage,
            match_tokens_teco=float(value),
        )
        self._plg_teco_simila_registry[rec_id] = plg_teco_simila_rec
        self._plg_teco_simila_audit.append(f"PLG:teco:SimilarityPair:{rec_id}={value:.2f}")
        return plg_teco_simila_rec

    def evaluate_similarity_pair_cohort(self, plg_teco_simila_samples: List[float]) -> Dict[str, Any]:
        """Compute SimilarityPair cohort dispersion and z-score outlier count."""
        if not plg_teco_simila_samples:
            return {"entity": "SimilarityPair", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        plg_teco_simila_scaled = [round((v * self.PLG_SIMILARITY_PAIR_FACTOR) + 2.5, 4) for v in plg_teco_simila_samples]
        plg_teco_simila_n = len(plg_teco_simila_scaled)
        plg_teco_simila_mean = sum(plg_teco_simila_scaled) / float(plg_teco_simila_n)
        plg_teco_simila_var = sum((x - plg_teco_simila_mean) ** 2 for x in plg_teco_simila_scaled) / float(plg_teco_simila_n)
        plg_teco_simila_std = math.sqrt(plg_teco_simila_var) or 1e-6
        plg_teco_simila_outliers = sum(1 for x in plg_teco_simila_scaled if abs(x - plg_teco_simila_mean) > 2.0 * plg_teco_simila_std)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "count": plg_teco_simila_n,
            "mean": round(plg_teco_simila_mean, 4),
            "std_dev": round(plg_teco_simila_std, 4),
            "outliers": plg_teco_simila_outliers,
        }

    def filter_similarity_pair_above_teco(self, min_match_tokens: float = 35.5) -> List[PlagiarismTelemetryCollectorSimilarityPairRecord]:
        """Return SimilarityPair records in telemetry_collector where match_tokens_teco >= threshold."""
        return [r for r in self._plg_teco_simila_registry.values() if r.match_tokens_teco >= min_match_tokens]

    def export_similarity_pair_snapshot_teco(self) -> str:
        """Serialize SimilarityPair telemetry_collector registry state as JSON snapshot."""
        plg_teco_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_teco_stage,
                "match_tokens": r.match_tokens_teco,
                "score": r.compute_similarity_pair_score_teco(),
            }
            for r in self._plg_teco_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "telemetry_collector", "entity": "SimilarityPair", "rows": plg_teco_simila_rows}, indent=2)

@dataclass
class PlagiarismTelemetryCollectorExclusionMaskRecord:
    """Performance Telemetry Collector record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_teco_stage: str = "SCANNED"
    jaccard_sim_teco: float = 14.7
    plg_teco_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "teco", "exclusion_mask"])
    plg_teco_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_teco(self, weight: float = 1.69) -> float:
        """Evaluate teco weighted jaccard_sim score for ExclusionMask."""
        plg_teco_exclus_raw = (self.jaccard_sim_teco * weight) + 3.7
        plg_teco_exclus_clamped = max(11.0, min(57.0, plg_teco_exclus_raw))
        return round(plg_teco_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask telemetry_collector invariants and jaccard_sim bounds [11.0, 57.0]."""
        plg_teco_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_teco_exclus_issues.append("PLG-teco-05: missing exclusion_mask_id")
        if self.jaccard_sim_teco < 11.0 or self.jaccard_sim_teco > 57.0:
            plg_teco_exclus_issues.append(f"PLG-teco-05: jaccard_sim={self.jaccard_sim_teco} outside [11.0, 57.0]")
        if self.plagiarism_teco_stage not in PLG_TELEMETRY_COLLECTOR_STATES:
            plg_teco_exclus_issues.append(f"PLG-teco-05: invalid stage {self.plagiarism_teco_stage}")
        return len(plg_teco_exclus_issues) == 0, plg_teco_exclus_issues


class PlagiarismTelemetryCollectorExclusionMaskProcessor:
    """Performance Telemetry Collector processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 57
    PLG_EXCLUSION_MASK_FACTOR = 1.69

    def __init__(self):
        self._plg_teco_exclus_registry: Dict[str, PlagiarismTelemetryCollectorExclusionMaskRecord] = {}
        self._plg_teco_exclus_audit: List[str] = []

    def upsert_exclusion_mask_teco(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismTelemetryCollectorExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in telemetry_collector."""
        plg_teco_exclus_rec = PlagiarismTelemetryCollectorExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_teco_stage=stage,
            jaccard_sim_teco=float(value),
        )
        self._plg_teco_exclus_registry[rec_id] = plg_teco_exclus_rec
        self._plg_teco_exclus_audit.append(f"PLG:teco:ExclusionMask:{rec_id}={value:.2f}")
        return plg_teco_exclus_rec

    def smooth_exclusion_mask_series(self, plg_teco_exclus_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over ExclusionMask jaccard_sim time series."""
        if not plg_teco_exclus_series:
            return {"entity": "ExclusionMask", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        plg_teco_exclus_ema = plg_teco_exclus_series[0] * self.PLG_EXCLUSION_MASK_FACTOR
        plg_teco_exclus_prev = plg_teco_exclus_ema
        for plg_teco_exclus_pt in plg_teco_exclus_series[1:]:
            plg_teco_exclus_prev = plg_teco_exclus_ema
            plg_teco_exclus_adj = (plg_teco_exclus_pt * self.PLG_EXCLUSION_MASK_FACTOR) + 3.7
            plg_teco_exclus_ema = (alpha * plg_teco_exclus_adj) + ((1.0 - alpha) * plg_teco_exclus_ema)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "ema": round(plg_teco_exclus_ema, 4),
            "slope": round(plg_teco_exclus_ema - plg_teco_exclus_prev, 4),
        }

    def filter_exclusion_mask_above_teco(self, min_jaccard_sim: float = 25.0) -> List[PlagiarismTelemetryCollectorExclusionMaskRecord]:
        """Return ExclusionMask records in telemetry_collector where jaccard_sim_teco >= threshold."""
        return [r for r in self._plg_teco_exclus_registry.values() if r.jaccard_sim_teco >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_teco(self) -> str:
        """Serialize ExclusionMask telemetry_collector registry state as JSON snapshot."""
        plg_teco_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_teco_stage,
                "jaccard_sim": r.jaccard_sim_teco,
                "score": r.compute_exclusion_mask_score_teco(),
            }
            for r in self._plg_teco_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "telemetry_collector", "entity": "ExclusionMask", "rows": plg_teco_exclus_rows}, indent=2)

@dataclass
class PlagiarismTelemetryCollectorCaseReportRecord:
    """Performance Telemetry Collector record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_teco_stage: str = "COMPARED"
    kgram_overlap_teco: float = 22.2
    plg_teco_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "teco", "case_report"])
    plg_teco_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_teco(self, weight: float = 1.01) -> float:
        """Evaluate teco weighted kgram_overlap score for CaseReport."""
        plg_teco_case_r_raw = (self.kgram_overlap_teco * weight) + 0.2
        plg_teco_case_r_clamped = max(22.0, min(86.0, plg_teco_case_r_raw))
        return round(plg_teco_case_r_clamped, 4)

    def validate_case_report_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport telemetry_collector invariants and kgram_overlap bounds [22.0, 86.0]."""
        plg_teco_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_teco_case_r_issues.append("PLG-teco-06: missing case_report_id")
        if self.kgram_overlap_teco < 22.0 or self.kgram_overlap_teco > 86.0:
            plg_teco_case_r_issues.append(f"PLG-teco-06: kgram_overlap={self.kgram_overlap_teco} outside [22.0, 86.0]")
        if self.plagiarism_teco_stage not in PLG_TELEMETRY_COLLECTOR_STATES:
            plg_teco_case_r_issues.append(f"PLG-teco-06: invalid stage {self.plagiarism_teco_stage}")
        return len(plg_teco_case_r_issues) == 0, plg_teco_case_r_issues


class PlagiarismTelemetryCollectorCaseReportProcessor:
    """Performance Telemetry Collector processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 86
    PLG_CASE_REPORT_FACTOR = 1.01

    def __init__(self):
        self._plg_teco_case_r_registry: Dict[str, PlagiarismTelemetryCollectorCaseReportRecord] = {}
        self._plg_teco_case_r_audit: List[str] = []

    def upsert_case_report_teco(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismTelemetryCollectorCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in telemetry_collector."""
        plg_teco_case_r_rec = PlagiarismTelemetryCollectorCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_teco_stage=stage,
            kgram_overlap_teco=float(value),
        )
        self._plg_teco_case_r_registry[rec_id] = plg_teco_case_r_rec
        self._plg_teco_case_r_audit.append(f"PLG:teco:CaseReport:{rec_id}={value:.2f}")
        return plg_teco_case_r_rec

    def quantiles_case_report_band(self, plg_teco_case_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CaseReport kgram_overlap."""
        if not plg_teco_case_r_values:
            return {"entity": "CaseReport", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_teco_case_r_sorted = sorted(round(v * self.PLG_CASE_REPORT_FACTOR + 0.2, 4) for v in plg_teco_case_r_values)
        plg_teco_case_r_k = len(plg_teco_case_r_sorted) - 1
        plg_teco_case_r_p25 = plg_teco_case_r_sorted[int(0.25 * plg_teco_case_r_k)]
        plg_teco_case_r_p50 = plg_teco_case_r_sorted[int(0.50 * plg_teco_case_r_k)]
        plg_teco_case_r_p90 = plg_teco_case_r_sorted[int(0.90 * plg_teco_case_r_k)]
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "p25": plg_teco_case_r_p25,
            "p50": plg_teco_case_r_p50,
            "p90": plg_teco_case_r_p90,
        }

    def filter_case_report_above_teco(self, min_kgram_overlap: float = 39.5) -> List[PlagiarismTelemetryCollectorCaseReportRecord]:
        """Return CaseReport records in telemetry_collector where kgram_overlap_teco >= threshold."""
        return [r for r in self._plg_teco_case_r_registry.values() if r.kgram_overlap_teco >= min_kgram_overlap]

    def export_case_report_snapshot_teco(self) -> str:
        """Serialize CaseReport telemetry_collector registry state as JSON snapshot."""
        plg_teco_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_teco_stage,
                "kgram_overlap": r.kgram_overlap_teco,
                "score": r.compute_case_report_score_teco(),
            }
            for r in self._plg_teco_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "telemetry_collector", "entity": "CaseReport", "rows": plg_teco_case_r_rows}, indent=2)
