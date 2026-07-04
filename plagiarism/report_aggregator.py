"""Enterprise LMS Plagiarism: Analytical Report Aggregator.

Domain Code: PLG | Module: plagiarism.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_REPORT_AGGREGATOR_VERSION = "2.6.9"
PLG_REPORT_AGGREGATOR_SEED = 299
PLG_REPORT_AGGREGATOR_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_REPORT_AGGREGATOR_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismReportAggregatorDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.74
    kgram_overlap: float = 2.45
    ast_distance: float = 39.0
    match_tokens: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_report_aggregator_299"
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

class PlagiarismReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 399):
        self.capacity = capacity
        self._plagiarism_report_aggregator_items: Dict[str, PlagiarismReportAggregatorDescriptor] = {}
        self._plagiarism_report_aggregator_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismReportAggregatorDescriptor) -> PlagiarismReportAggregatorDescriptor:
        """Register WinnowHash descriptor inside Plagiarism report_aggregator."""
        uid = item.plagiarism_uid
        self._plagiarism_report_aggregator_items[uid] = item
        self._plagiarism_report_aggregator_events.append(f"PLG:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_report_aggregator_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "report_aggregator", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "report_aggregator",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismReportAggregatorWinnowHashRecord:
    """Analytical Report Aggregator record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_reag_stage: str = "SCANNED"
    jaccard_sim_reag: float = 25.4
    plg_reag_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "reag", "winnow_hash"])
    plg_reag_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_reag(self, weight: float = 1.44) -> float:
        """Evaluate reag weighted jaccard_sim score for WinnowHash."""
        plg_reag_winnow_raw = (self.jaccard_sim_reag * weight) + 0.4
        plg_reag_winnow_clamped = max(25.0, min(199.0, plg_reag_winnow_raw))
        return round(plg_reag_winnow_clamped, 4)

    def validate_winnow_hash_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash report_aggregator invariants and jaccard_sim bounds [25.0, 199.0]."""
        plg_reag_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_reag_winnow_issues.append("PLG-reag-01: missing winnow_hash_id")
        if self.jaccard_sim_reag < 25.0 or self.jaccard_sim_reag > 199.0:
            plg_reag_winnow_issues.append(f"PLG-reag-01: jaccard_sim={self.jaccard_sim_reag} outside [25.0, 199.0]")
        if self.plagiarism_reag_stage not in PLG_REPORT_AGGREGATOR_STATES:
            plg_reag_winnow_issues.append(f"PLG-reag-01: invalid stage {self.plagiarism_reag_stage}")
        return len(plg_reag_winnow_issues) == 0, plg_reag_winnow_issues


class PlagiarismReportAggregatorWinnowHashProcessor:
    """Analytical Report Aggregator processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 199
    PLG_WINNOW_HASH_FACTOR = 1.44

    def __init__(self):
        self._plg_reag_winnow_registry: Dict[str, PlagiarismReportAggregatorWinnowHashRecord] = {}
        self._plg_reag_winnow_audit: List[str] = []

    def upsert_winnow_hash_reag(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismReportAggregatorWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in report_aggregator."""
        plg_reag_winnow_rec = PlagiarismReportAggregatorWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_reag_stage=stage,
            jaccard_sim_reag=float(value),
        )
        self._plg_reag_winnow_registry[rec_id] = plg_reag_winnow_rec
        self._plg_reag_winnow_audit.append(f"PLG:reag:WinnowHash:{rec_id}={value:.2f}")
        return plg_reag_winnow_rec

    def smooth_winnow_hash_series(self, plg_reag_winnow_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over WinnowHash jaccard_sim time series."""
        if not plg_reag_winnow_series:
            return {"entity": "WinnowHash", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        plg_reag_winnow_ema = plg_reag_winnow_series[0] * self.PLG_WINNOW_HASH_FACTOR
        plg_reag_winnow_prev = plg_reag_winnow_ema
        for plg_reag_winnow_pt in plg_reag_winnow_series[1:]:
            plg_reag_winnow_prev = plg_reag_winnow_ema
            plg_reag_winnow_adj = (plg_reag_winnow_pt * self.PLG_WINNOW_HASH_FACTOR) + 0.4
            plg_reag_winnow_ema = (alpha * plg_reag_winnow_adj) + ((1.0 - alpha) * plg_reag_winnow_ema)
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "ema": round(plg_reag_winnow_ema, 4),
            "slope": round(plg_reag_winnow_ema - plg_reag_winnow_prev, 4),
        }

    def filter_winnow_hash_above_reag(self, min_jaccard_sim: float = 25.0) -> List[PlagiarismReportAggregatorWinnowHashRecord]:
        """Return WinnowHash records in report_aggregator where jaccard_sim_reag >= threshold."""
        return [r for r in self._plg_reag_winnow_registry.values() if r.jaccard_sim_reag >= min_jaccard_sim]

    def export_winnow_hash_snapshot_reag(self) -> str:
        """Serialize WinnowHash report_aggregator registry state as JSON snapshot."""
        plg_reag_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_reag_stage,
                "jaccard_sim": r.jaccard_sim_reag,
                "score": r.compute_winnow_hash_score_reag(),
            }
            for r in self._plg_reag_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "report_aggregator", "entity": "WinnowHash", "rows": plg_reag_winnow_rows}, indent=2)

@dataclass
class PlagiarismReportAggregatorAstFingerprintRecord:
    """Analytical Report Aggregator record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_reag_stage: str = "COMPARED"
    kgram_overlap_reag: float = 13.1
    plg_reag_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "reag", "ast_fingerprint"])
    plg_reag_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_reag(self, weight: float = 1.61) -> float:
        """Evaluate reag weighted kgram_overlap score for AstFingerprint."""
        plg_reag_ast_fi_raw = (self.kgram_overlap_reag * weight) + 2.1
        plg_reag_ast_fi_clamped = max(11.0, min(78.0, plg_reag_ast_fi_raw))
        return round(plg_reag_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint report_aggregator invariants and kgram_overlap bounds [11.0, 78.0]."""
        plg_reag_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_reag_ast_fi_issues.append("PLG-reag-02: missing ast_fingerprint_id")
        if self.kgram_overlap_reag < 11.0 or self.kgram_overlap_reag > 78.0:
            plg_reag_ast_fi_issues.append(f"PLG-reag-02: kgram_overlap={self.kgram_overlap_reag} outside [11.0, 78.0]")
        if self.plagiarism_reag_stage not in PLG_REPORT_AGGREGATOR_STATES:
            plg_reag_ast_fi_issues.append(f"PLG-reag-02: invalid stage {self.plagiarism_reag_stage}")
        return len(plg_reag_ast_fi_issues) == 0, plg_reag_ast_fi_issues


class PlagiarismReportAggregatorAstFingerprintProcessor:
    """Analytical Report Aggregator processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 78
    PLG_AST_FINGERPRINT_FACTOR = 1.61

    def __init__(self):
        self._plg_reag_ast_fi_registry: Dict[str, PlagiarismReportAggregatorAstFingerprintRecord] = {}
        self._plg_reag_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_reag(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismReportAggregatorAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in report_aggregator."""
        plg_reag_ast_fi_rec = PlagiarismReportAggregatorAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_reag_stage=stage,
            kgram_overlap_reag=float(value),
        )
        self._plg_reag_ast_fi_registry[rec_id] = plg_reag_ast_fi_rec
        self._plg_reag_ast_fi_audit.append(f"PLG:reag:AstFingerprint:{rec_id}={value:.2f}")
        return plg_reag_ast_fi_rec

    def quantiles_ast_fingerprint_band(self, plg_reag_ast_fi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstFingerprint kgram_overlap."""
        if not plg_reag_ast_fi_values:
            return {"entity": "AstFingerprint", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_reag_ast_fi_sorted = sorted(round(v * self.PLG_AST_FINGERPRINT_FACTOR + 2.1, 4) for v in plg_reag_ast_fi_values)
        plg_reag_ast_fi_k = len(plg_reag_ast_fi_sorted) - 1
        plg_reag_ast_fi_p25 = plg_reag_ast_fi_sorted[int(0.25 * plg_reag_ast_fi_k)]
        plg_reag_ast_fi_p50 = plg_reag_ast_fi_sorted[int(0.50 * plg_reag_ast_fi_k)]
        plg_reag_ast_fi_p90 = plg_reag_ast_fi_sorted[int(0.90 * plg_reag_ast_fi_k)]
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "p25": plg_reag_ast_fi_p25,
            "p50": plg_reag_ast_fi_p50,
            "p90": plg_reag_ast_fi_p90,
        }

    def filter_ast_fingerprint_above_reag(self, min_kgram_overlap: float = 14.5) -> List[PlagiarismReportAggregatorAstFingerprintRecord]:
        """Return AstFingerprint records in report_aggregator where kgram_overlap_reag >= threshold."""
        return [r for r in self._plg_reag_ast_fi_registry.values() if r.kgram_overlap_reag >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_reag(self) -> str:
        """Serialize AstFingerprint report_aggregator registry state as JSON snapshot."""
        plg_reag_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_reag_stage,
                "kgram_overlap": r.kgram_overlap_reag,
                "score": r.compute_ast_fingerprint_score_reag(),
            }
            for r in self._plg_reag_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "report_aggregator", "entity": "AstFingerprint", "rows": plg_reag_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismReportAggregatorNgramWindowRecord:
    """Analytical Report Aggregator record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_reag_stage: str = "FLAGGED"
    ast_distance_reag: float = 25.8
    plg_reag_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "reag", "ngram_window"])
    plg_reag_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_reag(self, weight: float = 1.78) -> float:
        """Evaluate reag weighted ast_distance score for NgramWindow."""
        plg_reag_ngram__raw = (self.ast_distance_reag * weight) + 3.8
        plg_reag_ngram__clamped = max(22.0, min(107.0, plg_reag_ngram__raw))
        return round(plg_reag_ngram__clamped, 4)

    def validate_ngram_window_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow report_aggregator invariants and ast_distance bounds [22.0, 107.0]."""
        plg_reag_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_reag_ngram__issues.append("PLG-reag-03: missing ngram_window_id")
        if self.ast_distance_reag < 22.0 or self.ast_distance_reag > 107.0:
            plg_reag_ngram__issues.append(f"PLG-reag-03: ast_distance={self.ast_distance_reag} outside [22.0, 107.0]")
        if self.plagiarism_reag_stage not in PLG_REPORT_AGGREGATOR_STATES:
            plg_reag_ngram__issues.append(f"PLG-reag-03: invalid stage {self.plagiarism_reag_stage}")
        return len(plg_reag_ngram__issues) == 0, plg_reag_ngram__issues


class PlagiarismReportAggregatorNgramWindowProcessor:
    """Analytical Report Aggregator processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 107
    PLG_NGRAM_WINDOW_FACTOR = 1.78

    def __init__(self):
        self._plg_reag_ngram__registry: Dict[str, PlagiarismReportAggregatorNgramWindowRecord] = {}
        self._plg_reag_ngram__audit: List[str] = []

    def upsert_ngram_window_reag(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismReportAggregatorNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in report_aggregator."""
        plg_reag_ngram__rec = PlagiarismReportAggregatorNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_reag_stage=stage,
            ast_distance_reag=float(value),
        )
        self._plg_reag_ngram__registry[rec_id] = plg_reag_ngram__rec
        self._plg_reag_ngram__audit.append(f"PLG:reag:NgramWindow:{rec_id}={value:.2f}")
        return plg_reag_ngram__rec

    def audit_ngram_window_drift(self, plg_reag_ngram__obs: List[float]) -> Dict[str, Any]:
        """Evaluate NgramWindow threshold drift and integrity digest."""
        plg_reag_ngram__breaches = [x for x in plg_reag_ngram__obs if x < 22.0 or x > 107.0]
        plg_reag_ngram__digest_src = f"PLG:reag:NgramWindow:{len(plg_reag_ngram__obs)}:{len(plg_reag_ngram__breaches)}"
        plg_reag_ngram__digest = hashlib.sha256(plg_reag_ngram__digest_src.encode("utf-8")).hexdigest()[:16]
        plg_reag_ngram__ratio = round(len(plg_reag_ngram__breaches) / float(len(plg_reag_ngram__obs)), 4) if plg_reag_ngram__obs else 0.0
        return {
            "entity": "NgramWindow",
            "total": len(plg_reag_ngram__obs),
            "breaches": len(plg_reag_ngram__breaches),
            "breach_ratio": plg_reag_ngram__ratio,
            "digest": plg_reag_ngram__digest,
        }

    def filter_ngram_window_above_reag(self, min_ast_distance: float = 29.0) -> List[PlagiarismReportAggregatorNgramWindowRecord]:
        """Return NgramWindow records in report_aggregator where ast_distance_reag >= threshold."""
        return [r for r in self._plg_reag_ngram__registry.values() if r.ast_distance_reag >= min_ast_distance]

    def export_ngram_window_snapshot_reag(self) -> str:
        """Serialize NgramWindow report_aggregator registry state as JSON snapshot."""
        plg_reag_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_reag_stage,
                "ast_distance": r.ast_distance_reag,
                "score": r.compute_ngram_window_score_reag(),
            }
            for r in self._plg_reag_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "report_aggregator", "entity": "NgramWindow", "rows": plg_reag_ngram__rows}, indent=2)

@dataclass
class PlagiarismReportAggregatorSimilarityPairRecord:
    """Analytical Report Aggregator record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_reag_stage: str = "CLEARED"
    match_tokens_reag: float = 8.8
    plg_reag_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "reag", "similarity_pair"])
    plg_reag_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_reag(self, weight: float = 1.1) -> float:
        """Evaluate reag weighted match_tokens score for SimilarityPair."""
        plg_reag_simila_raw = (self.match_tokens_reag * weight) + 0.8
        plg_reag_simila_clamped = max(8.0, min(136.0, plg_reag_simila_raw))
        return round(plg_reag_simila_clamped, 4)

    def validate_similarity_pair_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair report_aggregator invariants and match_tokens bounds [8.0, 136.0]."""
        plg_reag_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_reag_simila_issues.append("PLG-reag-04: missing similarity_pair_id")
        if self.match_tokens_reag < 8.0 or self.match_tokens_reag > 136.0:
            plg_reag_simila_issues.append(f"PLG-reag-04: match_tokens={self.match_tokens_reag} outside [8.0, 136.0]")
        if self.plagiarism_reag_stage not in PLG_REPORT_AGGREGATOR_STATES:
            plg_reag_simila_issues.append(f"PLG-reag-04: invalid stage {self.plagiarism_reag_stage}")
        return len(plg_reag_simila_issues) == 0, plg_reag_simila_issues


class PlagiarismReportAggregatorSimilarityPairProcessor:
    """Analytical Report Aggregator processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 136
    PLG_SIMILARITY_PAIR_FACTOR = 1.1

    def __init__(self):
        self._plg_reag_simila_registry: Dict[str, PlagiarismReportAggregatorSimilarityPairRecord] = {}
        self._plg_reag_simila_audit: List[str] = []

    def upsert_similarity_pair_reag(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismReportAggregatorSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in report_aggregator."""
        plg_reag_simila_rec = PlagiarismReportAggregatorSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_reag_stage=stage,
            match_tokens_reag=float(value),
        )
        self._plg_reag_simila_registry[rec_id] = plg_reag_simila_rec
        self._plg_reag_simila_audit.append(f"PLG:reag:SimilarityPair:{rec_id}={value:.2f}")
        return plg_reag_simila_rec

    def entropy_similarity_pair_buckets(self, plg_reag_simila_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SimilarityPair."""
        if not plg_reag_simila_points:
            return {"entity": "SimilarityPair", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        plg_reag_simila_lo, plg_reag_simila_hi = min(plg_reag_simila_points), max(plg_reag_simila_points)
        plg_reag_simila_span = (plg_reag_simila_hi - plg_reag_simila_lo) or 1.0
        plg_reag_simila_hist = [0] * bins
        for plg_reag_simila_p in plg_reag_simila_points:
            plg_reag_simila_bi = min(bins - 1, int(((plg_reag_simila_p - plg_reag_simila_lo) / plg_reag_simila_span) * bins))
            plg_reag_simila_hist[plg_reag_simila_bi] += 1
        plg_reag_simila_tot = float(len(plg_reag_simila_points))
        plg_reag_simila_ent = -sum((c / plg_reag_simila_tot) * math.log2(c / plg_reag_simila_tot) for c in plg_reag_simila_hist if c > 0)
        return {
            "entity": "SimilarityPair",
            "bins": plg_reag_simila_hist,
            "entropy": round(plg_reag_simila_ent, 4),
        }

    def filter_similarity_pair_above_reag(self, min_match_tokens: float = 18.5) -> List[PlagiarismReportAggregatorSimilarityPairRecord]:
        """Return SimilarityPair records in report_aggregator where match_tokens_reag >= threshold."""
        return [r for r in self._plg_reag_simila_registry.values() if r.match_tokens_reag >= min_match_tokens]

    def export_similarity_pair_snapshot_reag(self) -> str:
        """Serialize SimilarityPair report_aggregator registry state as JSON snapshot."""
        plg_reag_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_reag_stage,
                "match_tokens": r.match_tokens_reag,
                "score": r.compute_similarity_pair_score_reag(),
            }
            for r in self._plg_reag_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "report_aggregator", "entity": "SimilarityPair", "rows": plg_reag_simila_rows}, indent=2)

@dataclass
class PlagiarismReportAggregatorExclusionMaskRecord:
    """Analytical Report Aggregator record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_reag_stage: str = "SCANNED"
    jaccard_sim_reag: float = 21.5
    plg_reag_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "reag", "exclusion_mask"])
    plg_reag_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_reag(self, weight: float = 1.27) -> float:
        """Evaluate reag weighted jaccard_sim score for ExclusionMask."""
        plg_reag_exclus_raw = (self.jaccard_sim_reag * weight) + 2.5
        plg_reag_exclus_clamped = max(19.0, min(165.0, plg_reag_exclus_raw))
        return round(plg_reag_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask report_aggregator invariants and jaccard_sim bounds [19.0, 165.0]."""
        plg_reag_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_reag_exclus_issues.append("PLG-reag-05: missing exclusion_mask_id")
        if self.jaccard_sim_reag < 19.0 or self.jaccard_sim_reag > 165.0:
            plg_reag_exclus_issues.append(f"PLG-reag-05: jaccard_sim={self.jaccard_sim_reag} outside [19.0, 165.0]")
        if self.plagiarism_reag_stage not in PLG_REPORT_AGGREGATOR_STATES:
            plg_reag_exclus_issues.append(f"PLG-reag-05: invalid stage {self.plagiarism_reag_stage}")
        return len(plg_reag_exclus_issues) == 0, plg_reag_exclus_issues


class PlagiarismReportAggregatorExclusionMaskProcessor:
    """Analytical Report Aggregator processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 165
    PLG_EXCLUSION_MASK_FACTOR = 1.27

    def __init__(self):
        self._plg_reag_exclus_registry: Dict[str, PlagiarismReportAggregatorExclusionMaskRecord] = {}
        self._plg_reag_exclus_audit: List[str] = []

    def upsert_exclusion_mask_reag(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismReportAggregatorExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in report_aggregator."""
        plg_reag_exclus_rec = PlagiarismReportAggregatorExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_reag_stage=stage,
            jaccard_sim_reag=float(value),
        )
        self._plg_reag_exclus_registry[rec_id] = plg_reag_exclus_rec
        self._plg_reag_exclus_audit.append(f"PLG:reag:ExclusionMask:{rec_id}={value:.2f}")
        return plg_reag_exclus_rec

    def evaluate_exclusion_mask_cohort(self, plg_reag_exclus_samples: List[float]) -> Dict[str, Any]:
        """Compute ExclusionMask cohort dispersion and z-score outlier count."""
        if not plg_reag_exclus_samples:
            return {"entity": "ExclusionMask", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        plg_reag_exclus_scaled = [round((v * self.PLG_EXCLUSION_MASK_FACTOR) + 2.5, 4) for v in plg_reag_exclus_samples]
        plg_reag_exclus_n = len(plg_reag_exclus_scaled)
        plg_reag_exclus_mean = sum(plg_reag_exclus_scaled) / float(plg_reag_exclus_n)
        plg_reag_exclus_var = sum((x - plg_reag_exclus_mean) ** 2 for x in plg_reag_exclus_scaled) / float(plg_reag_exclus_n)
        plg_reag_exclus_std = math.sqrt(plg_reag_exclus_var) or 1e-6
        plg_reag_exclus_outliers = sum(1 for x in plg_reag_exclus_scaled if abs(x - plg_reag_exclus_mean) > 2.0 * plg_reag_exclus_std)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "count": plg_reag_exclus_n,
            "mean": round(plg_reag_exclus_mean, 4),
            "std_dev": round(plg_reag_exclus_std, 4),
            "outliers": plg_reag_exclus_outliers,
        }

    def filter_exclusion_mask_above_reag(self, min_jaccard_sim: float = 33.0) -> List[PlagiarismReportAggregatorExclusionMaskRecord]:
        """Return ExclusionMask records in report_aggregator where jaccard_sim_reag >= threshold."""
        return [r for r in self._plg_reag_exclus_registry.values() if r.jaccard_sim_reag >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_reag(self) -> str:
        """Serialize ExclusionMask report_aggregator registry state as JSON snapshot."""
        plg_reag_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_reag_stage,
                "jaccard_sim": r.jaccard_sim_reag,
                "score": r.compute_exclusion_mask_score_reag(),
            }
            for r in self._plg_reag_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "report_aggregator", "entity": "ExclusionMask", "rows": plg_reag_exclus_rows}, indent=2)

@dataclass
class PlagiarismReportAggregatorCaseReportRecord:
    """Analytical Report Aggregator record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_reag_stage: str = "COMPARED"
    kgram_overlap_reag: float = 9.2
    plg_reag_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "reag", "case_report"])
    plg_reag_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_reag(self, weight: float = 1.44) -> float:
        """Evaluate reag weighted kgram_overlap score for CaseReport."""
        plg_reag_case_r_raw = (self.kgram_overlap_reag * weight) + 4.2
        plg_reag_case_r_clamped = max(5.0, min(194.0, plg_reag_case_r_raw))
        return round(plg_reag_case_r_clamped, 4)

    def validate_case_report_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport report_aggregator invariants and kgram_overlap bounds [5.0, 194.0]."""
        plg_reag_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_reag_case_r_issues.append("PLG-reag-06: missing case_report_id")
        if self.kgram_overlap_reag < 5.0 or self.kgram_overlap_reag > 194.0:
            plg_reag_case_r_issues.append(f"PLG-reag-06: kgram_overlap={self.kgram_overlap_reag} outside [5.0, 194.0]")
        if self.plagiarism_reag_stage not in PLG_REPORT_AGGREGATOR_STATES:
            plg_reag_case_r_issues.append(f"PLG-reag-06: invalid stage {self.plagiarism_reag_stage}")
        return len(plg_reag_case_r_issues) == 0, plg_reag_case_r_issues


class PlagiarismReportAggregatorCaseReportProcessor:
    """Analytical Report Aggregator processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 194
    PLG_CASE_REPORT_FACTOR = 1.44

    def __init__(self):
        self._plg_reag_case_r_registry: Dict[str, PlagiarismReportAggregatorCaseReportRecord] = {}
        self._plg_reag_case_r_audit: List[str] = []

    def upsert_case_report_reag(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismReportAggregatorCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in report_aggregator."""
        plg_reag_case_r_rec = PlagiarismReportAggregatorCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_reag_stage=stage,
            kgram_overlap_reag=float(value),
        )
        self._plg_reag_case_r_registry[rec_id] = plg_reag_case_r_rec
        self._plg_reag_case_r_audit.append(f"PLG:reag:CaseReport:{rec_id}={value:.2f}")
        return plg_reag_case_r_rec

    def smooth_case_report_series(self, plg_reag_case_r_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over CaseReport kgram_overlap time series."""
        if not plg_reag_case_r_series:
            return {"entity": "CaseReport", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        plg_reag_case_r_ema = plg_reag_case_r_series[0] * self.PLG_CASE_REPORT_FACTOR
        plg_reag_case_r_prev = plg_reag_case_r_ema
        for plg_reag_case_r_pt in plg_reag_case_r_series[1:]:
            plg_reag_case_r_prev = plg_reag_case_r_ema
            plg_reag_case_r_adj = (plg_reag_case_r_pt * self.PLG_CASE_REPORT_FACTOR) + 4.2
            plg_reag_case_r_ema = (alpha * plg_reag_case_r_adj) + ((1.0 - alpha) * plg_reag_case_r_ema)
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "ema": round(plg_reag_case_r_ema, 4),
            "slope": round(plg_reag_case_r_ema - plg_reag_case_r_prev, 4),
        }

    def filter_case_report_above_reag(self, min_kgram_overlap: float = 22.5) -> List[PlagiarismReportAggregatorCaseReportRecord]:
        """Return CaseReport records in report_aggregator where kgram_overlap_reag >= threshold."""
        return [r for r in self._plg_reag_case_r_registry.values() if r.kgram_overlap_reag >= min_kgram_overlap]

    def export_case_report_snapshot_reag(self) -> str:
        """Serialize CaseReport report_aggregator registry state as JSON snapshot."""
        plg_reag_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_reag_stage,
                "kgram_overlap": r.kgram_overlap_reag,
                "score": r.compute_case_report_score_reag(),
            }
            for r in self._plg_reag_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "report_aggregator", "entity": "CaseReport", "rows": plg_reag_case_r_rows}, indent=2)
