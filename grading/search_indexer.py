"""Enterprise LMS Grading: Full-Text Search Indexer.

Domain Code: GRD | Module: grading.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_SEARCH_INDEXER_VERSION = "2.6.4"
GRD_SEARCH_INDEXER_SEED = 304
GRD_SEARCH_INDEXER_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_SEARCH_INDEXER_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingSearchIndexerDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.29
    curve_shift: float = 1.2
    gpa_points: float = 44.0
    z_score: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_search_indexer_304"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_grd_map(self) -> Dict[str, Any]:
        """Convert WeightBucket descriptor to canonical dictionary."""
        return {
            "grading_uid": self.grading_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "weighted_pct": self.weighted_pct,
            "curve_shift": self.curve_shift,
            "gpa_points": self.gpa_points,
            "z_score": self.z_score,
            "signature": self.signature_grd(),
        }

class GradingSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Grading (GRD)."""

    def __init__(self):
        self._grading_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_grd(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_weight_bucket(self, doc_id: str, text: str) -> int:
        """Index WeightBucket document text into inverted postings."""
        tokens = self._tokenize_grd(text)
        self._grading_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_curve_profile(self, query: str, limit: int = 14) -> List[Tuple[str, float]]:
        """Rank matching CurveProfile documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_grd(query)
        n_docs = len(self._grading_docs)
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
class GradingSearchIndexerWeightBucketRecord:
    """Full-Text Search Indexer record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_sein_stage: str = "COMPUTED"
    weighted_pct_sein: float = 6.9
    grd_sein_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "sein", "weight_bucket"])
    grd_sein_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_sein(self, weight: float = 1.49) -> float:
        """Evaluate sein weighted weighted_pct score for WeightBucket."""
        grd_sein_weight_raw = (self.weighted_pct_sein * weight) + 1.9
        grd_sein_weight_clamped = max(5.0, min(54.0, grd_sein_weight_raw))
        return round(grd_sein_weight_clamped, 4)

    def validate_weight_bucket_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket search_indexer invariants and weighted_pct bounds [5.0, 54.0]."""
        grd_sein_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_sein_weight_issues.append("GRD-sein-01: missing weight_bucket_id")
        if self.weighted_pct_sein < 5.0 or self.weighted_pct_sein > 54.0:
            grd_sein_weight_issues.append(f"GRD-sein-01: weighted_pct={self.weighted_pct_sein} outside [5.0, 54.0]")
        if self.grading_sein_stage not in GRD_SEARCH_INDEXER_STATES:
            grd_sein_weight_issues.append(f"GRD-sein-01: invalid stage {self.grading_sein_stage}")
        return len(grd_sein_weight_issues) == 0, grd_sein_weight_issues


class GradingSearchIndexerWeightBucketProcessor:
    """Full-Text Search Indexer processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 54
    GRD_WEIGHT_BUCKET_FACTOR = 1.49

    def __init__(self):
        self._grd_sein_weight_registry: Dict[str, GradingSearchIndexerWeightBucketRecord] = {}
        self._grd_sein_weight_audit: List[str] = []

    def upsert_weight_bucket_sein(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingSearchIndexerWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in search_indexer."""
        grd_sein_weight_rec = GradingSearchIndexerWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_sein_stage=stage,
            weighted_pct_sein=float(value),
        )
        self._grd_sein_weight_registry[rec_id] = grd_sein_weight_rec
        self._grd_sein_weight_audit.append(f"GRD:sein:WeightBucket:{rec_id}={value:.2f}")
        return grd_sein_weight_rec

    def evaluate_weight_bucket_cohort(self, grd_sein_weight_samples: List[float]) -> Dict[str, Any]:
        """Compute WeightBucket cohort dispersion and z-score outlier count."""
        if not grd_sein_weight_samples:
            return {"entity": "WeightBucket", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        grd_sein_weight_scaled = [round((v * self.GRD_WEIGHT_BUCKET_FACTOR) + 1.9, 4) for v in grd_sein_weight_samples]
        grd_sein_weight_n = len(grd_sein_weight_scaled)
        grd_sein_weight_mean = sum(grd_sein_weight_scaled) / float(grd_sein_weight_n)
        grd_sein_weight_var = sum((x - grd_sein_weight_mean) ** 2 for x in grd_sein_weight_scaled) / float(grd_sein_weight_n)
        grd_sein_weight_std = math.sqrt(grd_sein_weight_var) or 1e-6
        grd_sein_weight_outliers = sum(1 for x in grd_sein_weight_scaled if abs(x - grd_sein_weight_mean) > 2.0 * grd_sein_weight_std)
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "count": grd_sein_weight_n,
            "mean": round(grd_sein_weight_mean, 4),
            "std_dev": round(grd_sein_weight_std, 4),
            "outliers": grd_sein_weight_outliers,
        }

    def filter_weight_bucket_above_sein(self, min_weighted_pct: float = 5.0) -> List[GradingSearchIndexerWeightBucketRecord]:
        """Return WeightBucket records in search_indexer where weighted_pct_sein >= threshold."""
        return [r for r in self._grd_sein_weight_registry.values() if r.weighted_pct_sein >= min_weighted_pct]

    def export_weight_bucket_snapshot_sein(self) -> str:
        """Serialize WeightBucket search_indexer registry state as JSON snapshot."""
        grd_sein_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_sein_stage,
                "weighted_pct": r.weighted_pct_sein,
                "score": r.compute_weight_bucket_score_sein(),
            }
            for r in self._grd_sein_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "search_indexer", "entity": "WeightBucket", "rows": grd_sein_weight_rows}, indent=2)

@dataclass
class GradingSearchIndexerCurveProfileRecord:
    """Full-Text Search Indexer record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_sein_stage: str = "CURVED"
    curve_shift_sein: float = 20.1
    grd_sein_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "sein", "curve_profile"])
    grd_sein_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_sein(self, weight: float = 1.66) -> float:
        """Evaluate sein weighted curve_shift score for CurveProfile."""
        grd_sein_curve__raw = (self.curve_shift_sein * weight) + 4.1
        grd_sein_curve__clamped = max(16.0, min(83.0, grd_sein_curve__raw))
        return round(grd_sein_curve__clamped, 4)

    def validate_curve_profile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile search_indexer invariants and curve_shift bounds [16.0, 83.0]."""
        grd_sein_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_sein_curve__issues.append("GRD-sein-02: missing curve_profile_id")
        if self.curve_shift_sein < 16.0 or self.curve_shift_sein > 83.0:
            grd_sein_curve__issues.append(f"GRD-sein-02: curve_shift={self.curve_shift_sein} outside [16.0, 83.0]")
        if self.grading_sein_stage not in GRD_SEARCH_INDEXER_STATES:
            grd_sein_curve__issues.append(f"GRD-sein-02: invalid stage {self.grading_sein_stage}")
        return len(grd_sein_curve__issues) == 0, grd_sein_curve__issues


class GradingSearchIndexerCurveProfileProcessor:
    """Full-Text Search Indexer processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 83
    GRD_CURVE_PROFILE_FACTOR = 1.66

    def __init__(self):
        self._grd_sein_curve__registry: Dict[str, GradingSearchIndexerCurveProfileRecord] = {}
        self._grd_sein_curve__audit: List[str] = []

    def upsert_curve_profile_sein(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingSearchIndexerCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in search_indexer."""
        grd_sein_curve__rec = GradingSearchIndexerCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_sein_stage=stage,
            curve_shift_sein=float(value),
        )
        self._grd_sein_curve__registry[rec_id] = grd_sein_curve__rec
        self._grd_sein_curve__audit.append(f"GRD:sein:CurveProfile:{rec_id}={value:.2f}")
        return grd_sein_curve__rec

    def smooth_curve_profile_series(self, grd_sein_curve__series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over CurveProfile curve_shift time series."""
        if not grd_sein_curve__series:
            return {"entity": "CurveProfile", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        grd_sein_curve__ema = grd_sein_curve__series[0] * self.GRD_CURVE_PROFILE_FACTOR
        grd_sein_curve__prev = grd_sein_curve__ema
        for grd_sein_curve__pt in grd_sein_curve__series[1:]:
            grd_sein_curve__prev = grd_sein_curve__ema
            grd_sein_curve__adj = (grd_sein_curve__pt * self.GRD_CURVE_PROFILE_FACTOR) + 4.1
            grd_sein_curve__ema = (alpha * grd_sein_curve__adj) + ((1.0 - alpha) * grd_sein_curve__ema)
        return {
            "entity": "CurveProfile",
            "metric": "curve_shift",
            "ema": round(grd_sein_curve__ema, 4),
            "slope": round(grd_sein_curve__ema - grd_sein_curve__prev, 4),
        }

    def filter_curve_profile_above_sein(self, min_curve_shift: float = 19.5) -> List[GradingSearchIndexerCurveProfileRecord]:
        """Return CurveProfile records in search_indexer where curve_shift_sein >= threshold."""
        return [r for r in self._grd_sein_curve__registry.values() if r.curve_shift_sein >= min_curve_shift]

    def export_curve_profile_snapshot_sein(self) -> str:
        """Serialize CurveProfile search_indexer registry state as JSON snapshot."""
        grd_sein_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_sein_stage,
                "curve_shift": r.curve_shift_sein,
                "score": r.compute_curve_profile_score_sein(),
            }
            for r in self._grd_sein_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "search_indexer", "entity": "CurveProfile", "rows": grd_sein_curve__rows}, indent=2)

@dataclass
class GradingSearchIndexerGpaLedgerRecord:
    """Full-Text Search Indexer record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_sein_stage: str = "APPEALED"
    gpa_points_sein: float = 3.6
    grd_sein_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "sein", "gpa_ledger"])
    grd_sein_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_sein(self, weight: float = 1.83) -> float:
        """Evaluate sein weighted gpa_points score for GpaLedger."""
        grd_sein_gpa_le_raw = (self.gpa_points_sein * weight) + 1.6
        grd_sein_gpa_le_clamped = max(2.0, min(112.0, grd_sein_gpa_le_raw))
        return round(grd_sein_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger search_indexer invariants and gpa_points bounds [2.0, 112.0]."""
        grd_sein_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_sein_gpa_le_issues.append("GRD-sein-03: missing gpa_ledger_id")
        if self.gpa_points_sein < 2.0 or self.gpa_points_sein > 112.0:
            grd_sein_gpa_le_issues.append(f"GRD-sein-03: gpa_points={self.gpa_points_sein} outside [2.0, 112.0]")
        if self.grading_sein_stage not in GRD_SEARCH_INDEXER_STATES:
            grd_sein_gpa_le_issues.append(f"GRD-sein-03: invalid stage {self.grading_sein_stage}")
        return len(grd_sein_gpa_le_issues) == 0, grd_sein_gpa_le_issues


class GradingSearchIndexerGpaLedgerProcessor:
    """Full-Text Search Indexer processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 112
    GRD_GPA_LEDGER_FACTOR = 1.83

    def __init__(self):
        self._grd_sein_gpa_le_registry: Dict[str, GradingSearchIndexerGpaLedgerRecord] = {}
        self._grd_sein_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_sein(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingSearchIndexerGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in search_indexer."""
        grd_sein_gpa_le_rec = GradingSearchIndexerGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_sein_stage=stage,
            gpa_points_sein=float(value),
        )
        self._grd_sein_gpa_le_registry[rec_id] = grd_sein_gpa_le_rec
        self._grd_sein_gpa_le_audit.append(f"GRD:sein:GpaLedger:{rec_id}={value:.2f}")
        return grd_sein_gpa_le_rec

    def quantiles_gpa_ledger_band(self, grd_sein_gpa_le_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GpaLedger gpa_points."""
        if not grd_sein_gpa_le_values:
            return {"entity": "GpaLedger", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_sein_gpa_le_sorted = sorted(round(v * self.GRD_GPA_LEDGER_FACTOR + 1.6, 4) for v in grd_sein_gpa_le_values)
        grd_sein_gpa_le_k = len(grd_sein_gpa_le_sorted) - 1
        grd_sein_gpa_le_p25 = grd_sein_gpa_le_sorted[int(0.25 * grd_sein_gpa_le_k)]
        grd_sein_gpa_le_p50 = grd_sein_gpa_le_sorted[int(0.50 * grd_sein_gpa_le_k)]
        grd_sein_gpa_le_p90 = grd_sein_gpa_le_sorted[int(0.90 * grd_sein_gpa_le_k)]
        return {
            "entity": "GpaLedger",
            "metric": "gpa_points",
            "p25": grd_sein_gpa_le_p25,
            "p50": grd_sein_gpa_le_p50,
            "p90": grd_sein_gpa_le_p90,
        }

    def filter_gpa_ledger_above_sein(self, min_gpa_points: float = 9.0) -> List[GradingSearchIndexerGpaLedgerRecord]:
        """Return GpaLedger records in search_indexer where gpa_points_sein >= threshold."""
        return [r for r in self._grd_sein_gpa_le_registry.values() if r.gpa_points_sein >= min_gpa_points]

    def export_gpa_ledger_snapshot_sein(self) -> str:
        """Serialize GpaLedger search_indexer registry state as JSON snapshot."""
        grd_sein_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_sein_stage,
                "gpa_points": r.gpa_points_sein,
                "score": r.compute_gpa_ledger_score_sein(),
            }
            for r in self._grd_sein_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "search_indexer", "entity": "GpaLedger", "rows": grd_sein_gpa_le_rows}, indent=2)

@dataclass
class GradingSearchIndexerGradeAppealRecord:
    """Full-Text Search Indexer record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_sein_stage: str = "FINALIZED"
    z_score_sein: float = 16.8
    grd_sein_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "sein", "grade_appeal"])
    grd_sein_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_sein(self, weight: float = 1.15) -> float:
        """Evaluate sein weighted z_score score for GradeAppeal."""
        grd_sein_grade__raw = (self.z_score_sein * weight) + 3.8
        grd_sein_grade__clamped = max(13.0, min(141.0, grd_sein_grade__raw))
        return round(grd_sein_grade__clamped, 4)

    def validate_grade_appeal_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal search_indexer invariants and z_score bounds [13.0, 141.0]."""
        grd_sein_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_sein_grade__issues.append("GRD-sein-04: missing grade_appeal_id")
        if self.z_score_sein < 13.0 or self.z_score_sein > 141.0:
            grd_sein_grade__issues.append(f"GRD-sein-04: z_score={self.z_score_sein} outside [13.0, 141.0]")
        if self.grading_sein_stage not in GRD_SEARCH_INDEXER_STATES:
            grd_sein_grade__issues.append(f"GRD-sein-04: invalid stage {self.grading_sein_stage}")
        return len(grd_sein_grade__issues) == 0, grd_sein_grade__issues


class GradingSearchIndexerGradeAppealProcessor:
    """Full-Text Search Indexer processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 141
    GRD_GRADE_APPEAL_FACTOR = 1.15

    def __init__(self):
        self._grd_sein_grade__registry: Dict[str, GradingSearchIndexerGradeAppealRecord] = {}
        self._grd_sein_grade__audit: List[str] = []

    def upsert_grade_appeal_sein(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingSearchIndexerGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in search_indexer."""
        grd_sein_grade__rec = GradingSearchIndexerGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_sein_stage=stage,
            z_score_sein=float(value),
        )
        self._grd_sein_grade__registry[rec_id] = grd_sein_grade__rec
        self._grd_sein_grade__audit.append(f"GRD:sein:GradeAppeal:{rec_id}={value:.2f}")
        return grd_sein_grade__rec

    def audit_grade_appeal_drift(self, grd_sein_grade__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GradeAppeal threshold drift and integrity digest."""
        grd_sein_grade__breaches = [x for x in grd_sein_grade__obs if x < 13.0 or x > 141.0]
        grd_sein_grade__digest_src = f"GRD:sein:GradeAppeal:{len(grd_sein_grade__obs)}:{len(grd_sein_grade__breaches)}"
        grd_sein_grade__digest = hashlib.sha256(grd_sein_grade__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_sein_grade__ratio = round(len(grd_sein_grade__breaches) / float(len(grd_sein_grade__obs)), 4) if grd_sein_grade__obs else 0.0
        return {
            "entity": "GradeAppeal",
            "total": len(grd_sein_grade__obs),
            "breaches": len(grd_sein_grade__breaches),
            "breach_ratio": grd_sein_grade__ratio,
            "digest": grd_sein_grade__digest,
        }

    def filter_grade_appeal_above_sein(self, min_z_score: float = 23.5) -> List[GradingSearchIndexerGradeAppealRecord]:
        """Return GradeAppeal records in search_indexer where z_score_sein >= threshold."""
        return [r for r in self._grd_sein_grade__registry.values() if r.z_score_sein >= min_z_score]

    def export_grade_appeal_snapshot_sein(self) -> str:
        """Serialize GradeAppeal search_indexer registry state as JSON snapshot."""
        grd_sein_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_sein_stage,
                "z_score": r.z_score_sein,
                "score": r.compute_grade_appeal_score_sein(),
            }
            for r in self._grd_sein_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "search_indexer", "entity": "GradeAppeal", "rows": grd_sein_grade__rows}, indent=2)

@dataclass
class GradingSearchIndexerScaleBoundaryRecord:
    """Full-Text Search Indexer record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_sein_stage: str = "COMPUTED"
    weighted_pct_sein: float = 25.3
    grd_sein_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "sein", "scale_boundary"])
    grd_sein_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_sein(self, weight: float = 1.32) -> float:
        """Evaluate sein weighted weighted_pct score for ScaleBoundary."""
        grd_sein_scale__raw = (self.weighted_pct_sein * weight) + 1.3
        grd_sein_scale__clamped = max(24.0, min(170.0, grd_sein_scale__raw))
        return round(grd_sein_scale__clamped, 4)

    def validate_scale_boundary_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary search_indexer invariants and weighted_pct bounds [24.0, 170.0]."""
        grd_sein_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_sein_scale__issues.append("GRD-sein-05: missing scale_boundary_id")
        if self.weighted_pct_sein < 24.0 or self.weighted_pct_sein > 170.0:
            grd_sein_scale__issues.append(f"GRD-sein-05: weighted_pct={self.weighted_pct_sein} outside [24.0, 170.0]")
        if self.grading_sein_stage not in GRD_SEARCH_INDEXER_STATES:
            grd_sein_scale__issues.append(f"GRD-sein-05: invalid stage {self.grading_sein_stage}")
        return len(grd_sein_scale__issues) == 0, grd_sein_scale__issues


class GradingSearchIndexerScaleBoundaryProcessor:
    """Full-Text Search Indexer processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 170
    GRD_SCALE_BOUNDARY_FACTOR = 1.32

    def __init__(self):
        self._grd_sein_scale__registry: Dict[str, GradingSearchIndexerScaleBoundaryRecord] = {}
        self._grd_sein_scale__audit: List[str] = []

    def upsert_scale_boundary_sein(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingSearchIndexerScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in search_indexer."""
        grd_sein_scale__rec = GradingSearchIndexerScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_sein_stage=stage,
            weighted_pct_sein=float(value),
        )
        self._grd_sein_scale__registry[rec_id] = grd_sein_scale__rec
        self._grd_sein_scale__audit.append(f"GRD:sein:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_sein_scale__rec

    def entropy_scale_boundary_buckets(self, grd_sein_scale__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ScaleBoundary."""
        if not grd_sein_scale__points:
            return {"entity": "ScaleBoundary", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        grd_sein_scale__lo, grd_sein_scale__hi = min(grd_sein_scale__points), max(grd_sein_scale__points)
        grd_sein_scale__span = (grd_sein_scale__hi - grd_sein_scale__lo) or 1.0
        grd_sein_scale__hist = [0] * bins
        for grd_sein_scale__p in grd_sein_scale__points:
            grd_sein_scale__bi = min(bins - 1, int(((grd_sein_scale__p - grd_sein_scale__lo) / grd_sein_scale__span) * bins))
            grd_sein_scale__hist[grd_sein_scale__bi] += 1
        grd_sein_scale__tot = float(len(grd_sein_scale__points))
        grd_sein_scale__ent = -sum((c / grd_sein_scale__tot) * math.log2(c / grd_sein_scale__tot) for c in grd_sein_scale__hist if c > 0)
        return {
            "entity": "ScaleBoundary",
            "bins": grd_sein_scale__hist,
            "entropy": round(grd_sein_scale__ent, 4),
        }

    def filter_scale_boundary_above_sein(self, min_weighted_pct: float = 38.0) -> List[GradingSearchIndexerScaleBoundaryRecord]:
        """Return ScaleBoundary records in search_indexer where weighted_pct_sein >= threshold."""
        return [r for r in self._grd_sein_scale__registry.values() if r.weighted_pct_sein >= min_weighted_pct]

    def export_scale_boundary_snapshot_sein(self) -> str:
        """Serialize ScaleBoundary search_indexer registry state as JSON snapshot."""
        grd_sein_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_sein_stage,
                "weighted_pct": r.weighted_pct_sein,
                "score": r.compute_scale_boundary_score_sein(),
            }
            for r in self._grd_sein_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "search_indexer", "entity": "ScaleBoundary", "rows": grd_sein_scale__rows}, indent=2)

@dataclass
class GradingSearchIndexerFinalTranscriptRecord:
    """Full-Text Search Indexer record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_sein_stage: str = "CURVED"
    curve_shift_sein: float = 13.5
    grd_sein_final__tags: List[str] = field(default_factory=lambda: ["GRD", "sein", "final_transcript"])
    grd_sein_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_sein(self, weight: float = 1.49) -> float:
        """Evaluate sein weighted curve_shift score for FinalTranscript."""
        grd_sein_final__raw = (self.curve_shift_sein * weight) + 3.5
        grd_sein_final__clamped = max(10.0, min(199.0, grd_sein_final__raw))
        return round(grd_sein_final__clamped, 4)

    def validate_final_transcript_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript search_indexer invariants and curve_shift bounds [10.0, 199.0]."""
        grd_sein_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_sein_final__issues.append("GRD-sein-06: missing final_transcript_id")
        if self.curve_shift_sein < 10.0 or self.curve_shift_sein > 199.0:
            grd_sein_final__issues.append(f"GRD-sein-06: curve_shift={self.curve_shift_sein} outside [10.0, 199.0]")
        if self.grading_sein_stage not in GRD_SEARCH_INDEXER_STATES:
            grd_sein_final__issues.append(f"GRD-sein-06: invalid stage {self.grading_sein_stage}")
        return len(grd_sein_final__issues) == 0, grd_sein_final__issues


class GradingSearchIndexerFinalTranscriptProcessor:
    """Full-Text Search Indexer processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 199
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.49

    def __init__(self):
        self._grd_sein_final__registry: Dict[str, GradingSearchIndexerFinalTranscriptRecord] = {}
        self._grd_sein_final__audit: List[str] = []

    def upsert_final_transcript_sein(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingSearchIndexerFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in search_indexer."""
        grd_sein_final__rec = GradingSearchIndexerFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_sein_stage=stage,
            curve_shift_sein=float(value),
        )
        self._grd_sein_final__registry[rec_id] = grd_sein_final__rec
        self._grd_sein_final__audit.append(f"GRD:sein:FinalTranscript:{rec_id}={value:.2f}")
        return grd_sein_final__rec

    def evaluate_final_transcript_cohort(self, grd_sein_final__samples: List[float]) -> Dict[str, Any]:
        """Compute FinalTranscript cohort dispersion and z-score outlier count."""
        if not grd_sein_final__samples:
            return {"entity": "FinalTranscript", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        grd_sein_final__scaled = [round((v * self.GRD_FINAL_TRANSCRIPT_FACTOR) + 3.5, 4) for v in grd_sein_final__samples]
        grd_sein_final__n = len(grd_sein_final__scaled)
        grd_sein_final__mean = sum(grd_sein_final__scaled) / float(grd_sein_final__n)
        grd_sein_final__var = sum((x - grd_sein_final__mean) ** 2 for x in grd_sein_final__scaled) / float(grd_sein_final__n)
        grd_sein_final__std = math.sqrt(grd_sein_final__var) or 1e-6
        grd_sein_final__outliers = sum(1 for x in grd_sein_final__scaled if abs(x - grd_sein_final__mean) > 2.0 * grd_sein_final__std)
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "count": grd_sein_final__n,
            "mean": round(grd_sein_final__mean, 4),
            "std_dev": round(grd_sein_final__std, 4),
            "outliers": grd_sein_final__outliers,
        }

    def filter_final_transcript_above_sein(self, min_curve_shift: float = 27.5) -> List[GradingSearchIndexerFinalTranscriptRecord]:
        """Return FinalTranscript records in search_indexer where curve_shift_sein >= threshold."""
        return [r for r in self._grd_sein_final__registry.values() if r.curve_shift_sein >= min_curve_shift]

    def export_final_transcript_snapshot_sein(self) -> str:
        """Serialize FinalTranscript search_indexer registry state as JSON snapshot."""
        grd_sein_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_sein_stage,
                "curve_shift": r.curve_shift_sein,
                "score": r.compute_final_transcript_score_sein(),
            }
            for r in self._grd_sein_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "search_indexer", "entity": "FinalTranscript", "rows": grd_sein_final__rows}, indent=2)
