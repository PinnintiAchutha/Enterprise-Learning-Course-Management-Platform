"""Enterprise LMS Grading: REST API Endpoint Controller.

Domain Code: GRD | Module: grading.rest_controller
Implements request validation, route dispatch, and structured response envelopes for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_REST_CONTROLLER_VERSION = "2.6.2"
GRD_REST_CONTROLLER_SEED = 262
GRD_REST_CONTROLLER_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_REST_CONTROLLER_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingRestControllerDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.37
    curve_shift: float = 2.1
    gpa_points: float = 92.0
    z_score: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_rest_controller_262"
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

class GradingRestControllerService:
    """Specialized REST API Endpoint Controller controller for Grading (GRD)."""

    def __init__(self, capacity: int = 362):
        self.capacity = capacity
        self._grading_rest_controller_items: Dict[str, GradingRestControllerDescriptor] = {}
        self._grading_rest_controller_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingRestControllerDescriptor) -> GradingRestControllerDescriptor:
        """Register WeightBucket descriptor inside Grading rest_controller."""
        uid = item.grading_uid
        self._grading_rest_controller_items[uid] = item
        self._grading_rest_controller_events.append(f"GRD:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_rest_controller_items.values())
        if not items:
            return {"domain": "grading", "archetype": "rest_controller", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "rest_controller",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingRestControllerWeightBucketRecord:
    """REST API Endpoint Controller record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_reco_stage: str = "COMPUTED"
    weighted_pct_reco: float = 16.4
    grd_reco_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "reco", "weight_bucket"])
    grd_reco_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_reco(self, weight: float = 1.07) -> float:
        """Evaluate reco weighted weighted_pct score for WeightBucket."""
        grd_reco_weight_raw = (self.weighted_pct_reco * weight) + 3.4
        grd_reco_weight_clamped = max(13.0, min(162.0, grd_reco_weight_raw))
        return round(grd_reco_weight_clamped, 4)

    def validate_weight_bucket_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket rest_controller invariants and weighted_pct bounds [13.0, 162.0]."""
        grd_reco_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_reco_weight_issues.append("GRD-reco-01: missing weight_bucket_id")
        if self.weighted_pct_reco < 13.0 or self.weighted_pct_reco > 162.0:
            grd_reco_weight_issues.append(f"GRD-reco-01: weighted_pct={self.weighted_pct_reco} outside [13.0, 162.0]")
        if self.grading_reco_stage not in GRD_REST_CONTROLLER_STATES:
            grd_reco_weight_issues.append(f"GRD-reco-01: invalid stage {self.grading_reco_stage}")
        return len(grd_reco_weight_issues) == 0, grd_reco_weight_issues


class GradingRestControllerWeightBucketProcessor:
    """REST API Endpoint Controller processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 162
    GRD_WEIGHT_BUCKET_FACTOR = 1.07

    def __init__(self):
        self._grd_reco_weight_registry: Dict[str, GradingRestControllerWeightBucketRecord] = {}
        self._grd_reco_weight_audit: List[str] = []

    def upsert_weight_bucket_reco(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingRestControllerWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in rest_controller."""
        grd_reco_weight_rec = GradingRestControllerWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_reco_stage=stage,
            weighted_pct_reco=float(value),
        )
        self._grd_reco_weight_registry[rec_id] = grd_reco_weight_rec
        self._grd_reco_weight_audit.append(f"GRD:reco:WeightBucket:{rec_id}={value:.2f}")
        return grd_reco_weight_rec

    def entropy_weight_bucket_buckets(self, grd_reco_weight_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for WeightBucket."""
        if not grd_reco_weight_points:
            return {"entity": "WeightBucket", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        grd_reco_weight_lo, grd_reco_weight_hi = min(grd_reco_weight_points), max(grd_reco_weight_points)
        grd_reco_weight_span = (grd_reco_weight_hi - grd_reco_weight_lo) or 1.0
        grd_reco_weight_hist = [0] * bins
        for grd_reco_weight_p in grd_reco_weight_points:
            grd_reco_weight_bi = min(bins - 1, int(((grd_reco_weight_p - grd_reco_weight_lo) / grd_reco_weight_span) * bins))
            grd_reco_weight_hist[grd_reco_weight_bi] += 1
        grd_reco_weight_tot = float(len(grd_reco_weight_points))
        grd_reco_weight_ent = -sum((c / grd_reco_weight_tot) * math.log2(c / grd_reco_weight_tot) for c in grd_reco_weight_hist if c > 0)
        return {
            "entity": "WeightBucket",
            "bins": grd_reco_weight_hist,
            "entropy": round(grd_reco_weight_ent, 4),
        }

    def filter_weight_bucket_above_reco(self, min_weighted_pct: float = 13.0) -> List[GradingRestControllerWeightBucketRecord]:
        """Return WeightBucket records in rest_controller where weighted_pct_reco >= threshold."""
        return [r for r in self._grd_reco_weight_registry.values() if r.weighted_pct_reco >= min_weighted_pct]

    def export_weight_bucket_snapshot_reco(self) -> str:
        """Serialize WeightBucket rest_controller registry state as JSON snapshot."""
        grd_reco_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_reco_stage,
                "weighted_pct": r.weighted_pct_reco,
                "score": r.compute_weight_bucket_score_reco(),
            }
            for r in self._grd_reco_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "rest_controller", "entity": "WeightBucket", "rows": grd_reco_weight_rows}, indent=2)

@dataclass
class GradingRestControllerCurveProfileRecord:
    """REST API Endpoint Controller record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_reco_stage: str = "CURVED"
    curve_shift_reco: float = 25.4
    grd_reco_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "reco", "curve_profile"])
    grd_reco_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_reco(self, weight: float = 1.24) -> float:
        """Evaluate reco weighted curve_shift score for CurveProfile."""
        grd_reco_curve__raw = (self.curve_shift_reco * weight) + 1.4
        grd_reco_curve__clamped = max(24.0, min(191.0, grd_reco_curve__raw))
        return round(grd_reco_curve__clamped, 4)

    def validate_curve_profile_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile rest_controller invariants and curve_shift bounds [24.0, 191.0]."""
        grd_reco_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_reco_curve__issues.append("GRD-reco-02: missing curve_profile_id")
        if self.curve_shift_reco < 24.0 or self.curve_shift_reco > 191.0:
            grd_reco_curve__issues.append(f"GRD-reco-02: curve_shift={self.curve_shift_reco} outside [24.0, 191.0]")
        if self.grading_reco_stage not in GRD_REST_CONTROLLER_STATES:
            grd_reco_curve__issues.append(f"GRD-reco-02: invalid stage {self.grading_reco_stage}")
        return len(grd_reco_curve__issues) == 0, grd_reco_curve__issues


class GradingRestControllerCurveProfileProcessor:
    """REST API Endpoint Controller processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 191
    GRD_CURVE_PROFILE_FACTOR = 1.24

    def __init__(self):
        self._grd_reco_curve__registry: Dict[str, GradingRestControllerCurveProfileRecord] = {}
        self._grd_reco_curve__audit: List[str] = []

    def upsert_curve_profile_reco(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingRestControllerCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in rest_controller."""
        grd_reco_curve__rec = GradingRestControllerCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_reco_stage=stage,
            curve_shift_reco=float(value),
        )
        self._grd_reco_curve__registry[rec_id] = grd_reco_curve__rec
        self._grd_reco_curve__audit.append(f"GRD:reco:CurveProfile:{rec_id}={value:.2f}")
        return grd_reco_curve__rec

    def evaluate_curve_profile_cohort(self, grd_reco_curve__samples: List[float]) -> Dict[str, Any]:
        """Compute CurveProfile cohort dispersion and z-score outlier count."""
        if not grd_reco_curve__samples:
            return {"entity": "CurveProfile", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        grd_reco_curve__scaled = [round((v * self.GRD_CURVE_PROFILE_FACTOR) + 1.4, 4) for v in grd_reco_curve__samples]
        grd_reco_curve__n = len(grd_reco_curve__scaled)
        grd_reco_curve__mean = sum(grd_reco_curve__scaled) / float(grd_reco_curve__n)
        grd_reco_curve__var = sum((x - grd_reco_curve__mean) ** 2 for x in grd_reco_curve__scaled) / float(grd_reco_curve__n)
        grd_reco_curve__std = math.sqrt(grd_reco_curve__var) or 1e-6
        grd_reco_curve__outliers = sum(1 for x in grd_reco_curve__scaled if abs(x - grd_reco_curve__mean) > 2.0 * grd_reco_curve__std)
        return {
            "entity": "CurveProfile",
            "metric": "curve_shift",
            "count": grd_reco_curve__n,
            "mean": round(grd_reco_curve__mean, 4),
            "std_dev": round(grd_reco_curve__std, 4),
            "outliers": grd_reco_curve__outliers,
        }

    def filter_curve_profile_above_reco(self, min_curve_shift: float = 27.5) -> List[GradingRestControllerCurveProfileRecord]:
        """Return CurveProfile records in rest_controller where curve_shift_reco >= threshold."""
        return [r for r in self._grd_reco_curve__registry.values() if r.curve_shift_reco >= min_curve_shift]

    def export_curve_profile_snapshot_reco(self) -> str:
        """Serialize CurveProfile rest_controller registry state as JSON snapshot."""
        grd_reco_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_reco_stage,
                "curve_shift": r.curve_shift_reco,
                "score": r.compute_curve_profile_score_reco(),
            }
            for r in self._grd_reco_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "rest_controller", "entity": "CurveProfile", "rows": grd_reco_curve__rows}, indent=2)

@dataclass
class GradingRestControllerGpaLedgerRecord:
    """REST API Endpoint Controller record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_reco_stage: str = "APPEALED"
    gpa_points_reco: float = 14.1
    grd_reco_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "reco", "gpa_ledger"])
    grd_reco_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_reco(self, weight: float = 1.41) -> float:
        """Evaluate reco weighted gpa_points score for GpaLedger."""
        grd_reco_gpa_le_raw = (self.gpa_points_reco * weight) + 4.1
        grd_reco_gpa_le_clamped = max(10.0, min(70.0, grd_reco_gpa_le_raw))
        return round(grd_reco_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger rest_controller invariants and gpa_points bounds [10.0, 70.0]."""
        grd_reco_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_reco_gpa_le_issues.append("GRD-reco-03: missing gpa_ledger_id")
        if self.gpa_points_reco < 10.0 or self.gpa_points_reco > 70.0:
            grd_reco_gpa_le_issues.append(f"GRD-reco-03: gpa_points={self.gpa_points_reco} outside [10.0, 70.0]")
        if self.grading_reco_stage not in GRD_REST_CONTROLLER_STATES:
            grd_reco_gpa_le_issues.append(f"GRD-reco-03: invalid stage {self.grading_reco_stage}")
        return len(grd_reco_gpa_le_issues) == 0, grd_reco_gpa_le_issues


class GradingRestControllerGpaLedgerProcessor:
    """REST API Endpoint Controller processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 70
    GRD_GPA_LEDGER_FACTOR = 1.41

    def __init__(self):
        self._grd_reco_gpa_le_registry: Dict[str, GradingRestControllerGpaLedgerRecord] = {}
        self._grd_reco_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_reco(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingRestControllerGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in rest_controller."""
        grd_reco_gpa_le_rec = GradingRestControllerGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_reco_stage=stage,
            gpa_points_reco=float(value),
        )
        self._grd_reco_gpa_le_registry[rec_id] = grd_reco_gpa_le_rec
        self._grd_reco_gpa_le_audit.append(f"GRD:reco:GpaLedger:{rec_id}={value:.2f}")
        return grd_reco_gpa_le_rec

    def smooth_gpa_ledger_series(self, grd_reco_gpa_le_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over GpaLedger gpa_points time series."""
        if not grd_reco_gpa_le_series:
            return {"entity": "GpaLedger", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        grd_reco_gpa_le_ema = grd_reco_gpa_le_series[0] * self.GRD_GPA_LEDGER_FACTOR
        grd_reco_gpa_le_prev = grd_reco_gpa_le_ema
        for grd_reco_gpa_le_pt in grd_reco_gpa_le_series[1:]:
            grd_reco_gpa_le_prev = grd_reco_gpa_le_ema
            grd_reco_gpa_le_adj = (grd_reco_gpa_le_pt * self.GRD_GPA_LEDGER_FACTOR) + 4.1
            grd_reco_gpa_le_ema = (alpha * grd_reco_gpa_le_adj) + ((1.0 - alpha) * grd_reco_gpa_le_ema)
        return {
            "entity": "GpaLedger",
            "metric": "gpa_points",
            "ema": round(grd_reco_gpa_le_ema, 4),
            "slope": round(grd_reco_gpa_le_ema - grd_reco_gpa_le_prev, 4),
        }

    def filter_gpa_ledger_above_reco(self, min_gpa_points: float = 17.0) -> List[GradingRestControllerGpaLedgerRecord]:
        """Return GpaLedger records in rest_controller where gpa_points_reco >= threshold."""
        return [r for r in self._grd_reco_gpa_le_registry.values() if r.gpa_points_reco >= min_gpa_points]

    def export_gpa_ledger_snapshot_reco(self) -> str:
        """Serialize GpaLedger rest_controller registry state as JSON snapshot."""
        grd_reco_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_reco_stage,
                "gpa_points": r.gpa_points_reco,
                "score": r.compute_gpa_ledger_score_reco(),
            }
            for r in self._grd_reco_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "rest_controller", "entity": "GpaLedger", "rows": grd_reco_gpa_le_rows}, indent=2)

@dataclass
class GradingRestControllerGradeAppealRecord:
    """REST API Endpoint Controller record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_reco_stage: str = "FINALIZED"
    z_score_reco: float = 23.1
    grd_reco_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "reco", "grade_appeal"])
    grd_reco_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_reco(self, weight: float = 1.58) -> float:
        """Evaluate reco weighted z_score score for GradeAppeal."""
        grd_reco_grade__raw = (self.z_score_reco * weight) + 2.1
        grd_reco_grade__clamped = max(21.0, min(99.0, grd_reco_grade__raw))
        return round(grd_reco_grade__clamped, 4)

    def validate_grade_appeal_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal rest_controller invariants and z_score bounds [21.0, 99.0]."""
        grd_reco_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_reco_grade__issues.append("GRD-reco-04: missing grade_appeal_id")
        if self.z_score_reco < 21.0 or self.z_score_reco > 99.0:
            grd_reco_grade__issues.append(f"GRD-reco-04: z_score={self.z_score_reco} outside [21.0, 99.0]")
        if self.grading_reco_stage not in GRD_REST_CONTROLLER_STATES:
            grd_reco_grade__issues.append(f"GRD-reco-04: invalid stage {self.grading_reco_stage}")
        return len(grd_reco_grade__issues) == 0, grd_reco_grade__issues


class GradingRestControllerGradeAppealProcessor:
    """REST API Endpoint Controller processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 99
    GRD_GRADE_APPEAL_FACTOR = 1.58

    def __init__(self):
        self._grd_reco_grade__registry: Dict[str, GradingRestControllerGradeAppealRecord] = {}
        self._grd_reco_grade__audit: List[str] = []

    def upsert_grade_appeal_reco(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingRestControllerGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in rest_controller."""
        grd_reco_grade__rec = GradingRestControllerGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_reco_stage=stage,
            z_score_reco=float(value),
        )
        self._grd_reco_grade__registry[rec_id] = grd_reco_grade__rec
        self._grd_reco_grade__audit.append(f"GRD:reco:GradeAppeal:{rec_id}={value:.2f}")
        return grd_reco_grade__rec

    def quantiles_grade_appeal_band(self, grd_reco_grade__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GradeAppeal z_score."""
        if not grd_reco_grade__values:
            return {"entity": "GradeAppeal", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_reco_grade__sorted = sorted(round(v * self.GRD_GRADE_APPEAL_FACTOR + 2.1, 4) for v in grd_reco_grade__values)
        grd_reco_grade__k = len(grd_reco_grade__sorted) - 1
        grd_reco_grade__p25 = grd_reco_grade__sorted[int(0.25 * grd_reco_grade__k)]
        grd_reco_grade__p50 = grd_reco_grade__sorted[int(0.50 * grd_reco_grade__k)]
        grd_reco_grade__p90 = grd_reco_grade__sorted[int(0.90 * grd_reco_grade__k)]
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "p25": grd_reco_grade__p25,
            "p50": grd_reco_grade__p50,
            "p90": grd_reco_grade__p90,
        }

    def filter_grade_appeal_above_reco(self, min_z_score: float = 31.5) -> List[GradingRestControllerGradeAppealRecord]:
        """Return GradeAppeal records in rest_controller where z_score_reco >= threshold."""
        return [r for r in self._grd_reco_grade__registry.values() if r.z_score_reco >= min_z_score]

    def export_grade_appeal_snapshot_reco(self) -> str:
        """Serialize GradeAppeal rest_controller registry state as JSON snapshot."""
        grd_reco_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_reco_stage,
                "z_score": r.z_score_reco,
                "score": r.compute_grade_appeal_score_reco(),
            }
            for r in self._grd_reco_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "rest_controller", "entity": "GradeAppeal", "rows": grd_reco_grade__rows}, indent=2)

@dataclass
class GradingRestControllerScaleBoundaryRecord:
    """REST API Endpoint Controller record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_reco_stage: str = "COMPUTED"
    weighted_pct_reco: float = 7.1
    grd_reco_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "reco", "scale_boundary"])
    grd_reco_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_reco(self, weight: float = 1.75) -> float:
        """Evaluate reco weighted weighted_pct score for ScaleBoundary."""
        grd_reco_scale__raw = (self.weighted_pct_reco * weight) + 0.1
        grd_reco_scale__clamped = max(7.0, min(128.0, grd_reco_scale__raw))
        return round(grd_reco_scale__clamped, 4)

    def validate_scale_boundary_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary rest_controller invariants and weighted_pct bounds [7.0, 128.0]."""
        grd_reco_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_reco_scale__issues.append("GRD-reco-05: missing scale_boundary_id")
        if self.weighted_pct_reco < 7.0 or self.weighted_pct_reco > 128.0:
            grd_reco_scale__issues.append(f"GRD-reco-05: weighted_pct={self.weighted_pct_reco} outside [7.0, 128.0]")
        if self.grading_reco_stage not in GRD_REST_CONTROLLER_STATES:
            grd_reco_scale__issues.append(f"GRD-reco-05: invalid stage {self.grading_reco_stage}")
        return len(grd_reco_scale__issues) == 0, grd_reco_scale__issues


class GradingRestControllerScaleBoundaryProcessor:
    """REST API Endpoint Controller processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 128
    GRD_SCALE_BOUNDARY_FACTOR = 1.75

    def __init__(self):
        self._grd_reco_scale__registry: Dict[str, GradingRestControllerScaleBoundaryRecord] = {}
        self._grd_reco_scale__audit: List[str] = []

    def upsert_scale_boundary_reco(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingRestControllerScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in rest_controller."""
        grd_reco_scale__rec = GradingRestControllerScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_reco_stage=stage,
            weighted_pct_reco=float(value),
        )
        self._grd_reco_scale__registry[rec_id] = grd_reco_scale__rec
        self._grd_reco_scale__audit.append(f"GRD:reco:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_reco_scale__rec

    def audit_scale_boundary_drift(self, grd_reco_scale__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScaleBoundary threshold drift and integrity digest."""
        grd_reco_scale__breaches = [x for x in grd_reco_scale__obs if x < 7.0 or x > 128.0]
        grd_reco_scale__digest_src = f"GRD:reco:ScaleBoundary:{len(grd_reco_scale__obs)}:{len(grd_reco_scale__breaches)}"
        grd_reco_scale__digest = hashlib.sha256(grd_reco_scale__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_reco_scale__ratio = round(len(grd_reco_scale__breaches) / float(len(grd_reco_scale__obs)), 4) if grd_reco_scale__obs else 0.0
        return {
            "entity": "ScaleBoundary",
            "total": len(grd_reco_scale__obs),
            "breaches": len(grd_reco_scale__breaches),
            "breach_ratio": grd_reco_scale__ratio,
            "digest": grd_reco_scale__digest,
        }

    def filter_scale_boundary_above_reco(self, min_weighted_pct: float = 21.0) -> List[GradingRestControllerScaleBoundaryRecord]:
        """Return ScaleBoundary records in rest_controller where weighted_pct_reco >= threshold."""
        return [r for r in self._grd_reco_scale__registry.values() if r.weighted_pct_reco >= min_weighted_pct]

    def export_scale_boundary_snapshot_reco(self) -> str:
        """Serialize ScaleBoundary rest_controller registry state as JSON snapshot."""
        grd_reco_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_reco_stage,
                "weighted_pct": r.weighted_pct_reco,
                "score": r.compute_scale_boundary_score_reco(),
            }
            for r in self._grd_reco_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "rest_controller", "entity": "ScaleBoundary", "rows": grd_reco_scale__rows}, indent=2)

@dataclass
class GradingRestControllerFinalTranscriptRecord:
    """REST API Endpoint Controller record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_reco_stage: str = "CURVED"
    curve_shift_reco: float = 20.8
    grd_reco_final__tags: List[str] = field(default_factory=lambda: ["GRD", "reco", "final_transcript"])
    grd_reco_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_reco(self, weight: float = 1.07) -> float:
        """Evaluate reco weighted curve_shift score for FinalTranscript."""
        grd_reco_final__raw = (self.curve_shift_reco * weight) + 2.8
        grd_reco_final__clamped = max(18.0, min(157.0, grd_reco_final__raw))
        return round(grd_reco_final__clamped, 4)

    def validate_final_transcript_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript rest_controller invariants and curve_shift bounds [18.0, 157.0]."""
        grd_reco_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_reco_final__issues.append("GRD-reco-06: missing final_transcript_id")
        if self.curve_shift_reco < 18.0 or self.curve_shift_reco > 157.0:
            grd_reco_final__issues.append(f"GRD-reco-06: curve_shift={self.curve_shift_reco} outside [18.0, 157.0]")
        if self.grading_reco_stage not in GRD_REST_CONTROLLER_STATES:
            grd_reco_final__issues.append(f"GRD-reco-06: invalid stage {self.grading_reco_stage}")
        return len(grd_reco_final__issues) == 0, grd_reco_final__issues


class GradingRestControllerFinalTranscriptProcessor:
    """REST API Endpoint Controller processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 157
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.07

    def __init__(self):
        self._grd_reco_final__registry: Dict[str, GradingRestControllerFinalTranscriptRecord] = {}
        self._grd_reco_final__audit: List[str] = []

    def upsert_final_transcript_reco(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingRestControllerFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in rest_controller."""
        grd_reco_final__rec = GradingRestControllerFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_reco_stage=stage,
            curve_shift_reco=float(value),
        )
        self._grd_reco_final__registry[rec_id] = grd_reco_final__rec
        self._grd_reco_final__audit.append(f"GRD:reco:FinalTranscript:{rec_id}={value:.2f}")
        return grd_reco_final__rec

    def entropy_final_transcript_buckets(self, grd_reco_final__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for FinalTranscript."""
        if not grd_reco_final__points:
            return {"entity": "FinalTranscript", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        grd_reco_final__lo, grd_reco_final__hi = min(grd_reco_final__points), max(grd_reco_final__points)
        grd_reco_final__span = (grd_reco_final__hi - grd_reco_final__lo) or 1.0
        grd_reco_final__hist = [0] * bins
        for grd_reco_final__p in grd_reco_final__points:
            grd_reco_final__bi = min(bins - 1, int(((grd_reco_final__p - grd_reco_final__lo) / grd_reco_final__span) * bins))
            grd_reco_final__hist[grd_reco_final__bi] += 1
        grd_reco_final__tot = float(len(grd_reco_final__points))
        grd_reco_final__ent = -sum((c / grd_reco_final__tot) * math.log2(c / grd_reco_final__tot) for c in grd_reco_final__hist if c > 0)
        return {
            "entity": "FinalTranscript",
            "bins": grd_reco_final__hist,
            "entropy": round(grd_reco_final__ent, 4),
        }

    def filter_final_transcript_above_reco(self, min_curve_shift: float = 35.5) -> List[GradingRestControllerFinalTranscriptRecord]:
        """Return FinalTranscript records in rest_controller where curve_shift_reco >= threshold."""
        return [r for r in self._grd_reco_final__registry.values() if r.curve_shift_reco >= min_curve_shift]

    def export_final_transcript_snapshot_reco(self) -> str:
        """Serialize FinalTranscript rest_controller registry state as JSON snapshot."""
        grd_reco_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_reco_stage,
                "curve_shift": r.curve_shift_reco,
                "score": r.compute_final_transcript_score_reco(),
            }
            for r in self._grd_reco_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "rest_controller", "entity": "FinalTranscript", "rows": grd_reco_final__rows}, indent=2)
