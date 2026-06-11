"""Enterprise LMS Grading: Analytical Report Aggregator.

Domain Code: GRD | Module: grading.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_REPORT_AGGREGATOR_VERSION = "2.6.1"
GRD_REPORT_AGGREGATOR_SEED = 241
GRD_REPORT_AGGREGATOR_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_REPORT_AGGREGATOR_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingReportAggregatorDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.66
    curve_shift: float = 1.05
    gpa_points: float = 71.0
    z_score: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_report_aggregator_241"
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

class GradingReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Grading (GRD)."""

    def __init__(self, capacity: int = 341):
        self.capacity = capacity
        self._grading_report_aggregator_items: Dict[str, GradingReportAggregatorDescriptor] = {}
        self._grading_report_aggregator_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingReportAggregatorDescriptor) -> GradingReportAggregatorDescriptor:
        """Register WeightBucket descriptor inside Grading report_aggregator."""
        uid = item.grading_uid
        self._grading_report_aggregator_items[uid] = item
        self._grading_report_aggregator_events.append(f"GRD:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_report_aggregator_items.values())
        if not items:
            return {"domain": "grading", "archetype": "report_aggregator", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "report_aggregator",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingReportAggregatorWeightBucketRecord:
    """Analytical Report Aggregator record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_reag_stage: str = "COMPUTED"
    weighted_pct_reag: float = 18.8
    grd_reag_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "reag", "weight_bucket"])
    grd_reag_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_reag(self, weight: float = 1.71) -> float:
        """Evaluate reag weighted weighted_pct score for WeightBucket."""
        grd_reag_weight_raw = (self.weighted_pct_reag * weight) + 1.8
        grd_reag_weight_clamped = max(17.0, min(141.0, grd_reag_weight_raw))
        return round(grd_reag_weight_clamped, 4)

    def validate_weight_bucket_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket report_aggregator invariants and weighted_pct bounds [17.0, 141.0]."""
        grd_reag_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_reag_weight_issues.append("GRD-reag-01: missing weight_bucket_id")
        if self.weighted_pct_reag < 17.0 or self.weighted_pct_reag > 141.0:
            grd_reag_weight_issues.append(f"GRD-reag-01: weighted_pct={self.weighted_pct_reag} outside [17.0, 141.0]")
        if self.grading_reag_stage not in GRD_REPORT_AGGREGATOR_STATES:
            grd_reag_weight_issues.append(f"GRD-reag-01: invalid stage {self.grading_reag_stage}")
        return len(grd_reag_weight_issues) == 0, grd_reag_weight_issues


class GradingReportAggregatorWeightBucketProcessor:
    """Analytical Report Aggregator processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 141
    GRD_WEIGHT_BUCKET_FACTOR = 1.71

    def __init__(self):
        self._grd_reag_weight_registry: Dict[str, GradingReportAggregatorWeightBucketRecord] = {}
        self._grd_reag_weight_audit: List[str] = []

    def upsert_weight_bucket_reag(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingReportAggregatorWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in report_aggregator."""
        grd_reag_weight_rec = GradingReportAggregatorWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_reag_stage=stage,
            weighted_pct_reag=float(value),
        )
        self._grd_reag_weight_registry[rec_id] = grd_reag_weight_rec
        self._grd_reag_weight_audit.append(f"GRD:reag:WeightBucket:{rec_id}={value:.2f}")
        return grd_reag_weight_rec

    def smooth_weight_bucket_series(self, grd_reag_weight_series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over WeightBucket weighted_pct time series."""
        if not grd_reag_weight_series:
            return {"entity": "WeightBucket", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        grd_reag_weight_ema = grd_reag_weight_series[0] * self.GRD_WEIGHT_BUCKET_FACTOR
        grd_reag_weight_prev = grd_reag_weight_ema
        for grd_reag_weight_pt in grd_reag_weight_series[1:]:
            grd_reag_weight_prev = grd_reag_weight_ema
            grd_reag_weight_adj = (grd_reag_weight_pt * self.GRD_WEIGHT_BUCKET_FACTOR) + 1.8
            grd_reag_weight_ema = (alpha * grd_reag_weight_adj) + ((1.0 - alpha) * grd_reag_weight_ema)
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "ema": round(grd_reag_weight_ema, 4),
            "slope": round(grd_reag_weight_ema - grd_reag_weight_prev, 4),
        }

    def filter_weight_bucket_above_reag(self, min_weighted_pct: float = 17.0) -> List[GradingReportAggregatorWeightBucketRecord]:
        """Return WeightBucket records in report_aggregator where weighted_pct_reag >= threshold."""
        return [r for r in self._grd_reag_weight_registry.values() if r.weighted_pct_reag >= min_weighted_pct]

    def export_weight_bucket_snapshot_reag(self) -> str:
        """Serialize WeightBucket report_aggregator registry state as JSON snapshot."""
        grd_reag_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_reag_stage,
                "weighted_pct": r.weighted_pct_reag,
                "score": r.compute_weight_bucket_score_reag(),
            }
            for r in self._grd_reag_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "report_aggregator", "entity": "WeightBucket", "rows": grd_reag_weight_rows}, indent=2)

@dataclass
class GradingReportAggregatorCurveProfileRecord:
    """Analytical Report Aggregator record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_reag_stage: str = "CURVED"
    curve_shift_reag: float = 5.4
    grd_reag_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "reag", "curve_profile"])
    grd_reag_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_reag(self, weight: float = 1.03) -> float:
        """Evaluate reag weighted curve_shift score for CurveProfile."""
        grd_reag_curve__raw = (self.curve_shift_reag * weight) + 2.4
        grd_reag_curve__clamped = max(3.0, min(170.0, grd_reag_curve__raw))
        return round(grd_reag_curve__clamped, 4)

    def validate_curve_profile_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile report_aggregator invariants and curve_shift bounds [3.0, 170.0]."""
        grd_reag_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_reag_curve__issues.append("GRD-reag-02: missing curve_profile_id")
        if self.curve_shift_reag < 3.0 or self.curve_shift_reag > 170.0:
            grd_reag_curve__issues.append(f"GRD-reag-02: curve_shift={self.curve_shift_reag} outside [3.0, 170.0]")
        if self.grading_reag_stage not in GRD_REPORT_AGGREGATOR_STATES:
            grd_reag_curve__issues.append(f"GRD-reag-02: invalid stage {self.grading_reag_stage}")
        return len(grd_reag_curve__issues) == 0, grd_reag_curve__issues


class GradingReportAggregatorCurveProfileProcessor:
    """Analytical Report Aggregator processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 170
    GRD_CURVE_PROFILE_FACTOR = 1.03

    def __init__(self):
        self._grd_reag_curve__registry: Dict[str, GradingReportAggregatorCurveProfileRecord] = {}
        self._grd_reag_curve__audit: List[str] = []

    def upsert_curve_profile_reag(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingReportAggregatorCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in report_aggregator."""
        grd_reag_curve__rec = GradingReportAggregatorCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_reag_stage=stage,
            curve_shift_reag=float(value),
        )
        self._grd_reag_curve__registry[rec_id] = grd_reag_curve__rec
        self._grd_reag_curve__audit.append(f"GRD:reag:CurveProfile:{rec_id}={value:.2f}")
        return grd_reag_curve__rec

    def quantiles_curve_profile_band(self, grd_reag_curve__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CurveProfile curve_shift."""
        if not grd_reag_curve__values:
            return {"entity": "CurveProfile", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_reag_curve__sorted = sorted(round(v * self.GRD_CURVE_PROFILE_FACTOR + 2.4, 4) for v in grd_reag_curve__values)
        grd_reag_curve__k = len(grd_reag_curve__sorted) - 1
        grd_reag_curve__p25 = grd_reag_curve__sorted[int(0.25 * grd_reag_curve__k)]
        grd_reag_curve__p50 = grd_reag_curve__sorted[int(0.50 * grd_reag_curve__k)]
        grd_reag_curve__p90 = grd_reag_curve__sorted[int(0.90 * grd_reag_curve__k)]
        return {
            "entity": "CurveProfile",
            "metric": "curve_shift",
            "p25": grd_reag_curve__p25,
            "p50": grd_reag_curve__p50,
            "p90": grd_reag_curve__p90,
        }

    def filter_curve_profile_above_reag(self, min_curve_shift: float = 6.5) -> List[GradingReportAggregatorCurveProfileRecord]:
        """Return CurveProfile records in report_aggregator where curve_shift_reag >= threshold."""
        return [r for r in self._grd_reag_curve__registry.values() if r.curve_shift_reag >= min_curve_shift]

    def export_curve_profile_snapshot_reag(self) -> str:
        """Serialize CurveProfile report_aggregator registry state as JSON snapshot."""
        grd_reag_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_reag_stage,
                "curve_shift": r.curve_shift_reag,
                "score": r.compute_curve_profile_score_reag(),
            }
            for r in self._grd_reag_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "report_aggregator", "entity": "CurveProfile", "rows": grd_reag_curve__rows}, indent=2)

@dataclass
class GradingReportAggregatorGpaLedgerRecord:
    """Analytical Report Aggregator record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_reag_stage: str = "APPEALED"
    gpa_points_reag: float = 17.0
    grd_reag_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "reag", "gpa_ledger"])
    grd_reag_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_reag(self, weight: float = 1.2) -> float:
        """Evaluate reag weighted gpa_points score for GpaLedger."""
        grd_reag_gpa_le_raw = (self.gpa_points_reag * weight) + 3.0
        grd_reag_gpa_le_clamped = max(14.0, min(199.0, grd_reag_gpa_le_raw))
        return round(grd_reag_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger report_aggregator invariants and gpa_points bounds [14.0, 199.0]."""
        grd_reag_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_reag_gpa_le_issues.append("GRD-reag-03: missing gpa_ledger_id")
        if self.gpa_points_reag < 14.0 or self.gpa_points_reag > 199.0:
            grd_reag_gpa_le_issues.append(f"GRD-reag-03: gpa_points={self.gpa_points_reag} outside [14.0, 199.0]")
        if self.grading_reag_stage not in GRD_REPORT_AGGREGATOR_STATES:
            grd_reag_gpa_le_issues.append(f"GRD-reag-03: invalid stage {self.grading_reag_stage}")
        return len(grd_reag_gpa_le_issues) == 0, grd_reag_gpa_le_issues


class GradingReportAggregatorGpaLedgerProcessor:
    """Analytical Report Aggregator processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 199
    GRD_GPA_LEDGER_FACTOR = 1.2

    def __init__(self):
        self._grd_reag_gpa_le_registry: Dict[str, GradingReportAggregatorGpaLedgerRecord] = {}
        self._grd_reag_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_reag(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingReportAggregatorGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in report_aggregator."""
        grd_reag_gpa_le_rec = GradingReportAggregatorGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_reag_stage=stage,
            gpa_points_reag=float(value),
        )
        self._grd_reag_gpa_le_registry[rec_id] = grd_reag_gpa_le_rec
        self._grd_reag_gpa_le_audit.append(f"GRD:reag:GpaLedger:{rec_id}={value:.2f}")
        return grd_reag_gpa_le_rec

    def audit_gpa_ledger_drift(self, grd_reag_gpa_le_obs: List[float]) -> Dict[str, Any]:
        """Evaluate GpaLedger threshold drift and integrity digest."""
        grd_reag_gpa_le_breaches = [x for x in grd_reag_gpa_le_obs if x < 14.0 or x > 199.0]
        grd_reag_gpa_le_digest_src = f"GRD:reag:GpaLedger:{len(grd_reag_gpa_le_obs)}:{len(grd_reag_gpa_le_breaches)}"
        grd_reag_gpa_le_digest = hashlib.sha256(grd_reag_gpa_le_digest_src.encode("utf-8")).hexdigest()[:16]
        grd_reag_gpa_le_ratio = round(len(grd_reag_gpa_le_breaches) / float(len(grd_reag_gpa_le_obs)), 4) if grd_reag_gpa_le_obs else 0.0
        return {
            "entity": "GpaLedger",
            "total": len(grd_reag_gpa_le_obs),
            "breaches": len(grd_reag_gpa_le_breaches),
            "breach_ratio": grd_reag_gpa_le_ratio,
            "digest": grd_reag_gpa_le_digest,
        }

    def filter_gpa_ledger_above_reag(self, min_gpa_points: float = 21.0) -> List[GradingReportAggregatorGpaLedgerRecord]:
        """Return GpaLedger records in report_aggregator where gpa_points_reag >= threshold."""
        return [r for r in self._grd_reag_gpa_le_registry.values() if r.gpa_points_reag >= min_gpa_points]

    def export_gpa_ledger_snapshot_reag(self) -> str:
        """Serialize GpaLedger report_aggregator registry state as JSON snapshot."""
        grd_reag_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_reag_stage,
                "gpa_points": r.gpa_points_reag,
                "score": r.compute_gpa_ledger_score_reag(),
            }
            for r in self._grd_reag_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "report_aggregator", "entity": "GpaLedger", "rows": grd_reag_gpa_le_rows}, indent=2)

@dataclass
class GradingReportAggregatorGradeAppealRecord:
    """Analytical Report Aggregator record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_reag_stage: str = "FINALIZED"
    z_score_reag: float = 28.6
    grd_reag_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "reag", "grade_appeal"])
    grd_reag_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_reag(self, weight: float = 1.37) -> float:
        """Evaluate reag weighted z_score score for GradeAppeal."""
        grd_reag_grade__raw = (self.z_score_reag * weight) + 3.6
        grd_reag_grade__clamped = max(25.0, min(78.0, grd_reag_grade__raw))
        return round(grd_reag_grade__clamped, 4)

    def validate_grade_appeal_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal report_aggregator invariants and z_score bounds [25.0, 78.0]."""
        grd_reag_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_reag_grade__issues.append("GRD-reag-04: missing grade_appeal_id")
        if self.z_score_reag < 25.0 or self.z_score_reag > 78.0:
            grd_reag_grade__issues.append(f"GRD-reag-04: z_score={self.z_score_reag} outside [25.0, 78.0]")
        if self.grading_reag_stage not in GRD_REPORT_AGGREGATOR_STATES:
            grd_reag_grade__issues.append(f"GRD-reag-04: invalid stage {self.grading_reag_stage}")
        return len(grd_reag_grade__issues) == 0, grd_reag_grade__issues


class GradingReportAggregatorGradeAppealProcessor:
    """Analytical Report Aggregator processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 78
    GRD_GRADE_APPEAL_FACTOR = 1.37

    def __init__(self):
        self._grd_reag_grade__registry: Dict[str, GradingReportAggregatorGradeAppealRecord] = {}
        self._grd_reag_grade__audit: List[str] = []

    def upsert_grade_appeal_reag(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingReportAggregatorGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in report_aggregator."""
        grd_reag_grade__rec = GradingReportAggregatorGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_reag_stage=stage,
            z_score_reag=float(value),
        )
        self._grd_reag_grade__registry[rec_id] = grd_reag_grade__rec
        self._grd_reag_grade__audit.append(f"GRD:reag:GradeAppeal:{rec_id}={value:.2f}")
        return grd_reag_grade__rec

    def entropy_grade_appeal_buckets(self, grd_reag_grade__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GradeAppeal."""
        if not grd_reag_grade__points:
            return {"entity": "GradeAppeal", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        grd_reag_grade__lo, grd_reag_grade__hi = min(grd_reag_grade__points), max(grd_reag_grade__points)
        grd_reag_grade__span = (grd_reag_grade__hi - grd_reag_grade__lo) or 1.0
        grd_reag_grade__hist = [0] * bins
        for grd_reag_grade__p in grd_reag_grade__points:
            grd_reag_grade__bi = min(bins - 1, int(((grd_reag_grade__p - grd_reag_grade__lo) / grd_reag_grade__span) * bins))
            grd_reag_grade__hist[grd_reag_grade__bi] += 1
        grd_reag_grade__tot = float(len(grd_reag_grade__points))
        grd_reag_grade__ent = -sum((c / grd_reag_grade__tot) * math.log2(c / grd_reag_grade__tot) for c in grd_reag_grade__hist if c > 0)
        return {
            "entity": "GradeAppeal",
            "bins": grd_reag_grade__hist,
            "entropy": round(grd_reag_grade__ent, 4),
        }

    def filter_grade_appeal_above_reag(self, min_z_score: float = 35.5) -> List[GradingReportAggregatorGradeAppealRecord]:
        """Return GradeAppeal records in report_aggregator where z_score_reag >= threshold."""
        return [r for r in self._grd_reag_grade__registry.values() if r.z_score_reag >= min_z_score]

    def export_grade_appeal_snapshot_reag(self) -> str:
        """Serialize GradeAppeal report_aggregator registry state as JSON snapshot."""
        grd_reag_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_reag_stage,
                "z_score": r.z_score_reag,
                "score": r.compute_grade_appeal_score_reag(),
            }
            for r in self._grd_reag_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "report_aggregator", "entity": "GradeAppeal", "rows": grd_reag_grade__rows}, indent=2)

@dataclass
class GradingReportAggregatorScaleBoundaryRecord:
    """Analytical Report Aggregator record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_reag_stage: str = "COMPUTED"
    weighted_pct_reag: float = 15.2
    grd_reag_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "reag", "scale_boundary"])
    grd_reag_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_reag(self, weight: float = 1.54) -> float:
        """Evaluate reag weighted weighted_pct score for ScaleBoundary."""
        grd_reag_scale__raw = (self.weighted_pct_reag * weight) + 4.2
        grd_reag_scale__clamped = max(11.0, min(107.0, grd_reag_scale__raw))
        return round(grd_reag_scale__clamped, 4)

    def validate_scale_boundary_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary report_aggregator invariants and weighted_pct bounds [11.0, 107.0]."""
        grd_reag_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_reag_scale__issues.append("GRD-reag-05: missing scale_boundary_id")
        if self.weighted_pct_reag < 11.0 or self.weighted_pct_reag > 107.0:
            grd_reag_scale__issues.append(f"GRD-reag-05: weighted_pct={self.weighted_pct_reag} outside [11.0, 107.0]")
        if self.grading_reag_stage not in GRD_REPORT_AGGREGATOR_STATES:
            grd_reag_scale__issues.append(f"GRD-reag-05: invalid stage {self.grading_reag_stage}")
        return len(grd_reag_scale__issues) == 0, grd_reag_scale__issues


class GradingReportAggregatorScaleBoundaryProcessor:
    """Analytical Report Aggregator processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 107
    GRD_SCALE_BOUNDARY_FACTOR = 1.54

    def __init__(self):
        self._grd_reag_scale__registry: Dict[str, GradingReportAggregatorScaleBoundaryRecord] = {}
        self._grd_reag_scale__audit: List[str] = []

    def upsert_scale_boundary_reag(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingReportAggregatorScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in report_aggregator."""
        grd_reag_scale__rec = GradingReportAggregatorScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_reag_stage=stage,
            weighted_pct_reag=float(value),
        )
        self._grd_reag_scale__registry[rec_id] = grd_reag_scale__rec
        self._grd_reag_scale__audit.append(f"GRD:reag:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_reag_scale__rec

    def evaluate_scale_boundary_cohort(self, grd_reag_scale__samples: List[float]) -> Dict[str, Any]:
        """Compute ScaleBoundary cohort dispersion and z-score outlier count."""
        if not grd_reag_scale__samples:
            return {"entity": "ScaleBoundary", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        grd_reag_scale__scaled = [round((v * self.GRD_SCALE_BOUNDARY_FACTOR) + 4.2, 4) for v in grd_reag_scale__samples]
        grd_reag_scale__n = len(grd_reag_scale__scaled)
        grd_reag_scale__mean = sum(grd_reag_scale__scaled) / float(grd_reag_scale__n)
        grd_reag_scale__var = sum((x - grd_reag_scale__mean) ** 2 for x in grd_reag_scale__scaled) / float(grd_reag_scale__n)
        grd_reag_scale__std = math.sqrt(grd_reag_scale__var) or 1e-6
        grd_reag_scale__outliers = sum(1 for x in grd_reag_scale__scaled if abs(x - grd_reag_scale__mean) > 2.0 * grd_reag_scale__std)
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "count": grd_reag_scale__n,
            "mean": round(grd_reag_scale__mean, 4),
            "std_dev": round(grd_reag_scale__std, 4),
            "outliers": grd_reag_scale__outliers,
        }

    def filter_scale_boundary_above_reag(self, min_weighted_pct: float = 25.0) -> List[GradingReportAggregatorScaleBoundaryRecord]:
        """Return ScaleBoundary records in report_aggregator where weighted_pct_reag >= threshold."""
        return [r for r in self._grd_reag_scale__registry.values() if r.weighted_pct_reag >= min_weighted_pct]

    def export_scale_boundary_snapshot_reag(self) -> str:
        """Serialize ScaleBoundary report_aggregator registry state as JSON snapshot."""
        grd_reag_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_reag_stage,
                "weighted_pct": r.weighted_pct_reag,
                "score": r.compute_scale_boundary_score_reag(),
            }
            for r in self._grd_reag_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "report_aggregator", "entity": "ScaleBoundary", "rows": grd_reag_scale__rows}, indent=2)

@dataclass
class GradingReportAggregatorFinalTranscriptRecord:
    """Analytical Report Aggregator record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_reag_stage: str = "CURVED"
    curve_shift_reag: float = 22.1
    grd_reag_final__tags: List[str] = field(default_factory=lambda: ["GRD", "reag", "final_transcript"])
    grd_reag_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_reag(self, weight: float = 1.71) -> float:
        """Evaluate reag weighted curve_shift score for FinalTranscript."""
        grd_reag_final__raw = (self.curve_shift_reag * weight) + 0.1
        grd_reag_final__clamped = max(22.0, min(136.0, grd_reag_final__raw))
        return round(grd_reag_final__clamped, 4)

    def validate_final_transcript_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript report_aggregator invariants and curve_shift bounds [22.0, 136.0]."""
        grd_reag_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_reag_final__issues.append("GRD-reag-06: missing final_transcript_id")
        if self.curve_shift_reag < 22.0 or self.curve_shift_reag > 136.0:
            grd_reag_final__issues.append(f"GRD-reag-06: curve_shift={self.curve_shift_reag} outside [22.0, 136.0]")
        if self.grading_reag_stage not in GRD_REPORT_AGGREGATOR_STATES:
            grd_reag_final__issues.append(f"GRD-reag-06: invalid stage {self.grading_reag_stage}")
        return len(grd_reag_final__issues) == 0, grd_reag_final__issues


class GradingReportAggregatorFinalTranscriptProcessor:
    """Analytical Report Aggregator processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 136
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.71

    def __init__(self):
        self._grd_reag_final__registry: Dict[str, GradingReportAggregatorFinalTranscriptRecord] = {}
        self._grd_reag_final__audit: List[str] = []

    def upsert_final_transcript_reag(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingReportAggregatorFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in report_aggregator."""
        grd_reag_final__rec = GradingReportAggregatorFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_reag_stage=stage,
            curve_shift_reag=float(value),
        )
        self._grd_reag_final__registry[rec_id] = grd_reag_final__rec
        self._grd_reag_final__audit.append(f"GRD:reag:FinalTranscript:{rec_id}={value:.2f}")
        return grd_reag_final__rec

    def smooth_final_transcript_series(self, grd_reag_final__series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over FinalTranscript curve_shift time series."""
        if not grd_reag_final__series:
            return {"entity": "FinalTranscript", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        grd_reag_final__ema = grd_reag_final__series[0] * self.GRD_FINAL_TRANSCRIPT_FACTOR
        grd_reag_final__prev = grd_reag_final__ema
        for grd_reag_final__pt in grd_reag_final__series[1:]:
            grd_reag_final__prev = grd_reag_final__ema
            grd_reag_final__adj = (grd_reag_final__pt * self.GRD_FINAL_TRANSCRIPT_FACTOR) + 0.1
            grd_reag_final__ema = (alpha * grd_reag_final__adj) + ((1.0 - alpha) * grd_reag_final__ema)
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "ema": round(grd_reag_final__ema, 4),
            "slope": round(grd_reag_final__ema - grd_reag_final__prev, 4),
        }

    def filter_final_transcript_above_reag(self, min_curve_shift: float = 39.5) -> List[GradingReportAggregatorFinalTranscriptRecord]:
        """Return FinalTranscript records in report_aggregator where curve_shift_reag >= threshold."""
        return [r for r in self._grd_reag_final__registry.values() if r.curve_shift_reag >= min_curve_shift]

    def export_final_transcript_snapshot_reag(self) -> str:
        """Serialize FinalTranscript report_aggregator registry state as JSON snapshot."""
        grd_reag_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_reag_stage,
                "curve_shift": r.curve_shift_reag,
                "score": r.compute_final_transcript_score_reag(),
            }
            for r in self._grd_reag_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "report_aggregator", "entity": "FinalTranscript", "rows": grd_reag_final__rows}, indent=2)
