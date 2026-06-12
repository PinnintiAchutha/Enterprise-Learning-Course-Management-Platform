"""Enterprise LMS Grading: ETL Data Transformer.

Domain Code: GRD | Module: grading.data_transformer
Implements field normalization, enrichment mapping, and schema projection for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_DATA_TRANSFORMER_VERSION = "2.6.4"
GRD_DATA_TRANSFORMER_SEED = 234
GRD_DATA_TRANSFORMER_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_DATA_TRANSFORMER_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingDataTransformerDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.59
    curve_shift: float = 2.2
    gpa_points: float = 64.0
    z_score: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_data_transformer_234"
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

class GradingDataTransformerService:
    """Specialized ETL Data Transformer controller for Grading (GRD)."""

    def __init__(self, capacity: int = 334):
        self.capacity = capacity
        self._grading_data_transformer_items: Dict[str, GradingDataTransformerDescriptor] = {}
        self._grading_data_transformer_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingDataTransformerDescriptor) -> GradingDataTransformerDescriptor:
        """Register WeightBucket descriptor inside Grading data_transformer."""
        uid = item.grading_uid
        self._grading_data_transformer_items[uid] = item
        self._grading_data_transformer_events.append(f"GRD:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_data_transformer_items.values())
        if not items:
            return {"domain": "grading", "archetype": "data_transformer", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "data_transformer",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingDataTransformerWeightBucketRecord:
    """ETL Data Transformer record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_datr_stage: str = "COMPUTED"
    weighted_pct_datr: float = 14.4
    grd_datr_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "datr", "weight_bucket"])
    grd_datr_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_datr(self, weight: float = 1.64) -> float:
        """Evaluate datr weighted weighted_pct score for WeightBucket."""
        grd_datr_weight_raw = (self.weighted_pct_datr * weight) + 4.4
        grd_datr_weight_clamped = max(10.0, min(134.0, grd_datr_weight_raw))
        return round(grd_datr_weight_clamped, 4)

    def validate_weight_bucket_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket data_transformer invariants and weighted_pct bounds [10.0, 134.0]."""
        grd_datr_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_datr_weight_issues.append("GRD-datr-01: missing weight_bucket_id")
        if self.weighted_pct_datr < 10.0 or self.weighted_pct_datr > 134.0:
            grd_datr_weight_issues.append(f"GRD-datr-01: weighted_pct={self.weighted_pct_datr} outside [10.0, 134.0]")
        if self.grading_datr_stage not in GRD_DATA_TRANSFORMER_STATES:
            grd_datr_weight_issues.append(f"GRD-datr-01: invalid stage {self.grading_datr_stage}")
        return len(grd_datr_weight_issues) == 0, grd_datr_weight_issues


class GradingDataTransformerWeightBucketProcessor:
    """ETL Data Transformer processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 134
    GRD_WEIGHT_BUCKET_FACTOR = 1.64

    def __init__(self):
        self._grd_datr_weight_registry: Dict[str, GradingDataTransformerWeightBucketRecord] = {}
        self._grd_datr_weight_audit: List[str] = []

    def upsert_weight_bucket_datr(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingDataTransformerWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in data_transformer."""
        grd_datr_weight_rec = GradingDataTransformerWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_datr_stage=stage,
            weighted_pct_datr=float(value),
        )
        self._grd_datr_weight_registry[rec_id] = grd_datr_weight_rec
        self._grd_datr_weight_audit.append(f"GRD:datr:WeightBucket:{rec_id}={value:.2f}")
        return grd_datr_weight_rec

    def evaluate_weight_bucket_cohort(self, grd_datr_weight_samples: List[float]) -> Dict[str, Any]:
        """Compute WeightBucket cohort dispersion and z-score outlier count."""
        if not grd_datr_weight_samples:
            return {"entity": "WeightBucket", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        grd_datr_weight_scaled = [round((v * self.GRD_WEIGHT_BUCKET_FACTOR) + 4.4, 4) for v in grd_datr_weight_samples]
        grd_datr_weight_n = len(grd_datr_weight_scaled)
        grd_datr_weight_mean = sum(grd_datr_weight_scaled) / float(grd_datr_weight_n)
        grd_datr_weight_var = sum((x - grd_datr_weight_mean) ** 2 for x in grd_datr_weight_scaled) / float(grd_datr_weight_n)
        grd_datr_weight_std = math.sqrt(grd_datr_weight_var) or 1e-6
        grd_datr_weight_outliers = sum(1 for x in grd_datr_weight_scaled if abs(x - grd_datr_weight_mean) > 2.0 * grd_datr_weight_std)
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "count": grd_datr_weight_n,
            "mean": round(grd_datr_weight_mean, 4),
            "std_dev": round(grd_datr_weight_std, 4),
            "outliers": grd_datr_weight_outliers,
        }

    def filter_weight_bucket_above_datr(self, min_weighted_pct: float = 10.0) -> List[GradingDataTransformerWeightBucketRecord]:
        """Return WeightBucket records in data_transformer where weighted_pct_datr >= threshold."""
        return [r for r in self._grd_datr_weight_registry.values() if r.weighted_pct_datr >= min_weighted_pct]

    def export_weight_bucket_snapshot_datr(self) -> str:
        """Serialize WeightBucket data_transformer registry state as JSON snapshot."""
        grd_datr_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_datr_stage,
                "weighted_pct": r.weighted_pct_datr,
                "score": r.compute_weight_bucket_score_datr(),
            }
            for r in self._grd_datr_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "data_transformer", "entity": "WeightBucket", "rows": grd_datr_weight_rows}, indent=2)

@dataclass
class GradingDataTransformerCurveProfileRecord:
    """ETL Data Transformer record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_datr_stage: str = "CURVED"
    curve_shift_datr: float = 25.3
    grd_datr_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "datr", "curve_profile"])
    grd_datr_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_datr(self, weight: float = 1.81) -> float:
        """Evaluate datr weighted curve_shift score for CurveProfile."""
        grd_datr_curve__raw = (self.curve_shift_datr * weight) + 4.3
        grd_datr_curve__clamped = max(21.0, min(163.0, grd_datr_curve__raw))
        return round(grd_datr_curve__clamped, 4)

    def validate_curve_profile_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile data_transformer invariants and curve_shift bounds [21.0, 163.0]."""
        grd_datr_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_datr_curve__issues.append("GRD-datr-02: missing curve_profile_id")
        if self.curve_shift_datr < 21.0 or self.curve_shift_datr > 163.0:
            grd_datr_curve__issues.append(f"GRD-datr-02: curve_shift={self.curve_shift_datr} outside [21.0, 163.0]")
        if self.grading_datr_stage not in GRD_DATA_TRANSFORMER_STATES:
            grd_datr_curve__issues.append(f"GRD-datr-02: invalid stage {self.grading_datr_stage}")
        return len(grd_datr_curve__issues) == 0, grd_datr_curve__issues


class GradingDataTransformerCurveProfileProcessor:
    """ETL Data Transformer processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 163
    GRD_CURVE_PROFILE_FACTOR = 1.81

    def __init__(self):
        self._grd_datr_curve__registry: Dict[str, GradingDataTransformerCurveProfileRecord] = {}
        self._grd_datr_curve__audit: List[str] = []

    def upsert_curve_profile_datr(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingDataTransformerCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in data_transformer."""
        grd_datr_curve__rec = GradingDataTransformerCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_datr_stage=stage,
            curve_shift_datr=float(value),
        )
        self._grd_datr_curve__registry[rec_id] = grd_datr_curve__rec
        self._grd_datr_curve__audit.append(f"GRD:datr:CurveProfile:{rec_id}={value:.2f}")
        return grd_datr_curve__rec

    def smooth_curve_profile_series(self, grd_datr_curve__series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over CurveProfile curve_shift time series."""
        if not grd_datr_curve__series:
            return {"entity": "CurveProfile", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        grd_datr_curve__ema = grd_datr_curve__series[0] * self.GRD_CURVE_PROFILE_FACTOR
        grd_datr_curve__prev = grd_datr_curve__ema
        for grd_datr_curve__pt in grd_datr_curve__series[1:]:
            grd_datr_curve__prev = grd_datr_curve__ema
            grd_datr_curve__adj = (grd_datr_curve__pt * self.GRD_CURVE_PROFILE_FACTOR) + 4.3
            grd_datr_curve__ema = (alpha * grd_datr_curve__adj) + ((1.0 - alpha) * grd_datr_curve__ema)
        return {
            "entity": "CurveProfile",
            "metric": "curve_shift",
            "ema": round(grd_datr_curve__ema, 4),
            "slope": round(grd_datr_curve__ema - grd_datr_curve__prev, 4),
        }

    def filter_curve_profile_above_datr(self, min_curve_shift: float = 24.5) -> List[GradingDataTransformerCurveProfileRecord]:
        """Return CurveProfile records in data_transformer where curve_shift_datr >= threshold."""
        return [r for r in self._grd_datr_curve__registry.values() if r.curve_shift_datr >= min_curve_shift]

    def export_curve_profile_snapshot_datr(self) -> str:
        """Serialize CurveProfile data_transformer registry state as JSON snapshot."""
        grd_datr_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_datr_stage,
                "curve_shift": r.curve_shift_datr,
                "score": r.compute_curve_profile_score_datr(),
            }
            for r in self._grd_datr_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "data_transformer", "entity": "CurveProfile", "rows": grd_datr_curve__rows}, indent=2)

@dataclass
class GradingDataTransformerGpaLedgerRecord:
    """ETL Data Transformer record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_datr_stage: str = "APPEALED"
    gpa_points_datr: float = 11.2
    grd_datr_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "datr", "gpa_ledger"])
    grd_datr_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_datr(self, weight: float = 1.13) -> float:
        """Evaluate datr weighted gpa_points score for GpaLedger."""
        grd_datr_gpa_le_raw = (self.gpa_points_datr * weight) + 4.2
        grd_datr_gpa_le_clamped = max(7.0, min(192.0, grd_datr_gpa_le_raw))
        return round(grd_datr_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger data_transformer invariants and gpa_points bounds [7.0, 192.0]."""
        grd_datr_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_datr_gpa_le_issues.append("GRD-datr-03: missing gpa_ledger_id")
        if self.gpa_points_datr < 7.0 or self.gpa_points_datr > 192.0:
            grd_datr_gpa_le_issues.append(f"GRD-datr-03: gpa_points={self.gpa_points_datr} outside [7.0, 192.0]")
        if self.grading_datr_stage not in GRD_DATA_TRANSFORMER_STATES:
            grd_datr_gpa_le_issues.append(f"GRD-datr-03: invalid stage {self.grading_datr_stage}")
        return len(grd_datr_gpa_le_issues) == 0, grd_datr_gpa_le_issues


class GradingDataTransformerGpaLedgerProcessor:
    """ETL Data Transformer processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 192
    GRD_GPA_LEDGER_FACTOR = 1.13

    def __init__(self):
        self._grd_datr_gpa_le_registry: Dict[str, GradingDataTransformerGpaLedgerRecord] = {}
        self._grd_datr_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_datr(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingDataTransformerGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in data_transformer."""
        grd_datr_gpa_le_rec = GradingDataTransformerGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_datr_stage=stage,
            gpa_points_datr=float(value),
        )
        self._grd_datr_gpa_le_registry[rec_id] = grd_datr_gpa_le_rec
        self._grd_datr_gpa_le_audit.append(f"GRD:datr:GpaLedger:{rec_id}={value:.2f}")
        return grd_datr_gpa_le_rec

    def quantiles_gpa_ledger_band(self, grd_datr_gpa_le_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GpaLedger gpa_points."""
        if not grd_datr_gpa_le_values:
            return {"entity": "GpaLedger", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_datr_gpa_le_sorted = sorted(round(v * self.GRD_GPA_LEDGER_FACTOR + 4.2, 4) for v in grd_datr_gpa_le_values)
        grd_datr_gpa_le_k = len(grd_datr_gpa_le_sorted) - 1
        grd_datr_gpa_le_p25 = grd_datr_gpa_le_sorted[int(0.25 * grd_datr_gpa_le_k)]
        grd_datr_gpa_le_p50 = grd_datr_gpa_le_sorted[int(0.50 * grd_datr_gpa_le_k)]
        grd_datr_gpa_le_p90 = grd_datr_gpa_le_sorted[int(0.90 * grd_datr_gpa_le_k)]
        return {
            "entity": "GpaLedger",
            "metric": "gpa_points",
            "p25": grd_datr_gpa_le_p25,
            "p50": grd_datr_gpa_le_p50,
            "p90": grd_datr_gpa_le_p90,
        }

    def filter_gpa_ledger_above_datr(self, min_gpa_points: float = 14.0) -> List[GradingDataTransformerGpaLedgerRecord]:
        """Return GpaLedger records in data_transformer where gpa_points_datr >= threshold."""
        return [r for r in self._grd_datr_gpa_le_registry.values() if r.gpa_points_datr >= min_gpa_points]

    def export_gpa_ledger_snapshot_datr(self) -> str:
        """Serialize GpaLedger data_transformer registry state as JSON snapshot."""
        grd_datr_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_datr_stage,
                "gpa_points": r.gpa_points_datr,
                "score": r.compute_gpa_ledger_score_datr(),
            }
            for r in self._grd_datr_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "data_transformer", "entity": "GpaLedger", "rows": grd_datr_gpa_le_rows}, indent=2)

@dataclass
class GradingDataTransformerGradeAppealRecord:
    """ETL Data Transformer record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_datr_stage: str = "FINALIZED"
    z_score_datr: float = 22.1
    grd_datr_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "datr", "grade_appeal"])
    grd_datr_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_datr(self, weight: float = 1.3) -> float:
        """Evaluate datr weighted z_score score for GradeAppeal."""
        grd_datr_grade__raw = (self.z_score_datr * weight) + 4.1
        grd_datr_grade__clamped = max(18.0, min(71.0, grd_datr_grade__raw))
        return round(grd_datr_grade__clamped, 4)

    def validate_grade_appeal_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal data_transformer invariants and z_score bounds [18.0, 71.0]."""
        grd_datr_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_datr_grade__issues.append("GRD-datr-04: missing grade_appeal_id")
        if self.z_score_datr < 18.0 or self.z_score_datr > 71.0:
            grd_datr_grade__issues.append(f"GRD-datr-04: z_score={self.z_score_datr} outside [18.0, 71.0]")
        if self.grading_datr_stage not in GRD_DATA_TRANSFORMER_STATES:
            grd_datr_grade__issues.append(f"GRD-datr-04: invalid stage {self.grading_datr_stage}")
        return len(grd_datr_grade__issues) == 0, grd_datr_grade__issues


class GradingDataTransformerGradeAppealProcessor:
    """ETL Data Transformer processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 71
    GRD_GRADE_APPEAL_FACTOR = 1.3

    def __init__(self):
        self._grd_datr_grade__registry: Dict[str, GradingDataTransformerGradeAppealRecord] = {}
        self._grd_datr_grade__audit: List[str] = []

    def upsert_grade_appeal_datr(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingDataTransformerGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in data_transformer."""
        grd_datr_grade__rec = GradingDataTransformerGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_datr_stage=stage,
            z_score_datr=float(value),
        )
        self._grd_datr_grade__registry[rec_id] = grd_datr_grade__rec
        self._grd_datr_grade__audit.append(f"GRD:datr:GradeAppeal:{rec_id}={value:.2f}")
        return grd_datr_grade__rec

    def audit_grade_appeal_drift(self, grd_datr_grade__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GradeAppeal threshold drift and integrity digest."""
        grd_datr_grade__breaches = [x for x in grd_datr_grade__obs if x < 18.0 or x > 71.0]
        grd_datr_grade__digest_src = f"GRD:datr:GradeAppeal:{len(grd_datr_grade__obs)}:{len(grd_datr_grade__breaches)}"
        grd_datr_grade__digest = hashlib.sha256(grd_datr_grade__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_datr_grade__ratio = round(len(grd_datr_grade__breaches) / float(len(grd_datr_grade__obs)), 4) if grd_datr_grade__obs else 0.0
        return {
            "entity": "GradeAppeal",
            "total": len(grd_datr_grade__obs),
            "breaches": len(grd_datr_grade__breaches),
            "breach_ratio": grd_datr_grade__ratio,
            "digest": grd_datr_grade__digest,
        }

    def filter_grade_appeal_above_datr(self, min_z_score: float = 28.5) -> List[GradingDataTransformerGradeAppealRecord]:
        """Return GradeAppeal records in data_transformer where z_score_datr >= threshold."""
        return [r for r in self._grd_datr_grade__registry.values() if r.z_score_datr >= min_z_score]

    def export_grade_appeal_snapshot_datr(self) -> str:
        """Serialize GradeAppeal data_transformer registry state as JSON snapshot."""
        grd_datr_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_datr_stage,
                "z_score": r.z_score_datr,
                "score": r.compute_grade_appeal_score_datr(),
            }
            for r in self._grd_datr_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "data_transformer", "entity": "GradeAppeal", "rows": grd_datr_grade__rows}, indent=2)

@dataclass
class GradingDataTransformerScaleBoundaryRecord:
    """ETL Data Transformer record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_datr_stage: str = "COMPUTED"
    weighted_pct_datr: float = 8.0
    grd_datr_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "datr", "scale_boundary"])
    grd_datr_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_datr(self, weight: float = 1.47) -> float:
        """Evaluate datr weighted weighted_pct score for ScaleBoundary."""
        grd_datr_scale__raw = (self.weighted_pct_datr * weight) + 4.0
        grd_datr_scale__clamped = max(4.0, min(100.0, grd_datr_scale__raw))
        return round(grd_datr_scale__clamped, 4)

    def validate_scale_boundary_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary data_transformer invariants and weighted_pct bounds [4.0, 100.0]."""
        grd_datr_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_datr_scale__issues.append("GRD-datr-05: missing scale_boundary_id")
        if self.weighted_pct_datr < 4.0 or self.weighted_pct_datr > 100.0:
            grd_datr_scale__issues.append(f"GRD-datr-05: weighted_pct={self.weighted_pct_datr} outside [4.0, 100.0]")
        if self.grading_datr_stage not in GRD_DATA_TRANSFORMER_STATES:
            grd_datr_scale__issues.append(f"GRD-datr-05: invalid stage {self.grading_datr_stage}")
        return len(grd_datr_scale__issues) == 0, grd_datr_scale__issues


class GradingDataTransformerScaleBoundaryProcessor:
    """ETL Data Transformer processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 100
    GRD_SCALE_BOUNDARY_FACTOR = 1.47

    def __init__(self):
        self._grd_datr_scale__registry: Dict[str, GradingDataTransformerScaleBoundaryRecord] = {}
        self._grd_datr_scale__audit: List[str] = []

    def upsert_scale_boundary_datr(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingDataTransformerScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in data_transformer."""
        grd_datr_scale__rec = GradingDataTransformerScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_datr_stage=stage,
            weighted_pct_datr=float(value),
        )
        self._grd_datr_scale__registry[rec_id] = grd_datr_scale__rec
        self._grd_datr_scale__audit.append(f"GRD:datr:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_datr_scale__rec

    def entropy_scale_boundary_buckets(self, grd_datr_scale__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ScaleBoundary."""
        if not grd_datr_scale__points:
            return {"entity": "ScaleBoundary", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        grd_datr_scale__lo, grd_datr_scale__hi = min(grd_datr_scale__points), max(grd_datr_scale__points)
        grd_datr_scale__span = (grd_datr_scale__hi - grd_datr_scale__lo) or 1.0
        grd_datr_scale__hist = [0] * bins
        for grd_datr_scale__p in grd_datr_scale__points:
            grd_datr_scale__bi = min(bins - 1, int(((grd_datr_scale__p - grd_datr_scale__lo) / grd_datr_scale__span) * bins))
            grd_datr_scale__hist[grd_datr_scale__bi] += 1
        grd_datr_scale__tot = float(len(grd_datr_scale__points))
        grd_datr_scale__ent = -sum((c / grd_datr_scale__tot) * math.log2(c / grd_datr_scale__tot) for c in grd_datr_scale__hist if c > 0)
        return {
            "entity": "ScaleBoundary",
            "bins": grd_datr_scale__hist,
            "entropy": round(grd_datr_scale__ent, 4),
        }

    def filter_scale_boundary_above_datr(self, min_weighted_pct: float = 18.0) -> List[GradingDataTransformerScaleBoundaryRecord]:
        """Return ScaleBoundary records in data_transformer where weighted_pct_datr >= threshold."""
        return [r for r in self._grd_datr_scale__registry.values() if r.weighted_pct_datr >= min_weighted_pct]

    def export_scale_boundary_snapshot_datr(self) -> str:
        """Serialize ScaleBoundary data_transformer registry state as JSON snapshot."""
        grd_datr_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_datr_stage,
                "weighted_pct": r.weighted_pct_datr,
                "score": r.compute_scale_boundary_score_datr(),
            }
            for r in self._grd_datr_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "data_transformer", "entity": "ScaleBoundary", "rows": grd_datr_scale__rows}, indent=2)

@dataclass
class GradingDataTransformerFinalTranscriptRecord:
    """ETL Data Transformer record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_datr_stage: str = "CURVED"
    curve_shift_datr: float = 18.9
    grd_datr_final__tags: List[str] = field(default_factory=lambda: ["GRD", "datr", "final_transcript"])
    grd_datr_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_datr(self, weight: float = 1.64) -> float:
        """Evaluate datr weighted curve_shift score for FinalTranscript."""
        grd_datr_final__raw = (self.curve_shift_datr * weight) + 3.9
        grd_datr_final__clamped = max(15.0, min(129.0, grd_datr_final__raw))
        return round(grd_datr_final__clamped, 4)

    def validate_final_transcript_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript data_transformer invariants and curve_shift bounds [15.0, 129.0]."""
        grd_datr_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_datr_final__issues.append("GRD-datr-06: missing final_transcript_id")
        if self.curve_shift_datr < 15.0 or self.curve_shift_datr > 129.0:
            grd_datr_final__issues.append(f"GRD-datr-06: curve_shift={self.curve_shift_datr} outside [15.0, 129.0]")
        if self.grading_datr_stage not in GRD_DATA_TRANSFORMER_STATES:
            grd_datr_final__issues.append(f"GRD-datr-06: invalid stage {self.grading_datr_stage}")
        return len(grd_datr_final__issues) == 0, grd_datr_final__issues


class GradingDataTransformerFinalTranscriptProcessor:
    """ETL Data Transformer processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 129
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.64

    def __init__(self):
        self._grd_datr_final__registry: Dict[str, GradingDataTransformerFinalTranscriptRecord] = {}
        self._grd_datr_final__audit: List[str] = []

    def upsert_final_transcript_datr(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingDataTransformerFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in data_transformer."""
        grd_datr_final__rec = GradingDataTransformerFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_datr_stage=stage,
            curve_shift_datr=float(value),
        )
        self._grd_datr_final__registry[rec_id] = grd_datr_final__rec
        self._grd_datr_final__audit.append(f"GRD:datr:FinalTranscript:{rec_id}={value:.2f}")
        return grd_datr_final__rec

    def evaluate_final_transcript_cohort(self, grd_datr_final__samples: List[float]) -> Dict[str, Any]:
        """Compute FinalTranscript cohort dispersion and z-score outlier count."""
        if not grd_datr_final__samples:
            return {"entity": "FinalTranscript", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        grd_datr_final__scaled = [round((v * self.GRD_FINAL_TRANSCRIPT_FACTOR) + 3.9, 4) for v in grd_datr_final__samples]
        grd_datr_final__n = len(grd_datr_final__scaled)
        grd_datr_final__mean = sum(grd_datr_final__scaled) / float(grd_datr_final__n)
        grd_datr_final__var = sum((x - grd_datr_final__mean) ** 2 for x in grd_datr_final__scaled) / float(grd_datr_final__n)
        grd_datr_final__std = math.sqrt(grd_datr_final__var) or 1e-6
        grd_datr_final__outliers = sum(1 for x in grd_datr_final__scaled if abs(x - grd_datr_final__mean) > 2.0 * grd_datr_final__std)
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "count": grd_datr_final__n,
            "mean": round(grd_datr_final__mean, 4),
            "std_dev": round(grd_datr_final__std, 4),
            "outliers": grd_datr_final__outliers,
        }

    def filter_final_transcript_above_datr(self, min_curve_shift: float = 32.5) -> List[GradingDataTransformerFinalTranscriptRecord]:
        """Return FinalTranscript records in data_transformer where curve_shift_datr >= threshold."""
        return [r for r in self._grd_datr_final__registry.values() if r.curve_shift_datr >= min_curve_shift]

    def export_final_transcript_snapshot_datr(self) -> str:
        """Serialize FinalTranscript data_transformer registry state as JSON snapshot."""
        grd_datr_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_datr_stage,
                "curve_shift": r.curve_shift_datr,
                "score": r.compute_final_transcript_score_datr(),
            }
            for r in self._grd_datr_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "data_transformer", "entity": "FinalTranscript", "rows": grd_datr_final__rows}, indent=2)
