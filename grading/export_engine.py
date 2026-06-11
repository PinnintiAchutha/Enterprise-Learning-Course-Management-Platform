"""Enterprise LMS Grading: Multi-Format Export Engine.

Domain Code: GRD | Module: grading.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_EXPORT_ENGINE_VERSION = "2.6.0"
GRD_EXPORT_ENGINE_SEED = 290
GRD_EXPORT_ENGINE_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_EXPORT_ENGINE_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingExportEngineDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.65
    curve_shift: float = 2.0
    gpa_points: float = 30.0
    z_score: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_export_engine_290"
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

class GradingExportEngineService:
    """Specialized Multi-Format Export Engine controller for Grading (GRD)."""

    def __init__(self, capacity: int = 390):
        self.capacity = capacity
        self._grading_export_engine_items: Dict[str, GradingExportEngineDescriptor] = {}
        self._grading_export_engine_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingExportEngineDescriptor) -> GradingExportEngineDescriptor:
        """Register WeightBucket descriptor inside Grading export_engine."""
        uid = item.grading_uid
        self._grading_export_engine_items[uid] = item
        self._grading_export_engine_events.append(f"GRD:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_export_engine_items.values())
        if not items:
            return {"domain": "grading", "archetype": "export_engine", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "export_engine",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingExportEngineWeightBucketRecord:
    """Multi-Format Export Engine record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_exen_stage: str = "COMPUTED"
    weighted_pct_exen: float = 18.4
    grd_exen_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "exen", "weight_bucket"])
    grd_exen_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_exen(self, weight: float = 1.35) -> float:
        """Evaluate exen weighted weighted_pct score for WeightBucket."""
        grd_exen_weight_raw = (self.weighted_pct_exen * weight) + 2.4
        grd_exen_weight_clamped = max(16.0, min(190.0, grd_exen_weight_raw))
        return round(grd_exen_weight_clamped, 4)

    def validate_weight_bucket_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket export_engine invariants and weighted_pct bounds [16.0, 190.0]."""
        grd_exen_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_exen_weight_issues.append("GRD-exen-01: missing weight_bucket_id")
        if self.weighted_pct_exen < 16.0 or self.weighted_pct_exen > 190.0:
            grd_exen_weight_issues.append(f"GRD-exen-01: weighted_pct={self.weighted_pct_exen} outside [16.0, 190.0]")
        if self.grading_exen_stage not in GRD_EXPORT_ENGINE_STATES:
            grd_exen_weight_issues.append(f"GRD-exen-01: invalid stage {self.grading_exen_stage}")
        return len(grd_exen_weight_issues) == 0, grd_exen_weight_issues


class GradingExportEngineWeightBucketProcessor:
    """Multi-Format Export Engine processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 190
    GRD_WEIGHT_BUCKET_FACTOR = 1.35

    def __init__(self):
        self._grd_exen_weight_registry: Dict[str, GradingExportEngineWeightBucketRecord] = {}
        self._grd_exen_weight_audit: List[str] = []

    def upsert_weight_bucket_exen(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingExportEngineWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in export_engine."""
        grd_exen_weight_rec = GradingExportEngineWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_exen_stage=stage,
            weighted_pct_exen=float(value),
        )
        self._grd_exen_weight_registry[rec_id] = grd_exen_weight_rec
        self._grd_exen_weight_audit.append(f"GRD:exen:WeightBucket:{rec_id}={value:.2f}")
        return grd_exen_weight_rec

    def audit_weight_bucket_drift(self, grd_exen_weight_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WeightBucket threshold drift and integrity digest."""
        grd_exen_weight_breaches = [x for x in grd_exen_weight_obs if x < 16.0 or x > 190.0]
        grd_exen_weight_digest_src = f"GRD:exen:WeightBucket:{len(grd_exen_weight_obs)}:{len(grd_exen_weight_breaches)}"
        grd_exen_weight_digest = hashlib.sha256(grd_exen_weight_digest_src.encode("utf-8")).hexdigest()[:16]
        grd_exen_weight_ratio = round(len(grd_exen_weight_breaches) / float(len(grd_exen_weight_obs)), 4) if grd_exen_weight_obs else 0.0
        return {
            "entity": "WeightBucket",
            "total": len(grd_exen_weight_obs),
            "breaches": len(grd_exen_weight_breaches),
            "breach_ratio": grd_exen_weight_ratio,
            "digest": grd_exen_weight_digest,
        }

    def filter_weight_bucket_above_exen(self, min_weighted_pct: float = 16.0) -> List[GradingExportEngineWeightBucketRecord]:
        """Return WeightBucket records in export_engine where weighted_pct_exen >= threshold."""
        return [r for r in self._grd_exen_weight_registry.values() if r.weighted_pct_exen >= min_weighted_pct]

    def export_weight_bucket_snapshot_exen(self) -> str:
        """Serialize WeightBucket export_engine registry state as JSON snapshot."""
        grd_exen_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_exen_stage,
                "weighted_pct": r.weighted_pct_exen,
                "score": r.compute_weight_bucket_score_exen(),
            }
            for r in self._grd_exen_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "export_engine", "entity": "WeightBucket", "rows": grd_exen_weight_rows}, indent=2)

@dataclass
class GradingExportEngineCurveProfileRecord:
    """Multi-Format Export Engine record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_exen_stage: str = "CURVED"
    curve_shift_exen: float = 5.2
    grd_exen_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "exen", "curve_profile"])
    grd_exen_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_exen(self, weight: float = 1.52) -> float:
        """Evaluate exen weighted curve_shift score for CurveProfile."""
        grd_exen_curve__raw = (self.curve_shift_exen * weight) + 3.2
        grd_exen_curve__clamped = max(2.0, min(69.0, grd_exen_curve__raw))
        return round(grd_exen_curve__clamped, 4)

    def validate_curve_profile_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile export_engine invariants and curve_shift bounds [2.0, 69.0]."""
        grd_exen_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_exen_curve__issues.append("GRD-exen-02: missing curve_profile_id")
        if self.curve_shift_exen < 2.0 or self.curve_shift_exen > 69.0:
            grd_exen_curve__issues.append(f"GRD-exen-02: curve_shift={self.curve_shift_exen} outside [2.0, 69.0]")
        if self.grading_exen_stage not in GRD_EXPORT_ENGINE_STATES:
            grd_exen_curve__issues.append(f"GRD-exen-02: invalid stage {self.grading_exen_stage}")
        return len(grd_exen_curve__issues) == 0, grd_exen_curve__issues


class GradingExportEngineCurveProfileProcessor:
    """Multi-Format Export Engine processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 69
    GRD_CURVE_PROFILE_FACTOR = 1.52

    def __init__(self):
        self._grd_exen_curve__registry: Dict[str, GradingExportEngineCurveProfileRecord] = {}
        self._grd_exen_curve__audit: List[str] = []

    def upsert_curve_profile_exen(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingExportEngineCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in export_engine."""
        grd_exen_curve__rec = GradingExportEngineCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_exen_stage=stage,
            curve_shift_exen=float(value),
        )
        self._grd_exen_curve__registry[rec_id] = grd_exen_curve__rec
        self._grd_exen_curve__audit.append(f"GRD:exen:CurveProfile:{rec_id}={value:.2f}")
        return grd_exen_curve__rec

    def entropy_curve_profile_buckets(self, grd_exen_curve__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CurveProfile."""
        if not grd_exen_curve__points:
            return {"entity": "CurveProfile", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        grd_exen_curve__lo, grd_exen_curve__hi = min(grd_exen_curve__points), max(grd_exen_curve__points)
        grd_exen_curve__span = (grd_exen_curve__hi - grd_exen_curve__lo) or 1.0
        grd_exen_curve__hist = [0] * bins
        for grd_exen_curve__p in grd_exen_curve__points:
            grd_exen_curve__bi = min(bins - 1, int(((grd_exen_curve__p - grd_exen_curve__lo) / grd_exen_curve__span) * bins))
            grd_exen_curve__hist[grd_exen_curve__bi] += 1
        grd_exen_curve__tot = float(len(grd_exen_curve__points))
        grd_exen_curve__ent = -sum((c / grd_exen_curve__tot) * math.log2(c / grd_exen_curve__tot) for c in grd_exen_curve__hist if c > 0)
        return {
            "entity": "CurveProfile",
            "bins": grd_exen_curve__hist,
            "entropy": round(grd_exen_curve__ent, 4),
        }

    def filter_curve_profile_above_exen(self, min_curve_shift: float = 5.5) -> List[GradingExportEngineCurveProfileRecord]:
        """Return CurveProfile records in export_engine where curve_shift_exen >= threshold."""
        return [r for r in self._grd_exen_curve__registry.values() if r.curve_shift_exen >= min_curve_shift]

    def export_curve_profile_snapshot_exen(self) -> str:
        """Serialize CurveProfile export_engine registry state as JSON snapshot."""
        grd_exen_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_exen_stage,
                "curve_shift": r.curve_shift_exen,
                "score": r.compute_curve_profile_score_exen(),
            }
            for r in self._grd_exen_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "export_engine", "entity": "CurveProfile", "rows": grd_exen_curve__rows}, indent=2)

@dataclass
class GradingExportEngineGpaLedgerRecord:
    """Multi-Format Export Engine record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_exen_stage: str = "APPEALED"
    gpa_points_exen: float = 17.0
    grd_exen_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "exen", "gpa_ledger"])
    grd_exen_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_exen(self, weight: float = 1.69) -> float:
        """Evaluate exen weighted gpa_points score for GpaLedger."""
        grd_exen_gpa_le_raw = (self.gpa_points_exen * weight) + 4.0
        grd_exen_gpa_le_clamped = max(13.0, min(98.0, grd_exen_gpa_le_raw))
        return round(grd_exen_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger export_engine invariants and gpa_points bounds [13.0, 98.0]."""
        grd_exen_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_exen_gpa_le_issues.append("GRD-exen-03: missing gpa_ledger_id")
        if self.gpa_points_exen < 13.0 or self.gpa_points_exen > 98.0:
            grd_exen_gpa_le_issues.append(f"GRD-exen-03: gpa_points={self.gpa_points_exen} outside [13.0, 98.0]")
        if self.grading_exen_stage not in GRD_EXPORT_ENGINE_STATES:
            grd_exen_gpa_le_issues.append(f"GRD-exen-03: invalid stage {self.grading_exen_stage}")
        return len(grd_exen_gpa_le_issues) == 0, grd_exen_gpa_le_issues


class GradingExportEngineGpaLedgerProcessor:
    """Multi-Format Export Engine processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 98
    GRD_GPA_LEDGER_FACTOR = 1.69

    def __init__(self):
        self._grd_exen_gpa_le_registry: Dict[str, GradingExportEngineGpaLedgerRecord] = {}
        self._grd_exen_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_exen(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingExportEngineGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in export_engine."""
        grd_exen_gpa_le_rec = GradingExportEngineGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_exen_stage=stage,
            gpa_points_exen=float(value),
        )
        self._grd_exen_gpa_le_registry[rec_id] = grd_exen_gpa_le_rec
        self._grd_exen_gpa_le_audit.append(f"GRD:exen:GpaLedger:{rec_id}={value:.2f}")
        return grd_exen_gpa_le_rec

    def evaluate_gpa_ledger_cohort(self, grd_exen_gpa_le_samples: List[float]) -> Dict[str, Any]:
        """Compute GpaLedger cohort dispersion and z-score outlier count."""
        if not grd_exen_gpa_le_samples:
            return {"entity": "GpaLedger", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        grd_exen_gpa_le_scaled = [round((v * self.GRD_GPA_LEDGER_FACTOR) + 4.0, 4) for v in grd_exen_gpa_le_samples]
        grd_exen_gpa_le_n = len(grd_exen_gpa_le_scaled)
        grd_exen_gpa_le_mean = sum(grd_exen_gpa_le_scaled) / float(grd_exen_gpa_le_n)
        grd_exen_gpa_le_var = sum((x - grd_exen_gpa_le_mean) ** 2 for x in grd_exen_gpa_le_scaled) / float(grd_exen_gpa_le_n)
        grd_exen_gpa_le_std = math.sqrt(grd_exen_gpa_le_var) or 1e-6
        grd_exen_gpa_le_outliers = sum(1 for x in grd_exen_gpa_le_scaled if abs(x - grd_exen_gpa_le_mean) > 2.0 * grd_exen_gpa_le_std)
        return {
            "entity": "GpaLedger",
            "metric": "gpa_points",
            "count": grd_exen_gpa_le_n,
            "mean": round(grd_exen_gpa_le_mean, 4),
            "std_dev": round(grd_exen_gpa_le_std, 4),
            "outliers": grd_exen_gpa_le_outliers,
        }

    def filter_gpa_ledger_above_exen(self, min_gpa_points: float = 20.0) -> List[GradingExportEngineGpaLedgerRecord]:
        """Return GpaLedger records in export_engine where gpa_points_exen >= threshold."""
        return [r for r in self._grd_exen_gpa_le_registry.values() if r.gpa_points_exen >= min_gpa_points]

    def export_gpa_ledger_snapshot_exen(self) -> str:
        """Serialize GpaLedger export_engine registry state as JSON snapshot."""
        grd_exen_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_exen_stage,
                "gpa_points": r.gpa_points_exen,
                "score": r.compute_gpa_ledger_score_exen(),
            }
            for r in self._grd_exen_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "export_engine", "entity": "GpaLedger", "rows": grd_exen_gpa_le_rows}, indent=2)

@dataclass
class GradingExportEngineGradeAppealRecord:
    """Multi-Format Export Engine record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_exen_stage: str = "FINALIZED"
    z_score_exen: float = 24.1
    grd_exen_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "exen", "grade_appeal"])
    grd_exen_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_exen(self, weight: float = 1.01) -> float:
        """Evaluate exen weighted z_score score for GradeAppeal."""
        grd_exen_grade__raw = (self.z_score_exen * weight) + 0.1
        grd_exen_grade__clamped = max(24.0, min(127.0, grd_exen_grade__raw))
        return round(grd_exen_grade__clamped, 4)

    def validate_grade_appeal_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal export_engine invariants and z_score bounds [24.0, 127.0]."""
        grd_exen_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_exen_grade__issues.append("GRD-exen-04: missing grade_appeal_id")
        if self.z_score_exen < 24.0 or self.z_score_exen > 127.0:
            grd_exen_grade__issues.append(f"GRD-exen-04: z_score={self.z_score_exen} outside [24.0, 127.0]")
        if self.grading_exen_stage not in GRD_EXPORT_ENGINE_STATES:
            grd_exen_grade__issues.append(f"GRD-exen-04: invalid stage {self.grading_exen_stage}")
        return len(grd_exen_grade__issues) == 0, grd_exen_grade__issues


class GradingExportEngineGradeAppealProcessor:
    """Multi-Format Export Engine processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 127
    GRD_GRADE_APPEAL_FACTOR = 1.01

    def __init__(self):
        self._grd_exen_grade__registry: Dict[str, GradingExportEngineGradeAppealRecord] = {}
        self._grd_exen_grade__audit: List[str] = []

    def upsert_grade_appeal_exen(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingExportEngineGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in export_engine."""
        grd_exen_grade__rec = GradingExportEngineGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_exen_stage=stage,
            z_score_exen=float(value),
        )
        self._grd_exen_grade__registry[rec_id] = grd_exen_grade__rec
        self._grd_exen_grade__audit.append(f"GRD:exen:GradeAppeal:{rec_id}={value:.2f}")
        return grd_exen_grade__rec

    def smooth_grade_appeal_series(self, grd_exen_grade__series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over GradeAppeal z_score time series."""
        if not grd_exen_grade__series:
            return {"entity": "GradeAppeal", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        grd_exen_grade__ema = grd_exen_grade__series[0] * self.GRD_GRADE_APPEAL_FACTOR
        grd_exen_grade__prev = grd_exen_grade__ema
        for grd_exen_grade__pt in grd_exen_grade__series[1:]:
            grd_exen_grade__prev = grd_exen_grade__ema
            grd_exen_grade__adj = (grd_exen_grade__pt * self.GRD_GRADE_APPEAL_FACTOR) + 0.1
            grd_exen_grade__ema = (alpha * grd_exen_grade__adj) + ((1.0 - alpha) * grd_exen_grade__ema)
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "ema": round(grd_exen_grade__ema, 4),
            "slope": round(grd_exen_grade__ema - grd_exen_grade__prev, 4),
        }

    def filter_grade_appeal_above_exen(self, min_z_score: float = 34.5) -> List[GradingExportEngineGradeAppealRecord]:
        """Return GradeAppeal records in export_engine where z_score_exen >= threshold."""
        return [r for r in self._grd_exen_grade__registry.values() if r.z_score_exen >= min_z_score]

    def export_grade_appeal_snapshot_exen(self) -> str:
        """Serialize GradeAppeal export_engine registry state as JSON snapshot."""
        grd_exen_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_exen_stage,
                "z_score": r.z_score_exen,
                "score": r.compute_grade_appeal_score_exen(),
            }
            for r in self._grd_exen_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "export_engine", "entity": "GradeAppeal", "rows": grd_exen_grade__rows}, indent=2)

@dataclass
class GradingExportEngineScaleBoundaryRecord:
    """Multi-Format Export Engine record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_exen_stage: str = "COMPUTED"
    weighted_pct_exen: float = 10.9
    grd_exen_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "exen", "scale_boundary"])
    grd_exen_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_exen(self, weight: float = 1.18) -> float:
        """Evaluate exen weighted weighted_pct score for ScaleBoundary."""
        grd_exen_scale__raw = (self.weighted_pct_exen * weight) + 0.9
        grd_exen_scale__clamped = max(10.0, min(156.0, grd_exen_scale__raw))
        return round(grd_exen_scale__clamped, 4)

    def validate_scale_boundary_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary export_engine invariants and weighted_pct bounds [10.0, 156.0]."""
        grd_exen_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_exen_scale__issues.append("GRD-exen-05: missing scale_boundary_id")
        if self.weighted_pct_exen < 10.0 or self.weighted_pct_exen > 156.0:
            grd_exen_scale__issues.append(f"GRD-exen-05: weighted_pct={self.weighted_pct_exen} outside [10.0, 156.0]")
        if self.grading_exen_stage not in GRD_EXPORT_ENGINE_STATES:
            grd_exen_scale__issues.append(f"GRD-exen-05: invalid stage {self.grading_exen_stage}")
        return len(grd_exen_scale__issues) == 0, grd_exen_scale__issues


class GradingExportEngineScaleBoundaryProcessor:
    """Multi-Format Export Engine processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 156
    GRD_SCALE_BOUNDARY_FACTOR = 1.18

    def __init__(self):
        self._grd_exen_scale__registry: Dict[str, GradingExportEngineScaleBoundaryRecord] = {}
        self._grd_exen_scale__audit: List[str] = []

    def upsert_scale_boundary_exen(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingExportEngineScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in export_engine."""
        grd_exen_scale__rec = GradingExportEngineScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_exen_stage=stage,
            weighted_pct_exen=float(value),
        )
        self._grd_exen_scale__registry[rec_id] = grd_exen_scale__rec
        self._grd_exen_scale__audit.append(f"GRD:exen:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_exen_scale__rec

    def quantiles_scale_boundary_band(self, grd_exen_scale__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScaleBoundary weighted_pct."""
        if not grd_exen_scale__values:
            return {"entity": "ScaleBoundary", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_exen_scale__sorted = sorted(round(v * self.GRD_SCALE_BOUNDARY_FACTOR + 0.9, 4) for v in grd_exen_scale__values)
        grd_exen_scale__k = len(grd_exen_scale__sorted) - 1
        grd_exen_scale__p25 = grd_exen_scale__sorted[int(0.25 * grd_exen_scale__k)]
        grd_exen_scale__p50 = grd_exen_scale__sorted[int(0.50 * grd_exen_scale__k)]
        grd_exen_scale__p90 = grd_exen_scale__sorted[int(0.90 * grd_exen_scale__k)]
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "p25": grd_exen_scale__p25,
            "p50": grd_exen_scale__p50,
            "p90": grd_exen_scale__p90,
        }

    def filter_scale_boundary_above_exen(self, min_weighted_pct: float = 24.0) -> List[GradingExportEngineScaleBoundaryRecord]:
        """Return ScaleBoundary records in export_engine where weighted_pct_exen >= threshold."""
        return [r for r in self._grd_exen_scale__registry.values() if r.weighted_pct_exen >= min_weighted_pct]

    def export_scale_boundary_snapshot_exen(self) -> str:
        """Serialize ScaleBoundary export_engine registry state as JSON snapshot."""
        grd_exen_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_exen_stage,
                "weighted_pct": r.weighted_pct_exen,
                "score": r.compute_scale_boundary_score_exen(),
            }
            for r in self._grd_exen_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "export_engine", "entity": "ScaleBoundary", "rows": grd_exen_scale__rows}, indent=2)

@dataclass
class GradingExportEngineFinalTranscriptRecord:
    """Multi-Format Export Engine record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_exen_stage: str = "CURVED"
    curve_shift_exen: float = 22.7
    grd_exen_final__tags: List[str] = field(default_factory=lambda: ["GRD", "exen", "final_transcript"])
    grd_exen_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_exen(self, weight: float = 1.35) -> float:
        """Evaluate exen weighted curve_shift score for FinalTranscript."""
        grd_exen_final__raw = (self.curve_shift_exen * weight) + 1.7
        grd_exen_final__clamped = max(21.0, min(185.0, grd_exen_final__raw))
        return round(grd_exen_final__clamped, 4)

    def validate_final_transcript_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript export_engine invariants and curve_shift bounds [21.0, 185.0]."""
        grd_exen_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_exen_final__issues.append("GRD-exen-06: missing final_transcript_id")
        if self.curve_shift_exen < 21.0 or self.curve_shift_exen > 185.0:
            grd_exen_final__issues.append(f"GRD-exen-06: curve_shift={self.curve_shift_exen} outside [21.0, 185.0]")
        if self.grading_exen_stage not in GRD_EXPORT_ENGINE_STATES:
            grd_exen_final__issues.append(f"GRD-exen-06: invalid stage {self.grading_exen_stage}")
        return len(grd_exen_final__issues) == 0, grd_exen_final__issues


class GradingExportEngineFinalTranscriptProcessor:
    """Multi-Format Export Engine processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 185
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.35

    def __init__(self):
        self._grd_exen_final__registry: Dict[str, GradingExportEngineFinalTranscriptRecord] = {}
        self._grd_exen_final__audit: List[str] = []

    def upsert_final_transcript_exen(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingExportEngineFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in export_engine."""
        grd_exen_final__rec = GradingExportEngineFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_exen_stage=stage,
            curve_shift_exen=float(value),
        )
        self._grd_exen_final__registry[rec_id] = grd_exen_final__rec
        self._grd_exen_final__audit.append(f"GRD:exen:FinalTranscript:{rec_id}={value:.2f}")
        return grd_exen_final__rec

    def audit_final_transcript_drift(self, grd_exen_final__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FinalTranscript threshold drift and integrity digest."""
        grd_exen_final__breaches = [x for x in grd_exen_final__obs if x < 21.0 or x > 185.0]
        grd_exen_final__digest_src = f"GRD:exen:FinalTranscript:{len(grd_exen_final__obs)}:{len(grd_exen_final__breaches)}"
        grd_exen_final__digest = hashlib.sha256(grd_exen_final__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_exen_final__ratio = round(len(grd_exen_final__breaches) / float(len(grd_exen_final__obs)), 4) if grd_exen_final__obs else 0.0
        return {
            "entity": "FinalTranscript",
            "total": len(grd_exen_final__obs),
            "breaches": len(grd_exen_final__breaches),
            "breach_ratio": grd_exen_final__ratio,
            "digest": grd_exen_final__digest,
        }

    def filter_final_transcript_above_exen(self, min_curve_shift: float = 38.5) -> List[GradingExportEngineFinalTranscriptRecord]:
        """Return FinalTranscript records in export_engine where curve_shift_exen >= threshold."""
        return [r for r in self._grd_exen_final__registry.values() if r.curve_shift_exen >= min_curve_shift]

    def export_final_transcript_snapshot_exen(self) -> str:
        """Serialize FinalTranscript export_engine registry state as JSON snapshot."""
        grd_exen_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_exen_stage,
                "curve_shift": r.curve_shift_exen,
                "score": r.compute_final_transcript_score_exen(),
            }
            for r in self._grd_exen_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "export_engine", "entity": "FinalTranscript", "rows": grd_exen_final__rows}, indent=2)
