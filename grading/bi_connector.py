"""Enterprise LMS Grading: Business Intelligence Data Connector.

Domain Code: GRD | Module: grading.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_BI_CONNECTOR_VERSION = "2.6.5"
GRD_BI_CONNECTOR_SEED = 325
GRD_BI_CONNECTOR_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_BI_CONNECTOR_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingBiConnectorDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.5
    curve_shift: float = 2.25
    gpa_points: float = 65.0
    z_score: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_bi_connector_325"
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

class GradingBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Grading (GRD)."""

    def __init__(self, capacity: int = 425):
        self.capacity = capacity
        self._grading_bi_connector_items: Dict[str, GradingBiConnectorDescriptor] = {}
        self._grading_bi_connector_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingBiConnectorDescriptor) -> GradingBiConnectorDescriptor:
        """Register WeightBucket descriptor inside Grading bi_connector."""
        uid = item.grading_uid
        self._grading_bi_connector_items[uid] = item
        self._grading_bi_connector_events.append(f"GRD:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_bi_connector_items.values())
        if not items:
            return {"domain": "grading", "archetype": "bi_connector", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "bi_connector",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingBiConnectorWeightBucketRecord:
    """Business Intelligence Data Connector record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_bico_stage: str = "COMPUTED"
    weighted_pct_bico: float = 4.5
    grd_bico_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "bico", "weight_bucket"])
    grd_bico_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_bico(self, weight: float = 1.7) -> float:
        """Evaluate bico weighted weighted_pct score for WeightBucket."""
        grd_bico_weight_raw = (self.weighted_pct_bico * weight) + 3.5
        grd_bico_weight_clamped = max(1.0, min(75.0, grd_bico_weight_raw))
        return round(grd_bico_weight_clamped, 4)

    def validate_weight_bucket_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket bi_connector invariants and weighted_pct bounds [1.0, 75.0]."""
        grd_bico_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_bico_weight_issues.append("GRD-bico-01: missing weight_bucket_id")
        if self.weighted_pct_bico < 1.0 or self.weighted_pct_bico > 75.0:
            grd_bico_weight_issues.append(f"GRD-bico-01: weighted_pct={self.weighted_pct_bico} outside [1.0, 75.0]")
        if self.grading_bico_stage not in GRD_BI_CONNECTOR_STATES:
            grd_bico_weight_issues.append(f"GRD-bico-01: invalid stage {self.grading_bico_stage}")
        return len(grd_bico_weight_issues) == 0, grd_bico_weight_issues


class GradingBiConnectorWeightBucketProcessor:
    """Business Intelligence Data Connector processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 75
    GRD_WEIGHT_BUCKET_FACTOR = 1.7

    def __init__(self):
        self._grd_bico_weight_registry: Dict[str, GradingBiConnectorWeightBucketRecord] = {}
        self._grd_bico_weight_audit: List[str] = []

    def upsert_weight_bucket_bico(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingBiConnectorWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in bi_connector."""
        grd_bico_weight_rec = GradingBiConnectorWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_bico_stage=stage,
            weighted_pct_bico=float(value),
        )
        self._grd_bico_weight_registry[rec_id] = grd_bico_weight_rec
        self._grd_bico_weight_audit.append(f"GRD:bico:WeightBucket:{rec_id}={value:.2f}")
        return grd_bico_weight_rec

    def audit_weight_bucket_drift(self, grd_bico_weight_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WeightBucket threshold drift and integrity digest."""
        grd_bico_weight_breaches = [x for x in grd_bico_weight_obs if x < 1.0 or x > 75.0]
        grd_bico_weight_digest_src = f"GRD:bico:WeightBucket:{len(grd_bico_weight_obs)}:{len(grd_bico_weight_breaches)}"
        grd_bico_weight_digest = hashlib.sha256(grd_bico_weight_digest_src.encode("utf-8")).hexdigest()[:16]
        grd_bico_weight_ratio = round(len(grd_bico_weight_breaches) / float(len(grd_bico_weight_obs)), 4) if grd_bico_weight_obs else 0.0
        return {
            "entity": "WeightBucket",
            "total": len(grd_bico_weight_obs),
            "breaches": len(grd_bico_weight_breaches),
            "breach_ratio": grd_bico_weight_ratio,
            "digest": grd_bico_weight_digest,
        }

    def filter_weight_bucket_above_bico(self, min_weighted_pct: float = 1.0) -> List[GradingBiConnectorWeightBucketRecord]:
        """Return WeightBucket records in bi_connector where weighted_pct_bico >= threshold."""
        return [r for r in self._grd_bico_weight_registry.values() if r.weighted_pct_bico >= min_weighted_pct]

    def export_weight_bucket_snapshot_bico(self) -> str:
        """Serialize WeightBucket bi_connector registry state as JSON snapshot."""
        grd_bico_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_bico_stage,
                "weighted_pct": r.weighted_pct_bico,
                "score": r.compute_weight_bucket_score_bico(),
            }
            for r in self._grd_bico_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "bi_connector", "entity": "WeightBucket", "rows": grd_bico_weight_rows}, indent=2)

@dataclass
class GradingBiConnectorCurveProfileRecord:
    """Business Intelligence Data Connector record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_bico_stage: str = "CURVED"
    curve_shift_bico: float = 15.1
    grd_bico_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "bico", "curve_profile"])
    grd_bico_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_bico(self, weight: float = 1.02) -> float:
        """Evaluate bico weighted curve_shift score for CurveProfile."""
        grd_bico_curve__raw = (self.curve_shift_bico * weight) + 3.1
        grd_bico_curve__clamped = max(12.0, min(104.0, grd_bico_curve__raw))
        return round(grd_bico_curve__clamped, 4)

    def validate_curve_profile_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile bi_connector invariants and curve_shift bounds [12.0, 104.0]."""
        grd_bico_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_bico_curve__issues.append("GRD-bico-02: missing curve_profile_id")
        if self.curve_shift_bico < 12.0 or self.curve_shift_bico > 104.0:
            grd_bico_curve__issues.append(f"GRD-bico-02: curve_shift={self.curve_shift_bico} outside [12.0, 104.0]")
        if self.grading_bico_stage not in GRD_BI_CONNECTOR_STATES:
            grd_bico_curve__issues.append(f"GRD-bico-02: invalid stage {self.grading_bico_stage}")
        return len(grd_bico_curve__issues) == 0, grd_bico_curve__issues


class GradingBiConnectorCurveProfileProcessor:
    """Business Intelligence Data Connector processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 104
    GRD_CURVE_PROFILE_FACTOR = 1.02

    def __init__(self):
        self._grd_bico_curve__registry: Dict[str, GradingBiConnectorCurveProfileRecord] = {}
        self._grd_bico_curve__audit: List[str] = []

    def upsert_curve_profile_bico(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingBiConnectorCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in bi_connector."""
        grd_bico_curve__rec = GradingBiConnectorCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_bico_stage=stage,
            curve_shift_bico=float(value),
        )
        self._grd_bico_curve__registry[rec_id] = grd_bico_curve__rec
        self._grd_bico_curve__audit.append(f"GRD:bico:CurveProfile:{rec_id}={value:.2f}")
        return grd_bico_curve__rec

    def entropy_curve_profile_buckets(self, grd_bico_curve__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CurveProfile."""
        if not grd_bico_curve__points:
            return {"entity": "CurveProfile", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        grd_bico_curve__lo, grd_bico_curve__hi = min(grd_bico_curve__points), max(grd_bico_curve__points)
        grd_bico_curve__span = (grd_bico_curve__hi - grd_bico_curve__lo) or 1.0
        grd_bico_curve__hist = [0] * bins
        for grd_bico_curve__p in grd_bico_curve__points:
            grd_bico_curve__bi = min(bins - 1, int(((grd_bico_curve__p - grd_bico_curve__lo) / grd_bico_curve__span) * bins))
            grd_bico_curve__hist[grd_bico_curve__bi] += 1
        grd_bico_curve__tot = float(len(grd_bico_curve__points))
        grd_bico_curve__ent = -sum((c / grd_bico_curve__tot) * math.log2(c / grd_bico_curve__tot) for c in grd_bico_curve__hist if c > 0)
        return {
            "entity": "CurveProfile",
            "bins": grd_bico_curve__hist,
            "entropy": round(grd_bico_curve__ent, 4),
        }

    def filter_curve_profile_above_bico(self, min_curve_shift: float = 15.5) -> List[GradingBiConnectorCurveProfileRecord]:
        """Return CurveProfile records in bi_connector where curve_shift_bico >= threshold."""
        return [r for r in self._grd_bico_curve__registry.values() if r.curve_shift_bico >= min_curve_shift]

    def export_curve_profile_snapshot_bico(self) -> str:
        """Serialize CurveProfile bi_connector registry state as JSON snapshot."""
        grd_bico_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_bico_stage,
                "curve_shift": r.curve_shift_bico,
                "score": r.compute_curve_profile_score_bico(),
            }
            for r in self._grd_bico_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "bi_connector", "entity": "CurveProfile", "rows": grd_bico_curve__rows}, indent=2)

@dataclass
class GradingBiConnectorGpaLedgerRecord:
    """Business Intelligence Data Connector record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_bico_stage: str = "APPEALED"
    gpa_points_bico: float = 25.7
    grd_bico_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "bico", "gpa_ledger"])
    grd_bico_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_bico(self, weight: float = 1.19) -> float:
        """Evaluate bico weighted gpa_points score for GpaLedger."""
        grd_bico_gpa_le_raw = (self.gpa_points_bico * weight) + 2.7
        grd_bico_gpa_le_clamped = max(23.0, min(133.0, grd_bico_gpa_le_raw))
        return round(grd_bico_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger bi_connector invariants and gpa_points bounds [23.0, 133.0]."""
        grd_bico_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_bico_gpa_le_issues.append("GRD-bico-03: missing gpa_ledger_id")
        if self.gpa_points_bico < 23.0 or self.gpa_points_bico > 133.0:
            grd_bico_gpa_le_issues.append(f"GRD-bico-03: gpa_points={self.gpa_points_bico} outside [23.0, 133.0]")
        if self.grading_bico_stage not in GRD_BI_CONNECTOR_STATES:
            grd_bico_gpa_le_issues.append(f"GRD-bico-03: invalid stage {self.grading_bico_stage}")
        return len(grd_bico_gpa_le_issues) == 0, grd_bico_gpa_le_issues


class GradingBiConnectorGpaLedgerProcessor:
    """Business Intelligence Data Connector processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 133
    GRD_GPA_LEDGER_FACTOR = 1.19

    def __init__(self):
        self._grd_bico_gpa_le_registry: Dict[str, GradingBiConnectorGpaLedgerRecord] = {}
        self._grd_bico_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_bico(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingBiConnectorGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in bi_connector."""
        grd_bico_gpa_le_rec = GradingBiConnectorGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_bico_stage=stage,
            gpa_points_bico=float(value),
        )
        self._grd_bico_gpa_le_registry[rec_id] = grd_bico_gpa_le_rec
        self._grd_bico_gpa_le_audit.append(f"GRD:bico:GpaLedger:{rec_id}={value:.2f}")
        return grd_bico_gpa_le_rec

    def evaluate_gpa_ledger_cohort(self, grd_bico_gpa_le_samples: List[float]) -> Dict[str, Any]:
        """Compute GpaLedger cohort dispersion and z-score outlier count."""
        if not grd_bico_gpa_le_samples:
            return {"entity": "GpaLedger", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        grd_bico_gpa_le_scaled = [round((v * self.GRD_GPA_LEDGER_FACTOR) + 2.7, 4) for v in grd_bico_gpa_le_samples]
        grd_bico_gpa_le_n = len(grd_bico_gpa_le_scaled)
        grd_bico_gpa_le_mean = sum(grd_bico_gpa_le_scaled) / float(grd_bico_gpa_le_n)
        grd_bico_gpa_le_var = sum((x - grd_bico_gpa_le_mean) ** 2 for x in grd_bico_gpa_le_scaled) / float(grd_bico_gpa_le_n)
        grd_bico_gpa_le_std = math.sqrt(grd_bico_gpa_le_var) or 1e-6
        grd_bico_gpa_le_outliers = sum(1 for x in grd_bico_gpa_le_scaled if abs(x - grd_bico_gpa_le_mean) > 2.0 * grd_bico_gpa_le_std)
        return {
            "entity": "GpaLedger",
            "metric": "gpa_points",
            "count": grd_bico_gpa_le_n,
            "mean": round(grd_bico_gpa_le_mean, 4),
            "std_dev": round(grd_bico_gpa_le_std, 4),
            "outliers": grd_bico_gpa_le_outliers,
        }

    def filter_gpa_ledger_above_bico(self, min_gpa_points: float = 30.0) -> List[GradingBiConnectorGpaLedgerRecord]:
        """Return GpaLedger records in bi_connector where gpa_points_bico >= threshold."""
        return [r for r in self._grd_bico_gpa_le_registry.values() if r.gpa_points_bico >= min_gpa_points]

    def export_gpa_ledger_snapshot_bico(self) -> str:
        """Serialize GpaLedger bi_connector registry state as JSON snapshot."""
        grd_bico_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_bico_stage,
                "gpa_points": r.gpa_points_bico,
                "score": r.compute_gpa_ledger_score_bico(),
            }
            for r in self._grd_bico_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "bi_connector", "entity": "GpaLedger", "rows": grd_bico_gpa_le_rows}, indent=2)

@dataclass
class GradingBiConnectorGradeAppealRecord:
    """Business Intelligence Data Connector record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_bico_stage: str = "FINALIZED"
    z_score_bico: float = 11.3
    grd_bico_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "bico", "grade_appeal"])
    grd_bico_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_bico(self, weight: float = 1.36) -> float:
        """Evaluate bico weighted z_score score for GradeAppeal."""
        grd_bico_grade__raw = (self.z_score_bico * weight) + 2.3
        grd_bico_grade__clamped = max(9.0, min(162.0, grd_bico_grade__raw))
        return round(grd_bico_grade__clamped, 4)

    def validate_grade_appeal_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal bi_connector invariants and z_score bounds [9.0, 162.0]."""
        grd_bico_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_bico_grade__issues.append("GRD-bico-04: missing grade_appeal_id")
        if self.z_score_bico < 9.0 or self.z_score_bico > 162.0:
            grd_bico_grade__issues.append(f"GRD-bico-04: z_score={self.z_score_bico} outside [9.0, 162.0]")
        if self.grading_bico_stage not in GRD_BI_CONNECTOR_STATES:
            grd_bico_grade__issues.append(f"GRD-bico-04: invalid stage {self.grading_bico_stage}")
        return len(grd_bico_grade__issues) == 0, grd_bico_grade__issues


class GradingBiConnectorGradeAppealProcessor:
    """Business Intelligence Data Connector processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 162
    GRD_GRADE_APPEAL_FACTOR = 1.36

    def __init__(self):
        self._grd_bico_grade__registry: Dict[str, GradingBiConnectorGradeAppealRecord] = {}
        self._grd_bico_grade__audit: List[str] = []

    def upsert_grade_appeal_bico(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingBiConnectorGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in bi_connector."""
        grd_bico_grade__rec = GradingBiConnectorGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_bico_stage=stage,
            z_score_bico=float(value),
        )
        self._grd_bico_grade__registry[rec_id] = grd_bico_grade__rec
        self._grd_bico_grade__audit.append(f"GRD:bico:GradeAppeal:{rec_id}={value:.2f}")
        return grd_bico_grade__rec

    def smooth_grade_appeal_series(self, grd_bico_grade__series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over GradeAppeal z_score time series."""
        if not grd_bico_grade__series:
            return {"entity": "GradeAppeal", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        grd_bico_grade__ema = grd_bico_grade__series[0] * self.GRD_GRADE_APPEAL_FACTOR
        grd_bico_grade__prev = grd_bico_grade__ema
        for grd_bico_grade__pt in grd_bico_grade__series[1:]:
            grd_bico_grade__prev = grd_bico_grade__ema
            grd_bico_grade__adj = (grd_bico_grade__pt * self.GRD_GRADE_APPEAL_FACTOR) + 2.3
            grd_bico_grade__ema = (alpha * grd_bico_grade__adj) + ((1.0 - alpha) * grd_bico_grade__ema)
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "ema": round(grd_bico_grade__ema, 4),
            "slope": round(grd_bico_grade__ema - grd_bico_grade__prev, 4),
        }

    def filter_grade_appeal_above_bico(self, min_z_score: float = 19.5) -> List[GradingBiConnectorGradeAppealRecord]:
        """Return GradeAppeal records in bi_connector where z_score_bico >= threshold."""
        return [r for r in self._grd_bico_grade__registry.values() if r.z_score_bico >= min_z_score]

    def export_grade_appeal_snapshot_bico(self) -> str:
        """Serialize GradeAppeal bi_connector registry state as JSON snapshot."""
        grd_bico_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_bico_stage,
                "z_score": r.z_score_bico,
                "score": r.compute_grade_appeal_score_bico(),
            }
            for r in self._grd_bico_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "bi_connector", "entity": "GradeAppeal", "rows": grd_bico_grade__rows}, indent=2)

@dataclass
class GradingBiConnectorScaleBoundaryRecord:
    """Business Intelligence Data Connector record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_bico_stage: str = "COMPUTED"
    weighted_pct_bico: float = 21.9
    grd_bico_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "bico", "scale_boundary"])
    grd_bico_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_bico(self, weight: float = 1.53) -> float:
        """Evaluate bico weighted weighted_pct score for ScaleBoundary."""
        grd_bico_scale__raw = (self.weighted_pct_bico * weight) + 1.9
        grd_bico_scale__clamped = max(20.0, min(191.0, grd_bico_scale__raw))
        return round(grd_bico_scale__clamped, 4)

    def validate_scale_boundary_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary bi_connector invariants and weighted_pct bounds [20.0, 191.0]."""
        grd_bico_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_bico_scale__issues.append("GRD-bico-05: missing scale_boundary_id")
        if self.weighted_pct_bico < 20.0 or self.weighted_pct_bico > 191.0:
            grd_bico_scale__issues.append(f"GRD-bico-05: weighted_pct={self.weighted_pct_bico} outside [20.0, 191.0]")
        if self.grading_bico_stage not in GRD_BI_CONNECTOR_STATES:
            grd_bico_scale__issues.append(f"GRD-bico-05: invalid stage {self.grading_bico_stage}")
        return len(grd_bico_scale__issues) == 0, grd_bico_scale__issues


class GradingBiConnectorScaleBoundaryProcessor:
    """Business Intelligence Data Connector processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 191
    GRD_SCALE_BOUNDARY_FACTOR = 1.53

    def __init__(self):
        self._grd_bico_scale__registry: Dict[str, GradingBiConnectorScaleBoundaryRecord] = {}
        self._grd_bico_scale__audit: List[str] = []

    def upsert_scale_boundary_bico(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingBiConnectorScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in bi_connector."""
        grd_bico_scale__rec = GradingBiConnectorScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_bico_stage=stage,
            weighted_pct_bico=float(value),
        )
        self._grd_bico_scale__registry[rec_id] = grd_bico_scale__rec
        self._grd_bico_scale__audit.append(f"GRD:bico:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_bico_scale__rec

    def quantiles_scale_boundary_band(self, grd_bico_scale__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScaleBoundary weighted_pct."""
        if not grd_bico_scale__values:
            return {"entity": "ScaleBoundary", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_bico_scale__sorted = sorted(round(v * self.GRD_SCALE_BOUNDARY_FACTOR + 1.9, 4) for v in grd_bico_scale__values)
        grd_bico_scale__k = len(grd_bico_scale__sorted) - 1
        grd_bico_scale__p25 = grd_bico_scale__sorted[int(0.25 * grd_bico_scale__k)]
        grd_bico_scale__p50 = grd_bico_scale__sorted[int(0.50 * grd_bico_scale__k)]
        grd_bico_scale__p90 = grd_bico_scale__sorted[int(0.90 * grd_bico_scale__k)]
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "p25": grd_bico_scale__p25,
            "p50": grd_bico_scale__p50,
            "p90": grd_bico_scale__p90,
        }

    def filter_scale_boundary_above_bico(self, min_weighted_pct: float = 34.0) -> List[GradingBiConnectorScaleBoundaryRecord]:
        """Return ScaleBoundary records in bi_connector where weighted_pct_bico >= threshold."""
        return [r for r in self._grd_bico_scale__registry.values() if r.weighted_pct_bico >= min_weighted_pct]

    def export_scale_boundary_snapshot_bico(self) -> str:
        """Serialize ScaleBoundary bi_connector registry state as JSON snapshot."""
        grd_bico_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_bico_stage,
                "weighted_pct": r.weighted_pct_bico,
                "score": r.compute_scale_boundary_score_bico(),
            }
            for r in self._grd_bico_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "bi_connector", "entity": "ScaleBoundary", "rows": grd_bico_scale__rows}, indent=2)

@dataclass
class GradingBiConnectorFinalTranscriptRecord:
    """Business Intelligence Data Connector record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_bico_stage: str = "CURVED"
    curve_shift_bico: float = 7.5
    grd_bico_final__tags: List[str] = field(default_factory=lambda: ["GRD", "bico", "final_transcript"])
    grd_bico_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_bico(self, weight: float = 1.7) -> float:
        """Evaluate bico weighted curve_shift score for FinalTranscript."""
        grd_bico_final__raw = (self.curve_shift_bico * weight) + 1.5
        grd_bico_final__clamped = max(6.0, min(70.0, grd_bico_final__raw))
        return round(grd_bico_final__clamped, 4)

    def validate_final_transcript_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript bi_connector invariants and curve_shift bounds [6.0, 70.0]."""
        grd_bico_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_bico_final__issues.append("GRD-bico-06: missing final_transcript_id")
        if self.curve_shift_bico < 6.0 or self.curve_shift_bico > 70.0:
            grd_bico_final__issues.append(f"GRD-bico-06: curve_shift={self.curve_shift_bico} outside [6.0, 70.0]")
        if self.grading_bico_stage not in GRD_BI_CONNECTOR_STATES:
            grd_bico_final__issues.append(f"GRD-bico-06: invalid stage {self.grading_bico_stage}")
        return len(grd_bico_final__issues) == 0, grd_bico_final__issues


class GradingBiConnectorFinalTranscriptProcessor:
    """Business Intelligence Data Connector processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 70
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.7

    def __init__(self):
        self._grd_bico_final__registry: Dict[str, GradingBiConnectorFinalTranscriptRecord] = {}
        self._grd_bico_final__audit: List[str] = []

    def upsert_final_transcript_bico(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingBiConnectorFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in bi_connector."""
        grd_bico_final__rec = GradingBiConnectorFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_bico_stage=stage,
            curve_shift_bico=float(value),
        )
        self._grd_bico_final__registry[rec_id] = grd_bico_final__rec
        self._grd_bico_final__audit.append(f"GRD:bico:FinalTranscript:{rec_id}={value:.2f}")
        return grd_bico_final__rec

    def audit_final_transcript_drift(self, grd_bico_final__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FinalTranscript threshold drift and integrity digest."""
        grd_bico_final__breaches = [x for x in grd_bico_final__obs if x < 6.0 or x > 70.0]
        grd_bico_final__digest_src = f"GRD:bico:FinalTranscript:{len(grd_bico_final__obs)}:{len(grd_bico_final__breaches)}"
        grd_bico_final__digest = hashlib.sha256(grd_bico_final__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_bico_final__ratio = round(len(grd_bico_final__breaches) / float(len(grd_bico_final__obs)), 4) if grd_bico_final__obs else 0.0
        return {
            "entity": "FinalTranscript",
            "total": len(grd_bico_final__obs),
            "breaches": len(grd_bico_final__breaches),
            "breach_ratio": grd_bico_final__ratio,
            "digest": grd_bico_final__digest,
        }

    def filter_final_transcript_above_bico(self, min_curve_shift: float = 23.5) -> List[GradingBiConnectorFinalTranscriptRecord]:
        """Return FinalTranscript records in bi_connector where curve_shift_bico >= threshold."""
        return [r for r in self._grd_bico_final__registry.values() if r.curve_shift_bico >= min_curve_shift]

    def export_final_transcript_snapshot_bico(self) -> str:
        """Serialize FinalTranscript bi_connector registry state as JSON snapshot."""
        grd_bico_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_bico_stage,
                "curve_shift": r.curve_shift_bico,
                "score": r.compute_final_transcript_score_bico(),
            }
            for r in self._grd_bico_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "bi_connector", "entity": "FinalTranscript", "rows": grd_bico_final__rows}, indent=2)
