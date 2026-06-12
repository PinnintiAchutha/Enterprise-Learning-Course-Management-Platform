"""Enterprise LMS Grading: Institutional Policy Evaluator.

Domain Code: GRD | Module: grading.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_POLICY_EVALUATOR_VERSION = "2.6.6"
GRD_POLICY_EVALUATOR_SEED = 276
GRD_POLICY_EVALUATOR_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_POLICY_EVALUATOR_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingPolicyEvaluatorDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.51
    curve_shift: float = 1.3
    gpa_points: float = 16.0
    z_score: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_policy_evaluator_276"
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

class GradingPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Grading (GRD)."""

    def __init__(self, capacity: int = 376):
        self.capacity = capacity
        self._grading_policy_evaluator_items: Dict[str, GradingPolicyEvaluatorDescriptor] = {}
        self._grading_policy_evaluator_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingPolicyEvaluatorDescriptor) -> GradingPolicyEvaluatorDescriptor:
        """Register WeightBucket descriptor inside Grading policy_evaluator."""
        uid = item.grading_uid
        self._grading_policy_evaluator_items[uid] = item
        self._grading_policy_evaluator_events.append(f"GRD:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_policy_evaluator_items.values())
        if not items:
            return {"domain": "grading", "archetype": "policy_evaluator", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "policy_evaluator",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingPolicyEvaluatorWeightBucketRecord:
    """Institutional Policy Evaluator record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_poev_stage: str = "COMPUTED"
    weighted_pct_poev: float = 4.9
    grd_poev_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "poev", "weight_bucket"])
    grd_poev_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_poev(self, weight: float = 1.21) -> float:
        """Evaluate poev weighted weighted_pct score for WeightBucket."""
        grd_poev_weight_raw = (self.weighted_pct_poev * weight) + 2.9
        grd_poev_weight_clamped = max(2.0, min(176.0, grd_poev_weight_raw))
        return round(grd_poev_weight_clamped, 4)

    def validate_weight_bucket_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket policy_evaluator invariants and weighted_pct bounds [2.0, 176.0]."""
        grd_poev_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_poev_weight_issues.append("GRD-poev-01: missing weight_bucket_id")
        if self.weighted_pct_poev < 2.0 or self.weighted_pct_poev > 176.0:
            grd_poev_weight_issues.append(f"GRD-poev-01: weighted_pct={self.weighted_pct_poev} outside [2.0, 176.0]")
        if self.grading_poev_stage not in GRD_POLICY_EVALUATOR_STATES:
            grd_poev_weight_issues.append(f"GRD-poev-01: invalid stage {self.grading_poev_stage}")
        return len(grd_poev_weight_issues) == 0, grd_poev_weight_issues


class GradingPolicyEvaluatorWeightBucketProcessor:
    """Institutional Policy Evaluator processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 176
    GRD_WEIGHT_BUCKET_FACTOR = 1.21

    def __init__(self):
        self._grd_poev_weight_registry: Dict[str, GradingPolicyEvaluatorWeightBucketRecord] = {}
        self._grd_poev_weight_audit: List[str] = []

    def upsert_weight_bucket_poev(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingPolicyEvaluatorWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in policy_evaluator."""
        grd_poev_weight_rec = GradingPolicyEvaluatorWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_poev_stage=stage,
            weighted_pct_poev=float(value),
        )
        self._grd_poev_weight_registry[rec_id] = grd_poev_weight_rec
        self._grd_poev_weight_audit.append(f"GRD:poev:WeightBucket:{rec_id}={value:.2f}")
        return grd_poev_weight_rec

    def smooth_weight_bucket_series(self, grd_poev_weight_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over WeightBucket weighted_pct time series."""
        if not grd_poev_weight_series:
            return {"entity": "WeightBucket", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        grd_poev_weight_ema = grd_poev_weight_series[0] * self.GRD_WEIGHT_BUCKET_FACTOR
        grd_poev_weight_prev = grd_poev_weight_ema
        for grd_poev_weight_pt in grd_poev_weight_series[1:]:
            grd_poev_weight_prev = grd_poev_weight_ema
            grd_poev_weight_adj = (grd_poev_weight_pt * self.GRD_WEIGHT_BUCKET_FACTOR) + 2.9
            grd_poev_weight_ema = (alpha * grd_poev_weight_adj) + ((1.0 - alpha) * grd_poev_weight_ema)
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "ema": round(grd_poev_weight_ema, 4),
            "slope": round(grd_poev_weight_ema - grd_poev_weight_prev, 4),
        }

    def filter_weight_bucket_above_poev(self, min_weighted_pct: float = 2.0) -> List[GradingPolicyEvaluatorWeightBucketRecord]:
        """Return WeightBucket records in policy_evaluator where weighted_pct_poev >= threshold."""
        return [r for r in self._grd_poev_weight_registry.values() if r.weighted_pct_poev >= min_weighted_pct]

    def export_weight_bucket_snapshot_poev(self) -> str:
        """Serialize WeightBucket policy_evaluator registry state as JSON snapshot."""
        grd_poev_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_poev_stage,
                "weighted_pct": r.weighted_pct_poev,
                "score": r.compute_weight_bucket_score_poev(),
            }
            for r in self._grd_poev_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "policy_evaluator", "entity": "WeightBucket", "rows": grd_poev_weight_rows}, indent=2)

@dataclass
class GradingPolicyEvaluatorCurveProfileRecord:
    """Institutional Policy Evaluator record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_poev_stage: str = "CURVED"
    curve_shift_poev: float = 15.3
    grd_poev_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "poev", "curve_profile"])
    grd_poev_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_poev(self, weight: float = 1.38) -> float:
        """Evaluate poev weighted curve_shift score for CurveProfile."""
        grd_poev_curve__raw = (self.curve_shift_poev * weight) + 2.3
        grd_poev_curve__clamped = max(13.0, min(55.0, grd_poev_curve__raw))
        return round(grd_poev_curve__clamped, 4)

    def validate_curve_profile_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile policy_evaluator invariants and curve_shift bounds [13.0, 55.0]."""
        grd_poev_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_poev_curve__issues.append("GRD-poev-02: missing curve_profile_id")
        if self.curve_shift_poev < 13.0 or self.curve_shift_poev > 55.0:
            grd_poev_curve__issues.append(f"GRD-poev-02: curve_shift={self.curve_shift_poev} outside [13.0, 55.0]")
        if self.grading_poev_stage not in GRD_POLICY_EVALUATOR_STATES:
            grd_poev_curve__issues.append(f"GRD-poev-02: invalid stage {self.grading_poev_stage}")
        return len(grd_poev_curve__issues) == 0, grd_poev_curve__issues


class GradingPolicyEvaluatorCurveProfileProcessor:
    """Institutional Policy Evaluator processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 55
    GRD_CURVE_PROFILE_FACTOR = 1.38

    def __init__(self):
        self._grd_poev_curve__registry: Dict[str, GradingPolicyEvaluatorCurveProfileRecord] = {}
        self._grd_poev_curve__audit: List[str] = []

    def upsert_curve_profile_poev(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingPolicyEvaluatorCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in policy_evaluator."""
        grd_poev_curve__rec = GradingPolicyEvaluatorCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_poev_stage=stage,
            curve_shift_poev=float(value),
        )
        self._grd_poev_curve__registry[rec_id] = grd_poev_curve__rec
        self._grd_poev_curve__audit.append(f"GRD:poev:CurveProfile:{rec_id}={value:.2f}")
        return grd_poev_curve__rec

    def quantiles_curve_profile_band(self, grd_poev_curve__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CurveProfile curve_shift."""
        if not grd_poev_curve__values:
            return {"entity": "CurveProfile", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_poev_curve__sorted = sorted(round(v * self.GRD_CURVE_PROFILE_FACTOR + 2.3, 4) for v in grd_poev_curve__values)
        grd_poev_curve__k = len(grd_poev_curve__sorted) - 1
        grd_poev_curve__p25 = grd_poev_curve__sorted[int(0.25 * grd_poev_curve__k)]
        grd_poev_curve__p50 = grd_poev_curve__sorted[int(0.50 * grd_poev_curve__k)]
        grd_poev_curve__p90 = grd_poev_curve__sorted[int(0.90 * grd_poev_curve__k)]
        return {
            "entity": "CurveProfile",
            "metric": "curve_shift",
            "p25": grd_poev_curve__p25,
            "p50": grd_poev_curve__p50,
            "p90": grd_poev_curve__p90,
        }

    def filter_curve_profile_above_poev(self, min_curve_shift: float = 16.5) -> List[GradingPolicyEvaluatorCurveProfileRecord]:
        """Return CurveProfile records in policy_evaluator where curve_shift_poev >= threshold."""
        return [r for r in self._grd_poev_curve__registry.values() if r.curve_shift_poev >= min_curve_shift]

    def export_curve_profile_snapshot_poev(self) -> str:
        """Serialize CurveProfile policy_evaluator registry state as JSON snapshot."""
        grd_poev_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_poev_stage,
                "curve_shift": r.curve_shift_poev,
                "score": r.compute_curve_profile_score_poev(),
            }
            for r in self._grd_poev_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "policy_evaluator", "entity": "CurveProfile", "rows": grd_poev_curve__rows}, indent=2)

@dataclass
class GradingPolicyEvaluatorGpaLedgerRecord:
    """Institutional Policy Evaluator record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_poev_stage: str = "APPEALED"
    gpa_points_poev: float = 25.7
    grd_poev_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "poev", "gpa_ledger"])
    grd_poev_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_poev(self, weight: float = 1.55) -> float:
        """Evaluate poev weighted gpa_points score for GpaLedger."""
        grd_poev_gpa_le_raw = (self.gpa_points_poev * weight) + 1.7
        grd_poev_gpa_le_clamped = max(24.0, min(84.0, grd_poev_gpa_le_raw))
        return round(grd_poev_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger policy_evaluator invariants and gpa_points bounds [24.0, 84.0]."""
        grd_poev_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_poev_gpa_le_issues.append("GRD-poev-03: missing gpa_ledger_id")
        if self.gpa_points_poev < 24.0 or self.gpa_points_poev > 84.0:
            grd_poev_gpa_le_issues.append(f"GRD-poev-03: gpa_points={self.gpa_points_poev} outside [24.0, 84.0]")
        if self.grading_poev_stage not in GRD_POLICY_EVALUATOR_STATES:
            grd_poev_gpa_le_issues.append(f"GRD-poev-03: invalid stage {self.grading_poev_stage}")
        return len(grd_poev_gpa_le_issues) == 0, grd_poev_gpa_le_issues


class GradingPolicyEvaluatorGpaLedgerProcessor:
    """Institutional Policy Evaluator processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 84
    GRD_GPA_LEDGER_FACTOR = 1.55

    def __init__(self):
        self._grd_poev_gpa_le_registry: Dict[str, GradingPolicyEvaluatorGpaLedgerRecord] = {}
        self._grd_poev_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_poev(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingPolicyEvaluatorGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in policy_evaluator."""
        grd_poev_gpa_le_rec = GradingPolicyEvaluatorGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_poev_stage=stage,
            gpa_points_poev=float(value),
        )
        self._grd_poev_gpa_le_registry[rec_id] = grd_poev_gpa_le_rec
        self._grd_poev_gpa_le_audit.append(f"GRD:poev:GpaLedger:{rec_id}={value:.2f}")
        return grd_poev_gpa_le_rec

    def audit_gpa_ledger_drift(self, grd_poev_gpa_le_obs: List[float]) -> Dict[str, Any]:
        """Evaluate GpaLedger threshold drift and integrity digest."""
        grd_poev_gpa_le_breaches = [x for x in grd_poev_gpa_le_obs if x < 24.0 or x > 84.0]
        grd_poev_gpa_le_digest_src = f"GRD:poev:GpaLedger:{len(grd_poev_gpa_le_obs)}:{len(grd_poev_gpa_le_breaches)}"
        grd_poev_gpa_le_digest = hashlib.sha256(grd_poev_gpa_le_digest_src.encode("utf-8")).hexdigest()[:16]
        grd_poev_gpa_le_ratio = round(len(grd_poev_gpa_le_breaches) / float(len(grd_poev_gpa_le_obs)), 4) if grd_poev_gpa_le_obs else 0.0
        return {
            "entity": "GpaLedger",
            "total": len(grd_poev_gpa_le_obs),
            "breaches": len(grd_poev_gpa_le_breaches),
            "breach_ratio": grd_poev_gpa_le_ratio,
            "digest": grd_poev_gpa_le_digest,
        }

    def filter_gpa_ledger_above_poev(self, min_gpa_points: float = 31.0) -> List[GradingPolicyEvaluatorGpaLedgerRecord]:
        """Return GpaLedger records in policy_evaluator where gpa_points_poev >= threshold."""
        return [r for r in self._grd_poev_gpa_le_registry.values() if r.gpa_points_poev >= min_gpa_points]

    def export_gpa_ledger_snapshot_poev(self) -> str:
        """Serialize GpaLedger policy_evaluator registry state as JSON snapshot."""
        grd_poev_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_poev_stage,
                "gpa_points": r.gpa_points_poev,
                "score": r.compute_gpa_ledger_score_poev(),
            }
            for r in self._grd_poev_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "policy_evaluator", "entity": "GpaLedger", "rows": grd_poev_gpa_le_rows}, indent=2)

@dataclass
class GradingPolicyEvaluatorGradeAppealRecord:
    """Institutional Policy Evaluator record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_poev_stage: str = "FINALIZED"
    z_score_poev: float = 11.1
    grd_poev_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "poev", "grade_appeal"])
    grd_poev_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_poev(self, weight: float = 1.72) -> float:
        """Evaluate poev weighted z_score score for GradeAppeal."""
        grd_poev_grade__raw = (self.z_score_poev * weight) + 1.1
        grd_poev_grade__clamped = max(10.0, min(113.0, grd_poev_grade__raw))
        return round(grd_poev_grade__clamped, 4)

    def validate_grade_appeal_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal policy_evaluator invariants and z_score bounds [10.0, 113.0]."""
        grd_poev_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_poev_grade__issues.append("GRD-poev-04: missing grade_appeal_id")
        if self.z_score_poev < 10.0 or self.z_score_poev > 113.0:
            grd_poev_grade__issues.append(f"GRD-poev-04: z_score={self.z_score_poev} outside [10.0, 113.0]")
        if self.grading_poev_stage not in GRD_POLICY_EVALUATOR_STATES:
            grd_poev_grade__issues.append(f"GRD-poev-04: invalid stage {self.grading_poev_stage}")
        return len(grd_poev_grade__issues) == 0, grd_poev_grade__issues


class GradingPolicyEvaluatorGradeAppealProcessor:
    """Institutional Policy Evaluator processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 113
    GRD_GRADE_APPEAL_FACTOR = 1.72

    def __init__(self):
        self._grd_poev_grade__registry: Dict[str, GradingPolicyEvaluatorGradeAppealRecord] = {}
        self._grd_poev_grade__audit: List[str] = []

    def upsert_grade_appeal_poev(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingPolicyEvaluatorGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in policy_evaluator."""
        grd_poev_grade__rec = GradingPolicyEvaluatorGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_poev_stage=stage,
            z_score_poev=float(value),
        )
        self._grd_poev_grade__registry[rec_id] = grd_poev_grade__rec
        self._grd_poev_grade__audit.append(f"GRD:poev:GradeAppeal:{rec_id}={value:.2f}")
        return grd_poev_grade__rec

    def entropy_grade_appeal_buckets(self, grd_poev_grade__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GradeAppeal."""
        if not grd_poev_grade__points:
            return {"entity": "GradeAppeal", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        grd_poev_grade__lo, grd_poev_grade__hi = min(grd_poev_grade__points), max(grd_poev_grade__points)
        grd_poev_grade__span = (grd_poev_grade__hi - grd_poev_grade__lo) or 1.0
        grd_poev_grade__hist = [0] * bins
        for grd_poev_grade__p in grd_poev_grade__points:
            grd_poev_grade__bi = min(bins - 1, int(((grd_poev_grade__p - grd_poev_grade__lo) / grd_poev_grade__span) * bins))
            grd_poev_grade__hist[grd_poev_grade__bi] += 1
        grd_poev_grade__tot = float(len(grd_poev_grade__points))
        grd_poev_grade__ent = -sum((c / grd_poev_grade__tot) * math.log2(c / grd_poev_grade__tot) for c in grd_poev_grade__hist if c > 0)
        return {
            "entity": "GradeAppeal",
            "bins": grd_poev_grade__hist,
            "entropy": round(grd_poev_grade__ent, 4),
        }

    def filter_grade_appeal_above_poev(self, min_z_score: float = 20.5) -> List[GradingPolicyEvaluatorGradeAppealRecord]:
        """Return GradeAppeal records in policy_evaluator where z_score_poev >= threshold."""
        return [r for r in self._grd_poev_grade__registry.values() if r.z_score_poev >= min_z_score]

    def export_grade_appeal_snapshot_poev(self) -> str:
        """Serialize GradeAppeal policy_evaluator registry state as JSON snapshot."""
        grd_poev_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_poev_stage,
                "z_score": r.z_score_poev,
                "score": r.compute_grade_appeal_score_poev(),
            }
            for r in self._grd_poev_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "policy_evaluator", "entity": "GradeAppeal", "rows": grd_poev_grade__rows}, indent=2)

@dataclass
class GradingPolicyEvaluatorScaleBoundaryRecord:
    """Institutional Policy Evaluator record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_poev_stage: str = "COMPUTED"
    weighted_pct_poev: float = 21.5
    grd_poev_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "poev", "scale_boundary"])
    grd_poev_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_poev(self, weight: float = 1.04) -> float:
        """Evaluate poev weighted weighted_pct score for ScaleBoundary."""
        grd_poev_scale__raw = (self.weighted_pct_poev * weight) + 0.5
        grd_poev_scale__clamped = max(21.0, min(142.0, grd_poev_scale__raw))
        return round(grd_poev_scale__clamped, 4)

    def validate_scale_boundary_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary policy_evaluator invariants and weighted_pct bounds [21.0, 142.0]."""
        grd_poev_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_poev_scale__issues.append("GRD-poev-05: missing scale_boundary_id")
        if self.weighted_pct_poev < 21.0 or self.weighted_pct_poev > 142.0:
            grd_poev_scale__issues.append(f"GRD-poev-05: weighted_pct={self.weighted_pct_poev} outside [21.0, 142.0]")
        if self.grading_poev_stage not in GRD_POLICY_EVALUATOR_STATES:
            grd_poev_scale__issues.append(f"GRD-poev-05: invalid stage {self.grading_poev_stage}")
        return len(grd_poev_scale__issues) == 0, grd_poev_scale__issues


class GradingPolicyEvaluatorScaleBoundaryProcessor:
    """Institutional Policy Evaluator processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 142
    GRD_SCALE_BOUNDARY_FACTOR = 1.04

    def __init__(self):
        self._grd_poev_scale__registry: Dict[str, GradingPolicyEvaluatorScaleBoundaryRecord] = {}
        self._grd_poev_scale__audit: List[str] = []

    def upsert_scale_boundary_poev(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingPolicyEvaluatorScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in policy_evaluator."""
        grd_poev_scale__rec = GradingPolicyEvaluatorScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_poev_stage=stage,
            weighted_pct_poev=float(value),
        )
        self._grd_poev_scale__registry[rec_id] = grd_poev_scale__rec
        self._grd_poev_scale__audit.append(f"GRD:poev:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_poev_scale__rec

    def evaluate_scale_boundary_cohort(self, grd_poev_scale__samples: List[float]) -> Dict[str, Any]:
        """Compute ScaleBoundary cohort dispersion and z-score outlier count."""
        if not grd_poev_scale__samples:
            return {"entity": "ScaleBoundary", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        grd_poev_scale__scaled = [round((v * self.GRD_SCALE_BOUNDARY_FACTOR) + 0.5, 4) for v in grd_poev_scale__samples]
        grd_poev_scale__n = len(grd_poev_scale__scaled)
        grd_poev_scale__mean = sum(grd_poev_scale__scaled) / float(grd_poev_scale__n)
        grd_poev_scale__var = sum((x - grd_poev_scale__mean) ** 2 for x in grd_poev_scale__scaled) / float(grd_poev_scale__n)
        grd_poev_scale__std = math.sqrt(grd_poev_scale__var) or 1e-6
        grd_poev_scale__outliers = sum(1 for x in grd_poev_scale__scaled if abs(x - grd_poev_scale__mean) > 2.0 * grd_poev_scale__std)
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "count": grd_poev_scale__n,
            "mean": round(grd_poev_scale__mean, 4),
            "std_dev": round(grd_poev_scale__std, 4),
            "outliers": grd_poev_scale__outliers,
        }

    def filter_scale_boundary_above_poev(self, min_weighted_pct: float = 35.0) -> List[GradingPolicyEvaluatorScaleBoundaryRecord]:
        """Return ScaleBoundary records in policy_evaluator where weighted_pct_poev >= threshold."""
        return [r for r in self._grd_poev_scale__registry.values() if r.weighted_pct_poev >= min_weighted_pct]

    def export_scale_boundary_snapshot_poev(self) -> str:
        """Serialize ScaleBoundary policy_evaluator registry state as JSON snapshot."""
        grd_poev_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_poev_stage,
                "weighted_pct": r.weighted_pct_poev,
                "score": r.compute_scale_boundary_score_poev(),
            }
            for r in self._grd_poev_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "policy_evaluator", "entity": "ScaleBoundary", "rows": grd_poev_scale__rows}, indent=2)

@dataclass
class GradingPolicyEvaluatorFinalTranscriptRecord:
    """Institutional Policy Evaluator record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_poev_stage: str = "CURVED"
    curve_shift_poev: float = 11.6
    grd_poev_final__tags: List[str] = field(default_factory=lambda: ["GRD", "poev", "final_transcript"])
    grd_poev_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_poev(self, weight: float = 1.21) -> float:
        """Evaluate poev weighted curve_shift score for FinalTranscript."""
        grd_poev_final__raw = (self.curve_shift_poev * weight) + 4.6
        grd_poev_final__clamped = max(7.0, min(171.0, grd_poev_final__raw))
        return round(grd_poev_final__clamped, 4)

    def validate_final_transcript_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript policy_evaluator invariants and curve_shift bounds [7.0, 171.0]."""
        grd_poev_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_poev_final__issues.append("GRD-poev-06: missing final_transcript_id")
        if self.curve_shift_poev < 7.0 or self.curve_shift_poev > 171.0:
            grd_poev_final__issues.append(f"GRD-poev-06: curve_shift={self.curve_shift_poev} outside [7.0, 171.0]")
        if self.grading_poev_stage not in GRD_POLICY_EVALUATOR_STATES:
            grd_poev_final__issues.append(f"GRD-poev-06: invalid stage {self.grading_poev_stage}")
        return len(grd_poev_final__issues) == 0, grd_poev_final__issues


class GradingPolicyEvaluatorFinalTranscriptProcessor:
    """Institutional Policy Evaluator processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 171
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.21

    def __init__(self):
        self._grd_poev_final__registry: Dict[str, GradingPolicyEvaluatorFinalTranscriptRecord] = {}
        self._grd_poev_final__audit: List[str] = []

    def upsert_final_transcript_poev(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingPolicyEvaluatorFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in policy_evaluator."""
        grd_poev_final__rec = GradingPolicyEvaluatorFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_poev_stage=stage,
            curve_shift_poev=float(value),
        )
        self._grd_poev_final__registry[rec_id] = grd_poev_final__rec
        self._grd_poev_final__audit.append(f"GRD:poev:FinalTranscript:{rec_id}={value:.2f}")
        return grd_poev_final__rec

    def smooth_final_transcript_series(self, grd_poev_final__series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over FinalTranscript curve_shift time series."""
        if not grd_poev_final__series:
            return {"entity": "FinalTranscript", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        grd_poev_final__ema = grd_poev_final__series[0] * self.GRD_FINAL_TRANSCRIPT_FACTOR
        grd_poev_final__prev = grd_poev_final__ema
        for grd_poev_final__pt in grd_poev_final__series[1:]:
            grd_poev_final__prev = grd_poev_final__ema
            grd_poev_final__adj = (grd_poev_final__pt * self.GRD_FINAL_TRANSCRIPT_FACTOR) + 4.6
            grd_poev_final__ema = (alpha * grd_poev_final__adj) + ((1.0 - alpha) * grd_poev_final__ema)
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "ema": round(grd_poev_final__ema, 4),
            "slope": round(grd_poev_final__ema - grd_poev_final__prev, 4),
        }

    def filter_final_transcript_above_poev(self, min_curve_shift: float = 24.5) -> List[GradingPolicyEvaluatorFinalTranscriptRecord]:
        """Return FinalTranscript records in policy_evaluator where curve_shift_poev >= threshold."""
        return [r for r in self._grd_poev_final__registry.values() if r.curve_shift_poev >= min_curve_shift]

    def export_final_transcript_snapshot_poev(self) -> str:
        """Serialize FinalTranscript policy_evaluator registry state as JSON snapshot."""
        grd_poev_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_poev_stage,
                "curve_shift": r.curve_shift_poev,
                "score": r.compute_final_transcript_score_poev(),
            }
            for r in self._grd_poev_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "policy_evaluator", "entity": "FinalTranscript", "rows": grd_poev_final__rows}, indent=2)
