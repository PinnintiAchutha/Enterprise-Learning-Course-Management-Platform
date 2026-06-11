"""Enterprise LMS Grading: Alert & Notification Dispatcher.

Domain Code: GRD | Module: grading.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
GRD_NOTIFICATION_DISPATCHER_SEED = 318
GRD_NOTIFICATION_DISPATCHER_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_NOTIFICATION_DISPATCHER_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingNotificationDispatcherDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.43
    curve_shift: float = 1.9
    gpa_points: float = 58.0
    z_score: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_notification_dispatcher_318"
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

class GradingNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Grading (GRD)."""

    def __init__(self, capacity: int = 418):
        self.capacity = capacity
        self._grading_notification_dispatcher_items: Dict[str, GradingNotificationDispatcherDescriptor] = {}
        self._grading_notification_dispatcher_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingNotificationDispatcherDescriptor) -> GradingNotificationDispatcherDescriptor:
        """Register WeightBucket descriptor inside Grading notification_dispatcher."""
        uid = item.grading_uid
        self._grading_notification_dispatcher_items[uid] = item
        self._grading_notification_dispatcher_events.append(f"GRD:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_notification_dispatcher_items.values())
        if not items:
            return {"domain": "grading", "archetype": "notification_dispatcher", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingNotificationDispatcherWeightBucketRecord:
    """Alert & Notification Dispatcher record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_nodi_stage: str = "COMPUTED"
    weighted_pct_nodi: float = 20.4
    grd_nodi_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "nodi", "weight_bucket"])
    grd_nodi_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_nodi(self, weight: float = 1.63) -> float:
        """Evaluate nodi weighted weighted_pct score for WeightBucket."""
        grd_nodi_weight_raw = (self.weighted_pct_nodi * weight) + 1.4
        grd_nodi_weight_clamped = max(19.0, min(68.0, grd_nodi_weight_raw))
        return round(grd_nodi_weight_clamped, 4)

    def validate_weight_bucket_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket notification_dispatcher invariants and weighted_pct bounds [19.0, 68.0]."""
        grd_nodi_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_nodi_weight_issues.append("GRD-nodi-01: missing weight_bucket_id")
        if self.weighted_pct_nodi < 19.0 or self.weighted_pct_nodi > 68.0:
            grd_nodi_weight_issues.append(f"GRD-nodi-01: weighted_pct={self.weighted_pct_nodi} outside [19.0, 68.0]")
        if self.grading_nodi_stage not in GRD_NOTIFICATION_DISPATCHER_STATES:
            grd_nodi_weight_issues.append(f"GRD-nodi-01: invalid stage {self.grading_nodi_stage}")
        return len(grd_nodi_weight_issues) == 0, grd_nodi_weight_issues


class GradingNotificationDispatcherWeightBucketProcessor:
    """Alert & Notification Dispatcher processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 68
    GRD_WEIGHT_BUCKET_FACTOR = 1.63

    def __init__(self):
        self._grd_nodi_weight_registry: Dict[str, GradingNotificationDispatcherWeightBucketRecord] = {}
        self._grd_nodi_weight_audit: List[str] = []

    def upsert_weight_bucket_nodi(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingNotificationDispatcherWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in notification_dispatcher."""
        grd_nodi_weight_rec = GradingNotificationDispatcherWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_nodi_stage=stage,
            weighted_pct_nodi=float(value),
        )
        self._grd_nodi_weight_registry[rec_id] = grd_nodi_weight_rec
        self._grd_nodi_weight_audit.append(f"GRD:nodi:WeightBucket:{rec_id}={value:.2f}")
        return grd_nodi_weight_rec

    def quantiles_weight_bucket_band(self, grd_nodi_weight_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WeightBucket weighted_pct."""
        if not grd_nodi_weight_values:
            return {"entity": "WeightBucket", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_nodi_weight_sorted = sorted(round(v * self.GRD_WEIGHT_BUCKET_FACTOR + 1.4, 4) for v in grd_nodi_weight_values)
        grd_nodi_weight_k = len(grd_nodi_weight_sorted) - 1
        grd_nodi_weight_p25 = grd_nodi_weight_sorted[int(0.25 * grd_nodi_weight_k)]
        grd_nodi_weight_p50 = grd_nodi_weight_sorted[int(0.50 * grd_nodi_weight_k)]
        grd_nodi_weight_p90 = grd_nodi_weight_sorted[int(0.90 * grd_nodi_weight_k)]
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "p25": grd_nodi_weight_p25,
            "p50": grd_nodi_weight_p50,
            "p90": grd_nodi_weight_p90,
        }

    def filter_weight_bucket_above_nodi(self, min_weighted_pct: float = 19.0) -> List[GradingNotificationDispatcherWeightBucketRecord]:
        """Return WeightBucket records in notification_dispatcher where weighted_pct_nodi >= threshold."""
        return [r for r in self._grd_nodi_weight_registry.values() if r.weighted_pct_nodi >= min_weighted_pct]

    def export_weight_bucket_snapshot_nodi(self) -> str:
        """Serialize WeightBucket notification_dispatcher registry state as JSON snapshot."""
        grd_nodi_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_nodi_stage,
                "weighted_pct": r.weighted_pct_nodi,
                "score": r.compute_weight_bucket_score_nodi(),
            }
            for r in self._grd_nodi_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "notification_dispatcher", "entity": "WeightBucket", "rows": grd_nodi_weight_rows}, indent=2)

@dataclass
class GradingNotificationDispatcherCurveProfileRecord:
    """Alert & Notification Dispatcher record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_nodi_stage: str = "CURVED"
    curve_shift_nodi: float = 5.3
    grd_nodi_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "nodi", "curve_profile"])
    grd_nodi_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_nodi(self, weight: float = 1.8) -> float:
        """Evaluate nodi weighted curve_shift score for CurveProfile."""
        grd_nodi_curve__raw = (self.curve_shift_nodi * weight) + 0.3
        grd_nodi_curve__clamped = max(5.0, min(97.0, grd_nodi_curve__raw))
        return round(grd_nodi_curve__clamped, 4)

    def validate_curve_profile_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile notification_dispatcher invariants and curve_shift bounds [5.0, 97.0]."""
        grd_nodi_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_nodi_curve__issues.append("GRD-nodi-02: missing curve_profile_id")
        if self.curve_shift_nodi < 5.0 or self.curve_shift_nodi > 97.0:
            grd_nodi_curve__issues.append(f"GRD-nodi-02: curve_shift={self.curve_shift_nodi} outside [5.0, 97.0]")
        if self.grading_nodi_stage not in GRD_NOTIFICATION_DISPATCHER_STATES:
            grd_nodi_curve__issues.append(f"GRD-nodi-02: invalid stage {self.grading_nodi_stage}")
        return len(grd_nodi_curve__issues) == 0, grd_nodi_curve__issues


class GradingNotificationDispatcherCurveProfileProcessor:
    """Alert & Notification Dispatcher processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 97
    GRD_CURVE_PROFILE_FACTOR = 1.8

    def __init__(self):
        self._grd_nodi_curve__registry: Dict[str, GradingNotificationDispatcherCurveProfileRecord] = {}
        self._grd_nodi_curve__audit: List[str] = []

    def upsert_curve_profile_nodi(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingNotificationDispatcherCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in notification_dispatcher."""
        grd_nodi_curve__rec = GradingNotificationDispatcherCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_nodi_stage=stage,
            curve_shift_nodi=float(value),
        )
        self._grd_nodi_curve__registry[rec_id] = grd_nodi_curve__rec
        self._grd_nodi_curve__audit.append(f"GRD:nodi:CurveProfile:{rec_id}={value:.2f}")
        return grd_nodi_curve__rec

    def audit_curve_profile_drift(self, grd_nodi_curve__obs: List[float]) -> Dict[str, Any]:
        """Evaluate CurveProfile threshold drift and integrity digest."""
        grd_nodi_curve__breaches = [x for x in grd_nodi_curve__obs if x < 5.0 or x > 97.0]
        grd_nodi_curve__digest_src = f"GRD:nodi:CurveProfile:{len(grd_nodi_curve__obs)}:{len(grd_nodi_curve__breaches)}"
        grd_nodi_curve__digest = hashlib.sha256(grd_nodi_curve__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_nodi_curve__ratio = round(len(grd_nodi_curve__breaches) / float(len(grd_nodi_curve__obs)), 4) if grd_nodi_curve__obs else 0.0
        return {
            "entity": "CurveProfile",
            "total": len(grd_nodi_curve__obs),
            "breaches": len(grd_nodi_curve__breaches),
            "breach_ratio": grd_nodi_curve__ratio,
            "digest": grd_nodi_curve__digest,
        }

    def filter_curve_profile_above_nodi(self, min_curve_shift: float = 8.5) -> List[GradingNotificationDispatcherCurveProfileRecord]:
        """Return CurveProfile records in notification_dispatcher where curve_shift_nodi >= threshold."""
        return [r for r in self._grd_nodi_curve__registry.values() if r.curve_shift_nodi >= min_curve_shift]

    def export_curve_profile_snapshot_nodi(self) -> str:
        """Serialize CurveProfile notification_dispatcher registry state as JSON snapshot."""
        grd_nodi_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_nodi_stage,
                "curve_shift": r.curve_shift_nodi,
                "score": r.compute_curve_profile_score_nodi(),
            }
            for r in self._grd_nodi_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "notification_dispatcher", "entity": "CurveProfile", "rows": grd_nodi_curve__rows}, indent=2)

@dataclass
class GradingNotificationDispatcherGpaLedgerRecord:
    """Alert & Notification Dispatcher record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_nodi_stage: str = "APPEALED"
    gpa_points_nodi: float = 19.9
    grd_nodi_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "nodi", "gpa_ledger"])
    grd_nodi_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_nodi(self, weight: float = 1.12) -> float:
        """Evaluate nodi weighted gpa_points score for GpaLedger."""
        grd_nodi_gpa_le_raw = (self.gpa_points_nodi * weight) + 3.9
        grd_nodi_gpa_le_clamped = max(16.0, min(126.0, grd_nodi_gpa_le_raw))
        return round(grd_nodi_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger notification_dispatcher invariants and gpa_points bounds [16.0, 126.0]."""
        grd_nodi_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_nodi_gpa_le_issues.append("GRD-nodi-03: missing gpa_ledger_id")
        if self.gpa_points_nodi < 16.0 or self.gpa_points_nodi > 126.0:
            grd_nodi_gpa_le_issues.append(f"GRD-nodi-03: gpa_points={self.gpa_points_nodi} outside [16.0, 126.0]")
        if self.grading_nodi_stage not in GRD_NOTIFICATION_DISPATCHER_STATES:
            grd_nodi_gpa_le_issues.append(f"GRD-nodi-03: invalid stage {self.grading_nodi_stage}")
        return len(grd_nodi_gpa_le_issues) == 0, grd_nodi_gpa_le_issues


class GradingNotificationDispatcherGpaLedgerProcessor:
    """Alert & Notification Dispatcher processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 126
    GRD_GPA_LEDGER_FACTOR = 1.12

    def __init__(self):
        self._grd_nodi_gpa_le_registry: Dict[str, GradingNotificationDispatcherGpaLedgerRecord] = {}
        self._grd_nodi_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_nodi(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingNotificationDispatcherGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in notification_dispatcher."""
        grd_nodi_gpa_le_rec = GradingNotificationDispatcherGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_nodi_stage=stage,
            gpa_points_nodi=float(value),
        )
        self._grd_nodi_gpa_le_registry[rec_id] = grd_nodi_gpa_le_rec
        self._grd_nodi_gpa_le_audit.append(f"GRD:nodi:GpaLedger:{rec_id}={value:.2f}")
        return grd_nodi_gpa_le_rec

    def entropy_gpa_ledger_buckets(self, grd_nodi_gpa_le_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for GpaLedger."""
        if not grd_nodi_gpa_le_points:
            return {"entity": "GpaLedger", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        grd_nodi_gpa_le_lo, grd_nodi_gpa_le_hi = min(grd_nodi_gpa_le_points), max(grd_nodi_gpa_le_points)
        grd_nodi_gpa_le_span = (grd_nodi_gpa_le_hi - grd_nodi_gpa_le_lo) or 1.0
        grd_nodi_gpa_le_hist = [0] * bins
        for grd_nodi_gpa_le_p in grd_nodi_gpa_le_points:
            grd_nodi_gpa_le_bi = min(bins - 1, int(((grd_nodi_gpa_le_p - grd_nodi_gpa_le_lo) / grd_nodi_gpa_le_span) * bins))
            grd_nodi_gpa_le_hist[grd_nodi_gpa_le_bi] += 1
        grd_nodi_gpa_le_tot = float(len(grd_nodi_gpa_le_points))
        grd_nodi_gpa_le_ent = -sum((c / grd_nodi_gpa_le_tot) * math.log2(c / grd_nodi_gpa_le_tot) for c in grd_nodi_gpa_le_hist if c > 0)
        return {
            "entity": "GpaLedger",
            "bins": grd_nodi_gpa_le_hist,
            "entropy": round(grd_nodi_gpa_le_ent, 4),
        }

    def filter_gpa_ledger_above_nodi(self, min_gpa_points: float = 23.0) -> List[GradingNotificationDispatcherGpaLedgerRecord]:
        """Return GpaLedger records in notification_dispatcher where gpa_points_nodi >= threshold."""
        return [r for r in self._grd_nodi_gpa_le_registry.values() if r.gpa_points_nodi >= min_gpa_points]

    def export_gpa_ledger_snapshot_nodi(self) -> str:
        """Serialize GpaLedger notification_dispatcher registry state as JSON snapshot."""
        grd_nodi_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_nodi_stage,
                "gpa_points": r.gpa_points_nodi,
                "score": r.compute_gpa_ledger_score_nodi(),
            }
            for r in self._grd_nodi_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "notification_dispatcher", "entity": "GpaLedger", "rows": grd_nodi_gpa_le_rows}, indent=2)

@dataclass
class GradingNotificationDispatcherGradeAppealRecord:
    """Alert & Notification Dispatcher record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_nodi_stage: str = "FINALIZED"
    z_score_nodi: float = 4.8
    grd_nodi_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "nodi", "grade_appeal"])
    grd_nodi_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_nodi(self, weight: float = 1.29) -> float:
        """Evaluate nodi weighted z_score score for GradeAppeal."""
        grd_nodi_grade__raw = (self.z_score_nodi * weight) + 2.8
        grd_nodi_grade__clamped = max(2.0, min(155.0, grd_nodi_grade__raw))
        return round(grd_nodi_grade__clamped, 4)

    def validate_grade_appeal_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal notification_dispatcher invariants and z_score bounds [2.0, 155.0]."""
        grd_nodi_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_nodi_grade__issues.append("GRD-nodi-04: missing grade_appeal_id")
        if self.z_score_nodi < 2.0 or self.z_score_nodi > 155.0:
            grd_nodi_grade__issues.append(f"GRD-nodi-04: z_score={self.z_score_nodi} outside [2.0, 155.0]")
        if self.grading_nodi_stage not in GRD_NOTIFICATION_DISPATCHER_STATES:
            grd_nodi_grade__issues.append(f"GRD-nodi-04: invalid stage {self.grading_nodi_stage}")
        return len(grd_nodi_grade__issues) == 0, grd_nodi_grade__issues


class GradingNotificationDispatcherGradeAppealProcessor:
    """Alert & Notification Dispatcher processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 155
    GRD_GRADE_APPEAL_FACTOR = 1.29

    def __init__(self):
        self._grd_nodi_grade__registry: Dict[str, GradingNotificationDispatcherGradeAppealRecord] = {}
        self._grd_nodi_grade__audit: List[str] = []

    def upsert_grade_appeal_nodi(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingNotificationDispatcherGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in notification_dispatcher."""
        grd_nodi_grade__rec = GradingNotificationDispatcherGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_nodi_stage=stage,
            z_score_nodi=float(value),
        )
        self._grd_nodi_grade__registry[rec_id] = grd_nodi_grade__rec
        self._grd_nodi_grade__audit.append(f"GRD:nodi:GradeAppeal:{rec_id}={value:.2f}")
        return grd_nodi_grade__rec

    def evaluate_grade_appeal_cohort(self, grd_nodi_grade__samples: List[float]) -> Dict[str, Any]:
        """Compute GradeAppeal cohort dispersion and z-score outlier count."""
        if not grd_nodi_grade__samples:
            return {"entity": "GradeAppeal", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        grd_nodi_grade__scaled = [round((v * self.GRD_GRADE_APPEAL_FACTOR) + 2.8, 4) for v in grd_nodi_grade__samples]
        grd_nodi_grade__n = len(grd_nodi_grade__scaled)
        grd_nodi_grade__mean = sum(grd_nodi_grade__scaled) / float(grd_nodi_grade__n)
        grd_nodi_grade__var = sum((x - grd_nodi_grade__mean) ** 2 for x in grd_nodi_grade__scaled) / float(grd_nodi_grade__n)
        grd_nodi_grade__std = math.sqrt(grd_nodi_grade__var) or 1e-6
        grd_nodi_grade__outliers = sum(1 for x in grd_nodi_grade__scaled if abs(x - grd_nodi_grade__mean) > 2.0 * grd_nodi_grade__std)
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "count": grd_nodi_grade__n,
            "mean": round(grd_nodi_grade__mean, 4),
            "std_dev": round(grd_nodi_grade__std, 4),
            "outliers": grd_nodi_grade__outliers,
        }

    def filter_grade_appeal_above_nodi(self, min_z_score: float = 12.5) -> List[GradingNotificationDispatcherGradeAppealRecord]:
        """Return GradeAppeal records in notification_dispatcher where z_score_nodi >= threshold."""
        return [r for r in self._grd_nodi_grade__registry.values() if r.z_score_nodi >= min_z_score]

    def export_grade_appeal_snapshot_nodi(self) -> str:
        """Serialize GradeAppeal notification_dispatcher registry state as JSON snapshot."""
        grd_nodi_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_nodi_stage,
                "z_score": r.z_score_nodi,
                "score": r.compute_grade_appeal_score_nodi(),
            }
            for r in self._grd_nodi_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "notification_dispatcher", "entity": "GradeAppeal", "rows": grd_nodi_grade__rows}, indent=2)

@dataclass
class GradingNotificationDispatcherScaleBoundaryRecord:
    """Alert & Notification Dispatcher record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_nodi_stage: str = "COMPUTED"
    weighted_pct_nodi: float = 14.7
    grd_nodi_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "nodi", "scale_boundary"])
    grd_nodi_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_nodi(self, weight: float = 1.46) -> float:
        """Evaluate nodi weighted weighted_pct score for ScaleBoundary."""
        grd_nodi_scale__raw = (self.weighted_pct_nodi * weight) + 1.7
        grd_nodi_scale__clamped = max(13.0, min(184.0, grd_nodi_scale__raw))
        return round(grd_nodi_scale__clamped, 4)

    def validate_scale_boundary_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary notification_dispatcher invariants and weighted_pct bounds [13.0, 184.0]."""
        grd_nodi_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_nodi_scale__issues.append("GRD-nodi-05: missing scale_boundary_id")
        if self.weighted_pct_nodi < 13.0 or self.weighted_pct_nodi > 184.0:
            grd_nodi_scale__issues.append(f"GRD-nodi-05: weighted_pct={self.weighted_pct_nodi} outside [13.0, 184.0]")
        if self.grading_nodi_stage not in GRD_NOTIFICATION_DISPATCHER_STATES:
            grd_nodi_scale__issues.append(f"GRD-nodi-05: invalid stage {self.grading_nodi_stage}")
        return len(grd_nodi_scale__issues) == 0, grd_nodi_scale__issues


class GradingNotificationDispatcherScaleBoundaryProcessor:
    """Alert & Notification Dispatcher processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 184
    GRD_SCALE_BOUNDARY_FACTOR = 1.46

    def __init__(self):
        self._grd_nodi_scale__registry: Dict[str, GradingNotificationDispatcherScaleBoundaryRecord] = {}
        self._grd_nodi_scale__audit: List[str] = []

    def upsert_scale_boundary_nodi(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingNotificationDispatcherScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in notification_dispatcher."""
        grd_nodi_scale__rec = GradingNotificationDispatcherScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_nodi_stage=stage,
            weighted_pct_nodi=float(value),
        )
        self._grd_nodi_scale__registry[rec_id] = grd_nodi_scale__rec
        self._grd_nodi_scale__audit.append(f"GRD:nodi:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_nodi_scale__rec

    def smooth_scale_boundary_series(self, grd_nodi_scale__series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over ScaleBoundary weighted_pct time series."""
        if not grd_nodi_scale__series:
            return {"entity": "ScaleBoundary", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        grd_nodi_scale__ema = grd_nodi_scale__series[0] * self.GRD_SCALE_BOUNDARY_FACTOR
        grd_nodi_scale__prev = grd_nodi_scale__ema
        for grd_nodi_scale__pt in grd_nodi_scale__series[1:]:
            grd_nodi_scale__prev = grd_nodi_scale__ema
            grd_nodi_scale__adj = (grd_nodi_scale__pt * self.GRD_SCALE_BOUNDARY_FACTOR) + 1.7
            grd_nodi_scale__ema = (alpha * grd_nodi_scale__adj) + ((1.0 - alpha) * grd_nodi_scale__ema)
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "ema": round(grd_nodi_scale__ema, 4),
            "slope": round(grd_nodi_scale__ema - grd_nodi_scale__prev, 4),
        }

    def filter_scale_boundary_above_nodi(self, min_weighted_pct: float = 27.0) -> List[GradingNotificationDispatcherScaleBoundaryRecord]:
        """Return ScaleBoundary records in notification_dispatcher where weighted_pct_nodi >= threshold."""
        return [r for r in self._grd_nodi_scale__registry.values() if r.weighted_pct_nodi >= min_weighted_pct]

    def export_scale_boundary_snapshot_nodi(self) -> str:
        """Serialize ScaleBoundary notification_dispatcher registry state as JSON snapshot."""
        grd_nodi_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_nodi_stage,
                "weighted_pct": r.weighted_pct_nodi,
                "score": r.compute_scale_boundary_score_nodi(),
            }
            for r in self._grd_nodi_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "notification_dispatcher", "entity": "ScaleBoundary", "rows": grd_nodi_scale__rows}, indent=2)

@dataclass
class GradingNotificationDispatcherFinalTranscriptRecord:
    """Alert & Notification Dispatcher record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_nodi_stage: str = "CURVED"
    curve_shift_nodi: float = 24.6
    grd_nodi_final__tags: List[str] = field(default_factory=lambda: ["GRD", "nodi", "final_transcript"])
    grd_nodi_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_nodi(self, weight: float = 1.63) -> float:
        """Evaluate nodi weighted curve_shift score for FinalTranscript."""
        grd_nodi_final__raw = (self.curve_shift_nodi * weight) + 0.6
        grd_nodi_final__clamped = max(24.0, min(63.0, grd_nodi_final__raw))
        return round(grd_nodi_final__clamped, 4)

    def validate_final_transcript_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript notification_dispatcher invariants and curve_shift bounds [24.0, 63.0]."""
        grd_nodi_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_nodi_final__issues.append("GRD-nodi-06: missing final_transcript_id")
        if self.curve_shift_nodi < 24.0 or self.curve_shift_nodi > 63.0:
            grd_nodi_final__issues.append(f"GRD-nodi-06: curve_shift={self.curve_shift_nodi} outside [24.0, 63.0]")
        if self.grading_nodi_stage not in GRD_NOTIFICATION_DISPATCHER_STATES:
            grd_nodi_final__issues.append(f"GRD-nodi-06: invalid stage {self.grading_nodi_stage}")
        return len(grd_nodi_final__issues) == 0, grd_nodi_final__issues


class GradingNotificationDispatcherFinalTranscriptProcessor:
    """Alert & Notification Dispatcher processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 63
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.63

    def __init__(self):
        self._grd_nodi_final__registry: Dict[str, GradingNotificationDispatcherFinalTranscriptRecord] = {}
        self._grd_nodi_final__audit: List[str] = []

    def upsert_final_transcript_nodi(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingNotificationDispatcherFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in notification_dispatcher."""
        grd_nodi_final__rec = GradingNotificationDispatcherFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_nodi_stage=stage,
            curve_shift_nodi=float(value),
        )
        self._grd_nodi_final__registry[rec_id] = grd_nodi_final__rec
        self._grd_nodi_final__audit.append(f"GRD:nodi:FinalTranscript:{rec_id}={value:.2f}")
        return grd_nodi_final__rec

    def quantiles_final_transcript_band(self, grd_nodi_final__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FinalTranscript curve_shift."""
        if not grd_nodi_final__values:
            return {"entity": "FinalTranscript", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_nodi_final__sorted = sorted(round(v * self.GRD_FINAL_TRANSCRIPT_FACTOR + 0.6, 4) for v in grd_nodi_final__values)
        grd_nodi_final__k = len(grd_nodi_final__sorted) - 1
        grd_nodi_final__p25 = grd_nodi_final__sorted[int(0.25 * grd_nodi_final__k)]
        grd_nodi_final__p50 = grd_nodi_final__sorted[int(0.50 * grd_nodi_final__k)]
        grd_nodi_final__p90 = grd_nodi_final__sorted[int(0.90 * grd_nodi_final__k)]
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "p25": grd_nodi_final__p25,
            "p50": grd_nodi_final__p50,
            "p90": grd_nodi_final__p90,
        }

    def filter_final_transcript_above_nodi(self, min_curve_shift: float = 41.5) -> List[GradingNotificationDispatcherFinalTranscriptRecord]:
        """Return FinalTranscript records in notification_dispatcher where curve_shift_nodi >= threshold."""
        return [r for r in self._grd_nodi_final__registry.values() if r.curve_shift_nodi >= min_curve_shift]

    def export_final_transcript_snapshot_nodi(self) -> str:
        """Serialize FinalTranscript notification_dispatcher registry state as JSON snapshot."""
        grd_nodi_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_nodi_stage,
                "curve_shift": r.curve_shift_nodi,
                "score": r.compute_final_transcript_score_nodi(),
            }
            for r in self._grd_nodi_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "notification_dispatcher", "entity": "FinalTranscript", "rows": grd_nodi_final__rows}, indent=2)
