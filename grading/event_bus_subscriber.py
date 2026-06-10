"""Enterprise LMS Grading: Domain Event Bus Subscriber.

Domain Code: GRD | Module: grading.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
GRD_EVENT_BUS_SUBSCRIBER_SEED = 220
GRD_EVENT_BUS_SUBSCRIBER_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_EVENT_BUS_SUBSCRIBER_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingEventBusSubscriberDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.45
    curve_shift: float = 1.5
    gpa_points: float = 50.0
    z_score: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_event_bus_subscriber_220"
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

class GradingEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Grading (GRD)."""

    def __init__(self, capacity: int = 320):
        self.capacity = capacity
        self._grading_event_bus_subscriber_items: Dict[str, GradingEventBusSubscriberDescriptor] = {}
        self._grading_event_bus_subscriber_events: List[str] = []

    def register_weight_bucket_grd(self, item: GradingEventBusSubscriberDescriptor) -> GradingEventBusSubscriberDescriptor:
        """Register WeightBucket descriptor inside Grading event_bus_subscriber."""
        uid = item.grading_uid
        self._grading_event_bus_subscriber_items[uid] = item
        self._grading_event_bus_subscriber_events.append(f"GRD:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_curve_profile_grd(self) -> Dict[str, Any]:
        """Summarize weighted_pct and curve_shift across registered CurveProfile records."""
        items = list(self._grading_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "grading", "archetype": "event_bus_subscriber", "count": 0, "weighted_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "weighted_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "curve_shift", 0.0) for it in items) / len(items)
        return {
            "domain": "grading",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "weighted_pct_avg": round(avg_m0, 4),
            "curve_shift_avg": round(avg_m1, 4),
        }

@dataclass
class GradingEventBusSubscriberWeightBucketRecord:
    """Domain Event Bus Subscriber record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_evbusu_stage: str = "COMPUTED"
    weighted_pct_evbusu: float = 21.2
    grd_evbusu_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "evbusu", "weight_bucket"])
    grd_evbusu_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_evbusu(self, weight: float = 1.5) -> float:
        """Evaluate evbusu weighted weighted_pct score for WeightBucket."""
        grd_evbusu_weight_raw = (self.weighted_pct_evbusu * weight) + 0.2
        grd_evbusu_weight_clamped = max(21.0, min(120.0, grd_evbusu_weight_raw))
        return round(grd_evbusu_weight_clamped, 4)

    def validate_weight_bucket_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket event_bus_subscriber invariants and weighted_pct bounds [21.0, 120.0]."""
        grd_evbusu_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_evbusu_weight_issues.append("GRD-evbusu-01: missing weight_bucket_id")
        if self.weighted_pct_evbusu < 21.0 or self.weighted_pct_evbusu > 120.0:
            grd_evbusu_weight_issues.append(f"GRD-evbusu-01: weighted_pct={self.weighted_pct_evbusu} outside [21.0, 120.0]")
        if self.grading_evbusu_stage not in GRD_EVENT_BUS_SUBSCRIBER_STATES:
            grd_evbusu_weight_issues.append(f"GRD-evbusu-01: invalid stage {self.grading_evbusu_stage}")
        return len(grd_evbusu_weight_issues) == 0, grd_evbusu_weight_issues


class GradingEventBusSubscriberWeightBucketProcessor:
    """Domain Event Bus Subscriber processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 120
    GRD_WEIGHT_BUCKET_FACTOR = 1.5

    def __init__(self):
        self._grd_evbusu_weight_registry: Dict[str, GradingEventBusSubscriberWeightBucketRecord] = {}
        self._grd_evbusu_weight_audit: List[str] = []

    def upsert_weight_bucket_evbusu(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingEventBusSubscriberWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in event_bus_subscriber."""
        grd_evbusu_weight_rec = GradingEventBusSubscriberWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_evbusu_stage=stage,
            weighted_pct_evbusu=float(value),
        )
        self._grd_evbusu_weight_registry[rec_id] = grd_evbusu_weight_rec
        self._grd_evbusu_weight_audit.append(f"GRD:evbusu:WeightBucket:{rec_id}={value:.2f}")
        return grd_evbusu_weight_rec

    def audit_weight_bucket_drift(self, grd_evbusu_weight_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WeightBucket threshold drift and integrity digest."""
        grd_evbusu_weight_breaches = [x for x in grd_evbusu_weight_obs if x < 21.0 or x > 120.0]
        grd_evbusu_weight_digest_src = f"GRD:evbusu:WeightBucket:{len(grd_evbusu_weight_obs)}:{len(grd_evbusu_weight_breaches)}"
        grd_evbusu_weight_digest = hashlib.sha256(grd_evbusu_weight_digest_src.encode("utf-8")).hexdigest()[:16]
        grd_evbusu_weight_ratio = round(len(grd_evbusu_weight_breaches) / float(len(grd_evbusu_weight_obs)), 4) if grd_evbusu_weight_obs else 0.0
        return {
            "entity": "WeightBucket",
            "total": len(grd_evbusu_weight_obs),
            "breaches": len(grd_evbusu_weight_breaches),
            "breach_ratio": grd_evbusu_weight_ratio,
            "digest": grd_evbusu_weight_digest,
        }

    def filter_weight_bucket_above_evbusu(self, min_weighted_pct: float = 21.0) -> List[GradingEventBusSubscriberWeightBucketRecord]:
        """Return WeightBucket records in event_bus_subscriber where weighted_pct_evbusu >= threshold."""
        return [r for r in self._grd_evbusu_weight_registry.values() if r.weighted_pct_evbusu >= min_weighted_pct]

    def export_weight_bucket_snapshot_evbusu(self) -> str:
        """Serialize WeightBucket event_bus_subscriber registry state as JSON snapshot."""
        grd_evbusu_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_evbusu_stage,
                "weighted_pct": r.weighted_pct_evbusu,
                "score": r.compute_weight_bucket_score_evbusu(),
            }
            for r in self._grd_evbusu_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "event_bus_subscriber", "entity": "WeightBucket", "rows": grd_evbusu_weight_rows}, indent=2)

@dataclass
class GradingEventBusSubscriberCurveProfileRecord:
    """Domain Event Bus Subscriber record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_evbusu_stage: str = "CURVED"
    curve_shift_evbusu: float = 10.4
    grd_evbusu_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "evbusu", "curve_profile"])
    grd_evbusu_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_evbusu(self, weight: float = 1.67) -> float:
        """Evaluate evbusu weighted curve_shift score for CurveProfile."""
        grd_evbusu_curve__raw = (self.curve_shift_evbusu * weight) + 3.4
        grd_evbusu_curve__clamped = max(7.0, min(149.0, grd_evbusu_curve__raw))
        return round(grd_evbusu_curve__clamped, 4)

    def validate_curve_profile_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile event_bus_subscriber invariants and curve_shift bounds [7.0, 149.0]."""
        grd_evbusu_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_evbusu_curve__issues.append("GRD-evbusu-02: missing curve_profile_id")
        if self.curve_shift_evbusu < 7.0 or self.curve_shift_evbusu > 149.0:
            grd_evbusu_curve__issues.append(f"GRD-evbusu-02: curve_shift={self.curve_shift_evbusu} outside [7.0, 149.0]")
        if self.grading_evbusu_stage not in GRD_EVENT_BUS_SUBSCRIBER_STATES:
            grd_evbusu_curve__issues.append(f"GRD-evbusu-02: invalid stage {self.grading_evbusu_stage}")
        return len(grd_evbusu_curve__issues) == 0, grd_evbusu_curve__issues


class GradingEventBusSubscriberCurveProfileProcessor:
    """Domain Event Bus Subscriber processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 149
    GRD_CURVE_PROFILE_FACTOR = 1.67

    def __init__(self):
        self._grd_evbusu_curve__registry: Dict[str, GradingEventBusSubscriberCurveProfileRecord] = {}
        self._grd_evbusu_curve__audit: List[str] = []

    def upsert_curve_profile_evbusu(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingEventBusSubscriberCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in event_bus_subscriber."""
        grd_evbusu_curve__rec = GradingEventBusSubscriberCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_evbusu_stage=stage,
            curve_shift_evbusu=float(value),
        )
        self._grd_evbusu_curve__registry[rec_id] = grd_evbusu_curve__rec
        self._grd_evbusu_curve__audit.append(f"GRD:evbusu:CurveProfile:{rec_id}={value:.2f}")
        return grd_evbusu_curve__rec

    def entropy_curve_profile_buckets(self, grd_evbusu_curve__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CurveProfile."""
        if not grd_evbusu_curve__points:
            return {"entity": "CurveProfile", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        grd_evbusu_curve__lo, grd_evbusu_curve__hi = min(grd_evbusu_curve__points), max(grd_evbusu_curve__points)
        grd_evbusu_curve__span = (grd_evbusu_curve__hi - grd_evbusu_curve__lo) or 1.0
        grd_evbusu_curve__hist = [0] * bins
        for grd_evbusu_curve__p in grd_evbusu_curve__points:
            grd_evbusu_curve__bi = min(bins - 1, int(((grd_evbusu_curve__p - grd_evbusu_curve__lo) / grd_evbusu_curve__span) * bins))
            grd_evbusu_curve__hist[grd_evbusu_curve__bi] += 1
        grd_evbusu_curve__tot = float(len(grd_evbusu_curve__points))
        grd_evbusu_curve__ent = -sum((c / grd_evbusu_curve__tot) * math.log2(c / grd_evbusu_curve__tot) for c in grd_evbusu_curve__hist if c > 0)
        return {
            "entity": "CurveProfile",
            "bins": grd_evbusu_curve__hist,
            "entropy": round(grd_evbusu_curve__ent, 4),
        }

    def filter_curve_profile_above_evbusu(self, min_curve_shift: float = 10.5) -> List[GradingEventBusSubscriberCurveProfileRecord]:
        """Return CurveProfile records in event_bus_subscriber where curve_shift_evbusu >= threshold."""
        return [r for r in self._grd_evbusu_curve__registry.values() if r.curve_shift_evbusu >= min_curve_shift]

    def export_curve_profile_snapshot_evbusu(self) -> str:
        """Serialize CurveProfile event_bus_subscriber registry state as JSON snapshot."""
        grd_evbusu_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_evbusu_stage,
                "curve_shift": r.curve_shift_evbusu,
                "score": r.compute_curve_profile_score_evbusu(),
            }
            for r in self._grd_evbusu_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "event_bus_subscriber", "entity": "CurveProfile", "rows": grd_evbusu_curve__rows}, indent=2)

@dataclass
class GradingEventBusSubscriberGpaLedgerRecord:
    """Domain Event Bus Subscriber record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_evbusu_stage: str = "APPEALED"
    gpa_points_evbusu: float = 19.9
    grd_evbusu_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "evbusu", "gpa_ledger"])
    grd_evbusu_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_evbusu(self, weight: float = 1.84) -> float:
        """Evaluate evbusu weighted gpa_points score for GpaLedger."""
        grd_evbusu_gpa_le_raw = (self.gpa_points_evbusu * weight) + 1.9
        grd_evbusu_gpa_le_clamped = max(18.0, min(178.0, grd_evbusu_gpa_le_raw))
        return round(grd_evbusu_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger event_bus_subscriber invariants and gpa_points bounds [18.0, 178.0]."""
        grd_evbusu_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_evbusu_gpa_le_issues.append("GRD-evbusu-03: missing gpa_ledger_id")
        if self.gpa_points_evbusu < 18.0 or self.gpa_points_evbusu > 178.0:
            grd_evbusu_gpa_le_issues.append(f"GRD-evbusu-03: gpa_points={self.gpa_points_evbusu} outside [18.0, 178.0]")
        if self.grading_evbusu_stage not in GRD_EVENT_BUS_SUBSCRIBER_STATES:
            grd_evbusu_gpa_le_issues.append(f"GRD-evbusu-03: invalid stage {self.grading_evbusu_stage}")
        return len(grd_evbusu_gpa_le_issues) == 0, grd_evbusu_gpa_le_issues


class GradingEventBusSubscriberGpaLedgerProcessor:
    """Domain Event Bus Subscriber processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 178
    GRD_GPA_LEDGER_FACTOR = 1.84

    def __init__(self):
        self._grd_evbusu_gpa_le_registry: Dict[str, GradingEventBusSubscriberGpaLedgerRecord] = {}
        self._grd_evbusu_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_evbusu(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingEventBusSubscriberGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in event_bus_subscriber."""
        grd_evbusu_gpa_le_rec = GradingEventBusSubscriberGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_evbusu_stage=stage,
            gpa_points_evbusu=float(value),
        )
        self._grd_evbusu_gpa_le_registry[rec_id] = grd_evbusu_gpa_le_rec
        self._grd_evbusu_gpa_le_audit.append(f"GRD:evbusu:GpaLedger:{rec_id}={value:.2f}")
        return grd_evbusu_gpa_le_rec

    def evaluate_gpa_ledger_cohort(self, grd_evbusu_gpa_le_samples: List[float]) -> Dict[str, Any]:
        """Compute GpaLedger cohort dispersion and z-score outlier count."""
        if not grd_evbusu_gpa_le_samples:
            return {"entity": "GpaLedger", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        grd_evbusu_gpa_le_scaled = [round((v * self.GRD_GPA_LEDGER_FACTOR) + 1.9, 4) for v in grd_evbusu_gpa_le_samples]
        grd_evbusu_gpa_le_n = len(grd_evbusu_gpa_le_scaled)
        grd_evbusu_gpa_le_mean = sum(grd_evbusu_gpa_le_scaled) / float(grd_evbusu_gpa_le_n)
        grd_evbusu_gpa_le_var = sum((x - grd_evbusu_gpa_le_mean) ** 2 for x in grd_evbusu_gpa_le_scaled) / float(grd_evbusu_gpa_le_n)
        grd_evbusu_gpa_le_std = math.sqrt(grd_evbusu_gpa_le_var) or 1e-6
        grd_evbusu_gpa_le_outliers = sum(1 for x in grd_evbusu_gpa_le_scaled if abs(x - grd_evbusu_gpa_le_mean) > 2.0 * grd_evbusu_gpa_le_std)
        return {
            "entity": "GpaLedger",
            "metric": "gpa_points",
            "count": grd_evbusu_gpa_le_n,
            "mean": round(grd_evbusu_gpa_le_mean, 4),
            "std_dev": round(grd_evbusu_gpa_le_std, 4),
            "outliers": grd_evbusu_gpa_le_outliers,
        }

    def filter_gpa_ledger_above_evbusu(self, min_gpa_points: float = 25.0) -> List[GradingEventBusSubscriberGpaLedgerRecord]:
        """Return GpaLedger records in event_bus_subscriber where gpa_points_evbusu >= threshold."""
        return [r for r in self._grd_evbusu_gpa_le_registry.values() if r.gpa_points_evbusu >= min_gpa_points]

    def export_gpa_ledger_snapshot_evbusu(self) -> str:
        """Serialize GpaLedger event_bus_subscriber registry state as JSON snapshot."""
        grd_evbusu_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_evbusu_stage,
                "gpa_points": r.gpa_points_evbusu,
                "score": r.compute_gpa_ledger_score_evbusu(),
            }
            for r in self._grd_evbusu_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "event_bus_subscriber", "entity": "GpaLedger", "rows": grd_evbusu_gpa_le_rows}, indent=2)

@dataclass
class GradingEventBusSubscriberGradeAppealRecord:
    """Domain Event Bus Subscriber record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_evbusu_stage: str = "FINALIZED"
    z_score_evbusu: float = 4.4
    grd_evbusu_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "evbusu", "grade_appeal"])
    grd_evbusu_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_evbusu(self, weight: float = 1.16) -> float:
        """Evaluate evbusu weighted z_score score for GradeAppeal."""
        grd_evbusu_grade__raw = (self.z_score_evbusu * weight) + 0.4
        grd_evbusu_grade__clamped = max(4.0, min(57.0, grd_evbusu_grade__raw))
        return round(grd_evbusu_grade__clamped, 4)

    def validate_grade_appeal_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal event_bus_subscriber invariants and z_score bounds [4.0, 57.0]."""
        grd_evbusu_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_evbusu_grade__issues.append("GRD-evbusu-04: missing grade_appeal_id")
        if self.z_score_evbusu < 4.0 or self.z_score_evbusu > 57.0:
            grd_evbusu_grade__issues.append(f"GRD-evbusu-04: z_score={self.z_score_evbusu} outside [4.0, 57.0]")
        if self.grading_evbusu_stage not in GRD_EVENT_BUS_SUBSCRIBER_STATES:
            grd_evbusu_grade__issues.append(f"GRD-evbusu-04: invalid stage {self.grading_evbusu_stage}")
        return len(grd_evbusu_grade__issues) == 0, grd_evbusu_grade__issues


class GradingEventBusSubscriberGradeAppealProcessor:
    """Domain Event Bus Subscriber processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 57
    GRD_GRADE_APPEAL_FACTOR = 1.16

    def __init__(self):
        self._grd_evbusu_grade__registry: Dict[str, GradingEventBusSubscriberGradeAppealRecord] = {}
        self._grd_evbusu_grade__audit: List[str] = []

    def upsert_grade_appeal_evbusu(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingEventBusSubscriberGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in event_bus_subscriber."""
        grd_evbusu_grade__rec = GradingEventBusSubscriberGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_evbusu_stage=stage,
            z_score_evbusu=float(value),
        )
        self._grd_evbusu_grade__registry[rec_id] = grd_evbusu_grade__rec
        self._grd_evbusu_grade__audit.append(f"GRD:evbusu:GradeAppeal:{rec_id}={value:.2f}")
        return grd_evbusu_grade__rec

    def smooth_grade_appeal_series(self, grd_evbusu_grade__series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over GradeAppeal z_score time series."""
        if not grd_evbusu_grade__series:
            return {"entity": "GradeAppeal", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        grd_evbusu_grade__ema = grd_evbusu_grade__series[0] * self.GRD_GRADE_APPEAL_FACTOR
        grd_evbusu_grade__prev = grd_evbusu_grade__ema
        for grd_evbusu_grade__pt in grd_evbusu_grade__series[1:]:
            grd_evbusu_grade__prev = grd_evbusu_grade__ema
            grd_evbusu_grade__adj = (grd_evbusu_grade__pt * self.GRD_GRADE_APPEAL_FACTOR) + 0.4
            grd_evbusu_grade__ema = (alpha * grd_evbusu_grade__adj) + ((1.0 - alpha) * grd_evbusu_grade__ema)
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "ema": round(grd_evbusu_grade__ema, 4),
            "slope": round(grd_evbusu_grade__ema - grd_evbusu_grade__prev, 4),
        }

    def filter_grade_appeal_above_evbusu(self, min_z_score: float = 14.5) -> List[GradingEventBusSubscriberGradeAppealRecord]:
        """Return GradeAppeal records in event_bus_subscriber where z_score_evbusu >= threshold."""
        return [r for r in self._grd_evbusu_grade__registry.values() if r.z_score_evbusu >= min_z_score]

    def export_grade_appeal_snapshot_evbusu(self) -> str:
        """Serialize GradeAppeal event_bus_subscriber registry state as JSON snapshot."""
        grd_evbusu_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_evbusu_stage,
                "z_score": r.z_score_evbusu,
                "score": r.compute_grade_appeal_score_evbusu(),
            }
            for r in self._grd_evbusu_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "event_bus_subscriber", "entity": "GradeAppeal", "rows": grd_evbusu_grade__rows}, indent=2)

@dataclass
class GradingEventBusSubscriberScaleBoundaryRecord:
    """Domain Event Bus Subscriber record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_evbusu_stage: str = "COMPUTED"
    weighted_pct_evbusu: float = 18.6
    grd_evbusu_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "evbusu", "scale_boundary"])
    grd_evbusu_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_evbusu(self, weight: float = 1.33) -> float:
        """Evaluate evbusu weighted weighted_pct score for ScaleBoundary."""
        grd_evbusu_scale__raw = (self.weighted_pct_evbusu * weight) + 3.6
        grd_evbusu_scale__clamped = max(15.0, min(86.0, grd_evbusu_scale__raw))
        return round(grd_evbusu_scale__clamped, 4)

    def validate_scale_boundary_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary event_bus_subscriber invariants and weighted_pct bounds [15.0, 86.0]."""
        grd_evbusu_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_evbusu_scale__issues.append("GRD-evbusu-05: missing scale_boundary_id")
        if self.weighted_pct_evbusu < 15.0 or self.weighted_pct_evbusu > 86.0:
            grd_evbusu_scale__issues.append(f"GRD-evbusu-05: weighted_pct={self.weighted_pct_evbusu} outside [15.0, 86.0]")
        if self.grading_evbusu_stage not in GRD_EVENT_BUS_SUBSCRIBER_STATES:
            grd_evbusu_scale__issues.append(f"GRD-evbusu-05: invalid stage {self.grading_evbusu_stage}")
        return len(grd_evbusu_scale__issues) == 0, grd_evbusu_scale__issues


class GradingEventBusSubscriberScaleBoundaryProcessor:
    """Domain Event Bus Subscriber processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 86
    GRD_SCALE_BOUNDARY_FACTOR = 1.33

    def __init__(self):
        self._grd_evbusu_scale__registry: Dict[str, GradingEventBusSubscriberScaleBoundaryRecord] = {}
        self._grd_evbusu_scale__audit: List[str] = []

    def upsert_scale_boundary_evbusu(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingEventBusSubscriberScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in event_bus_subscriber."""
        grd_evbusu_scale__rec = GradingEventBusSubscriberScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_evbusu_stage=stage,
            weighted_pct_evbusu=float(value),
        )
        self._grd_evbusu_scale__registry[rec_id] = grd_evbusu_scale__rec
        self._grd_evbusu_scale__audit.append(f"GRD:evbusu:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_evbusu_scale__rec

    def quantiles_scale_boundary_band(self, grd_evbusu_scale__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScaleBoundary weighted_pct."""
        if not grd_evbusu_scale__values:
            return {"entity": "ScaleBoundary", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_evbusu_scale__sorted = sorted(round(v * self.GRD_SCALE_BOUNDARY_FACTOR + 3.6, 4) for v in grd_evbusu_scale__values)
        grd_evbusu_scale__k = len(grd_evbusu_scale__sorted) - 1
        grd_evbusu_scale__p25 = grd_evbusu_scale__sorted[int(0.25 * grd_evbusu_scale__k)]
        grd_evbusu_scale__p50 = grd_evbusu_scale__sorted[int(0.50 * grd_evbusu_scale__k)]
        grd_evbusu_scale__p90 = grd_evbusu_scale__sorted[int(0.90 * grd_evbusu_scale__k)]
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "p25": grd_evbusu_scale__p25,
            "p50": grd_evbusu_scale__p50,
            "p90": grd_evbusu_scale__p90,
        }

    def filter_scale_boundary_above_evbusu(self, min_weighted_pct: float = 29.0) -> List[GradingEventBusSubscriberScaleBoundaryRecord]:
        """Return ScaleBoundary records in event_bus_subscriber where weighted_pct_evbusu >= threshold."""
        return [r for r in self._grd_evbusu_scale__registry.values() if r.weighted_pct_evbusu >= min_weighted_pct]

    def export_scale_boundary_snapshot_evbusu(self) -> str:
        """Serialize ScaleBoundary event_bus_subscriber registry state as JSON snapshot."""
        grd_evbusu_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_evbusu_stage,
                "weighted_pct": r.weighted_pct_evbusu,
                "score": r.compute_scale_boundary_score_evbusu(),
            }
            for r in self._grd_evbusu_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "event_bus_subscriber", "entity": "ScaleBoundary", "rows": grd_evbusu_scale__rows}, indent=2)

@dataclass
class GradingEventBusSubscriberFinalTranscriptRecord:
    """Domain Event Bus Subscriber record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_evbusu_stage: str = "CURVED"
    curve_shift_evbusu: float = 3.1
    grd_evbusu_final__tags: List[str] = field(default_factory=lambda: ["GRD", "evbusu", "final_transcript"])
    grd_evbusu_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_evbusu(self, weight: float = 1.5) -> float:
        """Evaluate evbusu weighted curve_shift score for FinalTranscript."""
        grd_evbusu_final__raw = (self.curve_shift_evbusu * weight) + 2.1
        grd_evbusu_final__clamped = max(1.0, min(115.0, grd_evbusu_final__raw))
        return round(grd_evbusu_final__clamped, 4)

    def validate_final_transcript_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript event_bus_subscriber invariants and curve_shift bounds [1.0, 115.0]."""
        grd_evbusu_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_evbusu_final__issues.append("GRD-evbusu-06: missing final_transcript_id")
        if self.curve_shift_evbusu < 1.0 or self.curve_shift_evbusu > 115.0:
            grd_evbusu_final__issues.append(f"GRD-evbusu-06: curve_shift={self.curve_shift_evbusu} outside [1.0, 115.0]")
        if self.grading_evbusu_stage not in GRD_EVENT_BUS_SUBSCRIBER_STATES:
            grd_evbusu_final__issues.append(f"GRD-evbusu-06: invalid stage {self.grading_evbusu_stage}")
        return len(grd_evbusu_final__issues) == 0, grd_evbusu_final__issues


class GradingEventBusSubscriberFinalTranscriptProcessor:
    """Domain Event Bus Subscriber processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 115
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.5

    def __init__(self):
        self._grd_evbusu_final__registry: Dict[str, GradingEventBusSubscriberFinalTranscriptRecord] = {}
        self._grd_evbusu_final__audit: List[str] = []

    def upsert_final_transcript_evbusu(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingEventBusSubscriberFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in event_bus_subscriber."""
        grd_evbusu_final__rec = GradingEventBusSubscriberFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_evbusu_stage=stage,
            curve_shift_evbusu=float(value),
        )
        self._grd_evbusu_final__registry[rec_id] = grd_evbusu_final__rec
        self._grd_evbusu_final__audit.append(f"GRD:evbusu:FinalTranscript:{rec_id}={value:.2f}")
        return grd_evbusu_final__rec

    def audit_final_transcript_drift(self, grd_evbusu_final__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FinalTranscript threshold drift and integrity digest."""
        grd_evbusu_final__breaches = [x for x in grd_evbusu_final__obs if x < 1.0 or x > 115.0]
        grd_evbusu_final__digest_src = f"GRD:evbusu:FinalTranscript:{len(grd_evbusu_final__obs)}:{len(grd_evbusu_final__breaches)}"
        grd_evbusu_final__digest = hashlib.sha256(grd_evbusu_final__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_evbusu_final__ratio = round(len(grd_evbusu_final__breaches) / float(len(grd_evbusu_final__obs)), 4) if grd_evbusu_final__obs else 0.0
        return {
            "entity": "FinalTranscript",
            "total": len(grd_evbusu_final__obs),
            "breaches": len(grd_evbusu_final__breaches),
            "breach_ratio": grd_evbusu_final__ratio,
            "digest": grd_evbusu_final__digest,
        }

    def filter_final_transcript_above_evbusu(self, min_curve_shift: float = 18.5) -> List[GradingEventBusSubscriberFinalTranscriptRecord]:
        """Return FinalTranscript records in event_bus_subscriber where curve_shift_evbusu >= threshold."""
        return [r for r in self._grd_evbusu_final__registry.values() if r.curve_shift_evbusu >= min_curve_shift]

    def export_final_transcript_snapshot_evbusu(self) -> str:
        """Serialize FinalTranscript event_bus_subscriber registry state as JSON snapshot."""
        grd_evbusu_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_evbusu_stage,
                "curve_shift": r.curve_shift_evbusu,
                "score": r.compute_final_transcript_score_evbusu(),
            }
            for r in self._grd_evbusu_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "event_bus_subscriber", "entity": "FinalTranscript", "rows": grd_evbusu_final__rows}, indent=2)
