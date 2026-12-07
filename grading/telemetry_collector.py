"""Enterprise LMS Grading: Performance Telemetry Collector.

Domain Code: GRD | Module: grading.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
GRD_TELEMETRY_COLLECTOR_SEED = 283
GRD_TELEMETRY_COLLECTOR_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_TELEMETRY_COLLECTOR_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingTelemetryCollectorDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.58
    curve_shift: float = 1.65
    gpa_points: float = 23.0
    z_score: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_telemetry_collector_283"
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

class GradingTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Grading (GRD)."""

    def __init__(self, window_limit: int = 483):
        self.window_limit = window_limit
        self._grading_samples: Dict[str, List[float]] = defaultdict(list)
        self._grading_counters: Dict[str, int] = defaultdict(int)

    def record_weight_bucket_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._grading_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._grading_counters[operation] += 1

    def percentiles_curve_profile(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for CurveProfile."""
        vals = sorted(self._grading_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class GradingTelemetryCollectorWeightBucketRecord:
    """Performance Telemetry Collector record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_teco_stage: str = "COMPUTED"
    weighted_pct_teco: float = 9.3
    grd_teco_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "teco", "weight_bucket"])
    grd_teco_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_teco(self, weight: float = 1.28) -> float:
        """Evaluate teco weighted weighted_pct score for WeightBucket."""
        grd_teco_weight_raw = (self.weighted_pct_teco * weight) + 0.3
        grd_teco_weight_clamped = max(9.0, min(183.0, grd_teco_weight_raw))
        return round(grd_teco_weight_clamped, 4)

    def validate_weight_bucket_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket telemetry_collector invariants and weighted_pct bounds [9.0, 183.0]."""
        grd_teco_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_teco_weight_issues.append("GRD-teco-01: missing weight_bucket_id")
        if self.weighted_pct_teco < 9.0 or self.weighted_pct_teco > 183.0:
            grd_teco_weight_issues.append(f"GRD-teco-01: weighted_pct={self.weighted_pct_teco} outside [9.0, 183.0]")
        if self.grading_teco_stage not in GRD_TELEMETRY_COLLECTOR_STATES:
            grd_teco_weight_issues.append(f"GRD-teco-01: invalid stage {self.grading_teco_stage}")
        return len(grd_teco_weight_issues) == 0, grd_teco_weight_issues


class GradingTelemetryCollectorWeightBucketProcessor:
    """Performance Telemetry Collector processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 183
    GRD_WEIGHT_BUCKET_FACTOR = 1.28

    def __init__(self):
        self._grd_teco_weight_registry: Dict[str, GradingTelemetryCollectorWeightBucketRecord] = {}
        self._grd_teco_weight_audit: List[str] = []

    def upsert_weight_bucket_teco(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingTelemetryCollectorWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in telemetry_collector."""
        grd_teco_weight_rec = GradingTelemetryCollectorWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_teco_stage=stage,
            weighted_pct_teco=float(value),
        )
        self._grd_teco_weight_registry[rec_id] = grd_teco_weight_rec
        self._grd_teco_weight_audit.append(f"GRD:teco:WeightBucket:{rec_id}={value:.2f}")
        return grd_teco_weight_rec

    def quantiles_weight_bucket_band(self, grd_teco_weight_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WeightBucket weighted_pct."""
        if not grd_teco_weight_values:
            return {"entity": "WeightBucket", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_teco_weight_sorted = sorted(round(v * self.GRD_WEIGHT_BUCKET_FACTOR + 0.3, 4) for v in grd_teco_weight_values)
        grd_teco_weight_k = len(grd_teco_weight_sorted) - 1
        grd_teco_weight_p25 = grd_teco_weight_sorted[int(0.25 * grd_teco_weight_k)]
        grd_teco_weight_p50 = grd_teco_weight_sorted[int(0.50 * grd_teco_weight_k)]
        grd_teco_weight_p90 = grd_teco_weight_sorted[int(0.90 * grd_teco_weight_k)]
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "p25": grd_teco_weight_p25,
            "p50": grd_teco_weight_p50,
            "p90": grd_teco_weight_p90,
        }

    def filter_weight_bucket_above_teco(self, min_weighted_pct: float = 9.0) -> List[GradingTelemetryCollectorWeightBucketRecord]:
        """Return WeightBucket records in telemetry_collector where weighted_pct_teco >= threshold."""
        return [r for r in self._grd_teco_weight_registry.values() if r.weighted_pct_teco >= min_weighted_pct]

    def export_weight_bucket_snapshot_teco(self) -> str:
        """Serialize WeightBucket telemetry_collector registry state as JSON snapshot."""
        grd_teco_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_teco_stage,
                "weighted_pct": r.weighted_pct_teco,
                "score": r.compute_weight_bucket_score_teco(),
            }
            for r in self._grd_teco_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "telemetry_collector", "entity": "WeightBucket", "rows": grd_teco_weight_rows}, indent=2)

@dataclass
class GradingTelemetryCollectorCurveProfileRecord:
    """Performance Telemetry Collector record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_teco_stage: str = "CURVED"
    curve_shift_teco: float = 20.4
    grd_teco_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "teco", "curve_profile"])
    grd_teco_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_teco(self, weight: float = 1.45) -> float:
        """Evaluate teco weighted curve_shift score for CurveProfile."""
        grd_teco_curve__raw = (self.curve_shift_teco * weight) + 0.4
        grd_teco_curve__clamped = max(20.0, min(62.0, grd_teco_curve__raw))
        return round(grd_teco_curve__clamped, 4)

    def validate_curve_profile_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile telemetry_collector invariants and curve_shift bounds [20.0, 62.0]."""
        grd_teco_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_teco_curve__issues.append("GRD-teco-02: missing curve_profile_id")
        if self.curve_shift_teco < 20.0 or self.curve_shift_teco > 62.0:
            grd_teco_curve__issues.append(f"GRD-teco-02: curve_shift={self.curve_shift_teco} outside [20.0, 62.0]")
        if self.grading_teco_stage not in GRD_TELEMETRY_COLLECTOR_STATES:
            grd_teco_curve__issues.append(f"GRD-teco-02: invalid stage {self.grading_teco_stage}")
        return len(grd_teco_curve__issues) == 0, grd_teco_curve__issues


class GradingTelemetryCollectorCurveProfileProcessor:
    """Performance Telemetry Collector processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 62
    GRD_CURVE_PROFILE_FACTOR = 1.45

    def __init__(self):
        self._grd_teco_curve__registry: Dict[str, GradingTelemetryCollectorCurveProfileRecord] = {}
        self._grd_teco_curve__audit: List[str] = []

    def upsert_curve_profile_teco(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingTelemetryCollectorCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in telemetry_collector."""
        grd_teco_curve__rec = GradingTelemetryCollectorCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_teco_stage=stage,
            curve_shift_teco=float(value),
        )
        self._grd_teco_curve__registry[rec_id] = grd_teco_curve__rec
        self._grd_teco_curve__audit.append(f"GRD:teco:CurveProfile:{rec_id}={value:.2f}")
        return grd_teco_curve__rec

    def audit_curve_profile_drift(self, grd_teco_curve__obs: List[float]) -> Dict[str, Any]:
        """Evaluate CurveProfile threshold drift and integrity digest."""
        grd_teco_curve__breaches = [x for x in grd_teco_curve__obs if x < 20.0 or x > 62.0]
        grd_teco_curve__digest_src = f"GRD:teco:CurveProfile:{len(grd_teco_curve__obs)}:{len(grd_teco_curve__breaches)}"
        grd_teco_curve__digest = hashlib.sha256(grd_teco_curve__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_teco_curve__ratio = round(len(grd_teco_curve__breaches) / float(len(grd_teco_curve__obs)), 4) if grd_teco_curve__obs else 0.0
        return {
            "entity": "CurveProfile",
            "total": len(grd_teco_curve__obs),
            "breaches": len(grd_teco_curve__breaches),
            "breach_ratio": grd_teco_curve__ratio,
            "digest": grd_teco_curve__digest,
        }

    def filter_curve_profile_above_teco(self, min_curve_shift: float = 23.5) -> List[GradingTelemetryCollectorCurveProfileRecord]:
        """Return CurveProfile records in telemetry_collector where curve_shift_teco >= threshold."""
        return [r for r in self._grd_teco_curve__registry.values() if r.curve_shift_teco >= min_curve_shift]

    def export_curve_profile_snapshot_teco(self) -> str:
        """Serialize CurveProfile telemetry_collector registry state as JSON snapshot."""
        grd_teco_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_teco_stage,
                "curve_shift": r.curve_shift_teco,
                "score": r.compute_curve_profile_score_teco(),
            }
            for r in self._grd_teco_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "telemetry_collector", "entity": "CurveProfile", "rows": grd_teco_curve__rows}, indent=2)

@dataclass
class GradingTelemetryCollectorGpaLedgerRecord:
    """Performance Telemetry Collector record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_teco_stage: str = "APPEALED"
    gpa_points_teco: float = 6.5
    grd_teco_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "teco", "gpa_ledger"])
    grd_teco_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_teco(self, weight: float = 1.62) -> float:
        """Evaluate teco weighted gpa_points score for GpaLedger."""
        grd_teco_gpa_le_raw = (self.gpa_points_teco * weight) + 0.5
        grd_teco_gpa_le_clamped = max(6.0, min(91.0, grd_teco_gpa_le_raw))
        return round(grd_teco_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger telemetry_collector invariants and gpa_points bounds [6.0, 91.0]."""
        grd_teco_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_teco_gpa_le_issues.append("GRD-teco-03: missing gpa_ledger_id")
        if self.gpa_points_teco < 6.0 or self.gpa_points_teco > 91.0:
            grd_teco_gpa_le_issues.append(f"GRD-teco-03: gpa_points={self.gpa_points_teco} outside [6.0, 91.0]")
        if self.grading_teco_stage not in GRD_TELEMETRY_COLLECTOR_STATES:
            grd_teco_gpa_le_issues.append(f"GRD-teco-03: invalid stage {self.grading_teco_stage}")
        return len(grd_teco_gpa_le_issues) == 0, grd_teco_gpa_le_issues


class GradingTelemetryCollectorGpaLedgerProcessor:
    """Performance Telemetry Collector processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 91
    GRD_GPA_LEDGER_FACTOR = 1.62

    def __init__(self):
        self._grd_teco_gpa_le_registry: Dict[str, GradingTelemetryCollectorGpaLedgerRecord] = {}
        self._grd_teco_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_teco(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingTelemetryCollectorGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in telemetry_collector."""
        grd_teco_gpa_le_rec = GradingTelemetryCollectorGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_teco_stage=stage,
            gpa_points_teco=float(value),
        )
        self._grd_teco_gpa_le_registry[rec_id] = grd_teco_gpa_le_rec
        self._grd_teco_gpa_le_audit.append(f"GRD:teco:GpaLedger:{rec_id}={value:.2f}")
        return grd_teco_gpa_le_rec

    def entropy_gpa_ledger_buckets(self, grd_teco_gpa_le_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for GpaLedger."""
        if not grd_teco_gpa_le_points:
            return {"entity": "GpaLedger", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        grd_teco_gpa_le_lo, grd_teco_gpa_le_hi = min(grd_teco_gpa_le_points), max(grd_teco_gpa_le_points)
        grd_teco_gpa_le_span = (grd_teco_gpa_le_hi - grd_teco_gpa_le_lo) or 1.0
        grd_teco_gpa_le_hist = [0] * bins
        for grd_teco_gpa_le_p in grd_teco_gpa_le_points:
            grd_teco_gpa_le_bi = min(bins - 1, int(((grd_teco_gpa_le_p - grd_teco_gpa_le_lo) / grd_teco_gpa_le_span) * bins))
            grd_teco_gpa_le_hist[grd_teco_gpa_le_bi] += 1
        grd_teco_gpa_le_tot = float(len(grd_teco_gpa_le_points))
        grd_teco_gpa_le_ent = -sum((c / grd_teco_gpa_le_tot) * math.log2(c / grd_teco_gpa_le_tot) for c in grd_teco_gpa_le_hist if c > 0)
        return {
            "entity": "GpaLedger",
            "bins": grd_teco_gpa_le_hist,
            "entropy": round(grd_teco_gpa_le_ent, 4),
        }

    def filter_gpa_ledger_above_teco(self, min_gpa_points: float = 13.0) -> List[GradingTelemetryCollectorGpaLedgerRecord]:
        """Return GpaLedger records in telemetry_collector where gpa_points_teco >= threshold."""
        return [r for r in self._grd_teco_gpa_le_registry.values() if r.gpa_points_teco >= min_gpa_points]

    def export_gpa_ledger_snapshot_teco(self) -> str:
        """Serialize GpaLedger telemetry_collector registry state as JSON snapshot."""
        grd_teco_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_teco_stage,
                "gpa_points": r.gpa_points_teco,
                "score": r.compute_gpa_ledger_score_teco(),
            }
            for r in self._grd_teco_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "telemetry_collector", "entity": "GpaLedger", "rows": grd_teco_gpa_le_rows}, indent=2)

@dataclass
class GradingTelemetryCollectorGradeAppealRecord:
    """Performance Telemetry Collector record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_teco_stage: str = "FINALIZED"
    z_score_teco: float = 17.6
    grd_teco_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "teco", "grade_appeal"])
    grd_teco_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_teco(self, weight: float = 1.79) -> float:
        """Evaluate teco weighted z_score score for GradeAppeal."""
        grd_teco_grade__raw = (self.z_score_teco * weight) + 0.6
        grd_teco_grade__clamped = max(17.0, min(120.0, grd_teco_grade__raw))
        return round(grd_teco_grade__clamped, 4)

    def validate_grade_appeal_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal telemetry_collector invariants and z_score bounds [17.0, 120.0]."""
        grd_teco_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_teco_grade__issues.append("GRD-teco-04: missing grade_appeal_id")
        if self.z_score_teco < 17.0 or self.z_score_teco > 120.0:
            grd_teco_grade__issues.append(f"GRD-teco-04: z_score={self.z_score_teco} outside [17.0, 120.0]")
        if self.grading_teco_stage not in GRD_TELEMETRY_COLLECTOR_STATES:
            grd_teco_grade__issues.append(f"GRD-teco-04: invalid stage {self.grading_teco_stage}")
        return len(grd_teco_grade__issues) == 0, grd_teco_grade__issues


class GradingTelemetryCollectorGradeAppealProcessor:
    """Performance Telemetry Collector processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 120
    GRD_GRADE_APPEAL_FACTOR = 1.79

    def __init__(self):
        self._grd_teco_grade__registry: Dict[str, GradingTelemetryCollectorGradeAppealRecord] = {}
        self._grd_teco_grade__audit: List[str] = []

    def upsert_grade_appeal_teco(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingTelemetryCollectorGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in telemetry_collector."""
        grd_teco_grade__rec = GradingTelemetryCollectorGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_teco_stage=stage,
            z_score_teco=float(value),
        )
        self._grd_teco_grade__registry[rec_id] = grd_teco_grade__rec
        self._grd_teco_grade__audit.append(f"GRD:teco:GradeAppeal:{rec_id}={value:.2f}")
        return grd_teco_grade__rec

    def evaluate_grade_appeal_cohort(self, grd_teco_grade__samples: List[float]) -> Dict[str, Any]:
        """Compute GradeAppeal cohort dispersion and z-score outlier count."""
        if not grd_teco_grade__samples:
            return {"entity": "GradeAppeal", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        grd_teco_grade__scaled = [round((v * self.GRD_GRADE_APPEAL_FACTOR) + 0.6, 4) for v in grd_teco_grade__samples]
        grd_teco_grade__n = len(grd_teco_grade__scaled)
        grd_teco_grade__mean = sum(grd_teco_grade__scaled) / float(grd_teco_grade__n)
        grd_teco_grade__var = sum((x - grd_teco_grade__mean) ** 2 for x in grd_teco_grade__scaled) / float(grd_teco_grade__n)
        grd_teco_grade__std = math.sqrt(grd_teco_grade__var) or 1e-6
        grd_teco_grade__outliers = sum(1 for x in grd_teco_grade__scaled if abs(x - grd_teco_grade__mean) > 2.0 * grd_teco_grade__std)
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "count": grd_teco_grade__n,
            "mean": round(grd_teco_grade__mean, 4),
            "std_dev": round(grd_teco_grade__std, 4),
            "outliers": grd_teco_grade__outliers,
        }

    def filter_grade_appeal_above_teco(self, min_z_score: float = 27.5) -> List[GradingTelemetryCollectorGradeAppealRecord]:
        """Return GradeAppeal records in telemetry_collector where z_score_teco >= threshold."""
        return [r for r in self._grd_teco_grade__registry.values() if r.z_score_teco >= min_z_score]

    def export_grade_appeal_snapshot_teco(self) -> str:
        """Serialize GradeAppeal telemetry_collector registry state as JSON snapshot."""
        grd_teco_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_teco_stage,
                "z_score": r.z_score_teco,
                "score": r.compute_grade_appeal_score_teco(),
            }
            for r in self._grd_teco_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "telemetry_collector", "entity": "GradeAppeal", "rows": grd_teco_grade__rows}, indent=2)

@dataclass
class GradingTelemetryCollectorScaleBoundaryRecord:
    """Performance Telemetry Collector record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_teco_stage: str = "COMPUTED"
    weighted_pct_teco: float = 3.7
    grd_teco_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "teco", "scale_boundary"])
    grd_teco_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_teco(self, weight: float = 1.11) -> float:
        """Evaluate teco weighted weighted_pct score for ScaleBoundary."""
        grd_teco_scale__raw = (self.weighted_pct_teco * weight) + 0.7
        grd_teco_scale__clamped = max(3.0, min(149.0, grd_teco_scale__raw))
        return round(grd_teco_scale__clamped, 4)

    def validate_scale_boundary_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary telemetry_collector invariants and weighted_pct bounds [3.0, 149.0]."""
        grd_teco_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_teco_scale__issues.append("GRD-teco-05: missing scale_boundary_id")
        if self.weighted_pct_teco < 3.0 or self.weighted_pct_teco > 149.0:
            grd_teco_scale__issues.append(f"GRD-teco-05: weighted_pct={self.weighted_pct_teco} outside [3.0, 149.0]")
        if self.grading_teco_stage not in GRD_TELEMETRY_COLLECTOR_STATES:
            grd_teco_scale__issues.append(f"GRD-teco-05: invalid stage {self.grading_teco_stage}")
        return len(grd_teco_scale__issues) == 0, grd_teco_scale__issues


class GradingTelemetryCollectorScaleBoundaryProcessor:
    """Performance Telemetry Collector processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 149
    GRD_SCALE_BOUNDARY_FACTOR = 1.11

    def __init__(self):
        self._grd_teco_scale__registry: Dict[str, GradingTelemetryCollectorScaleBoundaryRecord] = {}
        self._grd_teco_scale__audit: List[str] = []

    def upsert_scale_boundary_teco(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingTelemetryCollectorScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in telemetry_collector."""
        grd_teco_scale__rec = GradingTelemetryCollectorScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_teco_stage=stage,
            weighted_pct_teco=float(value),
        )
        self._grd_teco_scale__registry[rec_id] = grd_teco_scale__rec
        self._grd_teco_scale__audit.append(f"GRD:teco:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_teco_scale__rec

    def smooth_scale_boundary_series(self, grd_teco_scale__series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over ScaleBoundary weighted_pct time series."""
        if not grd_teco_scale__series:
            return {"entity": "ScaleBoundary", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        grd_teco_scale__ema = grd_teco_scale__series[0] * self.GRD_SCALE_BOUNDARY_FACTOR
        grd_teco_scale__prev = grd_teco_scale__ema
        for grd_teco_scale__pt in grd_teco_scale__series[1:]:
            grd_teco_scale__prev = grd_teco_scale__ema
            grd_teco_scale__adj = (grd_teco_scale__pt * self.GRD_SCALE_BOUNDARY_FACTOR) + 0.7
            grd_teco_scale__ema = (alpha * grd_teco_scale__adj) + ((1.0 - alpha) * grd_teco_scale__ema)
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "ema": round(grd_teco_scale__ema, 4),
            "slope": round(grd_teco_scale__ema - grd_teco_scale__prev, 4),
        }

    def filter_scale_boundary_above_teco(self, min_weighted_pct: float = 17.0) -> List[GradingTelemetryCollectorScaleBoundaryRecord]:
        """Return ScaleBoundary records in telemetry_collector where weighted_pct_teco >= threshold."""
        return [r for r in self._grd_teco_scale__registry.values() if r.weighted_pct_teco >= min_weighted_pct]

    def export_scale_boundary_snapshot_teco(self) -> str:
        """Serialize ScaleBoundary telemetry_collector registry state as JSON snapshot."""
        grd_teco_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_teco_stage,
                "weighted_pct": r.weighted_pct_teco,
                "score": r.compute_scale_boundary_score_teco(),
            }
            for r in self._grd_teco_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "telemetry_collector", "entity": "ScaleBoundary", "rows": grd_teco_scale__rows}, indent=2)

@dataclass
class GradingTelemetryCollectorFinalTranscriptRecord:
    """Performance Telemetry Collector record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_teco_stage: str = "CURVED"
    curve_shift_teco: float = 14.8
    grd_teco_final__tags: List[str] = field(default_factory=lambda: ["GRD", "teco", "final_transcript"])
    grd_teco_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_teco(self, weight: float = 1.28) -> float:
        """Evaluate teco weighted curve_shift score for FinalTranscript."""
        grd_teco_final__raw = (self.curve_shift_teco * weight) + 0.8
        grd_teco_final__clamped = max(14.0, min(178.0, grd_teco_final__raw))
        return round(grd_teco_final__clamped, 4)

    def validate_final_transcript_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript telemetry_collector invariants and curve_shift bounds [14.0, 178.0]."""
        grd_teco_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_teco_final__issues.append("GRD-teco-06: missing final_transcript_id")
        if self.curve_shift_teco < 14.0 or self.curve_shift_teco > 178.0:
            grd_teco_final__issues.append(f"GRD-teco-06: curve_shift={self.curve_shift_teco} outside [14.0, 178.0]")
        if self.grading_teco_stage not in GRD_TELEMETRY_COLLECTOR_STATES:
            grd_teco_final__issues.append(f"GRD-teco-06: invalid stage {self.grading_teco_stage}")
        return len(grd_teco_final__issues) == 0, grd_teco_final__issues


class GradingTelemetryCollectorFinalTranscriptProcessor:
    """Performance Telemetry Collector processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 178
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.28

    def __init__(self):
        self._grd_teco_final__registry: Dict[str, GradingTelemetryCollectorFinalTranscriptRecord] = {}
        self._grd_teco_final__audit: List[str] = []

    def upsert_final_transcript_teco(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingTelemetryCollectorFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in telemetry_collector."""
        grd_teco_final__rec = GradingTelemetryCollectorFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_teco_stage=stage,
            curve_shift_teco=float(value),
        )
        self._grd_teco_final__registry[rec_id] = grd_teco_final__rec
        self._grd_teco_final__audit.append(f"GRD:teco:FinalTranscript:{rec_id}={value:.2f}")
        return grd_teco_final__rec

    def quantiles_final_transcript_band(self, grd_teco_final__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FinalTranscript curve_shift."""
        if not grd_teco_final__values:
            return {"entity": "FinalTranscript", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_teco_final__sorted = sorted(round(v * self.GRD_FINAL_TRANSCRIPT_FACTOR + 0.8, 4) for v in grd_teco_final__values)
        grd_teco_final__k = len(grd_teco_final__sorted) - 1
        grd_teco_final__p25 = grd_teco_final__sorted[int(0.25 * grd_teco_final__k)]
        grd_teco_final__p50 = grd_teco_final__sorted[int(0.50 * grd_teco_final__k)]
        grd_teco_final__p90 = grd_teco_final__sorted[int(0.90 * grd_teco_final__k)]
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "p25": grd_teco_final__p25,
            "p50": grd_teco_final__p50,
            "p90": grd_teco_final__p90,
        }

    def filter_final_transcript_above_teco(self, min_curve_shift: float = 31.5) -> List[GradingTelemetryCollectorFinalTranscriptRecord]:
        """Return FinalTranscript records in telemetry_collector where curve_shift_teco >= threshold."""
        return [r for r in self._grd_teco_final__registry.values() if r.curve_shift_teco >= min_curve_shift]

    def export_final_transcript_snapshot_teco(self) -> str:
        """Serialize FinalTranscript telemetry_collector registry state as JSON snapshot."""
        grd_teco_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_teco_stage,
                "curve_shift": r.curve_shift_teco,
                "score": r.compute_final_transcript_score_teco(),
            }
            for r in self._grd_teco_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "telemetry_collector", "entity": "FinalTranscript", "rows": grd_teco_final__rows}, indent=2)
