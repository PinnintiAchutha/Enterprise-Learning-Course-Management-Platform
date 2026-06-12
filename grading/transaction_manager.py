"""Enterprise LMS Grading: Transaction & Rollback Manager.

Domain Code: GRD | Module: grading.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_TRANSACTION_MANAGER_VERSION = "2.6.3"
GRD_TRANSACTION_MANAGER_SEED = 213
GRD_TRANSACTION_MANAGER_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_TRANSACTION_MANAGER_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingTransactionManagerDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.38
    curve_shift: float = 1.15
    gpa_points: float = 43.0
    z_score: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_transaction_manager_213"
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

class GradingTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Grading (GRD)."""

    def __init__(self):
        self._grading_locks: Dict[str, str] = {}
        self._grading_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_weight_bucket_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on WeightBucket resource_key for tx_id."""
        holder = self._grading_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._grading_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._grading_journal)
        return True

    def record_curve_profile_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._grading_journal.append((tx_id, key, dict(previous_state)))

    def rollback_curve_profile(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo CurveProfile mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._grading_journal) > mark:
            j_tx, j_key, prev = self._grading_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._grading_locks.items() if v == tx_id]:
            del self._grading_locks[rk]
        return reverted

@dataclass
class GradingTransactionManagerWeightBucketRecord:
    """Transaction & Rollback Manager record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_trma_stage: str = "COMPUTED"
    weighted_pct_trma: float = 16.8
    grd_trma_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "trma", "weight_bucket"])
    grd_trma_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_trma(self, weight: float = 1.43) -> float:
        """Evaluate trma weighted weighted_pct score for WeightBucket."""
        grd_trma_weight_raw = (self.weighted_pct_trma * weight) + 2.8
        grd_trma_weight_clamped = max(14.0, min(113.0, grd_trma_weight_raw))
        return round(grd_trma_weight_clamped, 4)

    def validate_weight_bucket_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket transaction_manager invariants and weighted_pct bounds [14.0, 113.0]."""
        grd_trma_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_trma_weight_issues.append("GRD-trma-01: missing weight_bucket_id")
        if self.weighted_pct_trma < 14.0 or self.weighted_pct_trma > 113.0:
            grd_trma_weight_issues.append(f"GRD-trma-01: weighted_pct={self.weighted_pct_trma} outside [14.0, 113.0]")
        if self.grading_trma_stage not in GRD_TRANSACTION_MANAGER_STATES:
            grd_trma_weight_issues.append(f"GRD-trma-01: invalid stage {self.grading_trma_stage}")
        return len(grd_trma_weight_issues) == 0, grd_trma_weight_issues


class GradingTransactionManagerWeightBucketProcessor:
    """Transaction & Rollback Manager processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 113
    GRD_WEIGHT_BUCKET_FACTOR = 1.43

    def __init__(self):
        self._grd_trma_weight_registry: Dict[str, GradingTransactionManagerWeightBucketRecord] = {}
        self._grd_trma_weight_audit: List[str] = []

    def upsert_weight_bucket_trma(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingTransactionManagerWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in transaction_manager."""
        grd_trma_weight_rec = GradingTransactionManagerWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_trma_stage=stage,
            weighted_pct_trma=float(value),
        )
        self._grd_trma_weight_registry[rec_id] = grd_trma_weight_rec
        self._grd_trma_weight_audit.append(f"GRD:trma:WeightBucket:{rec_id}={value:.2f}")
        return grd_trma_weight_rec

    def quantiles_weight_bucket_band(self, grd_trma_weight_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WeightBucket weighted_pct."""
        if not grd_trma_weight_values:
            return {"entity": "WeightBucket", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_trma_weight_sorted = sorted(round(v * self.GRD_WEIGHT_BUCKET_FACTOR + 2.8, 4) for v in grd_trma_weight_values)
        grd_trma_weight_k = len(grd_trma_weight_sorted) - 1
        grd_trma_weight_p25 = grd_trma_weight_sorted[int(0.25 * grd_trma_weight_k)]
        grd_trma_weight_p50 = grd_trma_weight_sorted[int(0.50 * grd_trma_weight_k)]
        grd_trma_weight_p90 = grd_trma_weight_sorted[int(0.90 * grd_trma_weight_k)]
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "p25": grd_trma_weight_p25,
            "p50": grd_trma_weight_p50,
            "p90": grd_trma_weight_p90,
        }

    def filter_weight_bucket_above_trma(self, min_weighted_pct: float = 14.0) -> List[GradingTransactionManagerWeightBucketRecord]:
        """Return WeightBucket records in transaction_manager where weighted_pct_trma >= threshold."""
        return [r for r in self._grd_trma_weight_registry.values() if r.weighted_pct_trma >= min_weighted_pct]

    def export_weight_bucket_snapshot_trma(self) -> str:
        """Serialize WeightBucket transaction_manager registry state as JSON snapshot."""
        grd_trma_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_trma_stage,
                "weighted_pct": r.weighted_pct_trma,
                "score": r.compute_weight_bucket_score_trma(),
            }
            for r in self._grd_trma_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "transaction_manager", "entity": "WeightBucket", "rows": grd_trma_weight_rows}, indent=2)

@dataclass
class GradingTransactionManagerCurveProfileRecord:
    """Transaction & Rollback Manager record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_trma_stage: str = "CURVED"
    curve_shift_trma: float = 25.6
    grd_trma_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "trma", "curve_profile"])
    grd_trma_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_trma(self, weight: float = 1.6) -> float:
        """Evaluate trma weighted curve_shift score for CurveProfile."""
        grd_trma_curve__raw = (self.curve_shift_trma * weight) + 0.6
        grd_trma_curve__clamped = max(25.0, min(142.0, grd_trma_curve__raw))
        return round(grd_trma_curve__clamped, 4)

    def validate_curve_profile_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile transaction_manager invariants and curve_shift bounds [25.0, 142.0]."""
        grd_trma_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_trma_curve__issues.append("GRD-trma-02: missing curve_profile_id")
        if self.curve_shift_trma < 25.0 or self.curve_shift_trma > 142.0:
            grd_trma_curve__issues.append(f"GRD-trma-02: curve_shift={self.curve_shift_trma} outside [25.0, 142.0]")
        if self.grading_trma_stage not in GRD_TRANSACTION_MANAGER_STATES:
            grd_trma_curve__issues.append(f"GRD-trma-02: invalid stage {self.grading_trma_stage}")
        return len(grd_trma_curve__issues) == 0, grd_trma_curve__issues


class GradingTransactionManagerCurveProfileProcessor:
    """Transaction & Rollback Manager processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 142
    GRD_CURVE_PROFILE_FACTOR = 1.6

    def __init__(self):
        self._grd_trma_curve__registry: Dict[str, GradingTransactionManagerCurveProfileRecord] = {}
        self._grd_trma_curve__audit: List[str] = []

    def upsert_curve_profile_trma(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingTransactionManagerCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in transaction_manager."""
        grd_trma_curve__rec = GradingTransactionManagerCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_trma_stage=stage,
            curve_shift_trma=float(value),
        )
        self._grd_trma_curve__registry[rec_id] = grd_trma_curve__rec
        self._grd_trma_curve__audit.append(f"GRD:trma:CurveProfile:{rec_id}={value:.2f}")
        return grd_trma_curve__rec

    def audit_curve_profile_drift(self, grd_trma_curve__obs: List[float]) -> Dict[str, Any]:
        """Evaluate CurveProfile threshold drift and integrity digest."""
        grd_trma_curve__breaches = [x for x in grd_trma_curve__obs if x < 25.0 or x > 142.0]
        grd_trma_curve__digest_src = f"GRD:trma:CurveProfile:{len(grd_trma_curve__obs)}:{len(grd_trma_curve__breaches)}"
        grd_trma_curve__digest = hashlib.sha256(grd_trma_curve__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_trma_curve__ratio = round(len(grd_trma_curve__breaches) / float(len(grd_trma_curve__obs)), 4) if grd_trma_curve__obs else 0.0
        return {
            "entity": "CurveProfile",
            "total": len(grd_trma_curve__obs),
            "breaches": len(grd_trma_curve__breaches),
            "breach_ratio": grd_trma_curve__ratio,
            "digest": grd_trma_curve__digest,
        }

    def filter_curve_profile_above_trma(self, min_curve_shift: float = 28.5) -> List[GradingTransactionManagerCurveProfileRecord]:
        """Return CurveProfile records in transaction_manager where curve_shift_trma >= threshold."""
        return [r for r in self._grd_trma_curve__registry.values() if r.curve_shift_trma >= min_curve_shift]

    def export_curve_profile_snapshot_trma(self) -> str:
        """Serialize CurveProfile transaction_manager registry state as JSON snapshot."""
        grd_trma_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_trma_stage,
                "curve_shift": r.curve_shift_trma,
                "score": r.compute_curve_profile_score_trma(),
            }
            for r in self._grd_trma_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "transaction_manager", "entity": "CurveProfile", "rows": grd_trma_curve__rows}, indent=2)

@dataclass
class GradingTransactionManagerGpaLedgerRecord:
    """Transaction & Rollback Manager record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_trma_stage: str = "APPEALED"
    gpa_points_trma: float = 14.1
    grd_trma_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "trma", "gpa_ledger"])
    grd_trma_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_trma(self, weight: float = 1.77) -> float:
        """Evaluate trma weighted gpa_points score for GpaLedger."""
        grd_trma_gpa_le_raw = (self.gpa_points_trma * weight) + 3.1
        grd_trma_gpa_le_clamped = max(11.0, min(171.0, grd_trma_gpa_le_raw))
        return round(grd_trma_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger transaction_manager invariants and gpa_points bounds [11.0, 171.0]."""
        grd_trma_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_trma_gpa_le_issues.append("GRD-trma-03: missing gpa_ledger_id")
        if self.gpa_points_trma < 11.0 or self.gpa_points_trma > 171.0:
            grd_trma_gpa_le_issues.append(f"GRD-trma-03: gpa_points={self.gpa_points_trma} outside [11.0, 171.0]")
        if self.grading_trma_stage not in GRD_TRANSACTION_MANAGER_STATES:
            grd_trma_gpa_le_issues.append(f"GRD-trma-03: invalid stage {self.grading_trma_stage}")
        return len(grd_trma_gpa_le_issues) == 0, grd_trma_gpa_le_issues


class GradingTransactionManagerGpaLedgerProcessor:
    """Transaction & Rollback Manager processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 171
    GRD_GPA_LEDGER_FACTOR = 1.77

    def __init__(self):
        self._grd_trma_gpa_le_registry: Dict[str, GradingTransactionManagerGpaLedgerRecord] = {}
        self._grd_trma_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_trma(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingTransactionManagerGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in transaction_manager."""
        grd_trma_gpa_le_rec = GradingTransactionManagerGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_trma_stage=stage,
            gpa_points_trma=float(value),
        )
        self._grd_trma_gpa_le_registry[rec_id] = grd_trma_gpa_le_rec
        self._grd_trma_gpa_le_audit.append(f"GRD:trma:GpaLedger:{rec_id}={value:.2f}")
        return grd_trma_gpa_le_rec

    def entropy_gpa_ledger_buckets(self, grd_trma_gpa_le_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for GpaLedger."""
        if not grd_trma_gpa_le_points:
            return {"entity": "GpaLedger", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        grd_trma_gpa_le_lo, grd_trma_gpa_le_hi = min(grd_trma_gpa_le_points), max(grd_trma_gpa_le_points)
        grd_trma_gpa_le_span = (grd_trma_gpa_le_hi - grd_trma_gpa_le_lo) or 1.0
        grd_trma_gpa_le_hist = [0] * bins
        for grd_trma_gpa_le_p in grd_trma_gpa_le_points:
            grd_trma_gpa_le_bi = min(bins - 1, int(((grd_trma_gpa_le_p - grd_trma_gpa_le_lo) / grd_trma_gpa_le_span) * bins))
            grd_trma_gpa_le_hist[grd_trma_gpa_le_bi] += 1
        grd_trma_gpa_le_tot = float(len(grd_trma_gpa_le_points))
        grd_trma_gpa_le_ent = -sum((c / grd_trma_gpa_le_tot) * math.log2(c / grd_trma_gpa_le_tot) for c in grd_trma_gpa_le_hist if c > 0)
        return {
            "entity": "GpaLedger",
            "bins": grd_trma_gpa_le_hist,
            "entropy": round(grd_trma_gpa_le_ent, 4),
        }

    def filter_gpa_ledger_above_trma(self, min_gpa_points: float = 18.0) -> List[GradingTransactionManagerGpaLedgerRecord]:
        """Return GpaLedger records in transaction_manager where gpa_points_trma >= threshold."""
        return [r for r in self._grd_trma_gpa_le_registry.values() if r.gpa_points_trma >= min_gpa_points]

    def export_gpa_ledger_snapshot_trma(self) -> str:
        """Serialize GpaLedger transaction_manager registry state as JSON snapshot."""
        grd_trma_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_trma_stage,
                "gpa_points": r.gpa_points_trma,
                "score": r.compute_gpa_ledger_score_trma(),
            }
            for r in self._grd_trma_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "transaction_manager", "entity": "GpaLedger", "rows": grd_trma_gpa_le_rows}, indent=2)

@dataclass
class GradingTransactionManagerGradeAppealRecord:
    """Transaction & Rollback Manager record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_trma_stage: str = "FINALIZED"
    z_score_trma: float = 22.9
    grd_trma_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "trma", "grade_appeal"])
    grd_trma_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_trma(self, weight: float = 1.09) -> float:
        """Evaluate trma weighted z_score score for GradeAppeal."""
        grd_trma_grade__raw = (self.z_score_trma * weight) + 0.9
        grd_trma_grade__clamped = max(22.0, min(50.0, grd_trma_grade__raw))
        return round(grd_trma_grade__clamped, 4)

    def validate_grade_appeal_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal transaction_manager invariants and z_score bounds [22.0, 50.0]."""
        grd_trma_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_trma_grade__issues.append("GRD-trma-04: missing grade_appeal_id")
        if self.z_score_trma < 22.0 or self.z_score_trma > 50.0:
            grd_trma_grade__issues.append(f"GRD-trma-04: z_score={self.z_score_trma} outside [22.0, 50.0]")
        if self.grading_trma_stage not in GRD_TRANSACTION_MANAGER_STATES:
            grd_trma_grade__issues.append(f"GRD-trma-04: invalid stage {self.grading_trma_stage}")
        return len(grd_trma_grade__issues) == 0, grd_trma_grade__issues


class GradingTransactionManagerGradeAppealProcessor:
    """Transaction & Rollback Manager processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 50
    GRD_GRADE_APPEAL_FACTOR = 1.09

    def __init__(self):
        self._grd_trma_grade__registry: Dict[str, GradingTransactionManagerGradeAppealRecord] = {}
        self._grd_trma_grade__audit: List[str] = []

    def upsert_grade_appeal_trma(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingTransactionManagerGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in transaction_manager."""
        grd_trma_grade__rec = GradingTransactionManagerGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_trma_stage=stage,
            z_score_trma=float(value),
        )
        self._grd_trma_grade__registry[rec_id] = grd_trma_grade__rec
        self._grd_trma_grade__audit.append(f"GRD:trma:GradeAppeal:{rec_id}={value:.2f}")
        return grd_trma_grade__rec

    def evaluate_grade_appeal_cohort(self, grd_trma_grade__samples: List[float]) -> Dict[str, Any]:
        """Compute GradeAppeal cohort dispersion and z-score outlier count."""
        if not grd_trma_grade__samples:
            return {"entity": "GradeAppeal", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        grd_trma_grade__scaled = [round((v * self.GRD_GRADE_APPEAL_FACTOR) + 0.9, 4) for v in grd_trma_grade__samples]
        grd_trma_grade__n = len(grd_trma_grade__scaled)
        grd_trma_grade__mean = sum(grd_trma_grade__scaled) / float(grd_trma_grade__n)
        grd_trma_grade__var = sum((x - grd_trma_grade__mean) ** 2 for x in grd_trma_grade__scaled) / float(grd_trma_grade__n)
        grd_trma_grade__std = math.sqrt(grd_trma_grade__var) or 1e-6
        grd_trma_grade__outliers = sum(1 for x in grd_trma_grade__scaled if abs(x - grd_trma_grade__mean) > 2.0 * grd_trma_grade__std)
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "count": grd_trma_grade__n,
            "mean": round(grd_trma_grade__mean, 4),
            "std_dev": round(grd_trma_grade__std, 4),
            "outliers": grd_trma_grade__outliers,
        }

    def filter_grade_appeal_above_trma(self, min_z_score: float = 32.5) -> List[GradingTransactionManagerGradeAppealRecord]:
        """Return GradeAppeal records in transaction_manager where z_score_trma >= threshold."""
        return [r for r in self._grd_trma_grade__registry.values() if r.z_score_trma >= min_z_score]

    def export_grade_appeal_snapshot_trma(self) -> str:
        """Serialize GradeAppeal transaction_manager registry state as JSON snapshot."""
        grd_trma_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_trma_stage,
                "z_score": r.z_score_trma,
                "score": r.compute_grade_appeal_score_trma(),
            }
            for r in self._grd_trma_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "transaction_manager", "entity": "GradeAppeal", "rows": grd_trma_grade__rows}, indent=2)

@dataclass
class GradingTransactionManagerScaleBoundaryRecord:
    """Transaction & Rollback Manager record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_trma_stage: str = "COMPUTED"
    weighted_pct_trma: float = 11.4
    grd_trma_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "trma", "scale_boundary"])
    grd_trma_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_trma(self, weight: float = 1.26) -> float:
        """Evaluate trma weighted weighted_pct score for ScaleBoundary."""
        grd_trma_scale__raw = (self.weighted_pct_trma * weight) + 3.4
        grd_trma_scale__clamped = max(8.0, min(79.0, grd_trma_scale__raw))
        return round(grd_trma_scale__clamped, 4)

    def validate_scale_boundary_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary transaction_manager invariants and weighted_pct bounds [8.0, 79.0]."""
        grd_trma_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_trma_scale__issues.append("GRD-trma-05: missing scale_boundary_id")
        if self.weighted_pct_trma < 8.0 or self.weighted_pct_trma > 79.0:
            grd_trma_scale__issues.append(f"GRD-trma-05: weighted_pct={self.weighted_pct_trma} outside [8.0, 79.0]")
        if self.grading_trma_stage not in GRD_TRANSACTION_MANAGER_STATES:
            grd_trma_scale__issues.append(f"GRD-trma-05: invalid stage {self.grading_trma_stage}")
        return len(grd_trma_scale__issues) == 0, grd_trma_scale__issues


class GradingTransactionManagerScaleBoundaryProcessor:
    """Transaction & Rollback Manager processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 79
    GRD_SCALE_BOUNDARY_FACTOR = 1.26

    def __init__(self):
        self._grd_trma_scale__registry: Dict[str, GradingTransactionManagerScaleBoundaryRecord] = {}
        self._grd_trma_scale__audit: List[str] = []

    def upsert_scale_boundary_trma(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingTransactionManagerScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in transaction_manager."""
        grd_trma_scale__rec = GradingTransactionManagerScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_trma_stage=stage,
            weighted_pct_trma=float(value),
        )
        self._grd_trma_scale__registry[rec_id] = grd_trma_scale__rec
        self._grd_trma_scale__audit.append(f"GRD:trma:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_trma_scale__rec

    def smooth_scale_boundary_series(self, grd_trma_scale__series: List[float], alpha: float = 0.52) -> Dict[str, Any]:
        """Apply exponential smoothing over ScaleBoundary weighted_pct time series."""
        if not grd_trma_scale__series:
            return {"entity": "ScaleBoundary", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        grd_trma_scale__ema = grd_trma_scale__series[0] * self.GRD_SCALE_BOUNDARY_FACTOR
        grd_trma_scale__prev = grd_trma_scale__ema
        for grd_trma_scale__pt in grd_trma_scale__series[1:]:
            grd_trma_scale__prev = grd_trma_scale__ema
            grd_trma_scale__adj = (grd_trma_scale__pt * self.GRD_SCALE_BOUNDARY_FACTOR) + 3.4
            grd_trma_scale__ema = (alpha * grd_trma_scale__adj) + ((1.0 - alpha) * grd_trma_scale__ema)
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "ema": round(grd_trma_scale__ema, 4),
            "slope": round(grd_trma_scale__ema - grd_trma_scale__prev, 4),
        }

    def filter_scale_boundary_above_trma(self, min_weighted_pct: float = 22.0) -> List[GradingTransactionManagerScaleBoundaryRecord]:
        """Return ScaleBoundary records in transaction_manager where weighted_pct_trma >= threshold."""
        return [r for r in self._grd_trma_scale__registry.values() if r.weighted_pct_trma >= min_weighted_pct]

    def export_scale_boundary_snapshot_trma(self) -> str:
        """Serialize ScaleBoundary transaction_manager registry state as JSON snapshot."""
        grd_trma_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_trma_stage,
                "weighted_pct": r.weighted_pct_trma,
                "score": r.compute_scale_boundary_score_trma(),
            }
            for r in self._grd_trma_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "transaction_manager", "entity": "ScaleBoundary", "rows": grd_trma_scale__rows}, indent=2)

@dataclass
class GradingTransactionManagerFinalTranscriptRecord:
    """Transaction & Rollback Manager record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_trma_stage: str = "CURVED"
    curve_shift_trma: float = 20.2
    grd_trma_final__tags: List[str] = field(default_factory=lambda: ["GRD", "trma", "final_transcript"])
    grd_trma_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_trma(self, weight: float = 1.43) -> float:
        """Evaluate trma weighted curve_shift score for FinalTranscript."""
        grd_trma_final__raw = (self.curve_shift_trma * weight) + 1.2
        grd_trma_final__clamped = max(19.0, min(108.0, grd_trma_final__raw))
        return round(grd_trma_final__clamped, 4)

    def validate_final_transcript_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript transaction_manager invariants and curve_shift bounds [19.0, 108.0]."""
        grd_trma_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_trma_final__issues.append("GRD-trma-06: missing final_transcript_id")
        if self.curve_shift_trma < 19.0 or self.curve_shift_trma > 108.0:
            grd_trma_final__issues.append(f"GRD-trma-06: curve_shift={self.curve_shift_trma} outside [19.0, 108.0]")
        if self.grading_trma_stage not in GRD_TRANSACTION_MANAGER_STATES:
            grd_trma_final__issues.append(f"GRD-trma-06: invalid stage {self.grading_trma_stage}")
        return len(grd_trma_final__issues) == 0, grd_trma_final__issues


class GradingTransactionManagerFinalTranscriptProcessor:
    """Transaction & Rollback Manager processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 108
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.43

    def __init__(self):
        self._grd_trma_final__registry: Dict[str, GradingTransactionManagerFinalTranscriptRecord] = {}
        self._grd_trma_final__audit: List[str] = []

    def upsert_final_transcript_trma(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingTransactionManagerFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in transaction_manager."""
        grd_trma_final__rec = GradingTransactionManagerFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_trma_stage=stage,
            curve_shift_trma=float(value),
        )
        self._grd_trma_final__registry[rec_id] = grd_trma_final__rec
        self._grd_trma_final__audit.append(f"GRD:trma:FinalTranscript:{rec_id}={value:.2f}")
        return grd_trma_final__rec

    def quantiles_final_transcript_band(self, grd_trma_final__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FinalTranscript curve_shift."""
        if not grd_trma_final__values:
            return {"entity": "FinalTranscript", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_trma_final__sorted = sorted(round(v * self.GRD_FINAL_TRANSCRIPT_FACTOR + 1.2, 4) for v in grd_trma_final__values)
        grd_trma_final__k = len(grd_trma_final__sorted) - 1
        grd_trma_final__p25 = grd_trma_final__sorted[int(0.25 * grd_trma_final__k)]
        grd_trma_final__p50 = grd_trma_final__sorted[int(0.50 * grd_trma_final__k)]
        grd_trma_final__p90 = grd_trma_final__sorted[int(0.90 * grd_trma_final__k)]
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "p25": grd_trma_final__p25,
            "p50": grd_trma_final__p50,
            "p90": grd_trma_final__p90,
        }

    def filter_final_transcript_above_trma(self, min_curve_shift: float = 36.5) -> List[GradingTransactionManagerFinalTranscriptRecord]:
        """Return FinalTranscript records in transaction_manager where curve_shift_trma >= threshold."""
        return [r for r in self._grd_trma_final__registry.values() if r.curve_shift_trma >= min_curve_shift]

    def export_final_transcript_snapshot_trma(self) -> str:
        """Serialize FinalTranscript transaction_manager registry state as JSON snapshot."""
        grd_trma_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_trma_stage,
                "curve_shift": r.curve_shift_trma,
                "score": r.compute_final_transcript_score_trma(),
            }
            for r in self._grd_trma_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "transaction_manager", "entity": "FinalTranscript", "rows": grd_trma_final__rows}, indent=2)
