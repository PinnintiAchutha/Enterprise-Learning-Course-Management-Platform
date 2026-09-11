"""Enterprise LMS Grading: Finite State Machine Engine.

Domain Code: GRD | Module: grading.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
GRD_WORKFLOW_STATE_MACHINE_SEED = 311
GRD_WORKFLOW_STATE_MACHINE_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_WORKFLOW_STATE_MACHINE_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingWorkflowStateMachineDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.36
    curve_shift: float = 1.55
    gpa_points: float = 51.0
    z_score: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_workflow_state_machine_311"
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

class GradingWorkflowStateMachineMachine:
    """Deterministic finite state machine for Grading (GRD)."""

    TRANSITIONS_GRD: Dict[str, Set[str]] = {
        "COMPUTED": {"CURVED", "FINALIZED"},
        "CURVED": {"APPEALED", "FINALIZED"},
        "APPEALED": {"FINALIZED", "CURVED"},
        "FINALIZED": set(),
    }

    def __init__(self):
        self._grading_states: Dict[str, str] = {}
        self._grading_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_weight_bucket_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_curve_profile(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for CurveProfile to target_state."""
        current = self._grading_states.get(entity_id, "COMPUTED")
        allowed = self.TRANSITIONS_GRD.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed grading transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked grading transition {current} -> {target_state}"
        self._grading_states[entity_id] = target_state
        self._grading_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class GradingWorkflowStateMachineWeightBucketRecord:
    """Finite State Machine Engine record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_wostma_stage: str = "COMPUTED"
    weighted_pct_wostma: float = 16.0
    grd_wostma_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "wostma", "weight_bucket"])
    grd_wostma_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_wostma(self, weight: float = 1.56) -> float:
        """Evaluate wostma weighted weighted_pct score for WeightBucket."""
        grd_wostma_weight_raw = (self.weighted_pct_wostma * weight) + 4.0
        grd_wostma_weight_clamped = max(12.0, min(61.0, grd_wostma_weight_raw))
        return round(grd_wostma_weight_clamped, 4)

    def validate_weight_bucket_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket workflow_state_machine invariants and weighted_pct bounds [12.0, 61.0]."""
        grd_wostma_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_wostma_weight_issues.append("GRD-wostma-01: missing weight_bucket_id")
        if self.weighted_pct_wostma < 12.0 or self.weighted_pct_wostma > 61.0:
            grd_wostma_weight_issues.append(f"GRD-wostma-01: weighted_pct={self.weighted_pct_wostma} outside [12.0, 61.0]")
        if self.grading_wostma_stage not in GRD_WORKFLOW_STATE_MACHINE_STATES:
            grd_wostma_weight_issues.append(f"GRD-wostma-01: invalid stage {self.grading_wostma_stage}")
        return len(grd_wostma_weight_issues) == 0, grd_wostma_weight_issues


class GradingWorkflowStateMachineWeightBucketProcessor:
    """Finite State Machine Engine processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 61
    GRD_WEIGHT_BUCKET_FACTOR = 1.56

    def __init__(self):
        self._grd_wostma_weight_registry: Dict[str, GradingWorkflowStateMachineWeightBucketRecord] = {}
        self._grd_wostma_weight_audit: List[str] = []

    def upsert_weight_bucket_wostma(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingWorkflowStateMachineWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in workflow_state_machine."""
        grd_wostma_weight_rec = GradingWorkflowStateMachineWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_wostma_stage=stage,
            weighted_pct_wostma=float(value),
        )
        self._grd_wostma_weight_registry[rec_id] = grd_wostma_weight_rec
        self._grd_wostma_weight_audit.append(f"GRD:wostma:WeightBucket:{rec_id}={value:.2f}")
        return grd_wostma_weight_rec

    def smooth_weight_bucket_series(self, grd_wostma_weight_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over WeightBucket weighted_pct time series."""
        if not grd_wostma_weight_series:
            return {"entity": "WeightBucket", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        grd_wostma_weight_ema = grd_wostma_weight_series[0] * self.GRD_WEIGHT_BUCKET_FACTOR
        grd_wostma_weight_prev = grd_wostma_weight_ema
        for grd_wostma_weight_pt in grd_wostma_weight_series[1:]:
            grd_wostma_weight_prev = grd_wostma_weight_ema
            grd_wostma_weight_adj = (grd_wostma_weight_pt * self.GRD_WEIGHT_BUCKET_FACTOR) + 4.0
            grd_wostma_weight_ema = (alpha * grd_wostma_weight_adj) + ((1.0 - alpha) * grd_wostma_weight_ema)
        return {
            "entity": "WeightBucket",
            "metric": "weighted_pct",
            "ema": round(grd_wostma_weight_ema, 4),
            "slope": round(grd_wostma_weight_ema - grd_wostma_weight_prev, 4),
        }

    def filter_weight_bucket_above_wostma(self, min_weighted_pct: float = 12.0) -> List[GradingWorkflowStateMachineWeightBucketRecord]:
        """Return WeightBucket records in workflow_state_machine where weighted_pct_wostma >= threshold."""
        return [r for r in self._grd_wostma_weight_registry.values() if r.weighted_pct_wostma >= min_weighted_pct]

    def export_weight_bucket_snapshot_wostma(self) -> str:
        """Serialize WeightBucket workflow_state_machine registry state as JSON snapshot."""
        grd_wostma_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_wostma_stage,
                "weighted_pct": r.weighted_pct_wostma,
                "score": r.compute_weight_bucket_score_wostma(),
            }
            for r in self._grd_wostma_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "workflow_state_machine", "entity": "WeightBucket", "rows": grd_wostma_weight_rows}, indent=2)

@dataclass
class GradingWorkflowStateMachineCurveProfileRecord:
    """Finite State Machine Engine record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_wostma_stage: str = "CURVED"
    curve_shift_wostma: float = 25.2
    grd_wostma_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "wostma", "curve_profile"])
    grd_wostma_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_wostma(self, weight: float = 1.73) -> float:
        """Evaluate wostma weighted curve_shift score for CurveProfile."""
        grd_wostma_curve__raw = (self.curve_shift_wostma * weight) + 2.2
        grd_wostma_curve__clamped = max(23.0, min(90.0, grd_wostma_curve__raw))
        return round(grd_wostma_curve__clamped, 4)

    def validate_curve_profile_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile workflow_state_machine invariants and curve_shift bounds [23.0, 90.0]."""
        grd_wostma_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_wostma_curve__issues.append("GRD-wostma-02: missing curve_profile_id")
        if self.curve_shift_wostma < 23.0 or self.curve_shift_wostma > 90.0:
            grd_wostma_curve__issues.append(f"GRD-wostma-02: curve_shift={self.curve_shift_wostma} outside [23.0, 90.0]")
        if self.grading_wostma_stage not in GRD_WORKFLOW_STATE_MACHINE_STATES:
            grd_wostma_curve__issues.append(f"GRD-wostma-02: invalid stage {self.grading_wostma_stage}")
        return len(grd_wostma_curve__issues) == 0, grd_wostma_curve__issues


class GradingWorkflowStateMachineCurveProfileProcessor:
    """Finite State Machine Engine processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 90
    GRD_CURVE_PROFILE_FACTOR = 1.73

    def __init__(self):
        self._grd_wostma_curve__registry: Dict[str, GradingWorkflowStateMachineCurveProfileRecord] = {}
        self._grd_wostma_curve__audit: List[str] = []

    def upsert_curve_profile_wostma(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingWorkflowStateMachineCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in workflow_state_machine."""
        grd_wostma_curve__rec = GradingWorkflowStateMachineCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_wostma_stage=stage,
            curve_shift_wostma=float(value),
        )
        self._grd_wostma_curve__registry[rec_id] = grd_wostma_curve__rec
        self._grd_wostma_curve__audit.append(f"GRD:wostma:CurveProfile:{rec_id}={value:.2f}")
        return grd_wostma_curve__rec

    def quantiles_curve_profile_band(self, grd_wostma_curve__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CurveProfile curve_shift."""
        if not grd_wostma_curve__values:
            return {"entity": "CurveProfile", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_wostma_curve__sorted = sorted(round(v * self.GRD_CURVE_PROFILE_FACTOR + 2.2, 4) for v in grd_wostma_curve__values)
        grd_wostma_curve__k = len(grd_wostma_curve__sorted) - 1
        grd_wostma_curve__p25 = grd_wostma_curve__sorted[int(0.25 * grd_wostma_curve__k)]
        grd_wostma_curve__p50 = grd_wostma_curve__sorted[int(0.50 * grd_wostma_curve__k)]
        grd_wostma_curve__p90 = grd_wostma_curve__sorted[int(0.90 * grd_wostma_curve__k)]
        return {
            "entity": "CurveProfile",
            "metric": "curve_shift",
            "p25": grd_wostma_curve__p25,
            "p50": grd_wostma_curve__p50,
            "p90": grd_wostma_curve__p90,
        }

    def filter_curve_profile_above_wostma(self, min_curve_shift: float = 26.5) -> List[GradingWorkflowStateMachineCurveProfileRecord]:
        """Return CurveProfile records in workflow_state_machine where curve_shift_wostma >= threshold."""
        return [r for r in self._grd_wostma_curve__registry.values() if r.curve_shift_wostma >= min_curve_shift]

    def export_curve_profile_snapshot_wostma(self) -> str:
        """Serialize CurveProfile workflow_state_machine registry state as JSON snapshot."""
        grd_wostma_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_wostma_stage,
                "curve_shift": r.curve_shift_wostma,
                "score": r.compute_curve_profile_score_wostma(),
            }
            for r in self._grd_wostma_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "workflow_state_machine", "entity": "CurveProfile", "rows": grd_wostma_curve__rows}, indent=2)

@dataclass
class GradingWorkflowStateMachineGpaLedgerRecord:
    """Finite State Machine Engine record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_wostma_stage: str = "APPEALED"
    gpa_points_wostma: float = 9.4
    grd_wostma_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "wostma", "gpa_ledger"])
    grd_wostma_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_wostma(self, weight: float = 1.05) -> float:
        """Evaluate wostma weighted gpa_points score for GpaLedger."""
        grd_wostma_gpa_le_raw = (self.gpa_points_wostma * weight) + 0.4
        grd_wostma_gpa_le_clamped = max(9.0, min(119.0, grd_wostma_gpa_le_raw))
        return round(grd_wostma_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger workflow_state_machine invariants and gpa_points bounds [9.0, 119.0]."""
        grd_wostma_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_wostma_gpa_le_issues.append("GRD-wostma-03: missing gpa_ledger_id")
        if self.gpa_points_wostma < 9.0 or self.gpa_points_wostma > 119.0:
            grd_wostma_gpa_le_issues.append(f"GRD-wostma-03: gpa_points={self.gpa_points_wostma} outside [9.0, 119.0]")
        if self.grading_wostma_stage not in GRD_WORKFLOW_STATE_MACHINE_STATES:
            grd_wostma_gpa_le_issues.append(f"GRD-wostma-03: invalid stage {self.grading_wostma_stage}")
        return len(grd_wostma_gpa_le_issues) == 0, grd_wostma_gpa_le_issues


class GradingWorkflowStateMachineGpaLedgerProcessor:
    """Finite State Machine Engine processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 119
    GRD_GPA_LEDGER_FACTOR = 1.05

    def __init__(self):
        self._grd_wostma_gpa_le_registry: Dict[str, GradingWorkflowStateMachineGpaLedgerRecord] = {}
        self._grd_wostma_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_wostma(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingWorkflowStateMachineGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in workflow_state_machine."""
        grd_wostma_gpa_le_rec = GradingWorkflowStateMachineGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_wostma_stage=stage,
            gpa_points_wostma=float(value),
        )
        self._grd_wostma_gpa_le_registry[rec_id] = grd_wostma_gpa_le_rec
        self._grd_wostma_gpa_le_audit.append(f"GRD:wostma:GpaLedger:{rec_id}={value:.2f}")
        return grd_wostma_gpa_le_rec

    def audit_gpa_ledger_drift(self, grd_wostma_gpa_le_obs: List[float]) -> Dict[str, Any]:
        """Evaluate GpaLedger threshold drift and integrity digest."""
        grd_wostma_gpa_le_breaches = [x for x in grd_wostma_gpa_le_obs if x < 9.0 or x > 119.0]
        grd_wostma_gpa_le_digest_src = f"GRD:wostma:GpaLedger:{len(grd_wostma_gpa_le_obs)}:{len(grd_wostma_gpa_le_breaches)}"
        grd_wostma_gpa_le_digest = hashlib.sha256(grd_wostma_gpa_le_digest_src.encode("utf-8")).hexdigest()[:16]
        grd_wostma_gpa_le_ratio = round(len(grd_wostma_gpa_le_breaches) / float(len(grd_wostma_gpa_le_obs)), 4) if grd_wostma_gpa_le_obs else 0.0
        return {
            "entity": "GpaLedger",
            "total": len(grd_wostma_gpa_le_obs),
            "breaches": len(grd_wostma_gpa_le_breaches),
            "breach_ratio": grd_wostma_gpa_le_ratio,
            "digest": grd_wostma_gpa_le_digest,
        }

    def filter_gpa_ledger_above_wostma(self, min_gpa_points: float = 16.0) -> List[GradingWorkflowStateMachineGpaLedgerRecord]:
        """Return GpaLedger records in workflow_state_machine where gpa_points_wostma >= threshold."""
        return [r for r in self._grd_wostma_gpa_le_registry.values() if r.gpa_points_wostma >= min_gpa_points]

    def export_gpa_ledger_snapshot_wostma(self) -> str:
        """Serialize GpaLedger workflow_state_machine registry state as JSON snapshot."""
        grd_wostma_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_wostma_stage,
                "gpa_points": r.gpa_points_wostma,
                "score": r.compute_gpa_ledger_score_wostma(),
            }
            for r in self._grd_wostma_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "workflow_state_machine", "entity": "GpaLedger", "rows": grd_wostma_gpa_le_rows}, indent=2)

@dataclass
class GradingWorkflowStateMachineGradeAppealRecord:
    """Finite State Machine Engine record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_wostma_stage: str = "FINALIZED"
    z_score_wostma: float = 23.3
    grd_wostma_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "wostma", "grade_appeal"])
    grd_wostma_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_wostma(self, weight: float = 1.22) -> float:
        """Evaluate wostma weighted z_score score for GradeAppeal."""
        grd_wostma_grade__raw = (self.z_score_wostma * weight) + 3.3
        grd_wostma_grade__clamped = max(20.0, min(148.0, grd_wostma_grade__raw))
        return round(grd_wostma_grade__clamped, 4)

    def validate_grade_appeal_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal workflow_state_machine invariants and z_score bounds [20.0, 148.0]."""
        grd_wostma_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_wostma_grade__issues.append("GRD-wostma-04: missing grade_appeal_id")
        if self.z_score_wostma < 20.0 or self.z_score_wostma > 148.0:
            grd_wostma_grade__issues.append(f"GRD-wostma-04: z_score={self.z_score_wostma} outside [20.0, 148.0]")
        if self.grading_wostma_stage not in GRD_WORKFLOW_STATE_MACHINE_STATES:
            grd_wostma_grade__issues.append(f"GRD-wostma-04: invalid stage {self.grading_wostma_stage}")
        return len(grd_wostma_grade__issues) == 0, grd_wostma_grade__issues


class GradingWorkflowStateMachineGradeAppealProcessor:
    """Finite State Machine Engine processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 148
    GRD_GRADE_APPEAL_FACTOR = 1.22

    def __init__(self):
        self._grd_wostma_grade__registry: Dict[str, GradingWorkflowStateMachineGradeAppealRecord] = {}
        self._grd_wostma_grade__audit: List[str] = []

    def upsert_grade_appeal_wostma(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingWorkflowStateMachineGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in workflow_state_machine."""
        grd_wostma_grade__rec = GradingWorkflowStateMachineGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_wostma_stage=stage,
            z_score_wostma=float(value),
        )
        self._grd_wostma_grade__registry[rec_id] = grd_wostma_grade__rec
        self._grd_wostma_grade__audit.append(f"GRD:wostma:GradeAppeal:{rec_id}={value:.2f}")
        return grd_wostma_grade__rec

    def entropy_grade_appeal_buckets(self, grd_wostma_grade__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GradeAppeal."""
        if not grd_wostma_grade__points:
            return {"entity": "GradeAppeal", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        grd_wostma_grade__lo, grd_wostma_grade__hi = min(grd_wostma_grade__points), max(grd_wostma_grade__points)
        grd_wostma_grade__span = (grd_wostma_grade__hi - grd_wostma_grade__lo) or 1.0
        grd_wostma_grade__hist = [0] * bins
        for grd_wostma_grade__p in grd_wostma_grade__points:
            grd_wostma_grade__bi = min(bins - 1, int(((grd_wostma_grade__p - grd_wostma_grade__lo) / grd_wostma_grade__span) * bins))
            grd_wostma_grade__hist[grd_wostma_grade__bi] += 1
        grd_wostma_grade__tot = float(len(grd_wostma_grade__points))
        grd_wostma_grade__ent = -sum((c / grd_wostma_grade__tot) * math.log2(c / grd_wostma_grade__tot) for c in grd_wostma_grade__hist if c > 0)
        return {
            "entity": "GradeAppeal",
            "bins": grd_wostma_grade__hist,
            "entropy": round(grd_wostma_grade__ent, 4),
        }

    def filter_grade_appeal_above_wostma(self, min_z_score: float = 30.5) -> List[GradingWorkflowStateMachineGradeAppealRecord]:
        """Return GradeAppeal records in workflow_state_machine where z_score_wostma >= threshold."""
        return [r for r in self._grd_wostma_grade__registry.values() if r.z_score_wostma >= min_z_score]

    def export_grade_appeal_snapshot_wostma(self) -> str:
        """Serialize GradeAppeal workflow_state_machine registry state as JSON snapshot."""
        grd_wostma_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_wostma_stage,
                "z_score": r.z_score_wostma,
                "score": r.compute_grade_appeal_score_wostma(),
            }
            for r in self._grd_wostma_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "workflow_state_machine", "entity": "GradeAppeal", "rows": grd_wostma_grade__rows}, indent=2)

@dataclass
class GradingWorkflowStateMachineScaleBoundaryRecord:
    """Finite State Machine Engine record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_wostma_stage: str = "COMPUTED"
    weighted_pct_wostma: float = 7.5
    grd_wostma_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "wostma", "scale_boundary"])
    grd_wostma_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_wostma(self, weight: float = 1.39) -> float:
        """Evaluate wostma weighted weighted_pct score for ScaleBoundary."""
        grd_wostma_scale__raw = (self.weighted_pct_wostma * weight) + 1.5
        grd_wostma_scale__clamped = max(6.0, min(177.0, grd_wostma_scale__raw))
        return round(grd_wostma_scale__clamped, 4)

    def validate_scale_boundary_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary workflow_state_machine invariants and weighted_pct bounds [6.0, 177.0]."""
        grd_wostma_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_wostma_scale__issues.append("GRD-wostma-05: missing scale_boundary_id")
        if self.weighted_pct_wostma < 6.0 or self.weighted_pct_wostma > 177.0:
            grd_wostma_scale__issues.append(f"GRD-wostma-05: weighted_pct={self.weighted_pct_wostma} outside [6.0, 177.0]")
        if self.grading_wostma_stage not in GRD_WORKFLOW_STATE_MACHINE_STATES:
            grd_wostma_scale__issues.append(f"GRD-wostma-05: invalid stage {self.grading_wostma_stage}")
        return len(grd_wostma_scale__issues) == 0, grd_wostma_scale__issues


class GradingWorkflowStateMachineScaleBoundaryProcessor:
    """Finite State Machine Engine processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 177
    GRD_SCALE_BOUNDARY_FACTOR = 1.39

    def __init__(self):
        self._grd_wostma_scale__registry: Dict[str, GradingWorkflowStateMachineScaleBoundaryRecord] = {}
        self._grd_wostma_scale__audit: List[str] = []

    def upsert_scale_boundary_wostma(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingWorkflowStateMachineScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in workflow_state_machine."""
        grd_wostma_scale__rec = GradingWorkflowStateMachineScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_wostma_stage=stage,
            weighted_pct_wostma=float(value),
        )
        self._grd_wostma_scale__registry[rec_id] = grd_wostma_scale__rec
        self._grd_wostma_scale__audit.append(f"GRD:wostma:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_wostma_scale__rec

    def evaluate_scale_boundary_cohort(self, grd_wostma_scale__samples: List[float]) -> Dict[str, Any]:
        """Compute ScaleBoundary cohort dispersion and z-score outlier count."""
        if not grd_wostma_scale__samples:
            return {"entity": "ScaleBoundary", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        grd_wostma_scale__scaled = [round((v * self.GRD_SCALE_BOUNDARY_FACTOR) + 1.5, 4) for v in grd_wostma_scale__samples]
        grd_wostma_scale__n = len(grd_wostma_scale__scaled)
        grd_wostma_scale__mean = sum(grd_wostma_scale__scaled) / float(grd_wostma_scale__n)
        grd_wostma_scale__var = sum((x - grd_wostma_scale__mean) ** 2 for x in grd_wostma_scale__scaled) / float(grd_wostma_scale__n)
        grd_wostma_scale__std = math.sqrt(grd_wostma_scale__var) or 1e-6
        grd_wostma_scale__outliers = sum(1 for x in grd_wostma_scale__scaled if abs(x - grd_wostma_scale__mean) > 2.0 * grd_wostma_scale__std)
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "count": grd_wostma_scale__n,
            "mean": round(grd_wostma_scale__mean, 4),
            "std_dev": round(grd_wostma_scale__std, 4),
            "outliers": grd_wostma_scale__outliers,
        }

    def filter_scale_boundary_above_wostma(self, min_weighted_pct: float = 20.0) -> List[GradingWorkflowStateMachineScaleBoundaryRecord]:
        """Return ScaleBoundary records in workflow_state_machine where weighted_pct_wostma >= threshold."""
        return [r for r in self._grd_wostma_scale__registry.values() if r.weighted_pct_wostma >= min_weighted_pct]

    def export_scale_boundary_snapshot_wostma(self) -> str:
        """Serialize ScaleBoundary workflow_state_machine registry state as JSON snapshot."""
        grd_wostma_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_wostma_stage,
                "weighted_pct": r.weighted_pct_wostma,
                "score": r.compute_scale_boundary_score_wostma(),
            }
            for r in self._grd_wostma_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "workflow_state_machine", "entity": "ScaleBoundary", "rows": grd_wostma_scale__rows}, indent=2)

@dataclass
class GradingWorkflowStateMachineFinalTranscriptRecord:
    """Finite State Machine Engine record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_wostma_stage: str = "CURVED"
    curve_shift_wostma: float = 21.4
    grd_wostma_final__tags: List[str] = field(default_factory=lambda: ["GRD", "wostma", "final_transcript"])
    grd_wostma_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_wostma(self, weight: float = 1.56) -> float:
        """Evaluate wostma weighted curve_shift score for FinalTranscript."""
        grd_wostma_final__raw = (self.curve_shift_wostma * weight) + 4.4
        grd_wostma_final__clamped = max(17.0, min(56.0, grd_wostma_final__raw))
        return round(grd_wostma_final__clamped, 4)

    def validate_final_transcript_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript workflow_state_machine invariants and curve_shift bounds [17.0, 56.0]."""
        grd_wostma_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_wostma_final__issues.append("GRD-wostma-06: missing final_transcript_id")
        if self.curve_shift_wostma < 17.0 or self.curve_shift_wostma > 56.0:
            grd_wostma_final__issues.append(f"GRD-wostma-06: curve_shift={self.curve_shift_wostma} outside [17.0, 56.0]")
        if self.grading_wostma_stage not in GRD_WORKFLOW_STATE_MACHINE_STATES:
            grd_wostma_final__issues.append(f"GRD-wostma-06: invalid stage {self.grading_wostma_stage}")
        return len(grd_wostma_final__issues) == 0, grd_wostma_final__issues


class GradingWorkflowStateMachineFinalTranscriptProcessor:
    """Finite State Machine Engine processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 56
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.56

    def __init__(self):
        self._grd_wostma_final__registry: Dict[str, GradingWorkflowStateMachineFinalTranscriptRecord] = {}
        self._grd_wostma_final__audit: List[str] = []

    def upsert_final_transcript_wostma(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingWorkflowStateMachineFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in workflow_state_machine."""
        grd_wostma_final__rec = GradingWorkflowStateMachineFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_wostma_stage=stage,
            curve_shift_wostma=float(value),
        )
        self._grd_wostma_final__registry[rec_id] = grd_wostma_final__rec
        self._grd_wostma_final__audit.append(f"GRD:wostma:FinalTranscript:{rec_id}={value:.2f}")
        return grd_wostma_final__rec

    def smooth_final_transcript_series(self, grd_wostma_final__series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over FinalTranscript curve_shift time series."""
        if not grd_wostma_final__series:
            return {"entity": "FinalTranscript", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        grd_wostma_final__ema = grd_wostma_final__series[0] * self.GRD_FINAL_TRANSCRIPT_FACTOR
        grd_wostma_final__prev = grd_wostma_final__ema
        for grd_wostma_final__pt in grd_wostma_final__series[1:]:
            grd_wostma_final__prev = grd_wostma_final__ema
            grd_wostma_final__adj = (grd_wostma_final__pt * self.GRD_FINAL_TRANSCRIPT_FACTOR) + 4.4
            grd_wostma_final__ema = (alpha * grd_wostma_final__adj) + ((1.0 - alpha) * grd_wostma_final__ema)
        return {
            "entity": "FinalTranscript",
            "metric": "curve_shift",
            "ema": round(grd_wostma_final__ema, 4),
            "slope": round(grd_wostma_final__ema - grd_wostma_final__prev, 4),
        }

    def filter_final_transcript_above_wostma(self, min_curve_shift: float = 34.5) -> List[GradingWorkflowStateMachineFinalTranscriptRecord]:
        """Return FinalTranscript records in workflow_state_machine where curve_shift_wostma >= threshold."""
        return [r for r in self._grd_wostma_final__registry.values() if r.curve_shift_wostma >= min_curve_shift]

    def export_final_transcript_snapshot_wostma(self) -> str:
        """Serialize FinalTranscript workflow_state_machine registry state as JSON snapshot."""
        grd_wostma_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_wostma_stage,
                "curve_shift": r.curve_shift_wostma,
                "score": r.compute_final_transcript_score_wostma(),
            }
            for r in self._grd_wostma_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "workflow_state_machine", "entity": "FinalTranscript", "rows": grd_wostma_final__rows}, indent=2)
