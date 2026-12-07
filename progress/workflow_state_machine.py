"""Enterprise LMS Progress: Finite State Machine Engine.

Domain Code: PRG | Module: progress.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for LessonState, PacingVector, and MilestoneTick.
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

PRG_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
PRG_WORKFLOW_STATE_MACHINE_SEED = 381
PRG_WORKFLOW_STATE_MACHINE_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_WORKFLOW_STATE_MACHINE_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressWorkflowStateMachineDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.56
    pace_ratio: float = 2.05
    remaining_hrs: float = 31.0
    consistency: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_workflow_state_machine_381"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_prg_map(self) -> Dict[str, Any]:
        """Convert LessonState descriptor to canonical dictionary."""
        return {
            "progress_uid": self.progress_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "completion_pct": self.completion_pct,
            "pace_ratio": self.pace_ratio,
            "remaining_hrs": self.remaining_hrs,
            "consistency": self.consistency,
            "signature": self.signature_prg(),
        }

class ProgressWorkflowStateMachineMachine:
    """Deterministic finite state machine for Progress (PRG)."""

    TRANSITIONS_PRG: Dict[str, Set[str]] = {
        "NOT_STARTED": {"ACTIVE", "FINISHED"},
        "ACTIVE": {"ON_TRACK", "FINISHED"},
        "ON_TRACK": {"FINISHED", "ACTIVE"},
        "FINISHED": set(),
    }

    def __init__(self):
        self._progress_states: Dict[str, str] = {}
        self._progress_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_lesson_state_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_pacing_vector(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for PacingVector to target_state."""
        current = self._progress_states.get(entity_id, "NOT_STARTED")
        allowed = self.TRANSITIONS_PRG.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed progress transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked progress transition {current} -> {target_state}"
        self._progress_states[entity_id] = target_state
        self._progress_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class ProgressWorkflowStateMachineLessonStateRecord:
    """Finite State Machine Engine record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_wostma_stage: str = "NOT_STARTED"
    completion_pct_wostma: float = 8.5
    prg_wostma_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "wostma", "lesson_state"])
    prg_wostma_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_wostma(self, weight: float = 1.41) -> float:
        """Evaluate wostma weighted completion_pct score for LessonState."""
        prg_wostma_lesson_raw = (self.completion_pct_wostma * weight) + 1.5
        prg_wostma_lesson_clamped = max(7.0, min(131.0, prg_wostma_lesson_raw))
        return round(prg_wostma_lesson_clamped, 4)

    def validate_lesson_state_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LessonState workflow_state_machine invariants and completion_pct bounds [7.0, 131.0]."""
        prg_wostma_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_wostma_lesson_issues.append("PRG-wostma-01: missing lesson_state_id")
        if self.completion_pct_wostma < 7.0 or self.completion_pct_wostma > 131.0:
            prg_wostma_lesson_issues.append(f"PRG-wostma-01: completion_pct={self.completion_pct_wostma} outside [7.0, 131.0]")
        if self.progress_wostma_stage not in PRG_WORKFLOW_STATE_MACHINE_STATES:
            prg_wostma_lesson_issues.append(f"PRG-wostma-01: invalid stage {self.progress_wostma_stage}")
        return len(prg_wostma_lesson_issues) == 0, prg_wostma_lesson_issues


class ProgressWorkflowStateMachineLessonStateProcessor:
    """Finite State Machine Engine processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 131
    PRG_LESSON_STATE_FACTOR = 1.41

    def __init__(self):
        self._prg_wostma_lesson_registry: Dict[str, ProgressWorkflowStateMachineLessonStateRecord] = {}
        self._prg_wostma_lesson_audit: List[str] = []

    def upsert_lesson_state_wostma(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressWorkflowStateMachineLessonStateRecord:
        """Create or update LessonState record with completion_pct in workflow_state_machine."""
        prg_wostma_lesson_rec = ProgressWorkflowStateMachineLessonStateRecord(
            lesson_state_id=rec_id,
            progress_wostma_stage=stage,
            completion_pct_wostma=float(value),
        )
        self._prg_wostma_lesson_registry[rec_id] = prg_wostma_lesson_rec
        self._prg_wostma_lesson_audit.append(f"PRG:wostma:LessonState:{rec_id}={value:.2f}")
        return prg_wostma_lesson_rec

    def smooth_lesson_state_series(self, prg_wostma_lesson_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over LessonState completion_pct time series."""
        if not prg_wostma_lesson_series:
            return {"entity": "LessonState", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        prg_wostma_lesson_ema = prg_wostma_lesson_series[0] * self.PRG_LESSON_STATE_FACTOR
        prg_wostma_lesson_prev = prg_wostma_lesson_ema
        for prg_wostma_lesson_pt in prg_wostma_lesson_series[1:]:
            prg_wostma_lesson_prev = prg_wostma_lesson_ema
            prg_wostma_lesson_adj = (prg_wostma_lesson_pt * self.PRG_LESSON_STATE_FACTOR) + 1.5
            prg_wostma_lesson_ema = (alpha * prg_wostma_lesson_adj) + ((1.0 - alpha) * prg_wostma_lesson_ema)
        return {
            "entity": "LessonState",
            "metric": "completion_pct",
            "ema": round(prg_wostma_lesson_ema, 4),
            "slope": round(prg_wostma_lesson_ema - prg_wostma_lesson_prev, 4),
        }

    def filter_lesson_state_above_wostma(self, min_completion_pct: float = 7.0) -> List[ProgressWorkflowStateMachineLessonStateRecord]:
        """Return LessonState records in workflow_state_machine where completion_pct_wostma >= threshold."""
        return [r for r in self._prg_wostma_lesson_registry.values() if r.completion_pct_wostma >= min_completion_pct]

    def export_lesson_state_snapshot_wostma(self) -> str:
        """Serialize LessonState workflow_state_machine registry state as JSON snapshot."""
        prg_wostma_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_wostma_stage,
                "completion_pct": r.completion_pct_wostma,
                "score": r.compute_lesson_state_score_wostma(),
            }
            for r in self._prg_wostma_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "workflow_state_machine", "entity": "LessonState", "rows": prg_wostma_lesson_rows}, indent=2)

@dataclass
class ProgressWorkflowStateMachinePacingVectorRecord:
    """Finite State Machine Engine record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_wostma_stage: str = "ACTIVE"
    pace_ratio_wostma: float = 20.0
    prg_wostma_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "wostma", "pacing_vector"])
    prg_wostma_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_wostma(self, weight: float = 1.58) -> float:
        """Evaluate wostma weighted pace_ratio score for PacingVector."""
        prg_wostma_pacing_raw = (self.pace_ratio_wostma * weight) + 2.0
        prg_wostma_pacing_clamped = max(18.0, min(160.0, prg_wostma_pacing_raw))
        return round(prg_wostma_pacing_clamped, 4)

    def validate_pacing_vector_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector workflow_state_machine invariants and pace_ratio bounds [18.0, 160.0]."""
        prg_wostma_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_wostma_pacing_issues.append("PRG-wostma-02: missing pacing_vector_id")
        if self.pace_ratio_wostma < 18.0 or self.pace_ratio_wostma > 160.0:
            prg_wostma_pacing_issues.append(f"PRG-wostma-02: pace_ratio={self.pace_ratio_wostma} outside [18.0, 160.0]")
        if self.progress_wostma_stage not in PRG_WORKFLOW_STATE_MACHINE_STATES:
            prg_wostma_pacing_issues.append(f"PRG-wostma-02: invalid stage {self.progress_wostma_stage}")
        return len(prg_wostma_pacing_issues) == 0, prg_wostma_pacing_issues


class ProgressWorkflowStateMachinePacingVectorProcessor:
    """Finite State Machine Engine processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 160
    PRG_PACING_VECTOR_FACTOR = 1.58

    def __init__(self):
        self._prg_wostma_pacing_registry: Dict[str, ProgressWorkflowStateMachinePacingVectorRecord] = {}
        self._prg_wostma_pacing_audit: List[str] = []

    def upsert_pacing_vector_wostma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressWorkflowStateMachinePacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in workflow_state_machine."""
        prg_wostma_pacing_rec = ProgressWorkflowStateMachinePacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_wostma_stage=stage,
            pace_ratio_wostma=float(value),
        )
        self._prg_wostma_pacing_registry[rec_id] = prg_wostma_pacing_rec
        self._prg_wostma_pacing_audit.append(f"PRG:wostma:PacingVector:{rec_id}={value:.2f}")
        return prg_wostma_pacing_rec

    def quantiles_pacing_vector_band(self, prg_wostma_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingVector pace_ratio."""
        if not prg_wostma_pacing_values:
            return {"entity": "PacingVector", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_wostma_pacing_sorted = sorted(round(v * self.PRG_PACING_VECTOR_FACTOR + 2.0, 4) for v in prg_wostma_pacing_values)
        prg_wostma_pacing_k = len(prg_wostma_pacing_sorted) - 1
        prg_wostma_pacing_p25 = prg_wostma_pacing_sorted[int(0.25 * prg_wostma_pacing_k)]
        prg_wostma_pacing_p50 = prg_wostma_pacing_sorted[int(0.50 * prg_wostma_pacing_k)]
        prg_wostma_pacing_p90 = prg_wostma_pacing_sorted[int(0.90 * prg_wostma_pacing_k)]
        return {
            "entity": "PacingVector",
            "metric": "pace_ratio",
            "p25": prg_wostma_pacing_p25,
            "p50": prg_wostma_pacing_p50,
            "p90": prg_wostma_pacing_p90,
        }

    def filter_pacing_vector_above_wostma(self, min_pace_ratio: float = 21.5) -> List[ProgressWorkflowStateMachinePacingVectorRecord]:
        """Return PacingVector records in workflow_state_machine where pace_ratio_wostma >= threshold."""
        return [r for r in self._prg_wostma_pacing_registry.values() if r.pace_ratio_wostma >= min_pace_ratio]

    def export_pacing_vector_snapshot_wostma(self) -> str:
        """Serialize PacingVector workflow_state_machine registry state as JSON snapshot."""
        prg_wostma_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_wostma_stage,
                "pace_ratio": r.pace_ratio_wostma,
                "score": r.compute_pacing_vector_score_wostma(),
            }
            for r in self._prg_wostma_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "workflow_state_machine", "entity": "PacingVector", "rows": prg_wostma_pacing_rows}, indent=2)

@dataclass
class ProgressWorkflowStateMachineMilestoneTickRecord:
    """Finite State Machine Engine record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_wostma_stage: str = "ON_TRACK"
    remaining_hrs_wostma: float = 6.5
    prg_wostma_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "wostma", "milestone_tick"])
    prg_wostma_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_wostma(self, weight: float = 1.75) -> float:
        """Evaluate wostma weighted remaining_hrs score for MilestoneTick."""
        prg_wostma_milest_raw = (self.remaining_hrs_wostma * weight) + 2.5
        prg_wostma_milest_clamped = max(4.0, min(189.0, prg_wostma_milest_raw))
        return round(prg_wostma_milest_clamped, 4)

    def validate_milestone_tick_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick workflow_state_machine invariants and remaining_hrs bounds [4.0, 189.0]."""
        prg_wostma_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_wostma_milest_issues.append("PRG-wostma-03: missing milestone_tick_id")
        if self.remaining_hrs_wostma < 4.0 or self.remaining_hrs_wostma > 189.0:
            prg_wostma_milest_issues.append(f"PRG-wostma-03: remaining_hrs={self.remaining_hrs_wostma} outside [4.0, 189.0]")
        if self.progress_wostma_stage not in PRG_WORKFLOW_STATE_MACHINE_STATES:
            prg_wostma_milest_issues.append(f"PRG-wostma-03: invalid stage {self.progress_wostma_stage}")
        return len(prg_wostma_milest_issues) == 0, prg_wostma_milest_issues


class ProgressWorkflowStateMachineMilestoneTickProcessor:
    """Finite State Machine Engine processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 189
    PRG_MILESTONE_TICK_FACTOR = 1.75

    def __init__(self):
        self._prg_wostma_milest_registry: Dict[str, ProgressWorkflowStateMachineMilestoneTickRecord] = {}
        self._prg_wostma_milest_audit: List[str] = []

    def upsert_milestone_tick_wostma(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressWorkflowStateMachineMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in workflow_state_machine."""
        prg_wostma_milest_rec = ProgressWorkflowStateMachineMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_wostma_stage=stage,
            remaining_hrs_wostma=float(value),
        )
        self._prg_wostma_milest_registry[rec_id] = prg_wostma_milest_rec
        self._prg_wostma_milest_audit.append(f"PRG:wostma:MilestoneTick:{rec_id}={value:.2f}")
        return prg_wostma_milest_rec

    def audit_milestone_tick_drift(self, prg_wostma_milest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MilestoneTick threshold drift and integrity digest."""
        prg_wostma_milest_breaches = [x for x in prg_wostma_milest_obs if x < 4.0 or x > 189.0]
        prg_wostma_milest_digest_src = f"PRG:wostma:MilestoneTick:{len(prg_wostma_milest_obs)}:{len(prg_wostma_milest_breaches)}"
        prg_wostma_milest_digest = hashlib.sha256(prg_wostma_milest_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_wostma_milest_ratio = round(len(prg_wostma_milest_breaches) / float(len(prg_wostma_milest_obs)), 4) if prg_wostma_milest_obs else 0.0
        return {
            "entity": "MilestoneTick",
            "total": len(prg_wostma_milest_obs),
            "breaches": len(prg_wostma_milest_breaches),
            "breach_ratio": prg_wostma_milest_ratio,
            "digest": prg_wostma_milest_digest,
        }

    def filter_milestone_tick_above_wostma(self, min_remaining_hrs: float = 11.0) -> List[ProgressWorkflowStateMachineMilestoneTickRecord]:
        """Return MilestoneTick records in workflow_state_machine where remaining_hrs_wostma >= threshold."""
        return [r for r in self._prg_wostma_milest_registry.values() if r.remaining_hrs_wostma >= min_remaining_hrs]

    def export_milestone_tick_snapshot_wostma(self) -> str:
        """Serialize MilestoneTick workflow_state_machine registry state as JSON snapshot."""
        prg_wostma_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_wostma_stage,
                "remaining_hrs": r.remaining_hrs_wostma,
                "score": r.compute_milestone_tick_score_wostma(),
            }
            for r in self._prg_wostma_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "workflow_state_machine", "entity": "MilestoneTick", "rows": prg_wostma_milest_rows}, indent=2)

@dataclass
class ProgressWorkflowStateMachineCompletionRollupRecord:
    """Finite State Machine Engine record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_wostma_stage: str = "FINISHED"
    consistency_wostma: float = 18.0
    prg_wostma_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "wostma", "completion_rollup"])
    prg_wostma_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_wostma(self, weight: float = 1.07) -> float:
        """Evaluate wostma weighted consistency score for CompletionRollup."""
        prg_wostma_comple_raw = (self.consistency_wostma * weight) + 3.0
        prg_wostma_comple_clamped = max(15.0, min(68.0, prg_wostma_comple_raw))
        return round(prg_wostma_comple_clamped, 4)

    def validate_completion_rollup_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup workflow_state_machine invariants and consistency bounds [15.0, 68.0]."""
        prg_wostma_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_wostma_comple_issues.append("PRG-wostma-04: missing completion_rollup_id")
        if self.consistency_wostma < 15.0 or self.consistency_wostma > 68.0:
            prg_wostma_comple_issues.append(f"PRG-wostma-04: consistency={self.consistency_wostma} outside [15.0, 68.0]")
        if self.progress_wostma_stage not in PRG_WORKFLOW_STATE_MACHINE_STATES:
            prg_wostma_comple_issues.append(f"PRG-wostma-04: invalid stage {self.progress_wostma_stage}")
        return len(prg_wostma_comple_issues) == 0, prg_wostma_comple_issues


class ProgressWorkflowStateMachineCompletionRollupProcessor:
    """Finite State Machine Engine processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 68
    PRG_COMPLETION_ROLLUP_FACTOR = 1.07

    def __init__(self):
        self._prg_wostma_comple_registry: Dict[str, ProgressWorkflowStateMachineCompletionRollupRecord] = {}
        self._prg_wostma_comple_audit: List[str] = []

    def upsert_completion_rollup_wostma(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressWorkflowStateMachineCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in workflow_state_machine."""
        prg_wostma_comple_rec = ProgressWorkflowStateMachineCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_wostma_stage=stage,
            consistency_wostma=float(value),
        )
        self._prg_wostma_comple_registry[rec_id] = prg_wostma_comple_rec
        self._prg_wostma_comple_audit.append(f"PRG:wostma:CompletionRollup:{rec_id}={value:.2f}")
        return prg_wostma_comple_rec

    def entropy_completion_rollup_buckets(self, prg_wostma_comple_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for CompletionRollup."""
        if not prg_wostma_comple_points:
            return {"entity": "CompletionRollup", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        prg_wostma_comple_lo, prg_wostma_comple_hi = min(prg_wostma_comple_points), max(prg_wostma_comple_points)
        prg_wostma_comple_span = (prg_wostma_comple_hi - prg_wostma_comple_lo) or 1.0
        prg_wostma_comple_hist = [0] * bins
        for prg_wostma_comple_p in prg_wostma_comple_points:
            prg_wostma_comple_bi = min(bins - 1, int(((prg_wostma_comple_p - prg_wostma_comple_lo) / prg_wostma_comple_span) * bins))
            prg_wostma_comple_hist[prg_wostma_comple_bi] += 1
        prg_wostma_comple_tot = float(len(prg_wostma_comple_points))
        prg_wostma_comple_ent = -sum((c / prg_wostma_comple_tot) * math.log2(c / prg_wostma_comple_tot) for c in prg_wostma_comple_hist if c > 0)
        return {
            "entity": "CompletionRollup",
            "bins": prg_wostma_comple_hist,
            "entropy": round(prg_wostma_comple_ent, 4),
        }

    def filter_completion_rollup_above_wostma(self, min_consistency: float = 25.5) -> List[ProgressWorkflowStateMachineCompletionRollupRecord]:
        """Return CompletionRollup records in workflow_state_machine where consistency_wostma >= threshold."""
        return [r for r in self._prg_wostma_comple_registry.values() if r.consistency_wostma >= min_consistency]

    def export_completion_rollup_snapshot_wostma(self) -> str:
        """Serialize CompletionRollup workflow_state_machine registry state as JSON snapshot."""
        prg_wostma_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_wostma_stage,
                "consistency": r.consistency_wostma,
                "score": r.compute_completion_rollup_score_wostma(),
            }
            for r in self._prg_wostma_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "workflow_state_machine", "entity": "CompletionRollup", "rows": prg_wostma_comple_rows}, indent=2)

@dataclass
class ProgressWorkflowStateMachineStreakPulseRecord:
    """Finite State Machine Engine record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_wostma_stage: str = "NOT_STARTED"
    completion_pct_wostma: float = 4.5
    prg_wostma_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "wostma", "streak_pulse"])
    prg_wostma_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_wostma(self, weight: float = 1.24) -> float:
        """Evaluate wostma weighted completion_pct score for StreakPulse."""
        prg_wostma_streak_raw = (self.completion_pct_wostma * weight) + 3.5
        prg_wostma_streak_clamped = max(1.0, min(97.0, prg_wostma_streak_raw))
        return round(prg_wostma_streak_clamped, 4)

    def validate_streak_pulse_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse workflow_state_machine invariants and completion_pct bounds [1.0, 97.0]."""
        prg_wostma_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_wostma_streak_issues.append("PRG-wostma-05: missing streak_pulse_id")
        if self.completion_pct_wostma < 1.0 or self.completion_pct_wostma > 97.0:
            prg_wostma_streak_issues.append(f"PRG-wostma-05: completion_pct={self.completion_pct_wostma} outside [1.0, 97.0]")
        if self.progress_wostma_stage not in PRG_WORKFLOW_STATE_MACHINE_STATES:
            prg_wostma_streak_issues.append(f"PRG-wostma-05: invalid stage {self.progress_wostma_stage}")
        return len(prg_wostma_streak_issues) == 0, prg_wostma_streak_issues


class ProgressWorkflowStateMachineStreakPulseProcessor:
    """Finite State Machine Engine processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 97
    PRG_STREAK_PULSE_FACTOR = 1.24

    def __init__(self):
        self._prg_wostma_streak_registry: Dict[str, ProgressWorkflowStateMachineStreakPulseRecord] = {}
        self._prg_wostma_streak_audit: List[str] = []

    def upsert_streak_pulse_wostma(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressWorkflowStateMachineStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in workflow_state_machine."""
        prg_wostma_streak_rec = ProgressWorkflowStateMachineStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_wostma_stage=stage,
            completion_pct_wostma=float(value),
        )
        self._prg_wostma_streak_registry[rec_id] = prg_wostma_streak_rec
        self._prg_wostma_streak_audit.append(f"PRG:wostma:StreakPulse:{rec_id}={value:.2f}")
        return prg_wostma_streak_rec

    def evaluate_streak_pulse_cohort(self, prg_wostma_streak_samples: List[float]) -> Dict[str, Any]:
        """Compute StreakPulse cohort dispersion and z-score outlier count."""
        if not prg_wostma_streak_samples:
            return {"entity": "StreakPulse", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        prg_wostma_streak_scaled = [round((v * self.PRG_STREAK_PULSE_FACTOR) + 3.5, 4) for v in prg_wostma_streak_samples]
        prg_wostma_streak_n = len(prg_wostma_streak_scaled)
        prg_wostma_streak_mean = sum(prg_wostma_streak_scaled) / float(prg_wostma_streak_n)
        prg_wostma_streak_var = sum((x - prg_wostma_streak_mean) ** 2 for x in prg_wostma_streak_scaled) / float(prg_wostma_streak_n)
        prg_wostma_streak_std = math.sqrt(prg_wostma_streak_var) or 1e-6
        prg_wostma_streak_outliers = sum(1 for x in prg_wostma_streak_scaled if abs(x - prg_wostma_streak_mean) > 2.0 * prg_wostma_streak_std)
        return {
            "entity": "StreakPulse",
            "metric": "completion_pct",
            "count": prg_wostma_streak_n,
            "mean": round(prg_wostma_streak_mean, 4),
            "std_dev": round(prg_wostma_streak_std, 4),
            "outliers": prg_wostma_streak_outliers,
        }

    def filter_streak_pulse_above_wostma(self, min_completion_pct: float = 15.0) -> List[ProgressWorkflowStateMachineStreakPulseRecord]:
        """Return StreakPulse records in workflow_state_machine where completion_pct_wostma >= threshold."""
        return [r for r in self._prg_wostma_streak_registry.values() if r.completion_pct_wostma >= min_completion_pct]

    def export_streak_pulse_snapshot_wostma(self) -> str:
        """Serialize StreakPulse workflow_state_machine registry state as JSON snapshot."""
        prg_wostma_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_wostma_stage,
                "completion_pct": r.completion_pct_wostma,
                "score": r.compute_streak_pulse_score_wostma(),
            }
            for r in self._prg_wostma_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "workflow_state_machine", "entity": "StreakPulse", "rows": prg_wostma_streak_rows}, indent=2)

@dataclass
class ProgressWorkflowStateMachineGoalTargetRecord:
    """Finite State Machine Engine record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_wostma_stage: str = "ACTIVE"
    pace_ratio_wostma: float = 16.0
    prg_wostma_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "wostma", "goal_target"])
    prg_wostma_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_wostma(self, weight: float = 1.41) -> float:
        """Evaluate wostma weighted pace_ratio score for GoalTarget."""
        prg_wostma_goal_t_raw = (self.pace_ratio_wostma * weight) + 4.0
        prg_wostma_goal_t_clamped = max(12.0, min(126.0, prg_wostma_goal_t_raw))
        return round(prg_wostma_goal_t_clamped, 4)

    def validate_goal_target_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget workflow_state_machine invariants and pace_ratio bounds [12.0, 126.0]."""
        prg_wostma_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_wostma_goal_t_issues.append("PRG-wostma-06: missing goal_target_id")
        if self.pace_ratio_wostma < 12.0 or self.pace_ratio_wostma > 126.0:
            prg_wostma_goal_t_issues.append(f"PRG-wostma-06: pace_ratio={self.pace_ratio_wostma} outside [12.0, 126.0]")
        if self.progress_wostma_stage not in PRG_WORKFLOW_STATE_MACHINE_STATES:
            prg_wostma_goal_t_issues.append(f"PRG-wostma-06: invalid stage {self.progress_wostma_stage}")
        return len(prg_wostma_goal_t_issues) == 0, prg_wostma_goal_t_issues


class ProgressWorkflowStateMachineGoalTargetProcessor:
    """Finite State Machine Engine processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 126
    PRG_GOAL_TARGET_FACTOR = 1.41

    def __init__(self):
        self._prg_wostma_goal_t_registry: Dict[str, ProgressWorkflowStateMachineGoalTargetRecord] = {}
        self._prg_wostma_goal_t_audit: List[str] = []

    def upsert_goal_target_wostma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressWorkflowStateMachineGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in workflow_state_machine."""
        prg_wostma_goal_t_rec = ProgressWorkflowStateMachineGoalTargetRecord(
            goal_target_id=rec_id,
            progress_wostma_stage=stage,
            pace_ratio_wostma=float(value),
        )
        self._prg_wostma_goal_t_registry[rec_id] = prg_wostma_goal_t_rec
        self._prg_wostma_goal_t_audit.append(f"PRG:wostma:GoalTarget:{rec_id}={value:.2f}")
        return prg_wostma_goal_t_rec

    def smooth_goal_target_series(self, prg_wostma_goal_t_series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over GoalTarget pace_ratio time series."""
        if not prg_wostma_goal_t_series:
            return {"entity": "GoalTarget", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        prg_wostma_goal_t_ema = prg_wostma_goal_t_series[0] * self.PRG_GOAL_TARGET_FACTOR
        prg_wostma_goal_t_prev = prg_wostma_goal_t_ema
        for prg_wostma_goal_t_pt in prg_wostma_goal_t_series[1:]:
            prg_wostma_goal_t_prev = prg_wostma_goal_t_ema
            prg_wostma_goal_t_adj = (prg_wostma_goal_t_pt * self.PRG_GOAL_TARGET_FACTOR) + 4.0
            prg_wostma_goal_t_ema = (alpha * prg_wostma_goal_t_adj) + ((1.0 - alpha) * prg_wostma_goal_t_ema)
        return {
            "entity": "GoalTarget",
            "metric": "pace_ratio",
            "ema": round(prg_wostma_goal_t_ema, 4),
            "slope": round(prg_wostma_goal_t_ema - prg_wostma_goal_t_prev, 4),
        }

    def filter_goal_target_above_wostma(self, min_pace_ratio: float = 29.5) -> List[ProgressWorkflowStateMachineGoalTargetRecord]:
        """Return GoalTarget records in workflow_state_machine where pace_ratio_wostma >= threshold."""
        return [r for r in self._prg_wostma_goal_t_registry.values() if r.pace_ratio_wostma >= min_pace_ratio]

    def export_goal_target_snapshot_wostma(self) -> str:
        """Serialize GoalTarget workflow_state_machine registry state as JSON snapshot."""
        prg_wostma_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_wostma_stage,
                "pace_ratio": r.pace_ratio_wostma,
                "score": r.compute_goal_target_score_wostma(),
            }
            for r in self._prg_wostma_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "workflow_state_machine", "entity": "GoalTarget", "rows": prg_wostma_goal_t_rows}, indent=2)
