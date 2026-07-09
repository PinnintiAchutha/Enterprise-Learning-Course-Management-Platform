"""Enterprise LMS Progress: Business Invariant Validator.

Domain Code: PRG | Module: progress.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for LessonState, PacingVector, and MilestoneTick.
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

PRG_VALIDATION_PIPELINE_VERSION = "2.6.7"
PRG_VALIDATION_PIPELINE_SEED = 297
PRG_VALIDATION_PIPELINE_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_VALIDATION_PIPELINE_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressValidationPipelineDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.72
    pace_ratio: float = 2.35
    remaining_hrs: float = 37.0
    consistency: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_validation_pipeline_297"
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

class ProgressValidationPipelineService:
    """Specialized Business Invariant Validator controller for Progress (PRG)."""

    def __init__(self, capacity: int = 397):
        self.capacity = capacity
        self._progress_validation_pipeline_items: Dict[str, ProgressValidationPipelineDescriptor] = {}
        self._progress_validation_pipeline_events: List[str] = []

    def register_lesson_state_prg(self, item: ProgressValidationPipelineDescriptor) -> ProgressValidationPipelineDescriptor:
        """Register LessonState descriptor inside Progress validation_pipeline."""
        uid = item.progress_uid
        self._progress_validation_pipeline_items[uid] = item
        self._progress_validation_pipeline_events.append(f"PRG:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_pacing_vector_prg(self) -> Dict[str, Any]:
        """Summarize completion_pct and pace_ratio across registered PacingVector records."""
        items = list(self._progress_validation_pipeline_items.values())
        if not items:
            return {"domain": "progress", "archetype": "validation_pipeline", "count": 0, "completion_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "completion_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "pace_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "progress",
            "archetype": "validation_pipeline",
            "count": len(items),
            "completion_pct_avg": round(avg_m0, 4),
            "pace_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class ProgressValidationPipelineLessonStateRecord:
    """Business Invariant Validator record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_vapi_stage: str = "NOT_STARTED"
    completion_pct_vapi: float = 27.5
    prg_vapi_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "vapi", "lesson_state"])
    prg_vapi_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_vapi(self, weight: float = 1.42) -> float:
        """Evaluate vapi weighted completion_pct score for LessonState."""
        prg_vapi_lesson_raw = (self.completion_pct_vapi * weight) + 4.5
        prg_vapi_lesson_clamped = max(23.0, min(197.0, prg_vapi_lesson_raw))
        return round(prg_vapi_lesson_clamped, 4)

    def validate_lesson_state_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LessonState validation_pipeline invariants and completion_pct bounds [23.0, 197.0]."""
        prg_vapi_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_vapi_lesson_issues.append("PRG-vapi-01: missing lesson_state_id")
        if self.completion_pct_vapi < 23.0 or self.completion_pct_vapi > 197.0:
            prg_vapi_lesson_issues.append(f"PRG-vapi-01: completion_pct={self.completion_pct_vapi} outside [23.0, 197.0]")
        if self.progress_vapi_stage not in PRG_VALIDATION_PIPELINE_STATES:
            prg_vapi_lesson_issues.append(f"PRG-vapi-01: invalid stage {self.progress_vapi_stage}")
        return len(prg_vapi_lesson_issues) == 0, prg_vapi_lesson_issues


class ProgressValidationPipelineLessonStateProcessor:
    """Business Invariant Validator processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 197
    PRG_LESSON_STATE_FACTOR = 1.42

    def __init__(self):
        self._prg_vapi_lesson_registry: Dict[str, ProgressValidationPipelineLessonStateRecord] = {}
        self._prg_vapi_lesson_audit: List[str] = []

    def upsert_lesson_state_vapi(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressValidationPipelineLessonStateRecord:
        """Create or update LessonState record with completion_pct in validation_pipeline."""
        prg_vapi_lesson_rec = ProgressValidationPipelineLessonStateRecord(
            lesson_state_id=rec_id,
            progress_vapi_stage=stage,
            completion_pct_vapi=float(value),
        )
        self._prg_vapi_lesson_registry[rec_id] = prg_vapi_lesson_rec
        self._prg_vapi_lesson_audit.append(f"PRG:vapi:LessonState:{rec_id}={value:.2f}")
        return prg_vapi_lesson_rec

    def entropy_lesson_state_buckets(self, prg_vapi_lesson_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for LessonState."""
        if not prg_vapi_lesson_points:
            return {"entity": "LessonState", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        prg_vapi_lesson_lo, prg_vapi_lesson_hi = min(prg_vapi_lesson_points), max(prg_vapi_lesson_points)
        prg_vapi_lesson_span = (prg_vapi_lesson_hi - prg_vapi_lesson_lo) or 1.0
        prg_vapi_lesson_hist = [0] * bins
        for prg_vapi_lesson_p in prg_vapi_lesson_points:
            prg_vapi_lesson_bi = min(bins - 1, int(((prg_vapi_lesson_p - prg_vapi_lesson_lo) / prg_vapi_lesson_span) * bins))
            prg_vapi_lesson_hist[prg_vapi_lesson_bi] += 1
        prg_vapi_lesson_tot = float(len(prg_vapi_lesson_points))
        prg_vapi_lesson_ent = -sum((c / prg_vapi_lesson_tot) * math.log2(c / prg_vapi_lesson_tot) for c in prg_vapi_lesson_hist if c > 0)
        return {
            "entity": "LessonState",
            "bins": prg_vapi_lesson_hist,
            "entropy": round(prg_vapi_lesson_ent, 4),
        }

    def filter_lesson_state_above_vapi(self, min_completion_pct: float = 23.0) -> List[ProgressValidationPipelineLessonStateRecord]:
        """Return LessonState records in validation_pipeline where completion_pct_vapi >= threshold."""
        return [r for r in self._prg_vapi_lesson_registry.values() if r.completion_pct_vapi >= min_completion_pct]

    def export_lesson_state_snapshot_vapi(self) -> str:
        """Serialize LessonState validation_pipeline registry state as JSON snapshot."""
        prg_vapi_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_vapi_stage,
                "completion_pct": r.completion_pct_vapi,
                "score": r.compute_lesson_state_score_vapi(),
            }
            for r in self._prg_vapi_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "validation_pipeline", "entity": "LessonState", "rows": prg_vapi_lesson_rows}, indent=2)

@dataclass
class ProgressValidationPipelinePacingVectorRecord:
    """Business Invariant Validator record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_vapi_stage: str = "ACTIVE"
    pace_ratio_vapi: float = 10.3
    prg_vapi_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "vapi", "pacing_vector"])
    prg_vapi_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_vapi(self, weight: float = 1.59) -> float:
        """Evaluate vapi weighted pace_ratio score for PacingVector."""
        prg_vapi_pacing_raw = (self.pace_ratio_vapi * weight) + 1.3
        prg_vapi_pacing_clamped = max(9.0, min(76.0, prg_vapi_pacing_raw))
        return round(prg_vapi_pacing_clamped, 4)

    def validate_pacing_vector_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector validation_pipeline invariants and pace_ratio bounds [9.0, 76.0]."""
        prg_vapi_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_vapi_pacing_issues.append("PRG-vapi-02: missing pacing_vector_id")
        if self.pace_ratio_vapi < 9.0 or self.pace_ratio_vapi > 76.0:
            prg_vapi_pacing_issues.append(f"PRG-vapi-02: pace_ratio={self.pace_ratio_vapi} outside [9.0, 76.0]")
        if self.progress_vapi_stage not in PRG_VALIDATION_PIPELINE_STATES:
            prg_vapi_pacing_issues.append(f"PRG-vapi-02: invalid stage {self.progress_vapi_stage}")
        return len(prg_vapi_pacing_issues) == 0, prg_vapi_pacing_issues


class ProgressValidationPipelinePacingVectorProcessor:
    """Business Invariant Validator processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 76
    PRG_PACING_VECTOR_FACTOR = 1.59

    def __init__(self):
        self._prg_vapi_pacing_registry: Dict[str, ProgressValidationPipelinePacingVectorRecord] = {}
        self._prg_vapi_pacing_audit: List[str] = []

    def upsert_pacing_vector_vapi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressValidationPipelinePacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in validation_pipeline."""
        prg_vapi_pacing_rec = ProgressValidationPipelinePacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_vapi_stage=stage,
            pace_ratio_vapi=float(value),
        )
        self._prg_vapi_pacing_registry[rec_id] = prg_vapi_pacing_rec
        self._prg_vapi_pacing_audit.append(f"PRG:vapi:PacingVector:{rec_id}={value:.2f}")
        return prg_vapi_pacing_rec

    def evaluate_pacing_vector_cohort(self, prg_vapi_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingVector cohort dispersion and z-score outlier count."""
        if not prg_vapi_pacing_samples:
            return {"entity": "PacingVector", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        prg_vapi_pacing_scaled = [round((v * self.PRG_PACING_VECTOR_FACTOR) + 1.3, 4) for v in prg_vapi_pacing_samples]
        prg_vapi_pacing_n = len(prg_vapi_pacing_scaled)
        prg_vapi_pacing_mean = sum(prg_vapi_pacing_scaled) / float(prg_vapi_pacing_n)
        prg_vapi_pacing_var = sum((x - prg_vapi_pacing_mean) ** 2 for x in prg_vapi_pacing_scaled) / float(prg_vapi_pacing_n)
        prg_vapi_pacing_std = math.sqrt(prg_vapi_pacing_var) or 1e-6
        prg_vapi_pacing_outliers = sum(1 for x in prg_vapi_pacing_scaled if abs(x - prg_vapi_pacing_mean) > 2.0 * prg_vapi_pacing_std)
        return {
            "entity": "PacingVector",
            "metric": "pace_ratio",
            "count": prg_vapi_pacing_n,
            "mean": round(prg_vapi_pacing_mean, 4),
            "std_dev": round(prg_vapi_pacing_std, 4),
            "outliers": prg_vapi_pacing_outliers,
        }

    def filter_pacing_vector_above_vapi(self, min_pace_ratio: float = 12.5) -> List[ProgressValidationPipelinePacingVectorRecord]:
        """Return PacingVector records in validation_pipeline where pace_ratio_vapi >= threshold."""
        return [r for r in self._prg_vapi_pacing_registry.values() if r.pace_ratio_vapi >= min_pace_ratio]

    def export_pacing_vector_snapshot_vapi(self) -> str:
        """Serialize PacingVector validation_pipeline registry state as JSON snapshot."""
        prg_vapi_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_vapi_stage,
                "pace_ratio": r.pace_ratio_vapi,
                "score": r.compute_pacing_vector_score_vapi(),
            }
            for r in self._prg_vapi_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "validation_pipeline", "entity": "PacingVector", "rows": prg_vapi_pacing_rows}, indent=2)

@dataclass
class ProgressValidationPipelineMilestoneTickRecord:
    """Business Invariant Validator record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_vapi_stage: str = "ON_TRACK"
    remaining_hrs_vapi: float = 22.8
    prg_vapi_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "vapi", "milestone_tick"])
    prg_vapi_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_vapi(self, weight: float = 1.76) -> float:
        """Evaluate vapi weighted remaining_hrs score for MilestoneTick."""
        prg_vapi_milest_raw = (self.remaining_hrs_vapi * weight) + 2.8
        prg_vapi_milest_clamped = max(20.0, min(105.0, prg_vapi_milest_raw))
        return round(prg_vapi_milest_clamped, 4)

    def validate_milestone_tick_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick validation_pipeline invariants and remaining_hrs bounds [20.0, 105.0]."""
        prg_vapi_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_vapi_milest_issues.append("PRG-vapi-03: missing milestone_tick_id")
        if self.remaining_hrs_vapi < 20.0 or self.remaining_hrs_vapi > 105.0:
            prg_vapi_milest_issues.append(f"PRG-vapi-03: remaining_hrs={self.remaining_hrs_vapi} outside [20.0, 105.0]")
        if self.progress_vapi_stage not in PRG_VALIDATION_PIPELINE_STATES:
            prg_vapi_milest_issues.append(f"PRG-vapi-03: invalid stage {self.progress_vapi_stage}")
        return len(prg_vapi_milest_issues) == 0, prg_vapi_milest_issues


class ProgressValidationPipelineMilestoneTickProcessor:
    """Business Invariant Validator processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 105
    PRG_MILESTONE_TICK_FACTOR = 1.76

    def __init__(self):
        self._prg_vapi_milest_registry: Dict[str, ProgressValidationPipelineMilestoneTickRecord] = {}
        self._prg_vapi_milest_audit: List[str] = []

    def upsert_milestone_tick_vapi(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressValidationPipelineMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in validation_pipeline."""
        prg_vapi_milest_rec = ProgressValidationPipelineMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_vapi_stage=stage,
            remaining_hrs_vapi=float(value),
        )
        self._prg_vapi_milest_registry[rec_id] = prg_vapi_milest_rec
        self._prg_vapi_milest_audit.append(f"PRG:vapi:MilestoneTick:{rec_id}={value:.2f}")
        return prg_vapi_milest_rec

    def smooth_milestone_tick_series(self, prg_vapi_milest_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over MilestoneTick remaining_hrs time series."""
        if not prg_vapi_milest_series:
            return {"entity": "MilestoneTick", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        prg_vapi_milest_ema = prg_vapi_milest_series[0] * self.PRG_MILESTONE_TICK_FACTOR
        prg_vapi_milest_prev = prg_vapi_milest_ema
        for prg_vapi_milest_pt in prg_vapi_milest_series[1:]:
            prg_vapi_milest_prev = prg_vapi_milest_ema
            prg_vapi_milest_adj = (prg_vapi_milest_pt * self.PRG_MILESTONE_TICK_FACTOR) + 2.8
            prg_vapi_milest_ema = (alpha * prg_vapi_milest_adj) + ((1.0 - alpha) * prg_vapi_milest_ema)
        return {
            "entity": "MilestoneTick",
            "metric": "remaining_hrs",
            "ema": round(prg_vapi_milest_ema, 4),
            "slope": round(prg_vapi_milest_ema - prg_vapi_milest_prev, 4),
        }

    def filter_milestone_tick_above_vapi(self, min_remaining_hrs: float = 27.0) -> List[ProgressValidationPipelineMilestoneTickRecord]:
        """Return MilestoneTick records in validation_pipeline where remaining_hrs_vapi >= threshold."""
        return [r for r in self._prg_vapi_milest_registry.values() if r.remaining_hrs_vapi >= min_remaining_hrs]

    def export_milestone_tick_snapshot_vapi(self) -> str:
        """Serialize MilestoneTick validation_pipeline registry state as JSON snapshot."""
        prg_vapi_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_vapi_stage,
                "remaining_hrs": r.remaining_hrs_vapi,
                "score": r.compute_milestone_tick_score_vapi(),
            }
            for r in self._prg_vapi_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "validation_pipeline", "entity": "MilestoneTick", "rows": prg_vapi_milest_rows}, indent=2)

@dataclass
class ProgressValidationPipelineCompletionRollupRecord:
    """Business Invariant Validator record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_vapi_stage: str = "FINISHED"
    consistency_vapi: float = 10.3
    prg_vapi_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "vapi", "completion_rollup"])
    prg_vapi_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_vapi(self, weight: float = 1.08) -> float:
        """Evaluate vapi weighted consistency score for CompletionRollup."""
        prg_vapi_comple_raw = (self.consistency_vapi * weight) + 4.3
        prg_vapi_comple_clamped = max(6.0, min(134.0, prg_vapi_comple_raw))
        return round(prg_vapi_comple_clamped, 4)

    def validate_completion_rollup_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup validation_pipeline invariants and consistency bounds [6.0, 134.0]."""
        prg_vapi_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_vapi_comple_issues.append("PRG-vapi-04: missing completion_rollup_id")
        if self.consistency_vapi < 6.0 or self.consistency_vapi > 134.0:
            prg_vapi_comple_issues.append(f"PRG-vapi-04: consistency={self.consistency_vapi} outside [6.0, 134.0]")
        if self.progress_vapi_stage not in PRG_VALIDATION_PIPELINE_STATES:
            prg_vapi_comple_issues.append(f"PRG-vapi-04: invalid stage {self.progress_vapi_stage}")
        return len(prg_vapi_comple_issues) == 0, prg_vapi_comple_issues


class ProgressValidationPipelineCompletionRollupProcessor:
    """Business Invariant Validator processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 134
    PRG_COMPLETION_ROLLUP_FACTOR = 1.08

    def __init__(self):
        self._prg_vapi_comple_registry: Dict[str, ProgressValidationPipelineCompletionRollupRecord] = {}
        self._prg_vapi_comple_audit: List[str] = []

    def upsert_completion_rollup_vapi(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressValidationPipelineCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in validation_pipeline."""
        prg_vapi_comple_rec = ProgressValidationPipelineCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_vapi_stage=stage,
            consistency_vapi=float(value),
        )
        self._prg_vapi_comple_registry[rec_id] = prg_vapi_comple_rec
        self._prg_vapi_comple_audit.append(f"PRG:vapi:CompletionRollup:{rec_id}={value:.2f}")
        return prg_vapi_comple_rec

    def quantiles_completion_rollup_band(self, prg_vapi_comple_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CompletionRollup consistency."""
        if not prg_vapi_comple_values:
            return {"entity": "CompletionRollup", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_vapi_comple_sorted = sorted(round(v * self.PRG_COMPLETION_ROLLUP_FACTOR + 4.3, 4) for v in prg_vapi_comple_values)
        prg_vapi_comple_k = len(prg_vapi_comple_sorted) - 1
        prg_vapi_comple_p25 = prg_vapi_comple_sorted[int(0.25 * prg_vapi_comple_k)]
        prg_vapi_comple_p50 = prg_vapi_comple_sorted[int(0.50 * prg_vapi_comple_k)]
        prg_vapi_comple_p90 = prg_vapi_comple_sorted[int(0.90 * prg_vapi_comple_k)]
        return {
            "entity": "CompletionRollup",
            "metric": "consistency",
            "p25": prg_vapi_comple_p25,
            "p50": prg_vapi_comple_p50,
            "p90": prg_vapi_comple_p90,
        }

    def filter_completion_rollup_above_vapi(self, min_consistency: float = 16.5) -> List[ProgressValidationPipelineCompletionRollupRecord]:
        """Return CompletionRollup records in validation_pipeline where consistency_vapi >= threshold."""
        return [r for r in self._prg_vapi_comple_registry.values() if r.consistency_vapi >= min_consistency]

    def export_completion_rollup_snapshot_vapi(self) -> str:
        """Serialize CompletionRollup validation_pipeline registry state as JSON snapshot."""
        prg_vapi_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_vapi_stage,
                "consistency": r.consistency_vapi,
                "score": r.compute_completion_rollup_score_vapi(),
            }
            for r in self._prg_vapi_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "validation_pipeline", "entity": "CompletionRollup", "rows": prg_vapi_comple_rows}, indent=2)

@dataclass
class ProgressValidationPipelineStreakPulseRecord:
    """Business Invariant Validator record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_vapi_stage: str = "NOT_STARTED"
    completion_pct_vapi: float = 18.1
    prg_vapi_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "vapi", "streak_pulse"])
    prg_vapi_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_vapi(self, weight: float = 1.25) -> float:
        """Evaluate vapi weighted completion_pct score for StreakPulse."""
        prg_vapi_streak_raw = (self.completion_pct_vapi * weight) + 1.1
        prg_vapi_streak_clamped = max(17.0, min(163.0, prg_vapi_streak_raw))
        return round(prg_vapi_streak_clamped, 4)

    def validate_streak_pulse_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse validation_pipeline invariants and completion_pct bounds [17.0, 163.0]."""
        prg_vapi_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_vapi_streak_issues.append("PRG-vapi-05: missing streak_pulse_id")
        if self.completion_pct_vapi < 17.0 or self.completion_pct_vapi > 163.0:
            prg_vapi_streak_issues.append(f"PRG-vapi-05: completion_pct={self.completion_pct_vapi} outside [17.0, 163.0]")
        if self.progress_vapi_stage not in PRG_VALIDATION_PIPELINE_STATES:
            prg_vapi_streak_issues.append(f"PRG-vapi-05: invalid stage {self.progress_vapi_stage}")
        return len(prg_vapi_streak_issues) == 0, prg_vapi_streak_issues


class ProgressValidationPipelineStreakPulseProcessor:
    """Business Invariant Validator processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 163
    PRG_STREAK_PULSE_FACTOR = 1.25

    def __init__(self):
        self._prg_vapi_streak_registry: Dict[str, ProgressValidationPipelineStreakPulseRecord] = {}
        self._prg_vapi_streak_audit: List[str] = []

    def upsert_streak_pulse_vapi(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressValidationPipelineStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in validation_pipeline."""
        prg_vapi_streak_rec = ProgressValidationPipelineStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_vapi_stage=stage,
            completion_pct_vapi=float(value),
        )
        self._prg_vapi_streak_registry[rec_id] = prg_vapi_streak_rec
        self._prg_vapi_streak_audit.append(f"PRG:vapi:StreakPulse:{rec_id}={value:.2f}")
        return prg_vapi_streak_rec

    def audit_streak_pulse_drift(self, prg_vapi_streak_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StreakPulse threshold drift and integrity digest."""
        prg_vapi_streak_breaches = [x for x in prg_vapi_streak_obs if x < 17.0 or x > 163.0]
        prg_vapi_streak_digest_src = f"PRG:vapi:StreakPulse:{len(prg_vapi_streak_obs)}:{len(prg_vapi_streak_breaches)}"
        prg_vapi_streak_digest = hashlib.sha256(prg_vapi_streak_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_vapi_streak_ratio = round(len(prg_vapi_streak_breaches) / float(len(prg_vapi_streak_obs)), 4) if prg_vapi_streak_obs else 0.0
        return {
            "entity": "StreakPulse",
            "total": len(prg_vapi_streak_obs),
            "breaches": len(prg_vapi_streak_breaches),
            "breach_ratio": prg_vapi_streak_ratio,
            "digest": prg_vapi_streak_digest,
        }

    def filter_streak_pulse_above_vapi(self, min_completion_pct: float = 31.0) -> List[ProgressValidationPipelineStreakPulseRecord]:
        """Return StreakPulse records in validation_pipeline where completion_pct_vapi >= threshold."""
        return [r for r in self._prg_vapi_streak_registry.values() if r.completion_pct_vapi >= min_completion_pct]

    def export_streak_pulse_snapshot_vapi(self) -> str:
        """Serialize StreakPulse validation_pipeline registry state as JSON snapshot."""
        prg_vapi_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_vapi_stage,
                "completion_pct": r.completion_pct_vapi,
                "score": r.compute_streak_pulse_score_vapi(),
            }
            for r in self._prg_vapi_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "validation_pipeline", "entity": "StreakPulse", "rows": prg_vapi_streak_rows}, indent=2)

@dataclass
class ProgressValidationPipelineGoalTargetRecord:
    """Business Invariant Validator record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_vapi_stage: str = "ACTIVE"
    pace_ratio_vapi: float = 5.6
    prg_vapi_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "vapi", "goal_target"])
    prg_vapi_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_vapi(self, weight: float = 1.42) -> float:
        """Evaluate vapi weighted pace_ratio score for GoalTarget."""
        prg_vapi_goal_t_raw = (self.pace_ratio_vapi * weight) + 2.6
        prg_vapi_goal_t_clamped = max(3.0, min(192.0, prg_vapi_goal_t_raw))
        return round(prg_vapi_goal_t_clamped, 4)

    def validate_goal_target_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget validation_pipeline invariants and pace_ratio bounds [3.0, 192.0]."""
        prg_vapi_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_vapi_goal_t_issues.append("PRG-vapi-06: missing goal_target_id")
        if self.pace_ratio_vapi < 3.0 or self.pace_ratio_vapi > 192.0:
            prg_vapi_goal_t_issues.append(f"PRG-vapi-06: pace_ratio={self.pace_ratio_vapi} outside [3.0, 192.0]")
        if self.progress_vapi_stage not in PRG_VALIDATION_PIPELINE_STATES:
            prg_vapi_goal_t_issues.append(f"PRG-vapi-06: invalid stage {self.progress_vapi_stage}")
        return len(prg_vapi_goal_t_issues) == 0, prg_vapi_goal_t_issues


class ProgressValidationPipelineGoalTargetProcessor:
    """Business Invariant Validator processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 192
    PRG_GOAL_TARGET_FACTOR = 1.42

    def __init__(self):
        self._prg_vapi_goal_t_registry: Dict[str, ProgressValidationPipelineGoalTargetRecord] = {}
        self._prg_vapi_goal_t_audit: List[str] = []

    def upsert_goal_target_vapi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressValidationPipelineGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in validation_pipeline."""
        prg_vapi_goal_t_rec = ProgressValidationPipelineGoalTargetRecord(
            goal_target_id=rec_id,
            progress_vapi_stage=stage,
            pace_ratio_vapi=float(value),
        )
        self._prg_vapi_goal_t_registry[rec_id] = prg_vapi_goal_t_rec
        self._prg_vapi_goal_t_audit.append(f"PRG:vapi:GoalTarget:{rec_id}={value:.2f}")
        return prg_vapi_goal_t_rec

    def entropy_goal_target_buckets(self, prg_vapi_goal_t_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for GoalTarget."""
        if not prg_vapi_goal_t_points:
            return {"entity": "GoalTarget", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        prg_vapi_goal_t_lo, prg_vapi_goal_t_hi = min(prg_vapi_goal_t_points), max(prg_vapi_goal_t_points)
        prg_vapi_goal_t_span = (prg_vapi_goal_t_hi - prg_vapi_goal_t_lo) or 1.0
        prg_vapi_goal_t_hist = [0] * bins
        for prg_vapi_goal_t_p in prg_vapi_goal_t_points:
            prg_vapi_goal_t_bi = min(bins - 1, int(((prg_vapi_goal_t_p - prg_vapi_goal_t_lo) / prg_vapi_goal_t_span) * bins))
            prg_vapi_goal_t_hist[prg_vapi_goal_t_bi] += 1
        prg_vapi_goal_t_tot = float(len(prg_vapi_goal_t_points))
        prg_vapi_goal_t_ent = -sum((c / prg_vapi_goal_t_tot) * math.log2(c / prg_vapi_goal_t_tot) for c in prg_vapi_goal_t_hist if c > 0)
        return {
            "entity": "GoalTarget",
            "bins": prg_vapi_goal_t_hist,
            "entropy": round(prg_vapi_goal_t_ent, 4),
        }

    def filter_goal_target_above_vapi(self, min_pace_ratio: float = 20.5) -> List[ProgressValidationPipelineGoalTargetRecord]:
        """Return GoalTarget records in validation_pipeline where pace_ratio_vapi >= threshold."""
        return [r for r in self._prg_vapi_goal_t_registry.values() if r.pace_ratio_vapi >= min_pace_ratio]

    def export_goal_target_snapshot_vapi(self) -> str:
        """Serialize GoalTarget validation_pipeline registry state as JSON snapshot."""
        prg_vapi_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_vapi_stage,
                "pace_ratio": r.pace_ratio_vapi,
                "score": r.compute_goal_target_score_vapi(),
            }
            for r in self._prg_vapi_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "validation_pipeline", "entity": "GoalTarget", "rows": prg_vapi_goal_t_rows}, indent=2)
