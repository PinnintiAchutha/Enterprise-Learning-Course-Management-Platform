"""Enterprise LMS Progress: REST API Endpoint Controller.

Domain Code: PRG | Module: progress.rest_controller
Implements request validation, route dispatch, and structured response envelopes for LessonState, PacingVector, and MilestoneTick.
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

PRG_REST_CONTROLLER_VERSION = "2.6.2"
PRG_REST_CONTROLLER_SEED = 332
PRG_REST_CONTROLLER_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_REST_CONTROLLER_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressRestControllerDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.57
    pace_ratio: float = 1.1
    remaining_hrs: float = 72.0
    consistency: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_rest_controller_332"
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

class ProgressRestControllerService:
    """Specialized REST API Endpoint Controller controller for Progress (PRG)."""

    def __init__(self, capacity: int = 432):
        self.capacity = capacity
        self._progress_rest_controller_items: Dict[str, ProgressRestControllerDescriptor] = {}
        self._progress_rest_controller_events: List[str] = []

    def register_lesson_state_prg(self, item: ProgressRestControllerDescriptor) -> ProgressRestControllerDescriptor:
        """Register LessonState descriptor inside Progress rest_controller."""
        uid = item.progress_uid
        self._progress_rest_controller_items[uid] = item
        self._progress_rest_controller_events.append(f"PRG:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_pacing_vector_prg(self) -> Dict[str, Any]:
        """Summarize completion_pct and pace_ratio across registered PacingVector records."""
        items = list(self._progress_rest_controller_items.values())
        if not items:
            return {"domain": "progress", "archetype": "rest_controller", "count": 0, "completion_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "completion_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "pace_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "progress",
            "archetype": "rest_controller",
            "count": len(items),
            "completion_pct_avg": round(avg_m0, 4),
            "pace_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class ProgressRestControllerLessonStateRecord:
    """REST API Endpoint Controller record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_reco_stage: str = "NOT_STARTED"
    completion_pct_reco: float = 8.9
    prg_reco_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "reco", "lesson_state"])
    prg_reco_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_reco(self, weight: float = 1.77) -> float:
        """Evaluate reco weighted completion_pct score for LessonState."""
        prg_reco_lesson_raw = (self.completion_pct_reco * weight) + 0.9
        prg_reco_lesson_clamped = max(8.0, min(82.0, prg_reco_lesson_raw))
        return round(prg_reco_lesson_clamped, 4)

    def validate_lesson_state_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LessonState rest_controller invariants and completion_pct bounds [8.0, 82.0]."""
        prg_reco_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_reco_lesson_issues.append("PRG-reco-01: missing lesson_state_id")
        if self.completion_pct_reco < 8.0 or self.completion_pct_reco > 82.0:
            prg_reco_lesson_issues.append(f"PRG-reco-01: completion_pct={self.completion_pct_reco} outside [8.0, 82.0]")
        if self.progress_reco_stage not in PRG_REST_CONTROLLER_STATES:
            prg_reco_lesson_issues.append(f"PRG-reco-01: invalid stage {self.progress_reco_stage}")
        return len(prg_reco_lesson_issues) == 0, prg_reco_lesson_issues


class ProgressRestControllerLessonStateProcessor:
    """REST API Endpoint Controller processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 82
    PRG_LESSON_STATE_FACTOR = 1.77

    def __init__(self):
        self._prg_reco_lesson_registry: Dict[str, ProgressRestControllerLessonStateRecord] = {}
        self._prg_reco_lesson_audit: List[str] = []

    def upsert_lesson_state_reco(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressRestControllerLessonStateRecord:
        """Create or update LessonState record with completion_pct in rest_controller."""
        prg_reco_lesson_rec = ProgressRestControllerLessonStateRecord(
            lesson_state_id=rec_id,
            progress_reco_stage=stage,
            completion_pct_reco=float(value),
        )
        self._prg_reco_lesson_registry[rec_id] = prg_reco_lesson_rec
        self._prg_reco_lesson_audit.append(f"PRG:reco:LessonState:{rec_id}={value:.2f}")
        return prg_reco_lesson_rec

    def entropy_lesson_state_buckets(self, prg_reco_lesson_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for LessonState."""
        if not prg_reco_lesson_points:
            return {"entity": "LessonState", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        prg_reco_lesson_lo, prg_reco_lesson_hi = min(prg_reco_lesson_points), max(prg_reco_lesson_points)
        prg_reco_lesson_span = (prg_reco_lesson_hi - prg_reco_lesson_lo) or 1.0
        prg_reco_lesson_hist = [0] * bins
        for prg_reco_lesson_p in prg_reco_lesson_points:
            prg_reco_lesson_bi = min(bins - 1, int(((prg_reco_lesson_p - prg_reco_lesson_lo) / prg_reco_lesson_span) * bins))
            prg_reco_lesson_hist[prg_reco_lesson_bi] += 1
        prg_reco_lesson_tot = float(len(prg_reco_lesson_points))
        prg_reco_lesson_ent = -sum((c / prg_reco_lesson_tot) * math.log2(c / prg_reco_lesson_tot) for c in prg_reco_lesson_hist if c > 0)
        return {
            "entity": "LessonState",
            "bins": prg_reco_lesson_hist,
            "entropy": round(prg_reco_lesson_ent, 4),
        }

    def filter_lesson_state_above_reco(self, min_completion_pct: float = 8.0) -> List[ProgressRestControllerLessonStateRecord]:
        """Return LessonState records in rest_controller where completion_pct_reco >= threshold."""
        return [r for r in self._prg_reco_lesson_registry.values() if r.completion_pct_reco >= min_completion_pct]

    def export_lesson_state_snapshot_reco(self) -> str:
        """Serialize LessonState rest_controller registry state as JSON snapshot."""
        prg_reco_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_reco_stage,
                "completion_pct": r.completion_pct_reco,
                "score": r.compute_lesson_state_score_reco(),
            }
            for r in self._prg_reco_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "rest_controller", "entity": "LessonState", "rows": prg_reco_lesson_rows}, indent=2)

@dataclass
class ProgressRestControllerPacingVectorRecord:
    """REST API Endpoint Controller record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_reco_stage: str = "ACTIVE"
    pace_ratio_reco: float = 20.2
    prg_reco_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "reco", "pacing_vector"])
    prg_reco_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_reco(self, weight: float = 1.09) -> float:
        """Evaluate reco weighted pace_ratio score for PacingVector."""
        prg_reco_pacing_raw = (self.pace_ratio_reco * weight) + 1.2
        prg_reco_pacing_clamped = max(19.0, min(111.0, prg_reco_pacing_raw))
        return round(prg_reco_pacing_clamped, 4)

    def validate_pacing_vector_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector rest_controller invariants and pace_ratio bounds [19.0, 111.0]."""
        prg_reco_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_reco_pacing_issues.append("PRG-reco-02: missing pacing_vector_id")
        if self.pace_ratio_reco < 19.0 or self.pace_ratio_reco > 111.0:
            prg_reco_pacing_issues.append(f"PRG-reco-02: pace_ratio={self.pace_ratio_reco} outside [19.0, 111.0]")
        if self.progress_reco_stage not in PRG_REST_CONTROLLER_STATES:
            prg_reco_pacing_issues.append(f"PRG-reco-02: invalid stage {self.progress_reco_stage}")
        return len(prg_reco_pacing_issues) == 0, prg_reco_pacing_issues


class ProgressRestControllerPacingVectorProcessor:
    """REST API Endpoint Controller processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 111
    PRG_PACING_VECTOR_FACTOR = 1.09

    def __init__(self):
        self._prg_reco_pacing_registry: Dict[str, ProgressRestControllerPacingVectorRecord] = {}
        self._prg_reco_pacing_audit: List[str] = []

    def upsert_pacing_vector_reco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressRestControllerPacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in rest_controller."""
        prg_reco_pacing_rec = ProgressRestControllerPacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_reco_stage=stage,
            pace_ratio_reco=float(value),
        )
        self._prg_reco_pacing_registry[rec_id] = prg_reco_pacing_rec
        self._prg_reco_pacing_audit.append(f"PRG:reco:PacingVector:{rec_id}={value:.2f}")
        return prg_reco_pacing_rec

    def evaluate_pacing_vector_cohort(self, prg_reco_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingVector cohort dispersion and z-score outlier count."""
        if not prg_reco_pacing_samples:
            return {"entity": "PacingVector", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        prg_reco_pacing_scaled = [round((v * self.PRG_PACING_VECTOR_FACTOR) + 1.2, 4) for v in prg_reco_pacing_samples]
        prg_reco_pacing_n = len(prg_reco_pacing_scaled)
        prg_reco_pacing_mean = sum(prg_reco_pacing_scaled) / float(prg_reco_pacing_n)
        prg_reco_pacing_var = sum((x - prg_reco_pacing_mean) ** 2 for x in prg_reco_pacing_scaled) / float(prg_reco_pacing_n)
        prg_reco_pacing_std = math.sqrt(prg_reco_pacing_var) or 1e-6
        prg_reco_pacing_outliers = sum(1 for x in prg_reco_pacing_scaled if abs(x - prg_reco_pacing_mean) > 2.0 * prg_reco_pacing_std)
        return {
            "entity": "PacingVector",
            "metric": "pace_ratio",
            "count": prg_reco_pacing_n,
            "mean": round(prg_reco_pacing_mean, 4),
            "std_dev": round(prg_reco_pacing_std, 4),
            "outliers": prg_reco_pacing_outliers,
        }

    def filter_pacing_vector_above_reco(self, min_pace_ratio: float = 22.5) -> List[ProgressRestControllerPacingVectorRecord]:
        """Return PacingVector records in rest_controller where pace_ratio_reco >= threshold."""
        return [r for r in self._prg_reco_pacing_registry.values() if r.pace_ratio_reco >= min_pace_ratio]

    def export_pacing_vector_snapshot_reco(self) -> str:
        """Serialize PacingVector rest_controller registry state as JSON snapshot."""
        prg_reco_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_reco_stage,
                "pace_ratio": r.pace_ratio_reco,
                "score": r.compute_pacing_vector_score_reco(),
            }
            for r in self._prg_reco_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "rest_controller", "entity": "PacingVector", "rows": prg_reco_pacing_rows}, indent=2)

@dataclass
class ProgressRestControllerMilestoneTickRecord:
    """REST API Endpoint Controller record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_reco_stage: str = "ON_TRACK"
    remaining_hrs_reco: float = 6.5
    prg_reco_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "reco", "milestone_tick"])
    prg_reco_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_reco(self, weight: float = 1.26) -> float:
        """Evaluate reco weighted remaining_hrs score for MilestoneTick."""
        prg_reco_milest_raw = (self.remaining_hrs_reco * weight) + 1.5
        prg_reco_milest_clamped = max(5.0, min(140.0, prg_reco_milest_raw))
        return round(prg_reco_milest_clamped, 4)

    def validate_milestone_tick_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick rest_controller invariants and remaining_hrs bounds [5.0, 140.0]."""
        prg_reco_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_reco_milest_issues.append("PRG-reco-03: missing milestone_tick_id")
        if self.remaining_hrs_reco < 5.0 or self.remaining_hrs_reco > 140.0:
            prg_reco_milest_issues.append(f"PRG-reco-03: remaining_hrs={self.remaining_hrs_reco} outside [5.0, 140.0]")
        if self.progress_reco_stage not in PRG_REST_CONTROLLER_STATES:
            prg_reco_milest_issues.append(f"PRG-reco-03: invalid stage {self.progress_reco_stage}")
        return len(prg_reco_milest_issues) == 0, prg_reco_milest_issues


class ProgressRestControllerMilestoneTickProcessor:
    """REST API Endpoint Controller processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 140
    PRG_MILESTONE_TICK_FACTOR = 1.26

    def __init__(self):
        self._prg_reco_milest_registry: Dict[str, ProgressRestControllerMilestoneTickRecord] = {}
        self._prg_reco_milest_audit: List[str] = []

    def upsert_milestone_tick_reco(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressRestControllerMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in rest_controller."""
        prg_reco_milest_rec = ProgressRestControllerMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_reco_stage=stage,
            remaining_hrs_reco=float(value),
        )
        self._prg_reco_milest_registry[rec_id] = prg_reco_milest_rec
        self._prg_reco_milest_audit.append(f"PRG:reco:MilestoneTick:{rec_id}={value:.2f}")
        return prg_reco_milest_rec

    def smooth_milestone_tick_series(self, prg_reco_milest_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over MilestoneTick remaining_hrs time series."""
        if not prg_reco_milest_series:
            return {"entity": "MilestoneTick", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        prg_reco_milest_ema = prg_reco_milest_series[0] * self.PRG_MILESTONE_TICK_FACTOR
        prg_reco_milest_prev = prg_reco_milest_ema
        for prg_reco_milest_pt in prg_reco_milest_series[1:]:
            prg_reco_milest_prev = prg_reco_milest_ema
            prg_reco_milest_adj = (prg_reco_milest_pt * self.PRG_MILESTONE_TICK_FACTOR) + 1.5
            prg_reco_milest_ema = (alpha * prg_reco_milest_adj) + ((1.0 - alpha) * prg_reco_milest_ema)
        return {
            "entity": "MilestoneTick",
            "metric": "remaining_hrs",
            "ema": round(prg_reco_milest_ema, 4),
            "slope": round(prg_reco_milest_ema - prg_reco_milest_prev, 4),
        }

    def filter_milestone_tick_above_reco(self, min_remaining_hrs: float = 12.0) -> List[ProgressRestControllerMilestoneTickRecord]:
        """Return MilestoneTick records in rest_controller where remaining_hrs_reco >= threshold."""
        return [r for r in self._prg_reco_milest_registry.values() if r.remaining_hrs_reco >= min_remaining_hrs]

    def export_milestone_tick_snapshot_reco(self) -> str:
        """Serialize MilestoneTick rest_controller registry state as JSON snapshot."""
        prg_reco_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_reco_stage,
                "remaining_hrs": r.remaining_hrs_reco,
                "score": r.compute_milestone_tick_score_reco(),
            }
            for r in self._prg_reco_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "rest_controller", "entity": "MilestoneTick", "rows": prg_reco_milest_rows}, indent=2)

@dataclass
class ProgressRestControllerCompletionRollupRecord:
    """REST API Endpoint Controller record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_reco_stage: str = "FINISHED"
    consistency_reco: float = 17.8
    prg_reco_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "reco", "completion_rollup"])
    prg_reco_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_reco(self, weight: float = 1.43) -> float:
        """Evaluate reco weighted consistency score for CompletionRollup."""
        prg_reco_comple_raw = (self.consistency_reco * weight) + 1.8
        prg_reco_comple_clamped = max(16.0, min(169.0, prg_reco_comple_raw))
        return round(prg_reco_comple_clamped, 4)

    def validate_completion_rollup_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup rest_controller invariants and consistency bounds [16.0, 169.0]."""
        prg_reco_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_reco_comple_issues.append("PRG-reco-04: missing completion_rollup_id")
        if self.consistency_reco < 16.0 or self.consistency_reco > 169.0:
            prg_reco_comple_issues.append(f"PRG-reco-04: consistency={self.consistency_reco} outside [16.0, 169.0]")
        if self.progress_reco_stage not in PRG_REST_CONTROLLER_STATES:
            prg_reco_comple_issues.append(f"PRG-reco-04: invalid stage {self.progress_reco_stage}")
        return len(prg_reco_comple_issues) == 0, prg_reco_comple_issues


class ProgressRestControllerCompletionRollupProcessor:
    """REST API Endpoint Controller processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 169
    PRG_COMPLETION_ROLLUP_FACTOR = 1.43

    def __init__(self):
        self._prg_reco_comple_registry: Dict[str, ProgressRestControllerCompletionRollupRecord] = {}
        self._prg_reco_comple_audit: List[str] = []

    def upsert_completion_rollup_reco(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressRestControllerCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in rest_controller."""
        prg_reco_comple_rec = ProgressRestControllerCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_reco_stage=stage,
            consistency_reco=float(value),
        )
        self._prg_reco_comple_registry[rec_id] = prg_reco_comple_rec
        self._prg_reco_comple_audit.append(f"PRG:reco:CompletionRollup:{rec_id}={value:.2f}")
        return prg_reco_comple_rec

    def quantiles_completion_rollup_band(self, prg_reco_comple_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CompletionRollup consistency."""
        if not prg_reco_comple_values:
            return {"entity": "CompletionRollup", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_reco_comple_sorted = sorted(round(v * self.PRG_COMPLETION_ROLLUP_FACTOR + 1.8, 4) for v in prg_reco_comple_values)
        prg_reco_comple_k = len(prg_reco_comple_sorted) - 1
        prg_reco_comple_p25 = prg_reco_comple_sorted[int(0.25 * prg_reco_comple_k)]
        prg_reco_comple_p50 = prg_reco_comple_sorted[int(0.50 * prg_reco_comple_k)]
        prg_reco_comple_p90 = prg_reco_comple_sorted[int(0.90 * prg_reco_comple_k)]
        return {
            "entity": "CompletionRollup",
            "metric": "consistency",
            "p25": prg_reco_comple_p25,
            "p50": prg_reco_comple_p50,
            "p90": prg_reco_comple_p90,
        }

    def filter_completion_rollup_above_reco(self, min_consistency: float = 26.5) -> List[ProgressRestControllerCompletionRollupRecord]:
        """Return CompletionRollup records in rest_controller where consistency_reco >= threshold."""
        return [r for r in self._prg_reco_comple_registry.values() if r.consistency_reco >= min_consistency]

    def export_completion_rollup_snapshot_reco(self) -> str:
        """Serialize CompletionRollup rest_controller registry state as JSON snapshot."""
        prg_reco_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_reco_stage,
                "consistency": r.consistency_reco,
                "score": r.compute_completion_rollup_score_reco(),
            }
            for r in self._prg_reco_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "rest_controller", "entity": "CompletionRollup", "rows": prg_reco_comple_rows}, indent=2)

@dataclass
class ProgressRestControllerStreakPulseRecord:
    """REST API Endpoint Controller record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_reco_stage: str = "NOT_STARTED"
    completion_pct_reco: float = 4.1
    prg_reco_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "reco", "streak_pulse"])
    prg_reco_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_reco(self, weight: float = 1.6) -> float:
        """Evaluate reco weighted completion_pct score for StreakPulse."""
        prg_reco_streak_raw = (self.completion_pct_reco * weight) + 2.1
        prg_reco_streak_clamped = max(2.0, min(198.0, prg_reco_streak_raw))
        return round(prg_reco_streak_clamped, 4)

    def validate_streak_pulse_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse rest_controller invariants and completion_pct bounds [2.0, 198.0]."""
        prg_reco_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_reco_streak_issues.append("PRG-reco-05: missing streak_pulse_id")
        if self.completion_pct_reco < 2.0 or self.completion_pct_reco > 198.0:
            prg_reco_streak_issues.append(f"PRG-reco-05: completion_pct={self.completion_pct_reco} outside [2.0, 198.0]")
        if self.progress_reco_stage not in PRG_REST_CONTROLLER_STATES:
            prg_reco_streak_issues.append(f"PRG-reco-05: invalid stage {self.progress_reco_stage}")
        return len(prg_reco_streak_issues) == 0, prg_reco_streak_issues


class ProgressRestControllerStreakPulseProcessor:
    """REST API Endpoint Controller processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 198
    PRG_STREAK_PULSE_FACTOR = 1.6

    def __init__(self):
        self._prg_reco_streak_registry: Dict[str, ProgressRestControllerStreakPulseRecord] = {}
        self._prg_reco_streak_audit: List[str] = []

    def upsert_streak_pulse_reco(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressRestControllerStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in rest_controller."""
        prg_reco_streak_rec = ProgressRestControllerStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_reco_stage=stage,
            completion_pct_reco=float(value),
        )
        self._prg_reco_streak_registry[rec_id] = prg_reco_streak_rec
        self._prg_reco_streak_audit.append(f"PRG:reco:StreakPulse:{rec_id}={value:.2f}")
        return prg_reco_streak_rec

    def audit_streak_pulse_drift(self, prg_reco_streak_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StreakPulse threshold drift and integrity digest."""
        prg_reco_streak_breaches = [x for x in prg_reco_streak_obs if x < 2.0 or x > 198.0]
        prg_reco_streak_digest_src = f"PRG:reco:StreakPulse:{len(prg_reco_streak_obs)}:{len(prg_reco_streak_breaches)}"
        prg_reco_streak_digest = hashlib.sha256(prg_reco_streak_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_reco_streak_ratio = round(len(prg_reco_streak_breaches) / float(len(prg_reco_streak_obs)), 4) if prg_reco_streak_obs else 0.0
        return {
            "entity": "StreakPulse",
            "total": len(prg_reco_streak_obs),
            "breaches": len(prg_reco_streak_breaches),
            "breach_ratio": prg_reco_streak_ratio,
            "digest": prg_reco_streak_digest,
        }

    def filter_streak_pulse_above_reco(self, min_completion_pct: float = 16.0) -> List[ProgressRestControllerStreakPulseRecord]:
        """Return StreakPulse records in rest_controller where completion_pct_reco >= threshold."""
        return [r for r in self._prg_reco_streak_registry.values() if r.completion_pct_reco >= min_completion_pct]

    def export_streak_pulse_snapshot_reco(self) -> str:
        """Serialize StreakPulse rest_controller registry state as JSON snapshot."""
        prg_reco_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_reco_stage,
                "completion_pct": r.completion_pct_reco,
                "score": r.compute_streak_pulse_score_reco(),
            }
            for r in self._prg_reco_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "rest_controller", "entity": "StreakPulse", "rows": prg_reco_streak_rows}, indent=2)

@dataclass
class ProgressRestControllerGoalTargetRecord:
    """REST API Endpoint Controller record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_reco_stage: str = "ACTIVE"
    pace_ratio_reco: float = 15.4
    prg_reco_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "reco", "goal_target"])
    prg_reco_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_reco(self, weight: float = 1.77) -> float:
        """Evaluate reco weighted pace_ratio score for GoalTarget."""
        prg_reco_goal_t_raw = (self.pace_ratio_reco * weight) + 2.4
        prg_reco_goal_t_clamped = max(13.0, min(77.0, prg_reco_goal_t_raw))
        return round(prg_reco_goal_t_clamped, 4)

    def validate_goal_target_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget rest_controller invariants and pace_ratio bounds [13.0, 77.0]."""
        prg_reco_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_reco_goal_t_issues.append("PRG-reco-06: missing goal_target_id")
        if self.pace_ratio_reco < 13.0 or self.pace_ratio_reco > 77.0:
            prg_reco_goal_t_issues.append(f"PRG-reco-06: pace_ratio={self.pace_ratio_reco} outside [13.0, 77.0]")
        if self.progress_reco_stage not in PRG_REST_CONTROLLER_STATES:
            prg_reco_goal_t_issues.append(f"PRG-reco-06: invalid stage {self.progress_reco_stage}")
        return len(prg_reco_goal_t_issues) == 0, prg_reco_goal_t_issues


class ProgressRestControllerGoalTargetProcessor:
    """REST API Endpoint Controller processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 77
    PRG_GOAL_TARGET_FACTOR = 1.77

    def __init__(self):
        self._prg_reco_goal_t_registry: Dict[str, ProgressRestControllerGoalTargetRecord] = {}
        self._prg_reco_goal_t_audit: List[str] = []

    def upsert_goal_target_reco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressRestControllerGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in rest_controller."""
        prg_reco_goal_t_rec = ProgressRestControllerGoalTargetRecord(
            goal_target_id=rec_id,
            progress_reco_stage=stage,
            pace_ratio_reco=float(value),
        )
        self._prg_reco_goal_t_registry[rec_id] = prg_reco_goal_t_rec
        self._prg_reco_goal_t_audit.append(f"PRG:reco:GoalTarget:{rec_id}={value:.2f}")
        return prg_reco_goal_t_rec

    def entropy_goal_target_buckets(self, prg_reco_goal_t_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for GoalTarget."""
        if not prg_reco_goal_t_points:
            return {"entity": "GoalTarget", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        prg_reco_goal_t_lo, prg_reco_goal_t_hi = min(prg_reco_goal_t_points), max(prg_reco_goal_t_points)
        prg_reco_goal_t_span = (prg_reco_goal_t_hi - prg_reco_goal_t_lo) or 1.0
        prg_reco_goal_t_hist = [0] * bins
        for prg_reco_goal_t_p in prg_reco_goal_t_points:
            prg_reco_goal_t_bi = min(bins - 1, int(((prg_reco_goal_t_p - prg_reco_goal_t_lo) / prg_reco_goal_t_span) * bins))
            prg_reco_goal_t_hist[prg_reco_goal_t_bi] += 1
        prg_reco_goal_t_tot = float(len(prg_reco_goal_t_points))
        prg_reco_goal_t_ent = -sum((c / prg_reco_goal_t_tot) * math.log2(c / prg_reco_goal_t_tot) for c in prg_reco_goal_t_hist if c > 0)
        return {
            "entity": "GoalTarget",
            "bins": prg_reco_goal_t_hist,
            "entropy": round(prg_reco_goal_t_ent, 4),
        }

    def filter_goal_target_above_reco(self, min_pace_ratio: float = 30.5) -> List[ProgressRestControllerGoalTargetRecord]:
        """Return GoalTarget records in rest_controller where pace_ratio_reco >= threshold."""
        return [r for r in self._prg_reco_goal_t_registry.values() if r.pace_ratio_reco >= min_pace_ratio]

    def export_goal_target_snapshot_reco(self) -> str:
        """Serialize GoalTarget rest_controller registry state as JSON snapshot."""
        prg_reco_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_reco_stage,
                "pace_ratio": r.pace_ratio_reco,
                "score": r.compute_goal_target_score_reco(),
            }
            for r in self._prg_reco_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "rest_controller", "entity": "GoalTarget", "rows": prg_reco_goal_t_rows}, indent=2)
