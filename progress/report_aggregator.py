"""Enterprise LMS Progress: Analytical Report Aggregator.

Domain Code: PRG | Module: progress.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for LessonState, PacingVector, and MilestoneTick.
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

PRG_REPORT_AGGREGATOR_VERSION = "2.6.1"
PRG_REPORT_AGGREGATOR_SEED = 311
PRG_REPORT_AGGREGATOR_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_REPORT_AGGREGATOR_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressReportAggregatorDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.36
    pace_ratio: float = 1.55
    remaining_hrs: float = 51.0
    consistency: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_report_aggregator_311"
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

class ProgressReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Progress (PRG)."""

    def __init__(self, capacity: int = 411):
        self.capacity = capacity
        self._progress_report_aggregator_items: Dict[str, ProgressReportAggregatorDescriptor] = {}
        self._progress_report_aggregator_events: List[str] = []

    def register_lesson_state_prg(self, item: ProgressReportAggregatorDescriptor) -> ProgressReportAggregatorDescriptor:
        """Register LessonState descriptor inside Progress report_aggregator."""
        uid = item.progress_uid
        self._progress_report_aggregator_items[uid] = item
        self._progress_report_aggregator_events.append(f"PRG:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_pacing_vector_prg(self) -> Dict[str, Any]:
        """Summarize completion_pct and pace_ratio across registered PacingVector records."""
        items = list(self._progress_report_aggregator_items.values())
        if not items:
            return {"domain": "progress", "archetype": "report_aggregator", "count": 0, "completion_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "completion_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "pace_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "progress",
            "archetype": "report_aggregator",
            "count": len(items),
            "completion_pct_avg": round(avg_m0, 4),
            "pace_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class ProgressReportAggregatorLessonStateRecord:
    """Analytical Report Aggregator record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_reag_stage: str = "NOT_STARTED"
    completion_pct_reag: float = 16.0
    prg_reag_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "reag", "lesson_state"])
    prg_reag_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_reag(self, weight: float = 1.56) -> float:
        """Evaluate reag weighted completion_pct score for LessonState."""
        prg_reag_lesson_raw = (self.completion_pct_reag * weight) + 4.0
        prg_reag_lesson_clamped = max(12.0, min(61.0, prg_reag_lesson_raw))
        return round(prg_reag_lesson_clamped, 4)

    def validate_lesson_state_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LessonState report_aggregator invariants and completion_pct bounds [12.0, 61.0]."""
        prg_reag_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_reag_lesson_issues.append("PRG-reag-01: missing lesson_state_id")
        if self.completion_pct_reag < 12.0 or self.completion_pct_reag > 61.0:
            prg_reag_lesson_issues.append(f"PRG-reag-01: completion_pct={self.completion_pct_reag} outside [12.0, 61.0]")
        if self.progress_reag_stage not in PRG_REPORT_AGGREGATOR_STATES:
            prg_reag_lesson_issues.append(f"PRG-reag-01: invalid stage {self.progress_reag_stage}")
        return len(prg_reag_lesson_issues) == 0, prg_reag_lesson_issues


class ProgressReportAggregatorLessonStateProcessor:
    """Analytical Report Aggregator processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 61
    PRG_LESSON_STATE_FACTOR = 1.56

    def __init__(self):
        self._prg_reag_lesson_registry: Dict[str, ProgressReportAggregatorLessonStateRecord] = {}
        self._prg_reag_lesson_audit: List[str] = []

    def upsert_lesson_state_reag(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressReportAggregatorLessonStateRecord:
        """Create or update LessonState record with completion_pct in report_aggregator."""
        prg_reag_lesson_rec = ProgressReportAggregatorLessonStateRecord(
            lesson_state_id=rec_id,
            progress_reag_stage=stage,
            completion_pct_reag=float(value),
        )
        self._prg_reag_lesson_registry[rec_id] = prg_reag_lesson_rec
        self._prg_reag_lesson_audit.append(f"PRG:reag:LessonState:{rec_id}={value:.2f}")
        return prg_reag_lesson_rec

    def smooth_lesson_state_series(self, prg_reag_lesson_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over LessonState completion_pct time series."""
        if not prg_reag_lesson_series:
            return {"entity": "LessonState", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        prg_reag_lesson_ema = prg_reag_lesson_series[0] * self.PRG_LESSON_STATE_FACTOR
        prg_reag_lesson_prev = prg_reag_lesson_ema
        for prg_reag_lesson_pt in prg_reag_lesson_series[1:]:
            prg_reag_lesson_prev = prg_reag_lesson_ema
            prg_reag_lesson_adj = (prg_reag_lesson_pt * self.PRG_LESSON_STATE_FACTOR) + 4.0
            prg_reag_lesson_ema = (alpha * prg_reag_lesson_adj) + ((1.0 - alpha) * prg_reag_lesson_ema)
        return {
            "entity": "LessonState",
            "metric": "completion_pct",
            "ema": round(prg_reag_lesson_ema, 4),
            "slope": round(prg_reag_lesson_ema - prg_reag_lesson_prev, 4),
        }

    def filter_lesson_state_above_reag(self, min_completion_pct: float = 12.0) -> List[ProgressReportAggregatorLessonStateRecord]:
        """Return LessonState records in report_aggregator where completion_pct_reag >= threshold."""
        return [r for r in self._prg_reag_lesson_registry.values() if r.completion_pct_reag >= min_completion_pct]

    def export_lesson_state_snapshot_reag(self) -> str:
        """Serialize LessonState report_aggregator registry state as JSON snapshot."""
        prg_reag_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_reag_stage,
                "completion_pct": r.completion_pct_reag,
                "score": r.compute_lesson_state_score_reag(),
            }
            for r in self._prg_reag_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "report_aggregator", "entity": "LessonState", "rows": prg_reag_lesson_rows}, indent=2)

@dataclass
class ProgressReportAggregatorPacingVectorRecord:
    """Analytical Report Aggregator record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_reag_stage: str = "ACTIVE"
    pace_ratio_reag: float = 25.2
    prg_reag_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "reag", "pacing_vector"])
    prg_reag_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_reag(self, weight: float = 1.73) -> float:
        """Evaluate reag weighted pace_ratio score for PacingVector."""
        prg_reag_pacing_raw = (self.pace_ratio_reag * weight) + 2.2
        prg_reag_pacing_clamped = max(23.0, min(90.0, prg_reag_pacing_raw))
        return round(prg_reag_pacing_clamped, 4)

    def validate_pacing_vector_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector report_aggregator invariants and pace_ratio bounds [23.0, 90.0]."""
        prg_reag_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_reag_pacing_issues.append("PRG-reag-02: missing pacing_vector_id")
        if self.pace_ratio_reag < 23.0 or self.pace_ratio_reag > 90.0:
            prg_reag_pacing_issues.append(f"PRG-reag-02: pace_ratio={self.pace_ratio_reag} outside [23.0, 90.0]")
        if self.progress_reag_stage not in PRG_REPORT_AGGREGATOR_STATES:
            prg_reag_pacing_issues.append(f"PRG-reag-02: invalid stage {self.progress_reag_stage}")
        return len(prg_reag_pacing_issues) == 0, prg_reag_pacing_issues


class ProgressReportAggregatorPacingVectorProcessor:
    """Analytical Report Aggregator processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 90
    PRG_PACING_VECTOR_FACTOR = 1.73

    def __init__(self):
        self._prg_reag_pacing_registry: Dict[str, ProgressReportAggregatorPacingVectorRecord] = {}
        self._prg_reag_pacing_audit: List[str] = []

    def upsert_pacing_vector_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressReportAggregatorPacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in report_aggregator."""
        prg_reag_pacing_rec = ProgressReportAggregatorPacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_reag_stage=stage,
            pace_ratio_reag=float(value),
        )
        self._prg_reag_pacing_registry[rec_id] = prg_reag_pacing_rec
        self._prg_reag_pacing_audit.append(f"PRG:reag:PacingVector:{rec_id}={value:.2f}")
        return prg_reag_pacing_rec

    def quantiles_pacing_vector_band(self, prg_reag_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingVector pace_ratio."""
        if not prg_reag_pacing_values:
            return {"entity": "PacingVector", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_reag_pacing_sorted = sorted(round(v * self.PRG_PACING_VECTOR_FACTOR + 2.2, 4) for v in prg_reag_pacing_values)
        prg_reag_pacing_k = len(prg_reag_pacing_sorted) - 1
        prg_reag_pacing_p25 = prg_reag_pacing_sorted[int(0.25 * prg_reag_pacing_k)]
        prg_reag_pacing_p50 = prg_reag_pacing_sorted[int(0.50 * prg_reag_pacing_k)]
        prg_reag_pacing_p90 = prg_reag_pacing_sorted[int(0.90 * prg_reag_pacing_k)]
        return {
            "entity": "PacingVector",
            "metric": "pace_ratio",
            "p25": prg_reag_pacing_p25,
            "p50": prg_reag_pacing_p50,
            "p90": prg_reag_pacing_p90,
        }

    def filter_pacing_vector_above_reag(self, min_pace_ratio: float = 26.5) -> List[ProgressReportAggregatorPacingVectorRecord]:
        """Return PacingVector records in report_aggregator where pace_ratio_reag >= threshold."""
        return [r for r in self._prg_reag_pacing_registry.values() if r.pace_ratio_reag >= min_pace_ratio]

    def export_pacing_vector_snapshot_reag(self) -> str:
        """Serialize PacingVector report_aggregator registry state as JSON snapshot."""
        prg_reag_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_reag_stage,
                "pace_ratio": r.pace_ratio_reag,
                "score": r.compute_pacing_vector_score_reag(),
            }
            for r in self._prg_reag_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "report_aggregator", "entity": "PacingVector", "rows": prg_reag_pacing_rows}, indent=2)

@dataclass
class ProgressReportAggregatorMilestoneTickRecord:
    """Analytical Report Aggregator record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_reag_stage: str = "ON_TRACK"
    remaining_hrs_reag: float = 9.4
    prg_reag_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "reag", "milestone_tick"])
    prg_reag_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_reag(self, weight: float = 1.05) -> float:
        """Evaluate reag weighted remaining_hrs score for MilestoneTick."""
        prg_reag_milest_raw = (self.remaining_hrs_reag * weight) + 0.4
        prg_reag_milest_clamped = max(9.0, min(119.0, prg_reag_milest_raw))
        return round(prg_reag_milest_clamped, 4)

    def validate_milestone_tick_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick report_aggregator invariants and remaining_hrs bounds [9.0, 119.0]."""
        prg_reag_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_reag_milest_issues.append("PRG-reag-03: missing milestone_tick_id")
        if self.remaining_hrs_reag < 9.0 or self.remaining_hrs_reag > 119.0:
            prg_reag_milest_issues.append(f"PRG-reag-03: remaining_hrs={self.remaining_hrs_reag} outside [9.0, 119.0]")
        if self.progress_reag_stage not in PRG_REPORT_AGGREGATOR_STATES:
            prg_reag_milest_issues.append(f"PRG-reag-03: invalid stage {self.progress_reag_stage}")
        return len(prg_reag_milest_issues) == 0, prg_reag_milest_issues


class ProgressReportAggregatorMilestoneTickProcessor:
    """Analytical Report Aggregator processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 119
    PRG_MILESTONE_TICK_FACTOR = 1.05

    def __init__(self):
        self._prg_reag_milest_registry: Dict[str, ProgressReportAggregatorMilestoneTickRecord] = {}
        self._prg_reag_milest_audit: List[str] = []

    def upsert_milestone_tick_reag(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressReportAggregatorMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in report_aggregator."""
        prg_reag_milest_rec = ProgressReportAggregatorMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_reag_stage=stage,
            remaining_hrs_reag=float(value),
        )
        self._prg_reag_milest_registry[rec_id] = prg_reag_milest_rec
        self._prg_reag_milest_audit.append(f"PRG:reag:MilestoneTick:{rec_id}={value:.2f}")
        return prg_reag_milest_rec

    def audit_milestone_tick_drift(self, prg_reag_milest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MilestoneTick threshold drift and integrity digest."""
        prg_reag_milest_breaches = [x for x in prg_reag_milest_obs if x < 9.0 or x > 119.0]
        prg_reag_milest_digest_src = f"PRG:reag:MilestoneTick:{len(prg_reag_milest_obs)}:{len(prg_reag_milest_breaches)}"
        prg_reag_milest_digest = hashlib.sha256(prg_reag_milest_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_reag_milest_ratio = round(len(prg_reag_milest_breaches) / float(len(prg_reag_milest_obs)), 4) if prg_reag_milest_obs else 0.0
        return {
            "entity": "MilestoneTick",
            "total": len(prg_reag_milest_obs),
            "breaches": len(prg_reag_milest_breaches),
            "breach_ratio": prg_reag_milest_ratio,
            "digest": prg_reag_milest_digest,
        }

    def filter_milestone_tick_above_reag(self, min_remaining_hrs: float = 16.0) -> List[ProgressReportAggregatorMilestoneTickRecord]:
        """Return MilestoneTick records in report_aggregator where remaining_hrs_reag >= threshold."""
        return [r for r in self._prg_reag_milest_registry.values() if r.remaining_hrs_reag >= min_remaining_hrs]

    def export_milestone_tick_snapshot_reag(self) -> str:
        """Serialize MilestoneTick report_aggregator registry state as JSON snapshot."""
        prg_reag_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_reag_stage,
                "remaining_hrs": r.remaining_hrs_reag,
                "score": r.compute_milestone_tick_score_reag(),
            }
            for r in self._prg_reag_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "report_aggregator", "entity": "MilestoneTick", "rows": prg_reag_milest_rows}, indent=2)

@dataclass
class ProgressReportAggregatorCompletionRollupRecord:
    """Analytical Report Aggregator record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_reag_stage: str = "FINISHED"
    consistency_reag: float = 23.3
    prg_reag_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "reag", "completion_rollup"])
    prg_reag_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_reag(self, weight: float = 1.22) -> float:
        """Evaluate reag weighted consistency score for CompletionRollup."""
        prg_reag_comple_raw = (self.consistency_reag * weight) + 3.3
        prg_reag_comple_clamped = max(20.0, min(148.0, prg_reag_comple_raw))
        return round(prg_reag_comple_clamped, 4)

    def validate_completion_rollup_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup report_aggregator invariants and consistency bounds [20.0, 148.0]."""
        prg_reag_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_reag_comple_issues.append("PRG-reag-04: missing completion_rollup_id")
        if self.consistency_reag < 20.0 or self.consistency_reag > 148.0:
            prg_reag_comple_issues.append(f"PRG-reag-04: consistency={self.consistency_reag} outside [20.0, 148.0]")
        if self.progress_reag_stage not in PRG_REPORT_AGGREGATOR_STATES:
            prg_reag_comple_issues.append(f"PRG-reag-04: invalid stage {self.progress_reag_stage}")
        return len(prg_reag_comple_issues) == 0, prg_reag_comple_issues


class ProgressReportAggregatorCompletionRollupProcessor:
    """Analytical Report Aggregator processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 148
    PRG_COMPLETION_ROLLUP_FACTOR = 1.22

    def __init__(self):
        self._prg_reag_comple_registry: Dict[str, ProgressReportAggregatorCompletionRollupRecord] = {}
        self._prg_reag_comple_audit: List[str] = []

    def upsert_completion_rollup_reag(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressReportAggregatorCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in report_aggregator."""
        prg_reag_comple_rec = ProgressReportAggregatorCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_reag_stage=stage,
            consistency_reag=float(value),
        )
        self._prg_reag_comple_registry[rec_id] = prg_reag_comple_rec
        self._prg_reag_comple_audit.append(f"PRG:reag:CompletionRollup:{rec_id}={value:.2f}")
        return prg_reag_comple_rec

    def entropy_completion_rollup_buckets(self, prg_reag_comple_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for CompletionRollup."""
        if not prg_reag_comple_points:
            return {"entity": "CompletionRollup", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        prg_reag_comple_lo, prg_reag_comple_hi = min(prg_reag_comple_points), max(prg_reag_comple_points)
        prg_reag_comple_span = (prg_reag_comple_hi - prg_reag_comple_lo) or 1.0
        prg_reag_comple_hist = [0] * bins
        for prg_reag_comple_p in prg_reag_comple_points:
            prg_reag_comple_bi = min(bins - 1, int(((prg_reag_comple_p - prg_reag_comple_lo) / prg_reag_comple_span) * bins))
            prg_reag_comple_hist[prg_reag_comple_bi] += 1
        prg_reag_comple_tot = float(len(prg_reag_comple_points))
        prg_reag_comple_ent = -sum((c / prg_reag_comple_tot) * math.log2(c / prg_reag_comple_tot) for c in prg_reag_comple_hist if c > 0)
        return {
            "entity": "CompletionRollup",
            "bins": prg_reag_comple_hist,
            "entropy": round(prg_reag_comple_ent, 4),
        }

    def filter_completion_rollup_above_reag(self, min_consistency: float = 30.5) -> List[ProgressReportAggregatorCompletionRollupRecord]:
        """Return CompletionRollup records in report_aggregator where consistency_reag >= threshold."""
        return [r for r in self._prg_reag_comple_registry.values() if r.consistency_reag >= min_consistency]

    def export_completion_rollup_snapshot_reag(self) -> str:
        """Serialize CompletionRollup report_aggregator registry state as JSON snapshot."""
        prg_reag_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_reag_stage,
                "consistency": r.consistency_reag,
                "score": r.compute_completion_rollup_score_reag(),
            }
            for r in self._prg_reag_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "report_aggregator", "entity": "CompletionRollup", "rows": prg_reag_comple_rows}, indent=2)

@dataclass
class ProgressReportAggregatorStreakPulseRecord:
    """Analytical Report Aggregator record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_reag_stage: str = "NOT_STARTED"
    completion_pct_reag: float = 7.5
    prg_reag_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "reag", "streak_pulse"])
    prg_reag_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_reag(self, weight: float = 1.39) -> float:
        """Evaluate reag weighted completion_pct score for StreakPulse."""
        prg_reag_streak_raw = (self.completion_pct_reag * weight) + 1.5
        prg_reag_streak_clamped = max(6.0, min(177.0, prg_reag_streak_raw))
        return round(prg_reag_streak_clamped, 4)

    def validate_streak_pulse_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse report_aggregator invariants and completion_pct bounds [6.0, 177.0]."""
        prg_reag_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_reag_streak_issues.append("PRG-reag-05: missing streak_pulse_id")
        if self.completion_pct_reag < 6.0 or self.completion_pct_reag > 177.0:
            prg_reag_streak_issues.append(f"PRG-reag-05: completion_pct={self.completion_pct_reag} outside [6.0, 177.0]")
        if self.progress_reag_stage not in PRG_REPORT_AGGREGATOR_STATES:
            prg_reag_streak_issues.append(f"PRG-reag-05: invalid stage {self.progress_reag_stage}")
        return len(prg_reag_streak_issues) == 0, prg_reag_streak_issues


class ProgressReportAggregatorStreakPulseProcessor:
    """Analytical Report Aggregator processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 177
    PRG_STREAK_PULSE_FACTOR = 1.39

    def __init__(self):
        self._prg_reag_streak_registry: Dict[str, ProgressReportAggregatorStreakPulseRecord] = {}
        self._prg_reag_streak_audit: List[str] = []

    def upsert_streak_pulse_reag(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressReportAggregatorStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in report_aggregator."""
        prg_reag_streak_rec = ProgressReportAggregatorStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_reag_stage=stage,
            completion_pct_reag=float(value),
        )
        self._prg_reag_streak_registry[rec_id] = prg_reag_streak_rec
        self._prg_reag_streak_audit.append(f"PRG:reag:StreakPulse:{rec_id}={value:.2f}")
        return prg_reag_streak_rec

    def evaluate_streak_pulse_cohort(self, prg_reag_streak_samples: List[float]) -> Dict[str, Any]:
        """Compute StreakPulse cohort dispersion and z-score outlier count."""
        if not prg_reag_streak_samples:
            return {"entity": "StreakPulse", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        prg_reag_streak_scaled = [round((v * self.PRG_STREAK_PULSE_FACTOR) + 1.5, 4) for v in prg_reag_streak_samples]
        prg_reag_streak_n = len(prg_reag_streak_scaled)
        prg_reag_streak_mean = sum(prg_reag_streak_scaled) / float(prg_reag_streak_n)
        prg_reag_streak_var = sum((x - prg_reag_streak_mean) ** 2 for x in prg_reag_streak_scaled) / float(prg_reag_streak_n)
        prg_reag_streak_std = math.sqrt(prg_reag_streak_var) or 1e-6
        prg_reag_streak_outliers = sum(1 for x in prg_reag_streak_scaled if abs(x - prg_reag_streak_mean) > 2.0 * prg_reag_streak_std)
        return {
            "entity": "StreakPulse",
            "metric": "completion_pct",
            "count": prg_reag_streak_n,
            "mean": round(prg_reag_streak_mean, 4),
            "std_dev": round(prg_reag_streak_std, 4),
            "outliers": prg_reag_streak_outliers,
        }

    def filter_streak_pulse_above_reag(self, min_completion_pct: float = 20.0) -> List[ProgressReportAggregatorStreakPulseRecord]:
        """Return StreakPulse records in report_aggregator where completion_pct_reag >= threshold."""
        return [r for r in self._prg_reag_streak_registry.values() if r.completion_pct_reag >= min_completion_pct]

    def export_streak_pulse_snapshot_reag(self) -> str:
        """Serialize StreakPulse report_aggregator registry state as JSON snapshot."""
        prg_reag_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_reag_stage,
                "completion_pct": r.completion_pct_reag,
                "score": r.compute_streak_pulse_score_reag(),
            }
            for r in self._prg_reag_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "report_aggregator", "entity": "StreakPulse", "rows": prg_reag_streak_rows}, indent=2)

@dataclass
class ProgressReportAggregatorGoalTargetRecord:
    """Analytical Report Aggregator record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_reag_stage: str = "ACTIVE"
    pace_ratio_reag: float = 21.4
    prg_reag_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "reag", "goal_target"])
    prg_reag_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_reag(self, weight: float = 1.56) -> float:
        """Evaluate reag weighted pace_ratio score for GoalTarget."""
        prg_reag_goal_t_raw = (self.pace_ratio_reag * weight) + 4.4
        prg_reag_goal_t_clamped = max(17.0, min(56.0, prg_reag_goal_t_raw))
        return round(prg_reag_goal_t_clamped, 4)

    def validate_goal_target_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget report_aggregator invariants and pace_ratio bounds [17.0, 56.0]."""
        prg_reag_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_reag_goal_t_issues.append("PRG-reag-06: missing goal_target_id")
        if self.pace_ratio_reag < 17.0 or self.pace_ratio_reag > 56.0:
            prg_reag_goal_t_issues.append(f"PRG-reag-06: pace_ratio={self.pace_ratio_reag} outside [17.0, 56.0]")
        if self.progress_reag_stage not in PRG_REPORT_AGGREGATOR_STATES:
            prg_reag_goal_t_issues.append(f"PRG-reag-06: invalid stage {self.progress_reag_stage}")
        return len(prg_reag_goal_t_issues) == 0, prg_reag_goal_t_issues


class ProgressReportAggregatorGoalTargetProcessor:
    """Analytical Report Aggregator processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 56
    PRG_GOAL_TARGET_FACTOR = 1.56

    def __init__(self):
        self._prg_reag_goal_t_registry: Dict[str, ProgressReportAggregatorGoalTargetRecord] = {}
        self._prg_reag_goal_t_audit: List[str] = []

    def upsert_goal_target_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressReportAggregatorGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in report_aggregator."""
        prg_reag_goal_t_rec = ProgressReportAggregatorGoalTargetRecord(
            goal_target_id=rec_id,
            progress_reag_stage=stage,
            pace_ratio_reag=float(value),
        )
        self._prg_reag_goal_t_registry[rec_id] = prg_reag_goal_t_rec
        self._prg_reag_goal_t_audit.append(f"PRG:reag:GoalTarget:{rec_id}={value:.2f}")
        return prg_reag_goal_t_rec

    def smooth_goal_target_series(self, prg_reag_goal_t_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over GoalTarget pace_ratio time series."""
        if not prg_reag_goal_t_series:
            return {"entity": "GoalTarget", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        prg_reag_goal_t_ema = prg_reag_goal_t_series[0] * self.PRG_GOAL_TARGET_FACTOR
        prg_reag_goal_t_prev = prg_reag_goal_t_ema
        for prg_reag_goal_t_pt in prg_reag_goal_t_series[1:]:
            prg_reag_goal_t_prev = prg_reag_goal_t_ema
            prg_reag_goal_t_adj = (prg_reag_goal_t_pt * self.PRG_GOAL_TARGET_FACTOR) + 4.4
            prg_reag_goal_t_ema = (alpha * prg_reag_goal_t_adj) + ((1.0 - alpha) * prg_reag_goal_t_ema)
        return {
            "entity": "GoalTarget",
            "metric": "pace_ratio",
            "ema": round(prg_reag_goal_t_ema, 4),
            "slope": round(prg_reag_goal_t_ema - prg_reag_goal_t_prev, 4),
        }

    def filter_goal_target_above_reag(self, min_pace_ratio: float = 34.5) -> List[ProgressReportAggregatorGoalTargetRecord]:
        """Return GoalTarget records in report_aggregator where pace_ratio_reag >= threshold."""
        return [r for r in self._prg_reag_goal_t_registry.values() if r.pace_ratio_reag >= min_pace_ratio]

    def export_goal_target_snapshot_reag(self) -> str:
        """Serialize GoalTarget report_aggregator registry state as JSON snapshot."""
        prg_reag_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_reag_stage,
                "pace_ratio": r.pace_ratio_reag,
                "score": r.compute_goal_target_score_reag(),
            }
            for r in self._prg_reag_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "report_aggregator", "entity": "GoalTarget", "rows": prg_reag_goal_t_rows}, indent=2)
