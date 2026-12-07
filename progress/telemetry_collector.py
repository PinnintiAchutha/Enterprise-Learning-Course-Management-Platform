"""Enterprise LMS Progress: Performance Telemetry Collector.

Domain Code: PRG | Module: progress.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for LessonState, PacingVector, and MilestoneTick.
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

PRG_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
PRG_TELEMETRY_COLLECTOR_SEED = 353
PRG_TELEMETRY_COLLECTOR_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_TELEMETRY_COLLECTOR_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressTelemetryCollectorDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.28
    pace_ratio: float = 2.15
    remaining_hrs: float = 93.0
    consistency: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_telemetry_collector_353"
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

class ProgressTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Progress (PRG)."""

    def __init__(self, window_limit: int = 253):
        self.window_limit = window_limit
        self._progress_samples: Dict[str, List[float]] = defaultdict(list)
        self._progress_counters: Dict[str, int] = defaultdict(int)

    def record_lesson_state_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._progress_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._progress_counters[operation] += 1

    def percentiles_pacing_vector(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for PacingVector."""
        vals = sorted(self._progress_samples.get(operation, []))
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
class ProgressTelemetryCollectorLessonStateRecord:
    """Performance Telemetry Collector record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_teco_stage: str = "NOT_STARTED"
    completion_pct_teco: float = 6.5
    prg_teco_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "teco", "lesson_state"])
    prg_teco_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_teco(self, weight: float = 1.13) -> float:
        """Evaluate teco weighted completion_pct score for LessonState."""
        prg_teco_lesson_raw = (self.completion_pct_teco * weight) + 2.5
        prg_teco_lesson_clamped = max(4.0, min(103.0, prg_teco_lesson_raw))
        return round(prg_teco_lesson_clamped, 4)

    def validate_lesson_state_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LessonState telemetry_collector invariants and completion_pct bounds [4.0, 103.0]."""
        prg_teco_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_teco_lesson_issues.append("PRG-teco-01: missing lesson_state_id")
        if self.completion_pct_teco < 4.0 or self.completion_pct_teco > 103.0:
            prg_teco_lesson_issues.append(f"PRG-teco-01: completion_pct={self.completion_pct_teco} outside [4.0, 103.0]")
        if self.progress_teco_stage not in PRG_TELEMETRY_COLLECTOR_STATES:
            prg_teco_lesson_issues.append(f"PRG-teco-01: invalid stage {self.progress_teco_stage}")
        return len(prg_teco_lesson_issues) == 0, prg_teco_lesson_issues


class ProgressTelemetryCollectorLessonStateProcessor:
    """Performance Telemetry Collector processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 103
    PRG_LESSON_STATE_FACTOR = 1.13

    def __init__(self):
        self._prg_teco_lesson_registry: Dict[str, ProgressTelemetryCollectorLessonStateRecord] = {}
        self._prg_teco_lesson_audit: List[str] = []

    def upsert_lesson_state_teco(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressTelemetryCollectorLessonStateRecord:
        """Create or update LessonState record with completion_pct in telemetry_collector."""
        prg_teco_lesson_rec = ProgressTelemetryCollectorLessonStateRecord(
            lesson_state_id=rec_id,
            progress_teco_stage=stage,
            completion_pct_teco=float(value),
        )
        self._prg_teco_lesson_registry[rec_id] = prg_teco_lesson_rec
        self._prg_teco_lesson_audit.append(f"PRG:teco:LessonState:{rec_id}={value:.2f}")
        return prg_teco_lesson_rec

    def quantiles_lesson_state_band(self, prg_teco_lesson_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LessonState completion_pct."""
        if not prg_teco_lesson_values:
            return {"entity": "LessonState", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_teco_lesson_sorted = sorted(round(v * self.PRG_LESSON_STATE_FACTOR + 2.5, 4) for v in prg_teco_lesson_values)
        prg_teco_lesson_k = len(prg_teco_lesson_sorted) - 1
        prg_teco_lesson_p25 = prg_teco_lesson_sorted[int(0.25 * prg_teco_lesson_k)]
        prg_teco_lesson_p50 = prg_teco_lesson_sorted[int(0.50 * prg_teco_lesson_k)]
        prg_teco_lesson_p90 = prg_teco_lesson_sorted[int(0.90 * prg_teco_lesson_k)]
        return {
            "entity": "LessonState",
            "metric": "completion_pct",
            "p25": prg_teco_lesson_p25,
            "p50": prg_teco_lesson_p50,
            "p90": prg_teco_lesson_p90,
        }

    def filter_lesson_state_above_teco(self, min_completion_pct: float = 4.0) -> List[ProgressTelemetryCollectorLessonStateRecord]:
        """Return LessonState records in telemetry_collector where completion_pct_teco >= threshold."""
        return [r for r in self._prg_teco_lesson_registry.values() if r.completion_pct_teco >= min_completion_pct]

    def export_lesson_state_snapshot_teco(self) -> str:
        """Serialize LessonState telemetry_collector registry state as JSON snapshot."""
        prg_teco_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_teco_stage,
                "completion_pct": r.completion_pct_teco,
                "score": r.compute_lesson_state_score_teco(),
            }
            for r in self._prg_teco_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "telemetry_collector", "entity": "LessonState", "rows": prg_teco_lesson_rows}, indent=2)

@dataclass
class ProgressTelemetryCollectorPacingVectorRecord:
    """Performance Telemetry Collector record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_teco_stage: str = "ACTIVE"
    pace_ratio_teco: float = 15.2
    prg_teco_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "teco", "pacing_vector"])
    prg_teco_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_teco(self, weight: float = 1.3) -> float:
        """Evaluate teco weighted pace_ratio score for PacingVector."""
        prg_teco_pacing_raw = (self.pace_ratio_teco * weight) + 0.2
        prg_teco_pacing_clamped = max(15.0, min(132.0, prg_teco_pacing_raw))
        return round(prg_teco_pacing_clamped, 4)

    def validate_pacing_vector_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector telemetry_collector invariants and pace_ratio bounds [15.0, 132.0]."""
        prg_teco_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_teco_pacing_issues.append("PRG-teco-02: missing pacing_vector_id")
        if self.pace_ratio_teco < 15.0 or self.pace_ratio_teco > 132.0:
            prg_teco_pacing_issues.append(f"PRG-teco-02: pace_ratio={self.pace_ratio_teco} outside [15.0, 132.0]")
        if self.progress_teco_stage not in PRG_TELEMETRY_COLLECTOR_STATES:
            prg_teco_pacing_issues.append(f"PRG-teco-02: invalid stage {self.progress_teco_stage}")
        return len(prg_teco_pacing_issues) == 0, prg_teco_pacing_issues


class ProgressTelemetryCollectorPacingVectorProcessor:
    """Performance Telemetry Collector processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 132
    PRG_PACING_VECTOR_FACTOR = 1.3

    def __init__(self):
        self._prg_teco_pacing_registry: Dict[str, ProgressTelemetryCollectorPacingVectorRecord] = {}
        self._prg_teco_pacing_audit: List[str] = []

    def upsert_pacing_vector_teco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressTelemetryCollectorPacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in telemetry_collector."""
        prg_teco_pacing_rec = ProgressTelemetryCollectorPacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_teco_stage=stage,
            pace_ratio_teco=float(value),
        )
        self._prg_teco_pacing_registry[rec_id] = prg_teco_pacing_rec
        self._prg_teco_pacing_audit.append(f"PRG:teco:PacingVector:{rec_id}={value:.2f}")
        return prg_teco_pacing_rec

    def audit_pacing_vector_drift(self, prg_teco_pacing_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PacingVector threshold drift and integrity digest."""
        prg_teco_pacing_breaches = [x for x in prg_teco_pacing_obs if x < 15.0 or x > 132.0]
        prg_teco_pacing_digest_src = f"PRG:teco:PacingVector:{len(prg_teco_pacing_obs)}:{len(prg_teco_pacing_breaches)}"
        prg_teco_pacing_digest = hashlib.sha256(prg_teco_pacing_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_teco_pacing_ratio = round(len(prg_teco_pacing_breaches) / float(len(prg_teco_pacing_obs)), 4) if prg_teco_pacing_obs else 0.0
        return {
            "entity": "PacingVector",
            "total": len(prg_teco_pacing_obs),
            "breaches": len(prg_teco_pacing_breaches),
            "breach_ratio": prg_teco_pacing_ratio,
            "digest": prg_teco_pacing_digest,
        }

    def filter_pacing_vector_above_teco(self, min_pace_ratio: float = 18.5) -> List[ProgressTelemetryCollectorPacingVectorRecord]:
        """Return PacingVector records in telemetry_collector where pace_ratio_teco >= threshold."""
        return [r for r in self._prg_teco_pacing_registry.values() if r.pace_ratio_teco >= min_pace_ratio]

    def export_pacing_vector_snapshot_teco(self) -> str:
        """Serialize PacingVector telemetry_collector registry state as JSON snapshot."""
        prg_teco_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_teco_stage,
                "pace_ratio": r.pace_ratio_teco,
                "score": r.compute_pacing_vector_score_teco(),
            }
            for r in self._prg_teco_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "telemetry_collector", "entity": "PacingVector", "rows": prg_teco_pacing_rows}, indent=2)

@dataclass
class ProgressTelemetryCollectorMilestoneTickRecord:
    """Performance Telemetry Collector record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_teco_stage: str = "ON_TRACK"
    remaining_hrs_teco: float = 3.6
    prg_teco_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "teco", "milestone_tick"])
    prg_teco_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_teco(self, weight: float = 1.47) -> float:
        """Evaluate teco weighted remaining_hrs score for MilestoneTick."""
        prg_teco_milest_raw = (self.remaining_hrs_teco * weight) + 2.6
        prg_teco_milest_clamped = max(1.0, min(161.0, prg_teco_milest_raw))
        return round(prg_teco_milest_clamped, 4)

    def validate_milestone_tick_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick telemetry_collector invariants and remaining_hrs bounds [1.0, 161.0]."""
        prg_teco_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_teco_milest_issues.append("PRG-teco-03: missing milestone_tick_id")
        if self.remaining_hrs_teco < 1.0 or self.remaining_hrs_teco > 161.0:
            prg_teco_milest_issues.append(f"PRG-teco-03: remaining_hrs={self.remaining_hrs_teco} outside [1.0, 161.0]")
        if self.progress_teco_stage not in PRG_TELEMETRY_COLLECTOR_STATES:
            prg_teco_milest_issues.append(f"PRG-teco-03: invalid stage {self.progress_teco_stage}")
        return len(prg_teco_milest_issues) == 0, prg_teco_milest_issues


class ProgressTelemetryCollectorMilestoneTickProcessor:
    """Performance Telemetry Collector processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 161
    PRG_MILESTONE_TICK_FACTOR = 1.47

    def __init__(self):
        self._prg_teco_milest_registry: Dict[str, ProgressTelemetryCollectorMilestoneTickRecord] = {}
        self._prg_teco_milest_audit: List[str] = []

    def upsert_milestone_tick_teco(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressTelemetryCollectorMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in telemetry_collector."""
        prg_teco_milest_rec = ProgressTelemetryCollectorMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_teco_stage=stage,
            remaining_hrs_teco=float(value),
        )
        self._prg_teco_milest_registry[rec_id] = prg_teco_milest_rec
        self._prg_teco_milest_audit.append(f"PRG:teco:MilestoneTick:{rec_id}={value:.2f}")
        return prg_teco_milest_rec

    def entropy_milestone_tick_buckets(self, prg_teco_milest_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for MilestoneTick."""
        if not prg_teco_milest_points:
            return {"entity": "MilestoneTick", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        prg_teco_milest_lo, prg_teco_milest_hi = min(prg_teco_milest_points), max(prg_teco_milest_points)
        prg_teco_milest_span = (prg_teco_milest_hi - prg_teco_milest_lo) or 1.0
        prg_teco_milest_hist = [0] * bins
        for prg_teco_milest_p in prg_teco_milest_points:
            prg_teco_milest_bi = min(bins - 1, int(((prg_teco_milest_p - prg_teco_milest_lo) / prg_teco_milest_span) * bins))
            prg_teco_milest_hist[prg_teco_milest_bi] += 1
        prg_teco_milest_tot = float(len(prg_teco_milest_points))
        prg_teco_milest_ent = -sum((c / prg_teco_milest_tot) * math.log2(c / prg_teco_milest_tot) for c in prg_teco_milest_hist if c > 0)
        return {
            "entity": "MilestoneTick",
            "bins": prg_teco_milest_hist,
            "entropy": round(prg_teco_milest_ent, 4),
        }

    def filter_milestone_tick_above_teco(self, min_remaining_hrs: float = 8.0) -> List[ProgressTelemetryCollectorMilestoneTickRecord]:
        """Return MilestoneTick records in telemetry_collector where remaining_hrs_teco >= threshold."""
        return [r for r in self._prg_teco_milest_registry.values() if r.remaining_hrs_teco >= min_remaining_hrs]

    def export_milestone_tick_snapshot_teco(self) -> str:
        """Serialize MilestoneTick telemetry_collector registry state as JSON snapshot."""
        prg_teco_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_teco_stage,
                "remaining_hrs": r.remaining_hrs_teco,
                "score": r.compute_milestone_tick_score_teco(),
            }
            for r in self._prg_teco_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "telemetry_collector", "entity": "MilestoneTick", "rows": prg_teco_milest_rows}, indent=2)

@dataclass
class ProgressTelemetryCollectorCompletionRollupRecord:
    """Performance Telemetry Collector record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_teco_stage: str = "FINISHED"
    consistency_teco: float = 12.3
    prg_teco_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "teco", "completion_rollup"])
    prg_teco_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_teco(self, weight: float = 1.64) -> float:
        """Evaluate teco weighted consistency score for CompletionRollup."""
        prg_teco_comple_raw = (self.consistency_teco * weight) + 0.3
        prg_teco_comple_clamped = max(12.0, min(190.0, prg_teco_comple_raw))
        return round(prg_teco_comple_clamped, 4)

    def validate_completion_rollup_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup telemetry_collector invariants and consistency bounds [12.0, 190.0]."""
        prg_teco_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_teco_comple_issues.append("PRG-teco-04: missing completion_rollup_id")
        if self.consistency_teco < 12.0 or self.consistency_teco > 190.0:
            prg_teco_comple_issues.append(f"PRG-teco-04: consistency={self.consistency_teco} outside [12.0, 190.0]")
        if self.progress_teco_stage not in PRG_TELEMETRY_COLLECTOR_STATES:
            prg_teco_comple_issues.append(f"PRG-teco-04: invalid stage {self.progress_teco_stage}")
        return len(prg_teco_comple_issues) == 0, prg_teco_comple_issues


class ProgressTelemetryCollectorCompletionRollupProcessor:
    """Performance Telemetry Collector processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 190
    PRG_COMPLETION_ROLLUP_FACTOR = 1.64

    def __init__(self):
        self._prg_teco_comple_registry: Dict[str, ProgressTelemetryCollectorCompletionRollupRecord] = {}
        self._prg_teco_comple_audit: List[str] = []

    def upsert_completion_rollup_teco(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressTelemetryCollectorCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in telemetry_collector."""
        prg_teco_comple_rec = ProgressTelemetryCollectorCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_teco_stage=stage,
            consistency_teco=float(value),
        )
        self._prg_teco_comple_registry[rec_id] = prg_teco_comple_rec
        self._prg_teco_comple_audit.append(f"PRG:teco:CompletionRollup:{rec_id}={value:.2f}")
        return prg_teco_comple_rec

    def evaluate_completion_rollup_cohort(self, prg_teco_comple_samples: List[float]) -> Dict[str, Any]:
        """Compute CompletionRollup cohort dispersion and z-score outlier count."""
        if not prg_teco_comple_samples:
            return {"entity": "CompletionRollup", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        prg_teco_comple_scaled = [round((v * self.PRG_COMPLETION_ROLLUP_FACTOR) + 0.3, 4) for v in prg_teco_comple_samples]
        prg_teco_comple_n = len(prg_teco_comple_scaled)
        prg_teco_comple_mean = sum(prg_teco_comple_scaled) / float(prg_teco_comple_n)
        prg_teco_comple_var = sum((x - prg_teco_comple_mean) ** 2 for x in prg_teco_comple_scaled) / float(prg_teco_comple_n)
        prg_teco_comple_std = math.sqrt(prg_teco_comple_var) or 1e-6
        prg_teco_comple_outliers = sum(1 for x in prg_teco_comple_scaled if abs(x - prg_teco_comple_mean) > 2.0 * prg_teco_comple_std)
        return {
            "entity": "CompletionRollup",
            "metric": "consistency",
            "count": prg_teco_comple_n,
            "mean": round(prg_teco_comple_mean, 4),
            "std_dev": round(prg_teco_comple_std, 4),
            "outliers": prg_teco_comple_outliers,
        }

    def filter_completion_rollup_above_teco(self, min_consistency: float = 22.5) -> List[ProgressTelemetryCollectorCompletionRollupRecord]:
        """Return CompletionRollup records in telemetry_collector where consistency_teco >= threshold."""
        return [r for r in self._prg_teco_comple_registry.values() if r.consistency_teco >= min_consistency]

    def export_completion_rollup_snapshot_teco(self) -> str:
        """Serialize CompletionRollup telemetry_collector registry state as JSON snapshot."""
        prg_teco_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_teco_stage,
                "consistency": r.consistency_teco,
                "score": r.compute_completion_rollup_score_teco(),
            }
            for r in self._prg_teco_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "telemetry_collector", "entity": "CompletionRollup", "rows": prg_teco_comple_rows}, indent=2)

@dataclass
class ProgressTelemetryCollectorStreakPulseRecord:
    """Performance Telemetry Collector record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_teco_stage: str = "NOT_STARTED"
    completion_pct_teco: float = 25.7
    prg_teco_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "teco", "streak_pulse"])
    prg_teco_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_teco(self, weight: float = 1.81) -> float:
        """Evaluate teco weighted completion_pct score for StreakPulse."""
        prg_teco_streak_raw = (self.completion_pct_teco * weight) + 2.7
        prg_teco_streak_clamped = max(23.0, min(69.0, prg_teco_streak_raw))
        return round(prg_teco_streak_clamped, 4)

    def validate_streak_pulse_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse telemetry_collector invariants and completion_pct bounds [23.0, 69.0]."""
        prg_teco_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_teco_streak_issues.append("PRG-teco-05: missing streak_pulse_id")
        if self.completion_pct_teco < 23.0 or self.completion_pct_teco > 69.0:
            prg_teco_streak_issues.append(f"PRG-teco-05: completion_pct={self.completion_pct_teco} outside [23.0, 69.0]")
        if self.progress_teco_stage not in PRG_TELEMETRY_COLLECTOR_STATES:
            prg_teco_streak_issues.append(f"PRG-teco-05: invalid stage {self.progress_teco_stage}")
        return len(prg_teco_streak_issues) == 0, prg_teco_streak_issues


class ProgressTelemetryCollectorStreakPulseProcessor:
    """Performance Telemetry Collector processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 69
    PRG_STREAK_PULSE_FACTOR = 1.81

    def __init__(self):
        self._prg_teco_streak_registry: Dict[str, ProgressTelemetryCollectorStreakPulseRecord] = {}
        self._prg_teco_streak_audit: List[str] = []

    def upsert_streak_pulse_teco(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressTelemetryCollectorStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in telemetry_collector."""
        prg_teco_streak_rec = ProgressTelemetryCollectorStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_teco_stage=stage,
            completion_pct_teco=float(value),
        )
        self._prg_teco_streak_registry[rec_id] = prg_teco_streak_rec
        self._prg_teco_streak_audit.append(f"PRG:teco:StreakPulse:{rec_id}={value:.2f}")
        return prg_teco_streak_rec

    def smooth_streak_pulse_series(self, prg_teco_streak_series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over StreakPulse completion_pct time series."""
        if not prg_teco_streak_series:
            return {"entity": "StreakPulse", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        prg_teco_streak_ema = prg_teco_streak_series[0] * self.PRG_STREAK_PULSE_FACTOR
        prg_teco_streak_prev = prg_teco_streak_ema
        for prg_teco_streak_pt in prg_teco_streak_series[1:]:
            prg_teco_streak_prev = prg_teco_streak_ema
            prg_teco_streak_adj = (prg_teco_streak_pt * self.PRG_STREAK_PULSE_FACTOR) + 2.7
            prg_teco_streak_ema = (alpha * prg_teco_streak_adj) + ((1.0 - alpha) * prg_teco_streak_ema)
        return {
            "entity": "StreakPulse",
            "metric": "completion_pct",
            "ema": round(prg_teco_streak_ema, 4),
            "slope": round(prg_teco_streak_ema - prg_teco_streak_prev, 4),
        }

    def filter_streak_pulse_above_teco(self, min_completion_pct: float = 37.0) -> List[ProgressTelemetryCollectorStreakPulseRecord]:
        """Return StreakPulse records in telemetry_collector where completion_pct_teco >= threshold."""
        return [r for r in self._prg_teco_streak_registry.values() if r.completion_pct_teco >= min_completion_pct]

    def export_streak_pulse_snapshot_teco(self) -> str:
        """Serialize StreakPulse telemetry_collector registry state as JSON snapshot."""
        prg_teco_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_teco_stage,
                "completion_pct": r.completion_pct_teco,
                "score": r.compute_streak_pulse_score_teco(),
            }
            for r in self._prg_teco_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "telemetry_collector", "entity": "StreakPulse", "rows": prg_teco_streak_rows}, indent=2)

@dataclass
class ProgressTelemetryCollectorGoalTargetRecord:
    """Performance Telemetry Collector record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_teco_stage: str = "ACTIVE"
    pace_ratio_teco: float = 9.4
    prg_teco_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "teco", "goal_target"])
    prg_teco_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_teco(self, weight: float = 1.13) -> float:
        """Evaluate teco weighted pace_ratio score for GoalTarget."""
        prg_teco_goal_t_raw = (self.pace_ratio_teco * weight) + 0.4
        prg_teco_goal_t_clamped = max(9.0, min(98.0, prg_teco_goal_t_raw))
        return round(prg_teco_goal_t_clamped, 4)

    def validate_goal_target_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget telemetry_collector invariants and pace_ratio bounds [9.0, 98.0]."""
        prg_teco_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_teco_goal_t_issues.append("PRG-teco-06: missing goal_target_id")
        if self.pace_ratio_teco < 9.0 or self.pace_ratio_teco > 98.0:
            prg_teco_goal_t_issues.append(f"PRG-teco-06: pace_ratio={self.pace_ratio_teco} outside [9.0, 98.0]")
        if self.progress_teco_stage not in PRG_TELEMETRY_COLLECTOR_STATES:
            prg_teco_goal_t_issues.append(f"PRG-teco-06: invalid stage {self.progress_teco_stage}")
        return len(prg_teco_goal_t_issues) == 0, prg_teco_goal_t_issues


class ProgressTelemetryCollectorGoalTargetProcessor:
    """Performance Telemetry Collector processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 98
    PRG_GOAL_TARGET_FACTOR = 1.13

    def __init__(self):
        self._prg_teco_goal_t_registry: Dict[str, ProgressTelemetryCollectorGoalTargetRecord] = {}
        self._prg_teco_goal_t_audit: List[str] = []

    def upsert_goal_target_teco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressTelemetryCollectorGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in telemetry_collector."""
        prg_teco_goal_t_rec = ProgressTelemetryCollectorGoalTargetRecord(
            goal_target_id=rec_id,
            progress_teco_stage=stage,
            pace_ratio_teco=float(value),
        )
        self._prg_teco_goal_t_registry[rec_id] = prg_teco_goal_t_rec
        self._prg_teco_goal_t_audit.append(f"PRG:teco:GoalTarget:{rec_id}={value:.2f}")
        return prg_teco_goal_t_rec

    def quantiles_goal_target_band(self, prg_teco_goal_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GoalTarget pace_ratio."""
        if not prg_teco_goal_t_values:
            return {"entity": "GoalTarget", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_teco_goal_t_sorted = sorted(round(v * self.PRG_GOAL_TARGET_FACTOR + 0.4, 4) for v in prg_teco_goal_t_values)
        prg_teco_goal_t_k = len(prg_teco_goal_t_sorted) - 1
        prg_teco_goal_t_p25 = prg_teco_goal_t_sorted[int(0.25 * prg_teco_goal_t_k)]
        prg_teco_goal_t_p50 = prg_teco_goal_t_sorted[int(0.50 * prg_teco_goal_t_k)]
        prg_teco_goal_t_p90 = prg_teco_goal_t_sorted[int(0.90 * prg_teco_goal_t_k)]
        return {
            "entity": "GoalTarget",
            "metric": "pace_ratio",
            "p25": prg_teco_goal_t_p25,
            "p50": prg_teco_goal_t_p50,
            "p90": prg_teco_goal_t_p90,
        }

    def filter_goal_target_above_teco(self, min_pace_ratio: float = 26.5) -> List[ProgressTelemetryCollectorGoalTargetRecord]:
        """Return GoalTarget records in telemetry_collector where pace_ratio_teco >= threshold."""
        return [r for r in self._prg_teco_goal_t_registry.values() if r.pace_ratio_teco >= min_pace_ratio]

    def export_goal_target_snapshot_teco(self) -> str:
        """Serialize GoalTarget telemetry_collector registry state as JSON snapshot."""
        prg_teco_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_teco_stage,
                "pace_ratio": r.pace_ratio_teco,
                "score": r.compute_goal_target_score_teco(),
            }
            for r in self._prg_teco_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "telemetry_collector", "entity": "GoalTarget", "rows": prg_teco_goal_t_rows}, indent=2)
