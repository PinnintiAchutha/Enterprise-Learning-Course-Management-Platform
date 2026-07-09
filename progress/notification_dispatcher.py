"""Enterprise LMS Progress: Alert & Notification Dispatcher.

Domain Code: PRG | Module: progress.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for LessonState, PacingVector, and MilestoneTick.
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

PRG_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
PRG_NOTIFICATION_DISPATCHER_SEED = 388
PRG_NOTIFICATION_DISPATCHER_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_NOTIFICATION_DISPATCHER_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressNotificationDispatcherDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.63
    pace_ratio: float = 2.4
    remaining_hrs: float = 38.0
    consistency: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_notification_dispatcher_388"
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

class ProgressNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Progress (PRG)."""

    def __init__(self, capacity: int = 488):
        self.capacity = capacity
        self._progress_notification_dispatcher_items: Dict[str, ProgressNotificationDispatcherDescriptor] = {}
        self._progress_notification_dispatcher_events: List[str] = []

    def register_lesson_state_prg(self, item: ProgressNotificationDispatcherDescriptor) -> ProgressNotificationDispatcherDescriptor:
        """Register LessonState descriptor inside Progress notification_dispatcher."""
        uid = item.progress_uid
        self._progress_notification_dispatcher_items[uid] = item
        self._progress_notification_dispatcher_events.append(f"PRG:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_pacing_vector_prg(self) -> Dict[str, Any]:
        """Summarize completion_pct and pace_ratio across registered PacingVector records."""
        items = list(self._progress_notification_dispatcher_items.values())
        if not items:
            return {"domain": "progress", "archetype": "notification_dispatcher", "count": 0, "completion_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "completion_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "pace_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "progress",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "completion_pct_avg": round(avg_m0, 4),
            "pace_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class ProgressNotificationDispatcherLessonStateRecord:
    """Alert & Notification Dispatcher record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_nodi_stage: str = "NOT_STARTED"
    completion_pct_nodi: float = 17.6
    prg_nodi_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "nodi", "lesson_state"])
    prg_nodi_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_nodi(self, weight: float = 1.48) -> float:
        """Evaluate nodi weighted completion_pct score for LessonState."""
        prg_nodi_lesson_raw = (self.completion_pct_nodi * weight) + 3.6
        prg_nodi_lesson_clamped = max(14.0, min(138.0, prg_nodi_lesson_raw))
        return round(prg_nodi_lesson_clamped, 4)

    def validate_lesson_state_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LessonState notification_dispatcher invariants and completion_pct bounds [14.0, 138.0]."""
        prg_nodi_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_nodi_lesson_issues.append("PRG-nodi-01: missing lesson_state_id")
        if self.completion_pct_nodi < 14.0 or self.completion_pct_nodi > 138.0:
            prg_nodi_lesson_issues.append(f"PRG-nodi-01: completion_pct={self.completion_pct_nodi} outside [14.0, 138.0]")
        if self.progress_nodi_stage not in PRG_NOTIFICATION_DISPATCHER_STATES:
            prg_nodi_lesson_issues.append(f"PRG-nodi-01: invalid stage {self.progress_nodi_stage}")
        return len(prg_nodi_lesson_issues) == 0, prg_nodi_lesson_issues


class ProgressNotificationDispatcherLessonStateProcessor:
    """Alert & Notification Dispatcher processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 138
    PRG_LESSON_STATE_FACTOR = 1.48

    def __init__(self):
        self._prg_nodi_lesson_registry: Dict[str, ProgressNotificationDispatcherLessonStateRecord] = {}
        self._prg_nodi_lesson_audit: List[str] = []

    def upsert_lesson_state_nodi(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressNotificationDispatcherLessonStateRecord:
        """Create or update LessonState record with completion_pct in notification_dispatcher."""
        prg_nodi_lesson_rec = ProgressNotificationDispatcherLessonStateRecord(
            lesson_state_id=rec_id,
            progress_nodi_stage=stage,
            completion_pct_nodi=float(value),
        )
        self._prg_nodi_lesson_registry[rec_id] = prg_nodi_lesson_rec
        self._prg_nodi_lesson_audit.append(f"PRG:nodi:LessonState:{rec_id}={value:.2f}")
        return prg_nodi_lesson_rec

    def quantiles_lesson_state_band(self, prg_nodi_lesson_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LessonState completion_pct."""
        if not prg_nodi_lesson_values:
            return {"entity": "LessonState", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_nodi_lesson_sorted = sorted(round(v * self.PRG_LESSON_STATE_FACTOR + 3.6, 4) for v in prg_nodi_lesson_values)
        prg_nodi_lesson_k = len(prg_nodi_lesson_sorted) - 1
        prg_nodi_lesson_p25 = prg_nodi_lesson_sorted[int(0.25 * prg_nodi_lesson_k)]
        prg_nodi_lesson_p50 = prg_nodi_lesson_sorted[int(0.50 * prg_nodi_lesson_k)]
        prg_nodi_lesson_p90 = prg_nodi_lesson_sorted[int(0.90 * prg_nodi_lesson_k)]
        return {
            "entity": "LessonState",
            "metric": "completion_pct",
            "p25": prg_nodi_lesson_p25,
            "p50": prg_nodi_lesson_p50,
            "p90": prg_nodi_lesson_p90,
        }

    def filter_lesson_state_above_nodi(self, min_completion_pct: float = 14.0) -> List[ProgressNotificationDispatcherLessonStateRecord]:
        """Return LessonState records in notification_dispatcher where completion_pct_nodi >= threshold."""
        return [r for r in self._prg_nodi_lesson_registry.values() if r.completion_pct_nodi >= min_completion_pct]

    def export_lesson_state_snapshot_nodi(self) -> str:
        """Serialize LessonState notification_dispatcher registry state as JSON snapshot."""
        prg_nodi_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_nodi_stage,
                "completion_pct": r.completion_pct_nodi,
                "score": r.compute_lesson_state_score_nodi(),
            }
            for r in self._prg_nodi_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "notification_dispatcher", "entity": "LessonState", "rows": prg_nodi_lesson_rows}, indent=2)

@dataclass
class ProgressNotificationDispatcherPacingVectorRecord:
    """Alert & Notification Dispatcher record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_nodi_stage: str = "ACTIVE"
    pace_ratio_nodi: float = 25.1
    prg_nodi_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "nodi", "pacing_vector"])
    prg_nodi_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_nodi(self, weight: float = 1.65) -> float:
        """Evaluate nodi weighted pace_ratio score for PacingVector."""
        prg_nodi_pacing_raw = (self.pace_ratio_nodi * weight) + 0.1
        prg_nodi_pacing_clamped = max(25.0, min(167.0, prg_nodi_pacing_raw))
        return round(prg_nodi_pacing_clamped, 4)

    def validate_pacing_vector_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector notification_dispatcher invariants and pace_ratio bounds [25.0, 167.0]."""
        prg_nodi_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_nodi_pacing_issues.append("PRG-nodi-02: missing pacing_vector_id")
        if self.pace_ratio_nodi < 25.0 or self.pace_ratio_nodi > 167.0:
            prg_nodi_pacing_issues.append(f"PRG-nodi-02: pace_ratio={self.pace_ratio_nodi} outside [25.0, 167.0]")
        if self.progress_nodi_stage not in PRG_NOTIFICATION_DISPATCHER_STATES:
            prg_nodi_pacing_issues.append(f"PRG-nodi-02: invalid stage {self.progress_nodi_stage}")
        return len(prg_nodi_pacing_issues) == 0, prg_nodi_pacing_issues


class ProgressNotificationDispatcherPacingVectorProcessor:
    """Alert & Notification Dispatcher processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 167
    PRG_PACING_VECTOR_FACTOR = 1.65

    def __init__(self):
        self._prg_nodi_pacing_registry: Dict[str, ProgressNotificationDispatcherPacingVectorRecord] = {}
        self._prg_nodi_pacing_audit: List[str] = []

    def upsert_pacing_vector_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressNotificationDispatcherPacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in notification_dispatcher."""
        prg_nodi_pacing_rec = ProgressNotificationDispatcherPacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_nodi_stage=stage,
            pace_ratio_nodi=float(value),
        )
        self._prg_nodi_pacing_registry[rec_id] = prg_nodi_pacing_rec
        self._prg_nodi_pacing_audit.append(f"PRG:nodi:PacingVector:{rec_id}={value:.2f}")
        return prg_nodi_pacing_rec

    def audit_pacing_vector_drift(self, prg_nodi_pacing_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PacingVector threshold drift and integrity digest."""
        prg_nodi_pacing_breaches = [x for x in prg_nodi_pacing_obs if x < 25.0 or x > 167.0]
        prg_nodi_pacing_digest_src = f"PRG:nodi:PacingVector:{len(prg_nodi_pacing_obs)}:{len(prg_nodi_pacing_breaches)}"
        prg_nodi_pacing_digest = hashlib.sha256(prg_nodi_pacing_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_nodi_pacing_ratio = round(len(prg_nodi_pacing_breaches) / float(len(prg_nodi_pacing_obs)), 4) if prg_nodi_pacing_obs else 0.0
        return {
            "entity": "PacingVector",
            "total": len(prg_nodi_pacing_obs),
            "breaches": len(prg_nodi_pacing_breaches),
            "breach_ratio": prg_nodi_pacing_ratio,
            "digest": prg_nodi_pacing_digest,
        }

    def filter_pacing_vector_above_nodi(self, min_pace_ratio: float = 28.5) -> List[ProgressNotificationDispatcherPacingVectorRecord]:
        """Return PacingVector records in notification_dispatcher where pace_ratio_nodi >= threshold."""
        return [r for r in self._prg_nodi_pacing_registry.values() if r.pace_ratio_nodi >= min_pace_ratio]

    def export_pacing_vector_snapshot_nodi(self) -> str:
        """Serialize PacingVector notification_dispatcher registry state as JSON snapshot."""
        prg_nodi_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_nodi_stage,
                "pace_ratio": r.pace_ratio_nodi,
                "score": r.compute_pacing_vector_score_nodi(),
            }
            for r in self._prg_nodi_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "notification_dispatcher", "entity": "PacingVector", "rows": prg_nodi_pacing_rows}, indent=2)

@dataclass
class ProgressNotificationDispatcherMilestoneTickRecord:
    """Alert & Notification Dispatcher record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_nodi_stage: str = "ON_TRACK"
    remaining_hrs_nodi: float = 12.3
    prg_nodi_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "nodi", "milestone_tick"])
    prg_nodi_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_nodi(self, weight: float = 1.82) -> float:
        """Evaluate nodi weighted remaining_hrs score for MilestoneTick."""
        prg_nodi_milest_raw = (self.remaining_hrs_nodi * weight) + 1.3
        prg_nodi_milest_clamped = max(11.0, min(196.0, prg_nodi_milest_raw))
        return round(prg_nodi_milest_clamped, 4)

    def validate_milestone_tick_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick notification_dispatcher invariants and remaining_hrs bounds [11.0, 196.0]."""
        prg_nodi_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_nodi_milest_issues.append("PRG-nodi-03: missing milestone_tick_id")
        if self.remaining_hrs_nodi < 11.0 or self.remaining_hrs_nodi > 196.0:
            prg_nodi_milest_issues.append(f"PRG-nodi-03: remaining_hrs={self.remaining_hrs_nodi} outside [11.0, 196.0]")
        if self.progress_nodi_stage not in PRG_NOTIFICATION_DISPATCHER_STATES:
            prg_nodi_milest_issues.append(f"PRG-nodi-03: invalid stage {self.progress_nodi_stage}")
        return len(prg_nodi_milest_issues) == 0, prg_nodi_milest_issues


class ProgressNotificationDispatcherMilestoneTickProcessor:
    """Alert & Notification Dispatcher processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 196
    PRG_MILESTONE_TICK_FACTOR = 1.82

    def __init__(self):
        self._prg_nodi_milest_registry: Dict[str, ProgressNotificationDispatcherMilestoneTickRecord] = {}
        self._prg_nodi_milest_audit: List[str] = []

    def upsert_milestone_tick_nodi(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressNotificationDispatcherMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in notification_dispatcher."""
        prg_nodi_milest_rec = ProgressNotificationDispatcherMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_nodi_stage=stage,
            remaining_hrs_nodi=float(value),
        )
        self._prg_nodi_milest_registry[rec_id] = prg_nodi_milest_rec
        self._prg_nodi_milest_audit.append(f"PRG:nodi:MilestoneTick:{rec_id}={value:.2f}")
        return prg_nodi_milest_rec

    def entropy_milestone_tick_buckets(self, prg_nodi_milest_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for MilestoneTick."""
        if not prg_nodi_milest_points:
            return {"entity": "MilestoneTick", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        prg_nodi_milest_lo, prg_nodi_milest_hi = min(prg_nodi_milest_points), max(prg_nodi_milest_points)
        prg_nodi_milest_span = (prg_nodi_milest_hi - prg_nodi_milest_lo) or 1.0
        prg_nodi_milest_hist = [0] * bins
        for prg_nodi_milest_p in prg_nodi_milest_points:
            prg_nodi_milest_bi = min(bins - 1, int(((prg_nodi_milest_p - prg_nodi_milest_lo) / prg_nodi_milest_span) * bins))
            prg_nodi_milest_hist[prg_nodi_milest_bi] += 1
        prg_nodi_milest_tot = float(len(prg_nodi_milest_points))
        prg_nodi_milest_ent = -sum((c / prg_nodi_milest_tot) * math.log2(c / prg_nodi_milest_tot) for c in prg_nodi_milest_hist if c > 0)
        return {
            "entity": "MilestoneTick",
            "bins": prg_nodi_milest_hist,
            "entropy": round(prg_nodi_milest_ent, 4),
        }

    def filter_milestone_tick_above_nodi(self, min_remaining_hrs: float = 18.0) -> List[ProgressNotificationDispatcherMilestoneTickRecord]:
        """Return MilestoneTick records in notification_dispatcher where remaining_hrs_nodi >= threshold."""
        return [r for r in self._prg_nodi_milest_registry.values() if r.remaining_hrs_nodi >= min_remaining_hrs]

    def export_milestone_tick_snapshot_nodi(self) -> str:
        """Serialize MilestoneTick notification_dispatcher registry state as JSON snapshot."""
        prg_nodi_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_nodi_stage,
                "remaining_hrs": r.remaining_hrs_nodi,
                "score": r.compute_milestone_tick_score_nodi(),
            }
            for r in self._prg_nodi_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "notification_dispatcher", "entity": "MilestoneTick", "rows": prg_nodi_milest_rows}, indent=2)

@dataclass
class ProgressNotificationDispatcherCompletionRollupRecord:
    """Alert & Notification Dispatcher record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_nodi_stage: str = "FINISHED"
    consistency_nodi: float = 24.5
    prg_nodi_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "nodi", "completion_rollup"])
    prg_nodi_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_nodi(self, weight: float = 1.14) -> float:
        """Evaluate nodi weighted consistency score for CompletionRollup."""
        prg_nodi_comple_raw = (self.consistency_nodi * weight) + 2.5
        prg_nodi_comple_clamped = max(22.0, min(75.0, prg_nodi_comple_raw))
        return round(prg_nodi_comple_clamped, 4)

    def validate_completion_rollup_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup notification_dispatcher invariants and consistency bounds [22.0, 75.0]."""
        prg_nodi_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_nodi_comple_issues.append("PRG-nodi-04: missing completion_rollup_id")
        if self.consistency_nodi < 22.0 or self.consistency_nodi > 75.0:
            prg_nodi_comple_issues.append(f"PRG-nodi-04: consistency={self.consistency_nodi} outside [22.0, 75.0]")
        if self.progress_nodi_stage not in PRG_NOTIFICATION_DISPATCHER_STATES:
            prg_nodi_comple_issues.append(f"PRG-nodi-04: invalid stage {self.progress_nodi_stage}")
        return len(prg_nodi_comple_issues) == 0, prg_nodi_comple_issues


class ProgressNotificationDispatcherCompletionRollupProcessor:
    """Alert & Notification Dispatcher processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 75
    PRG_COMPLETION_ROLLUP_FACTOR = 1.14

    def __init__(self):
        self._prg_nodi_comple_registry: Dict[str, ProgressNotificationDispatcherCompletionRollupRecord] = {}
        self._prg_nodi_comple_audit: List[str] = []

    def upsert_completion_rollup_nodi(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressNotificationDispatcherCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in notification_dispatcher."""
        prg_nodi_comple_rec = ProgressNotificationDispatcherCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_nodi_stage=stage,
            consistency_nodi=float(value),
        )
        self._prg_nodi_comple_registry[rec_id] = prg_nodi_comple_rec
        self._prg_nodi_comple_audit.append(f"PRG:nodi:CompletionRollup:{rec_id}={value:.2f}")
        return prg_nodi_comple_rec

    def evaluate_completion_rollup_cohort(self, prg_nodi_comple_samples: List[float]) -> Dict[str, Any]:
        """Compute CompletionRollup cohort dispersion and z-score outlier count."""
        if not prg_nodi_comple_samples:
            return {"entity": "CompletionRollup", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        prg_nodi_comple_scaled = [round((v * self.PRG_COMPLETION_ROLLUP_FACTOR) + 2.5, 4) for v in prg_nodi_comple_samples]
        prg_nodi_comple_n = len(prg_nodi_comple_scaled)
        prg_nodi_comple_mean = sum(prg_nodi_comple_scaled) / float(prg_nodi_comple_n)
        prg_nodi_comple_var = sum((x - prg_nodi_comple_mean) ** 2 for x in prg_nodi_comple_scaled) / float(prg_nodi_comple_n)
        prg_nodi_comple_std = math.sqrt(prg_nodi_comple_var) or 1e-6
        prg_nodi_comple_outliers = sum(1 for x in prg_nodi_comple_scaled if abs(x - prg_nodi_comple_mean) > 2.0 * prg_nodi_comple_std)
        return {
            "entity": "CompletionRollup",
            "metric": "consistency",
            "count": prg_nodi_comple_n,
            "mean": round(prg_nodi_comple_mean, 4),
            "std_dev": round(prg_nodi_comple_std, 4),
            "outliers": prg_nodi_comple_outliers,
        }

    def filter_completion_rollup_above_nodi(self, min_consistency: float = 32.5) -> List[ProgressNotificationDispatcherCompletionRollupRecord]:
        """Return CompletionRollup records in notification_dispatcher where consistency_nodi >= threshold."""
        return [r for r in self._prg_nodi_comple_registry.values() if r.consistency_nodi >= min_consistency]

    def export_completion_rollup_snapshot_nodi(self) -> str:
        """Serialize CompletionRollup notification_dispatcher registry state as JSON snapshot."""
        prg_nodi_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_nodi_stage,
                "consistency": r.consistency_nodi,
                "score": r.compute_completion_rollup_score_nodi(),
            }
            for r in self._prg_nodi_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "notification_dispatcher", "entity": "CompletionRollup", "rows": prg_nodi_comple_rows}, indent=2)

@dataclass
class ProgressNotificationDispatcherStreakPulseRecord:
    """Alert & Notification Dispatcher record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_nodi_stage: str = "NOT_STARTED"
    completion_pct_nodi: float = 11.7
    prg_nodi_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "nodi", "streak_pulse"])
    prg_nodi_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_nodi(self, weight: float = 1.31) -> float:
        """Evaluate nodi weighted completion_pct score for StreakPulse."""
        prg_nodi_streak_raw = (self.completion_pct_nodi * weight) + 3.7
        prg_nodi_streak_clamped = max(8.0, min(104.0, prg_nodi_streak_raw))
        return round(prg_nodi_streak_clamped, 4)

    def validate_streak_pulse_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse notification_dispatcher invariants and completion_pct bounds [8.0, 104.0]."""
        prg_nodi_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_nodi_streak_issues.append("PRG-nodi-05: missing streak_pulse_id")
        if self.completion_pct_nodi < 8.0 or self.completion_pct_nodi > 104.0:
            prg_nodi_streak_issues.append(f"PRG-nodi-05: completion_pct={self.completion_pct_nodi} outside [8.0, 104.0]")
        if self.progress_nodi_stage not in PRG_NOTIFICATION_DISPATCHER_STATES:
            prg_nodi_streak_issues.append(f"PRG-nodi-05: invalid stage {self.progress_nodi_stage}")
        return len(prg_nodi_streak_issues) == 0, prg_nodi_streak_issues


class ProgressNotificationDispatcherStreakPulseProcessor:
    """Alert & Notification Dispatcher processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 104
    PRG_STREAK_PULSE_FACTOR = 1.31

    def __init__(self):
        self._prg_nodi_streak_registry: Dict[str, ProgressNotificationDispatcherStreakPulseRecord] = {}
        self._prg_nodi_streak_audit: List[str] = []

    def upsert_streak_pulse_nodi(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressNotificationDispatcherStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in notification_dispatcher."""
        prg_nodi_streak_rec = ProgressNotificationDispatcherStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_nodi_stage=stage,
            completion_pct_nodi=float(value),
        )
        self._prg_nodi_streak_registry[rec_id] = prg_nodi_streak_rec
        self._prg_nodi_streak_audit.append(f"PRG:nodi:StreakPulse:{rec_id}={value:.2f}")
        return prg_nodi_streak_rec

    def smooth_streak_pulse_series(self, prg_nodi_streak_series: List[float], alpha: float = 0.47) -> Dict[str, Any]:
        """Apply exponential smoothing over StreakPulse completion_pct time series."""
        if not prg_nodi_streak_series:
            return {"entity": "StreakPulse", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        prg_nodi_streak_ema = prg_nodi_streak_series[0] * self.PRG_STREAK_PULSE_FACTOR
        prg_nodi_streak_prev = prg_nodi_streak_ema
        for prg_nodi_streak_pt in prg_nodi_streak_series[1:]:
            prg_nodi_streak_prev = prg_nodi_streak_ema
            prg_nodi_streak_adj = (prg_nodi_streak_pt * self.PRG_STREAK_PULSE_FACTOR) + 3.7
            prg_nodi_streak_ema = (alpha * prg_nodi_streak_adj) + ((1.0 - alpha) * prg_nodi_streak_ema)
        return {
            "entity": "StreakPulse",
            "metric": "completion_pct",
            "ema": round(prg_nodi_streak_ema, 4),
            "slope": round(prg_nodi_streak_ema - prg_nodi_streak_prev, 4),
        }

    def filter_streak_pulse_above_nodi(self, min_completion_pct: float = 22.0) -> List[ProgressNotificationDispatcherStreakPulseRecord]:
        """Return StreakPulse records in notification_dispatcher where completion_pct_nodi >= threshold."""
        return [r for r in self._prg_nodi_streak_registry.values() if r.completion_pct_nodi >= min_completion_pct]

    def export_streak_pulse_snapshot_nodi(self) -> str:
        """Serialize StreakPulse notification_dispatcher registry state as JSON snapshot."""
        prg_nodi_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_nodi_stage,
                "completion_pct": r.completion_pct_nodi,
                "score": r.compute_streak_pulse_score_nodi(),
            }
            for r in self._prg_nodi_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "notification_dispatcher", "entity": "StreakPulse", "rows": prg_nodi_streak_rows}, indent=2)

@dataclass
class ProgressNotificationDispatcherGoalTargetRecord:
    """Alert & Notification Dispatcher record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_nodi_stage: str = "ACTIVE"
    pace_ratio_nodi: float = 19.2
    prg_nodi_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "nodi", "goal_target"])
    prg_nodi_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_nodi(self, weight: float = 1.48) -> float:
        """Evaluate nodi weighted pace_ratio score for GoalTarget."""
        prg_nodi_goal_t_raw = (self.pace_ratio_nodi * weight) + 0.2
        prg_nodi_goal_t_clamped = max(19.0, min(133.0, prg_nodi_goal_t_raw))
        return round(prg_nodi_goal_t_clamped, 4)

    def validate_goal_target_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget notification_dispatcher invariants and pace_ratio bounds [19.0, 133.0]."""
        prg_nodi_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_nodi_goal_t_issues.append("PRG-nodi-06: missing goal_target_id")
        if self.pace_ratio_nodi < 19.0 or self.pace_ratio_nodi > 133.0:
            prg_nodi_goal_t_issues.append(f"PRG-nodi-06: pace_ratio={self.pace_ratio_nodi} outside [19.0, 133.0]")
        if self.progress_nodi_stage not in PRG_NOTIFICATION_DISPATCHER_STATES:
            prg_nodi_goal_t_issues.append(f"PRG-nodi-06: invalid stage {self.progress_nodi_stage}")
        return len(prg_nodi_goal_t_issues) == 0, prg_nodi_goal_t_issues


class ProgressNotificationDispatcherGoalTargetProcessor:
    """Alert & Notification Dispatcher processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 133
    PRG_GOAL_TARGET_FACTOR = 1.48

    def __init__(self):
        self._prg_nodi_goal_t_registry: Dict[str, ProgressNotificationDispatcherGoalTargetRecord] = {}
        self._prg_nodi_goal_t_audit: List[str] = []

    def upsert_goal_target_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressNotificationDispatcherGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in notification_dispatcher."""
        prg_nodi_goal_t_rec = ProgressNotificationDispatcherGoalTargetRecord(
            goal_target_id=rec_id,
            progress_nodi_stage=stage,
            pace_ratio_nodi=float(value),
        )
        self._prg_nodi_goal_t_registry[rec_id] = prg_nodi_goal_t_rec
        self._prg_nodi_goal_t_audit.append(f"PRG:nodi:GoalTarget:{rec_id}={value:.2f}")
        return prg_nodi_goal_t_rec

    def quantiles_goal_target_band(self, prg_nodi_goal_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GoalTarget pace_ratio."""
        if not prg_nodi_goal_t_values:
            return {"entity": "GoalTarget", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_nodi_goal_t_sorted = sorted(round(v * self.PRG_GOAL_TARGET_FACTOR + 0.2, 4) for v in prg_nodi_goal_t_values)
        prg_nodi_goal_t_k = len(prg_nodi_goal_t_sorted) - 1
        prg_nodi_goal_t_p25 = prg_nodi_goal_t_sorted[int(0.25 * prg_nodi_goal_t_k)]
        prg_nodi_goal_t_p50 = prg_nodi_goal_t_sorted[int(0.50 * prg_nodi_goal_t_k)]
        prg_nodi_goal_t_p90 = prg_nodi_goal_t_sorted[int(0.90 * prg_nodi_goal_t_k)]
        return {
            "entity": "GoalTarget",
            "metric": "pace_ratio",
            "p25": prg_nodi_goal_t_p25,
            "p50": prg_nodi_goal_t_p50,
            "p90": prg_nodi_goal_t_p90,
        }

    def filter_goal_target_above_nodi(self, min_pace_ratio: float = 36.5) -> List[ProgressNotificationDispatcherGoalTargetRecord]:
        """Return GoalTarget records in notification_dispatcher where pace_ratio_nodi >= threshold."""
        return [r for r in self._prg_nodi_goal_t_registry.values() if r.pace_ratio_nodi >= min_pace_ratio]

    def export_goal_target_snapshot_nodi(self) -> str:
        """Serialize GoalTarget notification_dispatcher registry state as JSON snapshot."""
        prg_nodi_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_nodi_stage,
                "pace_ratio": r.pace_ratio_nodi,
                "score": r.compute_goal_target_score_nodi(),
            }
            for r in self._prg_nodi_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "notification_dispatcher", "entity": "GoalTarget", "rows": prg_nodi_goal_t_rows}, indent=2)
