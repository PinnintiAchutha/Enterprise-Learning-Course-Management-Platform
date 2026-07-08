"""Enterprise LMS Progress: Domain Event Bus Subscriber.

Domain Code: PRG | Module: progress.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for LessonState, PacingVector, and MilestoneTick.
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

PRG_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
PRG_EVENT_BUS_SUBSCRIBER_SEED = 290
PRG_EVENT_BUS_SUBSCRIBER_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_EVENT_BUS_SUBSCRIBER_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressEventBusSubscriberDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.65
    pace_ratio: float = 2.0
    remaining_hrs: float = 30.0
    consistency: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_event_bus_subscriber_290"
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

class ProgressEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Progress (PRG)."""

    def __init__(self, capacity: int = 390):
        self.capacity = capacity
        self._progress_event_bus_subscriber_items: Dict[str, ProgressEventBusSubscriberDescriptor] = {}
        self._progress_event_bus_subscriber_events: List[str] = []

    def register_lesson_state_prg(self, item: ProgressEventBusSubscriberDescriptor) -> ProgressEventBusSubscriberDescriptor:
        """Register LessonState descriptor inside Progress event_bus_subscriber."""
        uid = item.progress_uid
        self._progress_event_bus_subscriber_items[uid] = item
        self._progress_event_bus_subscriber_events.append(f"PRG:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_pacing_vector_prg(self) -> Dict[str, Any]:
        """Summarize completion_pct and pace_ratio across registered PacingVector records."""
        items = list(self._progress_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "progress", "archetype": "event_bus_subscriber", "count": 0, "completion_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "completion_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "pace_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "progress",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "completion_pct_avg": round(avg_m0, 4),
            "pace_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class ProgressEventBusSubscriberLessonStateRecord:
    """Domain Event Bus Subscriber record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_evbusu_stage: str = "NOT_STARTED"
    completion_pct_evbusu: float = 18.4
    prg_evbusu_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "evbusu", "lesson_state"])
    prg_evbusu_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_evbusu(self, weight: float = 1.35) -> float:
        """Evaluate evbusu weighted completion_pct score for LessonState."""
        prg_evbusu_lesson_raw = (self.completion_pct_evbusu * weight) + 2.4
        prg_evbusu_lesson_clamped = max(16.0, min(190.0, prg_evbusu_lesson_raw))
        return round(prg_evbusu_lesson_clamped, 4)

    def validate_lesson_state_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LessonState event_bus_subscriber invariants and completion_pct bounds [16.0, 190.0]."""
        prg_evbusu_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_evbusu_lesson_issues.append("PRG-evbusu-01: missing lesson_state_id")
        if self.completion_pct_evbusu < 16.0 or self.completion_pct_evbusu > 190.0:
            prg_evbusu_lesson_issues.append(f"PRG-evbusu-01: completion_pct={self.completion_pct_evbusu} outside [16.0, 190.0]")
        if self.progress_evbusu_stage not in PRG_EVENT_BUS_SUBSCRIBER_STATES:
            prg_evbusu_lesson_issues.append(f"PRG-evbusu-01: invalid stage {self.progress_evbusu_stage}")
        return len(prg_evbusu_lesson_issues) == 0, prg_evbusu_lesson_issues


class ProgressEventBusSubscriberLessonStateProcessor:
    """Domain Event Bus Subscriber processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 190
    PRG_LESSON_STATE_FACTOR = 1.35

    def __init__(self):
        self._prg_evbusu_lesson_registry: Dict[str, ProgressEventBusSubscriberLessonStateRecord] = {}
        self._prg_evbusu_lesson_audit: List[str] = []

    def upsert_lesson_state_evbusu(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressEventBusSubscriberLessonStateRecord:
        """Create or update LessonState record with completion_pct in event_bus_subscriber."""
        prg_evbusu_lesson_rec = ProgressEventBusSubscriberLessonStateRecord(
            lesson_state_id=rec_id,
            progress_evbusu_stage=stage,
            completion_pct_evbusu=float(value),
        )
        self._prg_evbusu_lesson_registry[rec_id] = prg_evbusu_lesson_rec
        self._prg_evbusu_lesson_audit.append(f"PRG:evbusu:LessonState:{rec_id}={value:.2f}")
        return prg_evbusu_lesson_rec

    def audit_lesson_state_drift(self, prg_evbusu_lesson_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LessonState threshold drift and integrity digest."""
        prg_evbusu_lesson_breaches = [x for x in prg_evbusu_lesson_obs if x < 16.0 or x > 190.0]
        prg_evbusu_lesson_digest_src = f"PRG:evbusu:LessonState:{len(prg_evbusu_lesson_obs)}:{len(prg_evbusu_lesson_breaches)}"
        prg_evbusu_lesson_digest = hashlib.sha256(prg_evbusu_lesson_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_evbusu_lesson_ratio = round(len(prg_evbusu_lesson_breaches) / float(len(prg_evbusu_lesson_obs)), 4) if prg_evbusu_lesson_obs else 0.0
        return {
            "entity": "LessonState",
            "total": len(prg_evbusu_lesson_obs),
            "breaches": len(prg_evbusu_lesson_breaches),
            "breach_ratio": prg_evbusu_lesson_ratio,
            "digest": prg_evbusu_lesson_digest,
        }

    def filter_lesson_state_above_evbusu(self, min_completion_pct: float = 16.0) -> List[ProgressEventBusSubscriberLessonStateRecord]:
        """Return LessonState records in event_bus_subscriber where completion_pct_evbusu >= threshold."""
        return [r for r in self._prg_evbusu_lesson_registry.values() if r.completion_pct_evbusu >= min_completion_pct]

    def export_lesson_state_snapshot_evbusu(self) -> str:
        """Serialize LessonState event_bus_subscriber registry state as JSON snapshot."""
        prg_evbusu_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_evbusu_stage,
                "completion_pct": r.completion_pct_evbusu,
                "score": r.compute_lesson_state_score_evbusu(),
            }
            for r in self._prg_evbusu_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "event_bus_subscriber", "entity": "LessonState", "rows": prg_evbusu_lesson_rows}, indent=2)

@dataclass
class ProgressEventBusSubscriberPacingVectorRecord:
    """Domain Event Bus Subscriber record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_evbusu_stage: str = "ACTIVE"
    pace_ratio_evbusu: float = 5.2
    prg_evbusu_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "evbusu", "pacing_vector"])
    prg_evbusu_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_evbusu(self, weight: float = 1.52) -> float:
        """Evaluate evbusu weighted pace_ratio score for PacingVector."""
        prg_evbusu_pacing_raw = (self.pace_ratio_evbusu * weight) + 3.2
        prg_evbusu_pacing_clamped = max(2.0, min(69.0, prg_evbusu_pacing_raw))
        return round(prg_evbusu_pacing_clamped, 4)

    def validate_pacing_vector_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector event_bus_subscriber invariants and pace_ratio bounds [2.0, 69.0]."""
        prg_evbusu_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_evbusu_pacing_issues.append("PRG-evbusu-02: missing pacing_vector_id")
        if self.pace_ratio_evbusu < 2.0 or self.pace_ratio_evbusu > 69.0:
            prg_evbusu_pacing_issues.append(f"PRG-evbusu-02: pace_ratio={self.pace_ratio_evbusu} outside [2.0, 69.0]")
        if self.progress_evbusu_stage not in PRG_EVENT_BUS_SUBSCRIBER_STATES:
            prg_evbusu_pacing_issues.append(f"PRG-evbusu-02: invalid stage {self.progress_evbusu_stage}")
        return len(prg_evbusu_pacing_issues) == 0, prg_evbusu_pacing_issues


class ProgressEventBusSubscriberPacingVectorProcessor:
    """Domain Event Bus Subscriber processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 69
    PRG_PACING_VECTOR_FACTOR = 1.52

    def __init__(self):
        self._prg_evbusu_pacing_registry: Dict[str, ProgressEventBusSubscriberPacingVectorRecord] = {}
        self._prg_evbusu_pacing_audit: List[str] = []

    def upsert_pacing_vector_evbusu(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressEventBusSubscriberPacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in event_bus_subscriber."""
        prg_evbusu_pacing_rec = ProgressEventBusSubscriberPacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_evbusu_stage=stage,
            pace_ratio_evbusu=float(value),
        )
        self._prg_evbusu_pacing_registry[rec_id] = prg_evbusu_pacing_rec
        self._prg_evbusu_pacing_audit.append(f"PRG:evbusu:PacingVector:{rec_id}={value:.2f}")
        return prg_evbusu_pacing_rec

    def entropy_pacing_vector_buckets(self, prg_evbusu_pacing_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PacingVector."""
        if not prg_evbusu_pacing_points:
            return {"entity": "PacingVector", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        prg_evbusu_pacing_lo, prg_evbusu_pacing_hi = min(prg_evbusu_pacing_points), max(prg_evbusu_pacing_points)
        prg_evbusu_pacing_span = (prg_evbusu_pacing_hi - prg_evbusu_pacing_lo) or 1.0
        prg_evbusu_pacing_hist = [0] * bins
        for prg_evbusu_pacing_p in prg_evbusu_pacing_points:
            prg_evbusu_pacing_bi = min(bins - 1, int(((prg_evbusu_pacing_p - prg_evbusu_pacing_lo) / prg_evbusu_pacing_span) * bins))
            prg_evbusu_pacing_hist[prg_evbusu_pacing_bi] += 1
        prg_evbusu_pacing_tot = float(len(prg_evbusu_pacing_points))
        prg_evbusu_pacing_ent = -sum((c / prg_evbusu_pacing_tot) * math.log2(c / prg_evbusu_pacing_tot) for c in prg_evbusu_pacing_hist if c > 0)
        return {
            "entity": "PacingVector",
            "bins": prg_evbusu_pacing_hist,
            "entropy": round(prg_evbusu_pacing_ent, 4),
        }

    def filter_pacing_vector_above_evbusu(self, min_pace_ratio: float = 5.5) -> List[ProgressEventBusSubscriberPacingVectorRecord]:
        """Return PacingVector records in event_bus_subscriber where pace_ratio_evbusu >= threshold."""
        return [r for r in self._prg_evbusu_pacing_registry.values() if r.pace_ratio_evbusu >= min_pace_ratio]

    def export_pacing_vector_snapshot_evbusu(self) -> str:
        """Serialize PacingVector event_bus_subscriber registry state as JSON snapshot."""
        prg_evbusu_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_evbusu_stage,
                "pace_ratio": r.pace_ratio_evbusu,
                "score": r.compute_pacing_vector_score_evbusu(),
            }
            for r in self._prg_evbusu_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "event_bus_subscriber", "entity": "PacingVector", "rows": prg_evbusu_pacing_rows}, indent=2)

@dataclass
class ProgressEventBusSubscriberMilestoneTickRecord:
    """Domain Event Bus Subscriber record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_evbusu_stage: str = "ON_TRACK"
    remaining_hrs_evbusu: float = 17.0
    prg_evbusu_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "evbusu", "milestone_tick"])
    prg_evbusu_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_evbusu(self, weight: float = 1.69) -> float:
        """Evaluate evbusu weighted remaining_hrs score for MilestoneTick."""
        prg_evbusu_milest_raw = (self.remaining_hrs_evbusu * weight) + 4.0
        prg_evbusu_milest_clamped = max(13.0, min(98.0, prg_evbusu_milest_raw))
        return round(prg_evbusu_milest_clamped, 4)

    def validate_milestone_tick_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick event_bus_subscriber invariants and remaining_hrs bounds [13.0, 98.0]."""
        prg_evbusu_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_evbusu_milest_issues.append("PRG-evbusu-03: missing milestone_tick_id")
        if self.remaining_hrs_evbusu < 13.0 or self.remaining_hrs_evbusu > 98.0:
            prg_evbusu_milest_issues.append(f"PRG-evbusu-03: remaining_hrs={self.remaining_hrs_evbusu} outside [13.0, 98.0]")
        if self.progress_evbusu_stage not in PRG_EVENT_BUS_SUBSCRIBER_STATES:
            prg_evbusu_milest_issues.append(f"PRG-evbusu-03: invalid stage {self.progress_evbusu_stage}")
        return len(prg_evbusu_milest_issues) == 0, prg_evbusu_milest_issues


class ProgressEventBusSubscriberMilestoneTickProcessor:
    """Domain Event Bus Subscriber processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 98
    PRG_MILESTONE_TICK_FACTOR = 1.69

    def __init__(self):
        self._prg_evbusu_milest_registry: Dict[str, ProgressEventBusSubscriberMilestoneTickRecord] = {}
        self._prg_evbusu_milest_audit: List[str] = []

    def upsert_milestone_tick_evbusu(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressEventBusSubscriberMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in event_bus_subscriber."""
        prg_evbusu_milest_rec = ProgressEventBusSubscriberMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_evbusu_stage=stage,
            remaining_hrs_evbusu=float(value),
        )
        self._prg_evbusu_milest_registry[rec_id] = prg_evbusu_milest_rec
        self._prg_evbusu_milest_audit.append(f"PRG:evbusu:MilestoneTick:{rec_id}={value:.2f}")
        return prg_evbusu_milest_rec

    def evaluate_milestone_tick_cohort(self, prg_evbusu_milest_samples: List[float]) -> Dict[str, Any]:
        """Compute MilestoneTick cohort dispersion and z-score outlier count."""
        if not prg_evbusu_milest_samples:
            return {"entity": "MilestoneTick", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        prg_evbusu_milest_scaled = [round((v * self.PRG_MILESTONE_TICK_FACTOR) + 4.0, 4) for v in prg_evbusu_milest_samples]
        prg_evbusu_milest_n = len(prg_evbusu_milest_scaled)
        prg_evbusu_milest_mean = sum(prg_evbusu_milest_scaled) / float(prg_evbusu_milest_n)
        prg_evbusu_milest_var = sum((x - prg_evbusu_milest_mean) ** 2 for x in prg_evbusu_milest_scaled) / float(prg_evbusu_milest_n)
        prg_evbusu_milest_std = math.sqrt(prg_evbusu_milest_var) or 1e-6
        prg_evbusu_milest_outliers = sum(1 for x in prg_evbusu_milest_scaled if abs(x - prg_evbusu_milest_mean) > 2.0 * prg_evbusu_milest_std)
        return {
            "entity": "MilestoneTick",
            "metric": "remaining_hrs",
            "count": prg_evbusu_milest_n,
            "mean": round(prg_evbusu_milest_mean, 4),
            "std_dev": round(prg_evbusu_milest_std, 4),
            "outliers": prg_evbusu_milest_outliers,
        }

    def filter_milestone_tick_above_evbusu(self, min_remaining_hrs: float = 20.0) -> List[ProgressEventBusSubscriberMilestoneTickRecord]:
        """Return MilestoneTick records in event_bus_subscriber where remaining_hrs_evbusu >= threshold."""
        return [r for r in self._prg_evbusu_milest_registry.values() if r.remaining_hrs_evbusu >= min_remaining_hrs]

    def export_milestone_tick_snapshot_evbusu(self) -> str:
        """Serialize MilestoneTick event_bus_subscriber registry state as JSON snapshot."""
        prg_evbusu_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_evbusu_stage,
                "remaining_hrs": r.remaining_hrs_evbusu,
                "score": r.compute_milestone_tick_score_evbusu(),
            }
            for r in self._prg_evbusu_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "event_bus_subscriber", "entity": "MilestoneTick", "rows": prg_evbusu_milest_rows}, indent=2)

@dataclass
class ProgressEventBusSubscriberCompletionRollupRecord:
    """Domain Event Bus Subscriber record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_evbusu_stage: str = "FINISHED"
    consistency_evbusu: float = 24.1
    prg_evbusu_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "evbusu", "completion_rollup"])
    prg_evbusu_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_evbusu(self, weight: float = 1.01) -> float:
        """Evaluate evbusu weighted consistency score for CompletionRollup."""
        prg_evbusu_comple_raw = (self.consistency_evbusu * weight) + 0.1
        prg_evbusu_comple_clamped = max(24.0, min(127.0, prg_evbusu_comple_raw))
        return round(prg_evbusu_comple_clamped, 4)

    def validate_completion_rollup_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup event_bus_subscriber invariants and consistency bounds [24.0, 127.0]."""
        prg_evbusu_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_evbusu_comple_issues.append("PRG-evbusu-04: missing completion_rollup_id")
        if self.consistency_evbusu < 24.0 or self.consistency_evbusu > 127.0:
            prg_evbusu_comple_issues.append(f"PRG-evbusu-04: consistency={self.consistency_evbusu} outside [24.0, 127.0]")
        if self.progress_evbusu_stage not in PRG_EVENT_BUS_SUBSCRIBER_STATES:
            prg_evbusu_comple_issues.append(f"PRG-evbusu-04: invalid stage {self.progress_evbusu_stage}")
        return len(prg_evbusu_comple_issues) == 0, prg_evbusu_comple_issues


class ProgressEventBusSubscriberCompletionRollupProcessor:
    """Domain Event Bus Subscriber processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 127
    PRG_COMPLETION_ROLLUP_FACTOR = 1.01

    def __init__(self):
        self._prg_evbusu_comple_registry: Dict[str, ProgressEventBusSubscriberCompletionRollupRecord] = {}
        self._prg_evbusu_comple_audit: List[str] = []

    def upsert_completion_rollup_evbusu(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressEventBusSubscriberCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in event_bus_subscriber."""
        prg_evbusu_comple_rec = ProgressEventBusSubscriberCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_evbusu_stage=stage,
            consistency_evbusu=float(value),
        )
        self._prg_evbusu_comple_registry[rec_id] = prg_evbusu_comple_rec
        self._prg_evbusu_comple_audit.append(f"PRG:evbusu:CompletionRollup:{rec_id}={value:.2f}")
        return prg_evbusu_comple_rec

    def smooth_completion_rollup_series(self, prg_evbusu_comple_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over CompletionRollup consistency time series."""
        if not prg_evbusu_comple_series:
            return {"entity": "CompletionRollup", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        prg_evbusu_comple_ema = prg_evbusu_comple_series[0] * self.PRG_COMPLETION_ROLLUP_FACTOR
        prg_evbusu_comple_prev = prg_evbusu_comple_ema
        for prg_evbusu_comple_pt in prg_evbusu_comple_series[1:]:
            prg_evbusu_comple_prev = prg_evbusu_comple_ema
            prg_evbusu_comple_adj = (prg_evbusu_comple_pt * self.PRG_COMPLETION_ROLLUP_FACTOR) + 0.1
            prg_evbusu_comple_ema = (alpha * prg_evbusu_comple_adj) + ((1.0 - alpha) * prg_evbusu_comple_ema)
        return {
            "entity": "CompletionRollup",
            "metric": "consistency",
            "ema": round(prg_evbusu_comple_ema, 4),
            "slope": round(prg_evbusu_comple_ema - prg_evbusu_comple_prev, 4),
        }

    def filter_completion_rollup_above_evbusu(self, min_consistency: float = 34.5) -> List[ProgressEventBusSubscriberCompletionRollupRecord]:
        """Return CompletionRollup records in event_bus_subscriber where consistency_evbusu >= threshold."""
        return [r for r in self._prg_evbusu_comple_registry.values() if r.consistency_evbusu >= min_consistency]

    def export_completion_rollup_snapshot_evbusu(self) -> str:
        """Serialize CompletionRollup event_bus_subscriber registry state as JSON snapshot."""
        prg_evbusu_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_evbusu_stage,
                "consistency": r.consistency_evbusu,
                "score": r.compute_completion_rollup_score_evbusu(),
            }
            for r in self._prg_evbusu_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "event_bus_subscriber", "entity": "CompletionRollup", "rows": prg_evbusu_comple_rows}, indent=2)

@dataclass
class ProgressEventBusSubscriberStreakPulseRecord:
    """Domain Event Bus Subscriber record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_evbusu_stage: str = "NOT_STARTED"
    completion_pct_evbusu: float = 10.9
    prg_evbusu_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "evbusu", "streak_pulse"])
    prg_evbusu_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_evbusu(self, weight: float = 1.18) -> float:
        """Evaluate evbusu weighted completion_pct score for StreakPulse."""
        prg_evbusu_streak_raw = (self.completion_pct_evbusu * weight) + 0.9
        prg_evbusu_streak_clamped = max(10.0, min(156.0, prg_evbusu_streak_raw))
        return round(prg_evbusu_streak_clamped, 4)

    def validate_streak_pulse_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse event_bus_subscriber invariants and completion_pct bounds [10.0, 156.0]."""
        prg_evbusu_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_evbusu_streak_issues.append("PRG-evbusu-05: missing streak_pulse_id")
        if self.completion_pct_evbusu < 10.0 or self.completion_pct_evbusu > 156.0:
            prg_evbusu_streak_issues.append(f"PRG-evbusu-05: completion_pct={self.completion_pct_evbusu} outside [10.0, 156.0]")
        if self.progress_evbusu_stage not in PRG_EVENT_BUS_SUBSCRIBER_STATES:
            prg_evbusu_streak_issues.append(f"PRG-evbusu-05: invalid stage {self.progress_evbusu_stage}")
        return len(prg_evbusu_streak_issues) == 0, prg_evbusu_streak_issues


class ProgressEventBusSubscriberStreakPulseProcessor:
    """Domain Event Bus Subscriber processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 156
    PRG_STREAK_PULSE_FACTOR = 1.18

    def __init__(self):
        self._prg_evbusu_streak_registry: Dict[str, ProgressEventBusSubscriberStreakPulseRecord] = {}
        self._prg_evbusu_streak_audit: List[str] = []

    def upsert_streak_pulse_evbusu(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressEventBusSubscriberStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in event_bus_subscriber."""
        prg_evbusu_streak_rec = ProgressEventBusSubscriberStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_evbusu_stage=stage,
            completion_pct_evbusu=float(value),
        )
        self._prg_evbusu_streak_registry[rec_id] = prg_evbusu_streak_rec
        self._prg_evbusu_streak_audit.append(f"PRG:evbusu:StreakPulse:{rec_id}={value:.2f}")
        return prg_evbusu_streak_rec

    def quantiles_streak_pulse_band(self, prg_evbusu_streak_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StreakPulse completion_pct."""
        if not prg_evbusu_streak_values:
            return {"entity": "StreakPulse", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_evbusu_streak_sorted = sorted(round(v * self.PRG_STREAK_PULSE_FACTOR + 0.9, 4) for v in prg_evbusu_streak_values)
        prg_evbusu_streak_k = len(prg_evbusu_streak_sorted) - 1
        prg_evbusu_streak_p25 = prg_evbusu_streak_sorted[int(0.25 * prg_evbusu_streak_k)]
        prg_evbusu_streak_p50 = prg_evbusu_streak_sorted[int(0.50 * prg_evbusu_streak_k)]
        prg_evbusu_streak_p90 = prg_evbusu_streak_sorted[int(0.90 * prg_evbusu_streak_k)]
        return {
            "entity": "StreakPulse",
            "metric": "completion_pct",
            "p25": prg_evbusu_streak_p25,
            "p50": prg_evbusu_streak_p50,
            "p90": prg_evbusu_streak_p90,
        }

    def filter_streak_pulse_above_evbusu(self, min_completion_pct: float = 24.0) -> List[ProgressEventBusSubscriberStreakPulseRecord]:
        """Return StreakPulse records in event_bus_subscriber where completion_pct_evbusu >= threshold."""
        return [r for r in self._prg_evbusu_streak_registry.values() if r.completion_pct_evbusu >= min_completion_pct]

    def export_streak_pulse_snapshot_evbusu(self) -> str:
        """Serialize StreakPulse event_bus_subscriber registry state as JSON snapshot."""
        prg_evbusu_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_evbusu_stage,
                "completion_pct": r.completion_pct_evbusu,
                "score": r.compute_streak_pulse_score_evbusu(),
            }
            for r in self._prg_evbusu_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "event_bus_subscriber", "entity": "StreakPulse", "rows": prg_evbusu_streak_rows}, indent=2)

@dataclass
class ProgressEventBusSubscriberGoalTargetRecord:
    """Domain Event Bus Subscriber record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_evbusu_stage: str = "ACTIVE"
    pace_ratio_evbusu: float = 22.7
    prg_evbusu_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "evbusu", "goal_target"])
    prg_evbusu_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_evbusu(self, weight: float = 1.35) -> float:
        """Evaluate evbusu weighted pace_ratio score for GoalTarget."""
        prg_evbusu_goal_t_raw = (self.pace_ratio_evbusu * weight) + 1.7
        prg_evbusu_goal_t_clamped = max(21.0, min(185.0, prg_evbusu_goal_t_raw))
        return round(prg_evbusu_goal_t_clamped, 4)

    def validate_goal_target_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget event_bus_subscriber invariants and pace_ratio bounds [21.0, 185.0]."""
        prg_evbusu_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_evbusu_goal_t_issues.append("PRG-evbusu-06: missing goal_target_id")
        if self.pace_ratio_evbusu < 21.0 or self.pace_ratio_evbusu > 185.0:
            prg_evbusu_goal_t_issues.append(f"PRG-evbusu-06: pace_ratio={self.pace_ratio_evbusu} outside [21.0, 185.0]")
        if self.progress_evbusu_stage not in PRG_EVENT_BUS_SUBSCRIBER_STATES:
            prg_evbusu_goal_t_issues.append(f"PRG-evbusu-06: invalid stage {self.progress_evbusu_stage}")
        return len(prg_evbusu_goal_t_issues) == 0, prg_evbusu_goal_t_issues


class ProgressEventBusSubscriberGoalTargetProcessor:
    """Domain Event Bus Subscriber processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 185
    PRG_GOAL_TARGET_FACTOR = 1.35

    def __init__(self):
        self._prg_evbusu_goal_t_registry: Dict[str, ProgressEventBusSubscriberGoalTargetRecord] = {}
        self._prg_evbusu_goal_t_audit: List[str] = []

    def upsert_goal_target_evbusu(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressEventBusSubscriberGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in event_bus_subscriber."""
        prg_evbusu_goal_t_rec = ProgressEventBusSubscriberGoalTargetRecord(
            goal_target_id=rec_id,
            progress_evbusu_stage=stage,
            pace_ratio_evbusu=float(value),
        )
        self._prg_evbusu_goal_t_registry[rec_id] = prg_evbusu_goal_t_rec
        self._prg_evbusu_goal_t_audit.append(f"PRG:evbusu:GoalTarget:{rec_id}={value:.2f}")
        return prg_evbusu_goal_t_rec

    def audit_goal_target_drift(self, prg_evbusu_goal_t_obs: List[float]) -> Dict[str, Any]:
        """Evaluate GoalTarget threshold drift and integrity digest."""
        prg_evbusu_goal_t_breaches = [x for x in prg_evbusu_goal_t_obs if x < 21.0 or x > 185.0]
        prg_evbusu_goal_t_digest_src = f"PRG:evbusu:GoalTarget:{len(prg_evbusu_goal_t_obs)}:{len(prg_evbusu_goal_t_breaches)}"
        prg_evbusu_goal_t_digest = hashlib.sha256(prg_evbusu_goal_t_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_evbusu_goal_t_ratio = round(len(prg_evbusu_goal_t_breaches) / float(len(prg_evbusu_goal_t_obs)), 4) if prg_evbusu_goal_t_obs else 0.0
        return {
            "entity": "GoalTarget",
            "total": len(prg_evbusu_goal_t_obs),
            "breaches": len(prg_evbusu_goal_t_breaches),
            "breach_ratio": prg_evbusu_goal_t_ratio,
            "digest": prg_evbusu_goal_t_digest,
        }

    def filter_goal_target_above_evbusu(self, min_pace_ratio: float = 38.5) -> List[ProgressEventBusSubscriberGoalTargetRecord]:
        """Return GoalTarget records in event_bus_subscriber where pace_ratio_evbusu >= threshold."""
        return [r for r in self._prg_evbusu_goal_t_registry.values() if r.pace_ratio_evbusu >= min_pace_ratio]

    def export_goal_target_snapshot_evbusu(self) -> str:
        """Serialize GoalTarget event_bus_subscriber registry state as JSON snapshot."""
        prg_evbusu_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_evbusu_stage,
                "pace_ratio": r.pace_ratio_evbusu,
                "score": r.compute_goal_target_score_evbusu(),
            }
            for r in self._prg_evbusu_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "event_bus_subscriber", "entity": "GoalTarget", "rows": prg_evbusu_goal_t_rows}, indent=2)
