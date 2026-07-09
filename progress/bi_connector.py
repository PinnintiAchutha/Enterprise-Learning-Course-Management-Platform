"""Enterprise LMS Progress: Business Intelligence Data Connector.

Domain Code: PRG | Module: progress.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for LessonState, PacingVector, and MilestoneTick.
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

PRG_BI_CONNECTOR_VERSION = "2.6.5"
PRG_BI_CONNECTOR_SEED = 395
PRG_BI_CONNECTOR_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_BI_CONNECTOR_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressBiConnectorDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.7
    pace_ratio: float = 1.25
    remaining_hrs: float = 45.0
    consistency: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_bi_connector_395"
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

class ProgressBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Progress (PRG)."""

    def __init__(self, capacity: int = 495):
        self.capacity = capacity
        self._progress_bi_connector_items: Dict[str, ProgressBiConnectorDescriptor] = {}
        self._progress_bi_connector_events: List[str] = []

    def register_lesson_state_prg(self, item: ProgressBiConnectorDescriptor) -> ProgressBiConnectorDescriptor:
        """Register LessonState descriptor inside Progress bi_connector."""
        uid = item.progress_uid
        self._progress_bi_connector_items[uid] = item
        self._progress_bi_connector_events.append(f"PRG:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_pacing_vector_prg(self) -> Dict[str, Any]:
        """Summarize completion_pct and pace_ratio across registered PacingVector records."""
        items = list(self._progress_bi_connector_items.values())
        if not items:
            return {"domain": "progress", "archetype": "bi_connector", "count": 0, "completion_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "completion_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "pace_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "progress",
            "archetype": "bi_connector",
            "count": len(items),
            "completion_pct_avg": round(avg_m0, 4),
            "pace_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class ProgressBiConnectorLessonStateRecord:
    """Business Intelligence Data Connector record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_bico_stage: str = "NOT_STARTED"
    completion_pct_bico: float = 22.0
    prg_bico_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "bico", "lesson_state"])
    prg_bico_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_bico(self, weight: float = 1.55) -> float:
        """Evaluate bico weighted completion_pct score for LessonState."""
        prg_bico_lesson_raw = (self.completion_pct_bico * weight) + 1.0
        prg_bico_lesson_clamped = max(21.0, min(145.0, prg_bico_lesson_raw))
        return round(prg_bico_lesson_clamped, 4)

    def validate_lesson_state_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LessonState bi_connector invariants and completion_pct bounds [21.0, 145.0]."""
        prg_bico_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_bico_lesson_issues.append("PRG-bico-01: missing lesson_state_id")
        if self.completion_pct_bico < 21.0 or self.completion_pct_bico > 145.0:
            prg_bico_lesson_issues.append(f"PRG-bico-01: completion_pct={self.completion_pct_bico} outside [21.0, 145.0]")
        if self.progress_bico_stage not in PRG_BI_CONNECTOR_STATES:
            prg_bico_lesson_issues.append(f"PRG-bico-01: invalid stage {self.progress_bico_stage}")
        return len(prg_bico_lesson_issues) == 0, prg_bico_lesson_issues


class ProgressBiConnectorLessonStateProcessor:
    """Business Intelligence Data Connector processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 145
    PRG_LESSON_STATE_FACTOR = 1.55

    def __init__(self):
        self._prg_bico_lesson_registry: Dict[str, ProgressBiConnectorLessonStateRecord] = {}
        self._prg_bico_lesson_audit: List[str] = []

    def upsert_lesson_state_bico(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressBiConnectorLessonStateRecord:
        """Create or update LessonState record with completion_pct in bi_connector."""
        prg_bico_lesson_rec = ProgressBiConnectorLessonStateRecord(
            lesson_state_id=rec_id,
            progress_bico_stage=stage,
            completion_pct_bico=float(value),
        )
        self._prg_bico_lesson_registry[rec_id] = prg_bico_lesson_rec
        self._prg_bico_lesson_audit.append(f"PRG:bico:LessonState:{rec_id}={value:.2f}")
        return prg_bico_lesson_rec

    def audit_lesson_state_drift(self, prg_bico_lesson_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LessonState threshold drift and integrity digest."""
        prg_bico_lesson_breaches = [x for x in prg_bico_lesson_obs if x < 21.0 or x > 145.0]
        prg_bico_lesson_digest_src = f"PRG:bico:LessonState:{len(prg_bico_lesson_obs)}:{len(prg_bico_lesson_breaches)}"
        prg_bico_lesson_digest = hashlib.sha256(prg_bico_lesson_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_bico_lesson_ratio = round(len(prg_bico_lesson_breaches) / float(len(prg_bico_lesson_obs)), 4) if prg_bico_lesson_obs else 0.0
        return {
            "entity": "LessonState",
            "total": len(prg_bico_lesson_obs),
            "breaches": len(prg_bico_lesson_breaches),
            "breach_ratio": prg_bico_lesson_ratio,
            "digest": prg_bico_lesson_digest,
        }

    def filter_lesson_state_above_bico(self, min_completion_pct: float = 21.0) -> List[ProgressBiConnectorLessonStateRecord]:
        """Return LessonState records in bi_connector where completion_pct_bico >= threshold."""
        return [r for r in self._prg_bico_lesson_registry.values() if r.completion_pct_bico >= min_completion_pct]

    def export_lesson_state_snapshot_bico(self) -> str:
        """Serialize LessonState bi_connector registry state as JSON snapshot."""
        prg_bico_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_bico_stage,
                "completion_pct": r.completion_pct_bico,
                "score": r.compute_lesson_state_score_bico(),
            }
            for r in self._prg_bico_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "bi_connector", "entity": "LessonState", "rows": prg_bico_lesson_rows}, indent=2)

@dataclass
class ProgressBiConnectorPacingVectorRecord:
    """Business Intelligence Data Connector record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_bico_stage: str = "ACTIVE"
    pace_ratio_bico: float = 9.9
    prg_bico_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "bico", "pacing_vector"])
    prg_bico_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_bico(self, weight: float = 1.72) -> float:
        """Evaluate bico weighted pace_ratio score for PacingVector."""
        prg_bico_pacing_raw = (self.pace_ratio_bico * weight) + 2.9
        prg_bico_pacing_clamped = max(7.0, min(174.0, prg_bico_pacing_raw))
        return round(prg_bico_pacing_clamped, 4)

    def validate_pacing_vector_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector bi_connector invariants and pace_ratio bounds [7.0, 174.0]."""
        prg_bico_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_bico_pacing_issues.append("PRG-bico-02: missing pacing_vector_id")
        if self.pace_ratio_bico < 7.0 or self.pace_ratio_bico > 174.0:
            prg_bico_pacing_issues.append(f"PRG-bico-02: pace_ratio={self.pace_ratio_bico} outside [7.0, 174.0]")
        if self.progress_bico_stage not in PRG_BI_CONNECTOR_STATES:
            prg_bico_pacing_issues.append(f"PRG-bico-02: invalid stage {self.progress_bico_stage}")
        return len(prg_bico_pacing_issues) == 0, prg_bico_pacing_issues


class ProgressBiConnectorPacingVectorProcessor:
    """Business Intelligence Data Connector processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 174
    PRG_PACING_VECTOR_FACTOR = 1.72

    def __init__(self):
        self._prg_bico_pacing_registry: Dict[str, ProgressBiConnectorPacingVectorRecord] = {}
        self._prg_bico_pacing_audit: List[str] = []

    def upsert_pacing_vector_bico(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressBiConnectorPacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in bi_connector."""
        prg_bico_pacing_rec = ProgressBiConnectorPacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_bico_stage=stage,
            pace_ratio_bico=float(value),
        )
        self._prg_bico_pacing_registry[rec_id] = prg_bico_pacing_rec
        self._prg_bico_pacing_audit.append(f"PRG:bico:PacingVector:{rec_id}={value:.2f}")
        return prg_bico_pacing_rec

    def entropy_pacing_vector_buckets(self, prg_bico_pacing_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PacingVector."""
        if not prg_bico_pacing_points:
            return {"entity": "PacingVector", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        prg_bico_pacing_lo, prg_bico_pacing_hi = min(prg_bico_pacing_points), max(prg_bico_pacing_points)
        prg_bico_pacing_span = (prg_bico_pacing_hi - prg_bico_pacing_lo) or 1.0
        prg_bico_pacing_hist = [0] * bins
        for prg_bico_pacing_p in prg_bico_pacing_points:
            prg_bico_pacing_bi = min(bins - 1, int(((prg_bico_pacing_p - prg_bico_pacing_lo) / prg_bico_pacing_span) * bins))
            prg_bico_pacing_hist[prg_bico_pacing_bi] += 1
        prg_bico_pacing_tot = float(len(prg_bico_pacing_points))
        prg_bico_pacing_ent = -sum((c / prg_bico_pacing_tot) * math.log2(c / prg_bico_pacing_tot) for c in prg_bico_pacing_hist if c > 0)
        return {
            "entity": "PacingVector",
            "bins": prg_bico_pacing_hist,
            "entropy": round(prg_bico_pacing_ent, 4),
        }

    def filter_pacing_vector_above_bico(self, min_pace_ratio: float = 10.5) -> List[ProgressBiConnectorPacingVectorRecord]:
        """Return PacingVector records in bi_connector where pace_ratio_bico >= threshold."""
        return [r for r in self._prg_bico_pacing_registry.values() if r.pace_ratio_bico >= min_pace_ratio]

    def export_pacing_vector_snapshot_bico(self) -> str:
        """Serialize PacingVector bi_connector registry state as JSON snapshot."""
        prg_bico_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_bico_stage,
                "pace_ratio": r.pace_ratio_bico,
                "score": r.compute_pacing_vector_score_bico(),
            }
            for r in self._prg_bico_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "bi_connector", "entity": "PacingVector", "rows": prg_bico_pacing_rows}, indent=2)

@dataclass
class ProgressBiConnectorMilestoneTickRecord:
    """Business Intelligence Data Connector record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_bico_stage: str = "ON_TRACK"
    remaining_hrs_bico: float = 18.1
    prg_bico_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "bico", "milestone_tick"])
    prg_bico_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_bico(self, weight: float = 1.04) -> float:
        """Evaluate bico weighted remaining_hrs score for MilestoneTick."""
        prg_bico_milest_raw = (self.remaining_hrs_bico * weight) + 0.1
        prg_bico_milest_clamped = max(18.0, min(53.0, prg_bico_milest_raw))
        return round(prg_bico_milest_clamped, 4)

    def validate_milestone_tick_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick bi_connector invariants and remaining_hrs bounds [18.0, 53.0]."""
        prg_bico_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_bico_milest_issues.append("PRG-bico-03: missing milestone_tick_id")
        if self.remaining_hrs_bico < 18.0 or self.remaining_hrs_bico > 53.0:
            prg_bico_milest_issues.append(f"PRG-bico-03: remaining_hrs={self.remaining_hrs_bico} outside [18.0, 53.0]")
        if self.progress_bico_stage not in PRG_BI_CONNECTOR_STATES:
            prg_bico_milest_issues.append(f"PRG-bico-03: invalid stage {self.progress_bico_stage}")
        return len(prg_bico_milest_issues) == 0, prg_bico_milest_issues


class ProgressBiConnectorMilestoneTickProcessor:
    """Business Intelligence Data Connector processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 53
    PRG_MILESTONE_TICK_FACTOR = 1.04

    def __init__(self):
        self._prg_bico_milest_registry: Dict[str, ProgressBiConnectorMilestoneTickRecord] = {}
        self._prg_bico_milest_audit: List[str] = []

    def upsert_milestone_tick_bico(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressBiConnectorMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in bi_connector."""
        prg_bico_milest_rec = ProgressBiConnectorMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_bico_stage=stage,
            remaining_hrs_bico=float(value),
        )
        self._prg_bico_milest_registry[rec_id] = prg_bico_milest_rec
        self._prg_bico_milest_audit.append(f"PRG:bico:MilestoneTick:{rec_id}={value:.2f}")
        return prg_bico_milest_rec

    def evaluate_milestone_tick_cohort(self, prg_bico_milest_samples: List[float]) -> Dict[str, Any]:
        """Compute MilestoneTick cohort dispersion and z-score outlier count."""
        if not prg_bico_milest_samples:
            return {"entity": "MilestoneTick", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        prg_bico_milest_scaled = [round((v * self.PRG_MILESTONE_TICK_FACTOR) + 0.1, 4) for v in prg_bico_milest_samples]
        prg_bico_milest_n = len(prg_bico_milest_scaled)
        prg_bico_milest_mean = sum(prg_bico_milest_scaled) / float(prg_bico_milest_n)
        prg_bico_milest_var = sum((x - prg_bico_milest_mean) ** 2 for x in prg_bico_milest_scaled) / float(prg_bico_milest_n)
        prg_bico_milest_std = math.sqrt(prg_bico_milest_var) or 1e-6
        prg_bico_milest_outliers = sum(1 for x in prg_bico_milest_scaled if abs(x - prg_bico_milest_mean) > 2.0 * prg_bico_milest_std)
        return {
            "entity": "MilestoneTick",
            "metric": "remaining_hrs",
            "count": prg_bico_milest_n,
            "mean": round(prg_bico_milest_mean, 4),
            "std_dev": round(prg_bico_milest_std, 4),
            "outliers": prg_bico_milest_outliers,
        }

    def filter_milestone_tick_above_bico(self, min_remaining_hrs: float = 25.0) -> List[ProgressBiConnectorMilestoneTickRecord]:
        """Return MilestoneTick records in bi_connector where remaining_hrs_bico >= threshold."""
        return [r for r in self._prg_bico_milest_registry.values() if r.remaining_hrs_bico >= min_remaining_hrs]

    def export_milestone_tick_snapshot_bico(self) -> str:
        """Serialize MilestoneTick bi_connector registry state as JSON snapshot."""
        prg_bico_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_bico_stage,
                "remaining_hrs": r.remaining_hrs_bico,
                "score": r.compute_milestone_tick_score_bico(),
            }
            for r in self._prg_bico_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "bi_connector", "entity": "MilestoneTick", "rows": prg_bico_milest_rows}, indent=2)

@dataclass
class ProgressBiConnectorCompletionRollupRecord:
    """Business Intelligence Data Connector record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_bico_stage: str = "FINISHED"
    consistency_bico: float = 6.0
    prg_bico_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "bico", "completion_rollup"])
    prg_bico_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_bico(self, weight: float = 1.21) -> float:
        """Evaluate bico weighted consistency score for CompletionRollup."""
        prg_bico_comple_raw = (self.consistency_bico * weight) + 2.0
        prg_bico_comple_clamped = max(4.0, min(82.0, prg_bico_comple_raw))
        return round(prg_bico_comple_clamped, 4)

    def validate_completion_rollup_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup bi_connector invariants and consistency bounds [4.0, 82.0]."""
        prg_bico_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_bico_comple_issues.append("PRG-bico-04: missing completion_rollup_id")
        if self.consistency_bico < 4.0 or self.consistency_bico > 82.0:
            prg_bico_comple_issues.append(f"PRG-bico-04: consistency={self.consistency_bico} outside [4.0, 82.0]")
        if self.progress_bico_stage not in PRG_BI_CONNECTOR_STATES:
            prg_bico_comple_issues.append(f"PRG-bico-04: invalid stage {self.progress_bico_stage}")
        return len(prg_bico_comple_issues) == 0, prg_bico_comple_issues


class ProgressBiConnectorCompletionRollupProcessor:
    """Business Intelligence Data Connector processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 82
    PRG_COMPLETION_ROLLUP_FACTOR = 1.21

    def __init__(self):
        self._prg_bico_comple_registry: Dict[str, ProgressBiConnectorCompletionRollupRecord] = {}
        self._prg_bico_comple_audit: List[str] = []

    def upsert_completion_rollup_bico(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressBiConnectorCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in bi_connector."""
        prg_bico_comple_rec = ProgressBiConnectorCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_bico_stage=stage,
            consistency_bico=float(value),
        )
        self._prg_bico_comple_registry[rec_id] = prg_bico_comple_rec
        self._prg_bico_comple_audit.append(f"PRG:bico:CompletionRollup:{rec_id}={value:.2f}")
        return prg_bico_comple_rec

    def smooth_completion_rollup_series(self, prg_bico_comple_series: List[float], alpha: float = 0.53) -> Dict[str, Any]:
        """Apply exponential smoothing over CompletionRollup consistency time series."""
        if not prg_bico_comple_series:
            return {"entity": "CompletionRollup", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        prg_bico_comple_ema = prg_bico_comple_series[0] * self.PRG_COMPLETION_ROLLUP_FACTOR
        prg_bico_comple_prev = prg_bico_comple_ema
        for prg_bico_comple_pt in prg_bico_comple_series[1:]:
            prg_bico_comple_prev = prg_bico_comple_ema
            prg_bico_comple_adj = (prg_bico_comple_pt * self.PRG_COMPLETION_ROLLUP_FACTOR) + 2.0
            prg_bico_comple_ema = (alpha * prg_bico_comple_adj) + ((1.0 - alpha) * prg_bico_comple_ema)
        return {
            "entity": "CompletionRollup",
            "metric": "consistency",
            "ema": round(prg_bico_comple_ema, 4),
            "slope": round(prg_bico_comple_ema - prg_bico_comple_prev, 4),
        }

    def filter_completion_rollup_above_bico(self, min_consistency: float = 14.5) -> List[ProgressBiConnectorCompletionRollupRecord]:
        """Return CompletionRollup records in bi_connector where consistency_bico >= threshold."""
        return [r for r in self._prg_bico_comple_registry.values() if r.consistency_bico >= min_consistency]

    def export_completion_rollup_snapshot_bico(self) -> str:
        """Serialize CompletionRollup bi_connector registry state as JSON snapshot."""
        prg_bico_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_bico_stage,
                "consistency": r.consistency_bico,
                "score": r.compute_completion_rollup_score_bico(),
            }
            for r in self._prg_bico_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "bi_connector", "entity": "CompletionRollup", "rows": prg_bico_comple_rows}, indent=2)

@dataclass
class ProgressBiConnectorStreakPulseRecord:
    """Business Intelligence Data Connector record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_bico_stage: str = "NOT_STARTED"
    completion_pct_bico: float = 18.9
    prg_bico_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "bico", "streak_pulse"])
    prg_bico_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_bico(self, weight: float = 1.38) -> float:
        """Evaluate bico weighted completion_pct score for StreakPulse."""
        prg_bico_streak_raw = (self.completion_pct_bico * weight) + 3.9
        prg_bico_streak_clamped = max(15.0, min(111.0, prg_bico_streak_raw))
        return round(prg_bico_streak_clamped, 4)

    def validate_streak_pulse_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse bi_connector invariants and completion_pct bounds [15.0, 111.0]."""
        prg_bico_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_bico_streak_issues.append("PRG-bico-05: missing streak_pulse_id")
        if self.completion_pct_bico < 15.0 or self.completion_pct_bico > 111.0:
            prg_bico_streak_issues.append(f"PRG-bico-05: completion_pct={self.completion_pct_bico} outside [15.0, 111.0]")
        if self.progress_bico_stage not in PRG_BI_CONNECTOR_STATES:
            prg_bico_streak_issues.append(f"PRG-bico-05: invalid stage {self.progress_bico_stage}")
        return len(prg_bico_streak_issues) == 0, prg_bico_streak_issues


class ProgressBiConnectorStreakPulseProcessor:
    """Business Intelligence Data Connector processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 111
    PRG_STREAK_PULSE_FACTOR = 1.38

    def __init__(self):
        self._prg_bico_streak_registry: Dict[str, ProgressBiConnectorStreakPulseRecord] = {}
        self._prg_bico_streak_audit: List[str] = []

    def upsert_streak_pulse_bico(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressBiConnectorStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in bi_connector."""
        prg_bico_streak_rec = ProgressBiConnectorStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_bico_stage=stage,
            completion_pct_bico=float(value),
        )
        self._prg_bico_streak_registry[rec_id] = prg_bico_streak_rec
        self._prg_bico_streak_audit.append(f"PRG:bico:StreakPulse:{rec_id}={value:.2f}")
        return prg_bico_streak_rec

    def quantiles_streak_pulse_band(self, prg_bico_streak_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StreakPulse completion_pct."""
        if not prg_bico_streak_values:
            return {"entity": "StreakPulse", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_bico_streak_sorted = sorted(round(v * self.PRG_STREAK_PULSE_FACTOR + 3.9, 4) for v in prg_bico_streak_values)
        prg_bico_streak_k = len(prg_bico_streak_sorted) - 1
        prg_bico_streak_p25 = prg_bico_streak_sorted[int(0.25 * prg_bico_streak_k)]
        prg_bico_streak_p50 = prg_bico_streak_sorted[int(0.50 * prg_bico_streak_k)]
        prg_bico_streak_p90 = prg_bico_streak_sorted[int(0.90 * prg_bico_streak_k)]
        return {
            "entity": "StreakPulse",
            "metric": "completion_pct",
            "p25": prg_bico_streak_p25,
            "p50": prg_bico_streak_p50,
            "p90": prg_bico_streak_p90,
        }

    def filter_streak_pulse_above_bico(self, min_completion_pct: float = 29.0) -> List[ProgressBiConnectorStreakPulseRecord]:
        """Return StreakPulse records in bi_connector where completion_pct_bico >= threshold."""
        return [r for r in self._prg_bico_streak_registry.values() if r.completion_pct_bico >= min_completion_pct]

    def export_streak_pulse_snapshot_bico(self) -> str:
        """Serialize StreakPulse bi_connector registry state as JSON snapshot."""
        prg_bico_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_bico_stage,
                "completion_pct": r.completion_pct_bico,
                "score": r.compute_streak_pulse_score_bico(),
            }
            for r in self._prg_bico_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "bi_connector", "entity": "StreakPulse", "rows": prg_bico_streak_rows}, indent=2)

@dataclass
class ProgressBiConnectorGoalTargetRecord:
    """Business Intelligence Data Connector record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_bico_stage: str = "ACTIVE"
    pace_ratio_bico: float = 2.1
    prg_bico_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "bico", "goal_target"])
    prg_bico_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_bico(self, weight: float = 1.55) -> float:
        """Evaluate bico weighted pace_ratio score for GoalTarget."""
        prg_bico_goal_t_raw = (self.pace_ratio_bico * weight) + 1.1
        prg_bico_goal_t_clamped = max(1.0, min(140.0, prg_bico_goal_t_raw))
        return round(prg_bico_goal_t_clamped, 4)

    def validate_goal_target_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget bi_connector invariants and pace_ratio bounds [1.0, 140.0]."""
        prg_bico_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_bico_goal_t_issues.append("PRG-bico-06: missing goal_target_id")
        if self.pace_ratio_bico < 1.0 or self.pace_ratio_bico > 140.0:
            prg_bico_goal_t_issues.append(f"PRG-bico-06: pace_ratio={self.pace_ratio_bico} outside [1.0, 140.0]")
        if self.progress_bico_stage not in PRG_BI_CONNECTOR_STATES:
            prg_bico_goal_t_issues.append(f"PRG-bico-06: invalid stage {self.progress_bico_stage}")
        return len(prg_bico_goal_t_issues) == 0, prg_bico_goal_t_issues


class ProgressBiConnectorGoalTargetProcessor:
    """Business Intelligence Data Connector processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 140
    PRG_GOAL_TARGET_FACTOR = 1.55

    def __init__(self):
        self._prg_bico_goal_t_registry: Dict[str, ProgressBiConnectorGoalTargetRecord] = {}
        self._prg_bico_goal_t_audit: List[str] = []

    def upsert_goal_target_bico(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressBiConnectorGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in bi_connector."""
        prg_bico_goal_t_rec = ProgressBiConnectorGoalTargetRecord(
            goal_target_id=rec_id,
            progress_bico_stage=stage,
            pace_ratio_bico=float(value),
        )
        self._prg_bico_goal_t_registry[rec_id] = prg_bico_goal_t_rec
        self._prg_bico_goal_t_audit.append(f"PRG:bico:GoalTarget:{rec_id}={value:.2f}")
        return prg_bico_goal_t_rec

    def audit_goal_target_drift(self, prg_bico_goal_t_obs: List[float]) -> Dict[str, Any]:
        """Evaluate GoalTarget threshold drift and integrity digest."""
        prg_bico_goal_t_breaches = [x for x in prg_bico_goal_t_obs if x < 1.0 or x > 140.0]
        prg_bico_goal_t_digest_src = f"PRG:bico:GoalTarget:{len(prg_bico_goal_t_obs)}:{len(prg_bico_goal_t_breaches)}"
        prg_bico_goal_t_digest = hashlib.sha256(prg_bico_goal_t_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_bico_goal_t_ratio = round(len(prg_bico_goal_t_breaches) / float(len(prg_bico_goal_t_obs)), 4) if prg_bico_goal_t_obs else 0.0
        return {
            "entity": "GoalTarget",
            "total": len(prg_bico_goal_t_obs),
            "breaches": len(prg_bico_goal_t_breaches),
            "breach_ratio": prg_bico_goal_t_ratio,
            "digest": prg_bico_goal_t_digest,
        }

    def filter_goal_target_above_bico(self, min_pace_ratio: float = 18.5) -> List[ProgressBiConnectorGoalTargetRecord]:
        """Return GoalTarget records in bi_connector where pace_ratio_bico >= threshold."""
        return [r for r in self._prg_bico_goal_t_registry.values() if r.pace_ratio_bico >= min_pace_ratio]

    def export_goal_target_snapshot_bico(self) -> str:
        """Serialize GoalTarget bi_connector registry state as JSON snapshot."""
        prg_bico_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_bico_stage,
                "pace_ratio": r.pace_ratio_bico,
                "score": r.compute_goal_target_score_bico(),
            }
            for r in self._prg_bico_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "bi_connector", "entity": "GoalTarget", "rows": prg_bico_goal_t_rows}, indent=2)
