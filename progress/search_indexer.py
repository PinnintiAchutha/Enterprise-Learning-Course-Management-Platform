"""Enterprise LMS Progress: Full-Text Search Indexer.

Domain Code: PRG | Module: progress.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for LessonState, PacingVector, and MilestoneTick.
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

PRG_SEARCH_INDEXER_VERSION = "2.6.4"
PRG_SEARCH_INDEXER_SEED = 374
PRG_SEARCH_INDEXER_STATES = ('NOT_STARTED', 'ACTIVE', 'ON_TRACK', 'FINISHED')
PRG_SEARCH_INDEXER_METRICS = ('completion_pct', 'pace_ratio', 'remaining_hrs', 'consistency')


@dataclass
class ProgressSearchIndexerDescriptor:
    """Typed descriptor for Progress LessonState (PRG)."""
    progress_uid: str = field(default_factory=lambda: f"PRG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "LessonState"
    lifecycle_state: str = "NOT_STARTED"
    completion_pct: float = 0.49
    pace_ratio: float = 1.7
    remaining_hrs: float = 24.0
    consistency: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["progress", "prg", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prg(self) -> str:
        """Generate deterministic SHA-256 signature for LessonState."""
        raw_str = f"{self.progress_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.completion_pct:.4f}|prg_search_indexer_374"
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

class ProgressSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Progress (PRG)."""

    def __init__(self):
        self._progress_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_prg(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_lesson_state(self, doc_id: str, text: str) -> int:
        """Index LessonState document text into inverted postings."""
        tokens = self._tokenize_prg(text)
        self._progress_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_pacing_vector(self, query: str, limit: int = 24) -> List[Tuple[str, float]]:
        """Rank matching PacingVector documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_prg(query)
        n_docs = len(self._progress_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class ProgressSearchIndexerLessonStateRecord:
    """Full-Text Search Indexer record for LessonState in Progress (PRG)."""
    lesson_state_id: str
    progress_sein_stage: str = "NOT_STARTED"
    completion_pct_sein: float = 29.1
    prg_sein_lesson_tags: List[str] = field(default_factory=lambda: ["PRG", "sein", "lesson_state"])
    prg_sein_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_state_score_sein(self, weight: float = 1.34) -> float:
        """Evaluate sein weighted completion_pct score for LessonState."""
        prg_sein_lesson_raw = (self.completion_pct_sein * weight) + 4.1
        prg_sein_lesson_clamped = max(25.0, min(124.0, prg_sein_lesson_raw))
        return round(prg_sein_lesson_clamped, 4)

    def validate_lesson_state_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LessonState search_indexer invariants and completion_pct bounds [25.0, 124.0]."""
        prg_sein_lesson_issues: List[str] = []
        if not self.lesson_state_id:
            prg_sein_lesson_issues.append("PRG-sein-01: missing lesson_state_id")
        if self.completion_pct_sein < 25.0 or self.completion_pct_sein > 124.0:
            prg_sein_lesson_issues.append(f"PRG-sein-01: completion_pct={self.completion_pct_sein} outside [25.0, 124.0]")
        if self.progress_sein_stage not in PRG_SEARCH_INDEXER_STATES:
            prg_sein_lesson_issues.append(f"PRG-sein-01: invalid stage {self.progress_sein_stage}")
        return len(prg_sein_lesson_issues) == 0, prg_sein_lesson_issues


class ProgressSearchIndexerLessonStateProcessor:
    """Full-Text Search Indexer processor for LessonState within Progress (PRG)."""

    PRG_LESSON_STATE_LIMIT = 124
    PRG_LESSON_STATE_FACTOR = 1.34

    def __init__(self):
        self._prg_sein_lesson_registry: Dict[str, ProgressSearchIndexerLessonStateRecord] = {}
        self._prg_sein_lesson_audit: List[str] = []

    def upsert_lesson_state_sein(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressSearchIndexerLessonStateRecord:
        """Create or update LessonState record with completion_pct in search_indexer."""
        prg_sein_lesson_rec = ProgressSearchIndexerLessonStateRecord(
            lesson_state_id=rec_id,
            progress_sein_stage=stage,
            completion_pct_sein=float(value),
        )
        self._prg_sein_lesson_registry[rec_id] = prg_sein_lesson_rec
        self._prg_sein_lesson_audit.append(f"PRG:sein:LessonState:{rec_id}={value:.2f}")
        return prg_sein_lesson_rec

    def evaluate_lesson_state_cohort(self, prg_sein_lesson_samples: List[float]) -> Dict[str, Any]:
        """Compute LessonState cohort dispersion and z-score outlier count."""
        if not prg_sein_lesson_samples:
            return {"entity": "LessonState", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prg_sein_lesson_scaled = [round((v * self.PRG_LESSON_STATE_FACTOR) + 4.1, 4) for v in prg_sein_lesson_samples]
        prg_sein_lesson_n = len(prg_sein_lesson_scaled)
        prg_sein_lesson_mean = sum(prg_sein_lesson_scaled) / float(prg_sein_lesson_n)
        prg_sein_lesson_var = sum((x - prg_sein_lesson_mean) ** 2 for x in prg_sein_lesson_scaled) / float(prg_sein_lesson_n)
        prg_sein_lesson_std = math.sqrt(prg_sein_lesson_var) or 1e-6
        prg_sein_lesson_outliers = sum(1 for x in prg_sein_lesson_scaled if abs(x - prg_sein_lesson_mean) > 2.0 * prg_sein_lesson_std)
        return {
            "entity": "LessonState",
            "metric": "completion_pct",
            "count": prg_sein_lesson_n,
            "mean": round(prg_sein_lesson_mean, 4),
            "std_dev": round(prg_sein_lesson_std, 4),
            "outliers": prg_sein_lesson_outliers,
        }

    def filter_lesson_state_above_sein(self, min_completion_pct: float = 25.0) -> List[ProgressSearchIndexerLessonStateRecord]:
        """Return LessonState records in search_indexer where completion_pct_sein >= threshold."""
        return [r for r in self._prg_sein_lesson_registry.values() if r.completion_pct_sein >= min_completion_pct]

    def export_lesson_state_snapshot_sein(self) -> str:
        """Serialize LessonState search_indexer registry state as JSON snapshot."""
        prg_sein_lesson_rows = [
            {
                "id": r.lesson_state_id,
                "stage": r.progress_sein_stage,
                "completion_pct": r.completion_pct_sein,
                "score": r.compute_lesson_state_score_sein(),
            }
            for r in self._prg_sein_lesson_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "search_indexer", "entity": "LessonState", "rows": prg_sein_lesson_rows}, indent=2)

@dataclass
class ProgressSearchIndexerPacingVectorRecord:
    """Full-Text Search Indexer record for PacingVector in Progress (PRG)."""
    pacing_vector_id: str
    progress_sein_stage: str = "ACTIVE"
    pace_ratio_sein: float = 14.9
    prg_sein_pacing_tags: List[str] = field(default_factory=lambda: ["PRG", "sein", "pacing_vector"])
    prg_sein_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_vector_score_sein(self, weight: float = 1.51) -> float:
        """Evaluate sein weighted pace_ratio score for PacingVector."""
        prg_sein_pacing_raw = (self.pace_ratio_sein * weight) + 3.9
        prg_sein_pacing_clamped = max(11.0, min(153.0, prg_sein_pacing_raw))
        return round(prg_sein_pacing_clamped, 4)

    def validate_pacing_vector_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PacingVector search_indexer invariants and pace_ratio bounds [11.0, 153.0]."""
        prg_sein_pacing_issues: List[str] = []
        if not self.pacing_vector_id:
            prg_sein_pacing_issues.append("PRG-sein-02: missing pacing_vector_id")
        if self.pace_ratio_sein < 11.0 or self.pace_ratio_sein > 153.0:
            prg_sein_pacing_issues.append(f"PRG-sein-02: pace_ratio={self.pace_ratio_sein} outside [11.0, 153.0]")
        if self.progress_sein_stage not in PRG_SEARCH_INDEXER_STATES:
            prg_sein_pacing_issues.append(f"PRG-sein-02: invalid stage {self.progress_sein_stage}")
        return len(prg_sein_pacing_issues) == 0, prg_sein_pacing_issues


class ProgressSearchIndexerPacingVectorProcessor:
    """Full-Text Search Indexer processor for PacingVector within Progress (PRG)."""

    PRG_PACING_VECTOR_LIMIT = 153
    PRG_PACING_VECTOR_FACTOR = 1.51

    def __init__(self):
        self._prg_sein_pacing_registry: Dict[str, ProgressSearchIndexerPacingVectorRecord] = {}
        self._prg_sein_pacing_audit: List[str] = []

    def upsert_pacing_vector_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressSearchIndexerPacingVectorRecord:
        """Create or update PacingVector record with pace_ratio in search_indexer."""
        prg_sein_pacing_rec = ProgressSearchIndexerPacingVectorRecord(
            pacing_vector_id=rec_id,
            progress_sein_stage=stage,
            pace_ratio_sein=float(value),
        )
        self._prg_sein_pacing_registry[rec_id] = prg_sein_pacing_rec
        self._prg_sein_pacing_audit.append(f"PRG:sein:PacingVector:{rec_id}={value:.2f}")
        return prg_sein_pacing_rec

    def smooth_pacing_vector_series(self, prg_sein_pacing_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over PacingVector pace_ratio time series."""
        if not prg_sein_pacing_series:
            return {"entity": "PacingVector", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        prg_sein_pacing_ema = prg_sein_pacing_series[0] * self.PRG_PACING_VECTOR_FACTOR
        prg_sein_pacing_prev = prg_sein_pacing_ema
        for prg_sein_pacing_pt in prg_sein_pacing_series[1:]:
            prg_sein_pacing_prev = prg_sein_pacing_ema
            prg_sein_pacing_adj = (prg_sein_pacing_pt * self.PRG_PACING_VECTOR_FACTOR) + 3.9
            prg_sein_pacing_ema = (alpha * prg_sein_pacing_adj) + ((1.0 - alpha) * prg_sein_pacing_ema)
        return {
            "entity": "PacingVector",
            "metric": "pace_ratio",
            "ema": round(prg_sein_pacing_ema, 4),
            "slope": round(prg_sein_pacing_ema - prg_sein_pacing_prev, 4),
        }

    def filter_pacing_vector_above_sein(self, min_pace_ratio: float = 14.5) -> List[ProgressSearchIndexerPacingVectorRecord]:
        """Return PacingVector records in search_indexer where pace_ratio_sein >= threshold."""
        return [r for r in self._prg_sein_pacing_registry.values() if r.pace_ratio_sein >= min_pace_ratio]

    def export_pacing_vector_snapshot_sein(self) -> str:
        """Serialize PacingVector search_indexer registry state as JSON snapshot."""
        prg_sein_pacing_rows = [
            {
                "id": r.pacing_vector_id,
                "stage": r.progress_sein_stage,
                "pace_ratio": r.pace_ratio_sein,
                "score": r.compute_pacing_vector_score_sein(),
            }
            for r in self._prg_sein_pacing_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "search_indexer", "entity": "PacingVector", "rows": prg_sein_pacing_rows}, indent=2)

@dataclass
class ProgressSearchIndexerMilestoneTickRecord:
    """Full-Text Search Indexer record for MilestoneTick in Progress (PRG)."""
    milestone_tick_id: str
    progress_sein_stage: str = "ON_TRACK"
    remaining_hrs_sein: float = 25.7
    prg_sein_milest_tags: List[str] = field(default_factory=lambda: ["PRG", "sein", "milestone_tick"])
    prg_sein_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_tick_score_sein(self, weight: float = 1.68) -> float:
        """Evaluate sein weighted remaining_hrs score for MilestoneTick."""
        prg_sein_milest_raw = (self.remaining_hrs_sein * weight) + 3.7
        prg_sein_milest_clamped = max(22.0, min(182.0, prg_sein_milest_raw))
        return round(prg_sein_milest_clamped, 4)

    def validate_milestone_tick_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneTick search_indexer invariants and remaining_hrs bounds [22.0, 182.0]."""
        prg_sein_milest_issues: List[str] = []
        if not self.milestone_tick_id:
            prg_sein_milest_issues.append("PRG-sein-03: missing milestone_tick_id")
        if self.remaining_hrs_sein < 22.0 or self.remaining_hrs_sein > 182.0:
            prg_sein_milest_issues.append(f"PRG-sein-03: remaining_hrs={self.remaining_hrs_sein} outside [22.0, 182.0]")
        if self.progress_sein_stage not in PRG_SEARCH_INDEXER_STATES:
            prg_sein_milest_issues.append(f"PRG-sein-03: invalid stage {self.progress_sein_stage}")
        return len(prg_sein_milest_issues) == 0, prg_sein_milest_issues


class ProgressSearchIndexerMilestoneTickProcessor:
    """Full-Text Search Indexer processor for MilestoneTick within Progress (PRG)."""

    PRG_MILESTONE_TICK_LIMIT = 182
    PRG_MILESTONE_TICK_FACTOR = 1.68

    def __init__(self):
        self._prg_sein_milest_registry: Dict[str, ProgressSearchIndexerMilestoneTickRecord] = {}
        self._prg_sein_milest_audit: List[str] = []

    def upsert_milestone_tick_sein(self, rec_id: str, value: float, stage: str = "ON_TRACK") -> ProgressSearchIndexerMilestoneTickRecord:
        """Create or update MilestoneTick record with remaining_hrs in search_indexer."""
        prg_sein_milest_rec = ProgressSearchIndexerMilestoneTickRecord(
            milestone_tick_id=rec_id,
            progress_sein_stage=stage,
            remaining_hrs_sein=float(value),
        )
        self._prg_sein_milest_registry[rec_id] = prg_sein_milest_rec
        self._prg_sein_milest_audit.append(f"PRG:sein:MilestoneTick:{rec_id}={value:.2f}")
        return prg_sein_milest_rec

    def quantiles_milestone_tick_band(self, prg_sein_milest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MilestoneTick remaining_hrs."""
        if not prg_sein_milest_values:
            return {"entity": "MilestoneTick", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prg_sein_milest_sorted = sorted(round(v * self.PRG_MILESTONE_TICK_FACTOR + 3.7, 4) for v in prg_sein_milest_values)
        prg_sein_milest_k = len(prg_sein_milest_sorted) - 1
        prg_sein_milest_p25 = prg_sein_milest_sorted[int(0.25 * prg_sein_milest_k)]
        prg_sein_milest_p50 = prg_sein_milest_sorted[int(0.50 * prg_sein_milest_k)]
        prg_sein_milest_p90 = prg_sein_milest_sorted[int(0.90 * prg_sein_milest_k)]
        return {
            "entity": "MilestoneTick",
            "metric": "remaining_hrs",
            "p25": prg_sein_milest_p25,
            "p50": prg_sein_milest_p50,
            "p90": prg_sein_milest_p90,
        }

    def filter_milestone_tick_above_sein(self, min_remaining_hrs: float = 29.0) -> List[ProgressSearchIndexerMilestoneTickRecord]:
        """Return MilestoneTick records in search_indexer where remaining_hrs_sein >= threshold."""
        return [r for r in self._prg_sein_milest_registry.values() if r.remaining_hrs_sein >= min_remaining_hrs]

    def export_milestone_tick_snapshot_sein(self) -> str:
        """Serialize MilestoneTick search_indexer registry state as JSON snapshot."""
        prg_sein_milest_rows = [
            {
                "id": r.milestone_tick_id,
                "stage": r.progress_sein_stage,
                "remaining_hrs": r.remaining_hrs_sein,
                "score": r.compute_milestone_tick_score_sein(),
            }
            for r in self._prg_sein_milest_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "search_indexer", "entity": "MilestoneTick", "rows": prg_sein_milest_rows}, indent=2)

@dataclass
class ProgressSearchIndexerCompletionRollupRecord:
    """Full-Text Search Indexer record for CompletionRollup in Progress (PRG)."""
    completion_rollup_id: str
    progress_sein_stage: str = "FINISHED"
    consistency_sein: float = 11.5
    prg_sein_comple_tags: List[str] = field(default_factory=lambda: ["PRG", "sein", "completion_rollup"])
    prg_sein_comple_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_completion_rollup_score_sein(self, weight: float = 1.0) -> float:
        """Evaluate sein weighted consistency score for CompletionRollup."""
        prg_sein_comple_raw = (self.consistency_sein * weight) + 3.5
        prg_sein_comple_clamped = max(8.0, min(61.0, prg_sein_comple_raw))
        return round(prg_sein_comple_clamped, 4)

    def validate_completion_rollup_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CompletionRollup search_indexer invariants and consistency bounds [8.0, 61.0]."""
        prg_sein_comple_issues: List[str] = []
        if not self.completion_rollup_id:
            prg_sein_comple_issues.append("PRG-sein-04: missing completion_rollup_id")
        if self.consistency_sein < 8.0 or self.consistency_sein > 61.0:
            prg_sein_comple_issues.append(f"PRG-sein-04: consistency={self.consistency_sein} outside [8.0, 61.0]")
        if self.progress_sein_stage not in PRG_SEARCH_INDEXER_STATES:
            prg_sein_comple_issues.append(f"PRG-sein-04: invalid stage {self.progress_sein_stage}")
        return len(prg_sein_comple_issues) == 0, prg_sein_comple_issues


class ProgressSearchIndexerCompletionRollupProcessor:
    """Full-Text Search Indexer processor for CompletionRollup within Progress (PRG)."""

    PRG_COMPLETION_ROLLUP_LIMIT = 61
    PRG_COMPLETION_ROLLUP_FACTOR = 1.0

    def __init__(self):
        self._prg_sein_comple_registry: Dict[str, ProgressSearchIndexerCompletionRollupRecord] = {}
        self._prg_sein_comple_audit: List[str] = []

    def upsert_completion_rollup_sein(self, rec_id: str, value: float, stage: str = "FINISHED") -> ProgressSearchIndexerCompletionRollupRecord:
        """Create or update CompletionRollup record with consistency in search_indexer."""
        prg_sein_comple_rec = ProgressSearchIndexerCompletionRollupRecord(
            completion_rollup_id=rec_id,
            progress_sein_stage=stage,
            consistency_sein=float(value),
        )
        self._prg_sein_comple_registry[rec_id] = prg_sein_comple_rec
        self._prg_sein_comple_audit.append(f"PRG:sein:CompletionRollup:{rec_id}={value:.2f}")
        return prg_sein_comple_rec

    def audit_completion_rollup_drift(self, prg_sein_comple_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CompletionRollup threshold drift and integrity digest."""
        prg_sein_comple_breaches = [x for x in prg_sein_comple_obs if x < 8.0 or x > 61.0]
        prg_sein_comple_digest_src = f"PRG:sein:CompletionRollup:{len(prg_sein_comple_obs)}:{len(prg_sein_comple_breaches)}"
        prg_sein_comple_digest = hashlib.sha256(prg_sein_comple_digest_src.encode("utf-8")).hexdigest()[:16]
        prg_sein_comple_ratio = round(len(prg_sein_comple_breaches) / float(len(prg_sein_comple_obs)), 4) if prg_sein_comple_obs else 0.0
        return {
            "entity": "CompletionRollup",
            "total": len(prg_sein_comple_obs),
            "breaches": len(prg_sein_comple_breaches),
            "breach_ratio": prg_sein_comple_ratio,
            "digest": prg_sein_comple_digest,
        }

    def filter_completion_rollup_above_sein(self, min_consistency: float = 18.5) -> List[ProgressSearchIndexerCompletionRollupRecord]:
        """Return CompletionRollup records in search_indexer where consistency_sein >= threshold."""
        return [r for r in self._prg_sein_comple_registry.values() if r.consistency_sein >= min_consistency]

    def export_completion_rollup_snapshot_sein(self) -> str:
        """Serialize CompletionRollup search_indexer registry state as JSON snapshot."""
        prg_sein_comple_rows = [
            {
                "id": r.completion_rollup_id,
                "stage": r.progress_sein_stage,
                "consistency": r.consistency_sein,
                "score": r.compute_completion_rollup_score_sein(),
            }
            for r in self._prg_sein_comple_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "search_indexer", "entity": "CompletionRollup", "rows": prg_sein_comple_rows}, indent=2)

@dataclass
class ProgressSearchIndexerStreakPulseRecord:
    """Full-Text Search Indexer record for StreakPulse in Progress (PRG)."""
    streak_pulse_id: str
    progress_sein_stage: str = "NOT_STARTED"
    completion_pct_sein: float = 22.3
    prg_sein_streak_tags: List[str] = field(default_factory=lambda: ["PRG", "sein", "streak_pulse"])
    prg_sein_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_pulse_score_sein(self, weight: float = 1.17) -> float:
        """Evaluate sein weighted completion_pct score for StreakPulse."""
        prg_sein_streak_raw = (self.completion_pct_sein * weight) + 3.3
        prg_sein_streak_clamped = max(19.0, min(90.0, prg_sein_streak_raw))
        return round(prg_sein_streak_clamped, 4)

    def validate_streak_pulse_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StreakPulse search_indexer invariants and completion_pct bounds [19.0, 90.0]."""
        prg_sein_streak_issues: List[str] = []
        if not self.streak_pulse_id:
            prg_sein_streak_issues.append("PRG-sein-05: missing streak_pulse_id")
        if self.completion_pct_sein < 19.0 or self.completion_pct_sein > 90.0:
            prg_sein_streak_issues.append(f"PRG-sein-05: completion_pct={self.completion_pct_sein} outside [19.0, 90.0]")
        if self.progress_sein_stage not in PRG_SEARCH_INDEXER_STATES:
            prg_sein_streak_issues.append(f"PRG-sein-05: invalid stage {self.progress_sein_stage}")
        return len(prg_sein_streak_issues) == 0, prg_sein_streak_issues


class ProgressSearchIndexerStreakPulseProcessor:
    """Full-Text Search Indexer processor for StreakPulse within Progress (PRG)."""

    PRG_STREAK_PULSE_LIMIT = 90
    PRG_STREAK_PULSE_FACTOR = 1.17

    def __init__(self):
        self._prg_sein_streak_registry: Dict[str, ProgressSearchIndexerStreakPulseRecord] = {}
        self._prg_sein_streak_audit: List[str] = []

    def upsert_streak_pulse_sein(self, rec_id: str, value: float, stage: str = "NOT_STARTED") -> ProgressSearchIndexerStreakPulseRecord:
        """Create or update StreakPulse record with completion_pct in search_indexer."""
        prg_sein_streak_rec = ProgressSearchIndexerStreakPulseRecord(
            streak_pulse_id=rec_id,
            progress_sein_stage=stage,
            completion_pct_sein=float(value),
        )
        self._prg_sein_streak_registry[rec_id] = prg_sein_streak_rec
        self._prg_sein_streak_audit.append(f"PRG:sein:StreakPulse:{rec_id}={value:.2f}")
        return prg_sein_streak_rec

    def entropy_streak_pulse_buckets(self, prg_sein_streak_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for StreakPulse."""
        if not prg_sein_streak_points:
            return {"entity": "StreakPulse", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        prg_sein_streak_lo, prg_sein_streak_hi = min(prg_sein_streak_points), max(prg_sein_streak_points)
        prg_sein_streak_span = (prg_sein_streak_hi - prg_sein_streak_lo) or 1.0
        prg_sein_streak_hist = [0] * bins
        for prg_sein_streak_p in prg_sein_streak_points:
            prg_sein_streak_bi = min(bins - 1, int(((prg_sein_streak_p - prg_sein_streak_lo) / prg_sein_streak_span) * bins))
            prg_sein_streak_hist[prg_sein_streak_bi] += 1
        prg_sein_streak_tot = float(len(prg_sein_streak_points))
        prg_sein_streak_ent = -sum((c / prg_sein_streak_tot) * math.log2(c / prg_sein_streak_tot) for c in prg_sein_streak_hist if c > 0)
        return {
            "entity": "StreakPulse",
            "bins": prg_sein_streak_hist,
            "entropy": round(prg_sein_streak_ent, 4),
        }

    def filter_streak_pulse_above_sein(self, min_completion_pct: float = 33.0) -> List[ProgressSearchIndexerStreakPulseRecord]:
        """Return StreakPulse records in search_indexer where completion_pct_sein >= threshold."""
        return [r for r in self._prg_sein_streak_registry.values() if r.completion_pct_sein >= min_completion_pct]

    def export_streak_pulse_snapshot_sein(self) -> str:
        """Serialize StreakPulse search_indexer registry state as JSON snapshot."""
        prg_sein_streak_rows = [
            {
                "id": r.streak_pulse_id,
                "stage": r.progress_sein_stage,
                "completion_pct": r.completion_pct_sein,
                "score": r.compute_streak_pulse_score_sein(),
            }
            for r in self._prg_sein_streak_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "search_indexer", "entity": "StreakPulse", "rows": prg_sein_streak_rows}, indent=2)

@dataclass
class ProgressSearchIndexerGoalTargetRecord:
    """Full-Text Search Indexer record for GoalTarget in Progress (PRG)."""
    goal_target_id: str
    progress_sein_stage: str = "ACTIVE"
    pace_ratio_sein: float = 8.1
    prg_sein_goal_t_tags: List[str] = field(default_factory=lambda: ["PRG", "sein", "goal_target"])
    prg_sein_goal_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_goal_target_score_sein(self, weight: float = 1.34) -> float:
        """Evaluate sein weighted pace_ratio score for GoalTarget."""
        prg_sein_goal_t_raw = (self.pace_ratio_sein * weight) + 3.1
        prg_sein_goal_t_clamped = max(5.0, min(119.0, prg_sein_goal_t_raw))
        return round(prg_sein_goal_t_clamped, 4)

    def validate_goal_target_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GoalTarget search_indexer invariants and pace_ratio bounds [5.0, 119.0]."""
        prg_sein_goal_t_issues: List[str] = []
        if not self.goal_target_id:
            prg_sein_goal_t_issues.append("PRG-sein-06: missing goal_target_id")
        if self.pace_ratio_sein < 5.0 or self.pace_ratio_sein > 119.0:
            prg_sein_goal_t_issues.append(f"PRG-sein-06: pace_ratio={self.pace_ratio_sein} outside [5.0, 119.0]")
        if self.progress_sein_stage not in PRG_SEARCH_INDEXER_STATES:
            prg_sein_goal_t_issues.append(f"PRG-sein-06: invalid stage {self.progress_sein_stage}")
        return len(prg_sein_goal_t_issues) == 0, prg_sein_goal_t_issues


class ProgressSearchIndexerGoalTargetProcessor:
    """Full-Text Search Indexer processor for GoalTarget within Progress (PRG)."""

    PRG_GOAL_TARGET_LIMIT = 119
    PRG_GOAL_TARGET_FACTOR = 1.34

    def __init__(self):
        self._prg_sein_goal_t_registry: Dict[str, ProgressSearchIndexerGoalTargetRecord] = {}
        self._prg_sein_goal_t_audit: List[str] = []

    def upsert_goal_target_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> ProgressSearchIndexerGoalTargetRecord:
        """Create or update GoalTarget record with pace_ratio in search_indexer."""
        prg_sein_goal_t_rec = ProgressSearchIndexerGoalTargetRecord(
            goal_target_id=rec_id,
            progress_sein_stage=stage,
            pace_ratio_sein=float(value),
        )
        self._prg_sein_goal_t_registry[rec_id] = prg_sein_goal_t_rec
        self._prg_sein_goal_t_audit.append(f"PRG:sein:GoalTarget:{rec_id}={value:.2f}")
        return prg_sein_goal_t_rec

    def evaluate_goal_target_cohort(self, prg_sein_goal_t_samples: List[float]) -> Dict[str, Any]:
        """Compute GoalTarget cohort dispersion and z-score outlier count."""
        if not prg_sein_goal_t_samples:
            return {"entity": "GoalTarget", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prg_sein_goal_t_scaled = [round((v * self.PRG_GOAL_TARGET_FACTOR) + 3.1, 4) for v in prg_sein_goal_t_samples]
        prg_sein_goal_t_n = len(prg_sein_goal_t_scaled)
        prg_sein_goal_t_mean = sum(prg_sein_goal_t_scaled) / float(prg_sein_goal_t_n)
        prg_sein_goal_t_var = sum((x - prg_sein_goal_t_mean) ** 2 for x in prg_sein_goal_t_scaled) / float(prg_sein_goal_t_n)
        prg_sein_goal_t_std = math.sqrt(prg_sein_goal_t_var) or 1e-6
        prg_sein_goal_t_outliers = sum(1 for x in prg_sein_goal_t_scaled if abs(x - prg_sein_goal_t_mean) > 2.0 * prg_sein_goal_t_std)
        return {
            "entity": "GoalTarget",
            "metric": "pace_ratio",
            "count": prg_sein_goal_t_n,
            "mean": round(prg_sein_goal_t_mean, 4),
            "std_dev": round(prg_sein_goal_t_std, 4),
            "outliers": prg_sein_goal_t_outliers,
        }

    def filter_goal_target_above_sein(self, min_pace_ratio: float = 22.5) -> List[ProgressSearchIndexerGoalTargetRecord]:
        """Return GoalTarget records in search_indexer where pace_ratio_sein >= threshold."""
        return [r for r in self._prg_sein_goal_t_registry.values() if r.pace_ratio_sein >= min_pace_ratio]

    def export_goal_target_snapshot_sein(self) -> str:
        """Serialize GoalTarget search_indexer registry state as JSON snapshot."""
        prg_sein_goal_t_rows = [
            {
                "id": r.goal_target_id,
                "stage": r.progress_sein_stage,
                "pace_ratio": r.pace_ratio_sein,
                "score": r.compute_goal_target_score_sein(),
            }
            for r in self._prg_sein_goal_t_registry.values()
        ]
        return json.dumps({"domain": "progress", "module": "search_indexer", "entity": "GoalTarget", "rows": prg_sein_goal_t_rows}, indent=2)
