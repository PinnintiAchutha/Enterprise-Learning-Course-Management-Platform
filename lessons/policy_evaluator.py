"""Enterprise LMS Lessons: Institutional Policy Evaluator.

Domain Code: LSN | Module: lessons.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_POLICY_EVALUATOR_VERSION = "2.6.4"
LSN_POLICY_EVALUATOR_SEED = 304
LSN_POLICY_EVALUATOR_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_POLICY_EVALUATOR_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsPolicyEvaluatorDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.29
    scroll_depth: float = 1.2
    checkpoint_pct: float = 44.0
    media_bitrate: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_policy_evaluator_304"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_lsn_map(self) -> Dict[str, Any]:
        """Convert MediaUnit descriptor to canonical dictionary."""
        return {
            "lessons_uid": self.lessons_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "read_minutes": self.read_minutes,
            "scroll_depth": self.scroll_depth,
            "checkpoint_pct": self.checkpoint_pct,
            "media_bitrate": self.media_bitrate,
            "signature": self.signature_lsn(),
        }

class LessonsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Lessons (LSN)."""

    def __init__(self, capacity: int = 404):
        self.capacity = capacity
        self._lessons_policy_evaluator_items: Dict[str, LessonsPolicyEvaluatorDescriptor] = {}
        self._lessons_policy_evaluator_events: List[str] = []

    def register_media_unit_lsn(self, item: LessonsPolicyEvaluatorDescriptor) -> LessonsPolicyEvaluatorDescriptor:
        """Register MediaUnit descriptor inside Lessons policy_evaluator."""
        uid = item.lessons_uid
        self._lessons_policy_evaluator_items[uid] = item
        self._lessons_policy_evaluator_events.append(f"LSN:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_reading_estimate_lsn(self) -> Dict[str, Any]:
        """Summarize read_minutes and scroll_depth across registered ReadingEstimate records."""
        items = list(self._lessons_policy_evaluator_items.values())
        if not items:
            return {"domain": "lessons", "archetype": "policy_evaluator", "count": 0, "read_minutes_avg": 0.0}
        avg_m0 = sum(getattr(it, "read_minutes", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scroll_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "lessons",
            "archetype": "policy_evaluator",
            "count": len(items),
            "read_minutes_avg": round(avg_m0, 4),
            "scroll_depth_avg": round(avg_m1, 4),
        }

@dataclass
class LessonsPolicyEvaluatorMediaUnitRecord:
    """Institutional Policy Evaluator record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_poev_stage: str = "AUTHORED"
    read_minutes_poev: float = 6.9
    lsn_poev_media__tags: List[str] = field(default_factory=lambda: ["LSN", "poev", "media_unit"])
    lsn_poev_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_poev(self, weight: float = 1.49) -> float:
        """Evaluate poev weighted read_minutes score for MediaUnit."""
        lsn_poev_media__raw = (self.read_minutes_poev * weight) + 1.9
        lsn_poev_media__clamped = max(5.0, min(54.0, lsn_poev_media__raw))
        return round(lsn_poev_media__clamped, 4)

    def validate_media_unit_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit policy_evaluator invariants and read_minutes bounds [5.0, 54.0]."""
        lsn_poev_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_poev_media__issues.append("LSN-poev-01: missing media_unit_id")
        if self.read_minutes_poev < 5.0 or self.read_minutes_poev > 54.0:
            lsn_poev_media__issues.append(f"LSN-poev-01: read_minutes={self.read_minutes_poev} outside [5.0, 54.0]")
        if self.lessons_poev_stage not in LSN_POLICY_EVALUATOR_STATES:
            lsn_poev_media__issues.append(f"LSN-poev-01: invalid stage {self.lessons_poev_stage}")
        return len(lsn_poev_media__issues) == 0, lsn_poev_media__issues


class LessonsPolicyEvaluatorMediaUnitProcessor:
    """Institutional Policy Evaluator processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 54
    LSN_MEDIA_UNIT_FACTOR = 1.49

    def __init__(self):
        self._lsn_poev_media__registry: Dict[str, LessonsPolicyEvaluatorMediaUnitRecord] = {}
        self._lsn_poev_media__audit: List[str] = []

    def upsert_media_unit_poev(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsPolicyEvaluatorMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in policy_evaluator."""
        lsn_poev_media__rec = LessonsPolicyEvaluatorMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_poev_stage=stage,
            read_minutes_poev=float(value),
        )
        self._lsn_poev_media__registry[rec_id] = lsn_poev_media__rec
        self._lsn_poev_media__audit.append(f"LSN:poev:MediaUnit:{rec_id}={value:.2f}")
        return lsn_poev_media__rec

    def smooth_media_unit_series(self, lsn_poev_media__series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over MediaUnit read_minutes time series."""
        if not lsn_poev_media__series:
            return {"entity": "MediaUnit", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        lsn_poev_media__ema = lsn_poev_media__series[0] * self.LSN_MEDIA_UNIT_FACTOR
        lsn_poev_media__prev = lsn_poev_media__ema
        for lsn_poev_media__pt in lsn_poev_media__series[1:]:
            lsn_poev_media__prev = lsn_poev_media__ema
            lsn_poev_media__adj = (lsn_poev_media__pt * self.LSN_MEDIA_UNIT_FACTOR) + 1.9
            lsn_poev_media__ema = (alpha * lsn_poev_media__adj) + ((1.0 - alpha) * lsn_poev_media__ema)
        return {
            "entity": "MediaUnit",
            "metric": "read_minutes",
            "ema": round(lsn_poev_media__ema, 4),
            "slope": round(lsn_poev_media__ema - lsn_poev_media__prev, 4),
        }

    def filter_media_unit_above_poev(self, min_read_minutes: float = 5.0) -> List[LessonsPolicyEvaluatorMediaUnitRecord]:
        """Return MediaUnit records in policy_evaluator where read_minutes_poev >= threshold."""
        return [r for r in self._lsn_poev_media__registry.values() if r.read_minutes_poev >= min_read_minutes]

    def export_media_unit_snapshot_poev(self) -> str:
        """Serialize MediaUnit policy_evaluator registry state as JSON snapshot."""
        lsn_poev_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_poev_stage,
                "read_minutes": r.read_minutes_poev,
                "score": r.compute_media_unit_score_poev(),
            }
            for r in self._lsn_poev_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "policy_evaluator", "entity": "MediaUnit", "rows": lsn_poev_media__rows}, indent=2)

@dataclass
class LessonsPolicyEvaluatorReadingEstimateRecord:
    """Institutional Policy Evaluator record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_poev_stage: str = "REVIEWED"
    scroll_depth_poev: float = 20.1
    lsn_poev_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "poev", "reading_estimate"])
    lsn_poev_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_poev(self, weight: float = 1.66) -> float:
        """Evaluate poev weighted scroll_depth score for ReadingEstimate."""
        lsn_poev_readin_raw = (self.scroll_depth_poev * weight) + 4.1
        lsn_poev_readin_clamped = max(16.0, min(83.0, lsn_poev_readin_raw))
        return round(lsn_poev_readin_clamped, 4)

    def validate_reading_estimate_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate policy_evaluator invariants and scroll_depth bounds [16.0, 83.0]."""
        lsn_poev_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_poev_readin_issues.append("LSN-poev-02: missing reading_estimate_id")
        if self.scroll_depth_poev < 16.0 or self.scroll_depth_poev > 83.0:
            lsn_poev_readin_issues.append(f"LSN-poev-02: scroll_depth={self.scroll_depth_poev} outside [16.0, 83.0]")
        if self.lessons_poev_stage not in LSN_POLICY_EVALUATOR_STATES:
            lsn_poev_readin_issues.append(f"LSN-poev-02: invalid stage {self.lessons_poev_stage}")
        return len(lsn_poev_readin_issues) == 0, lsn_poev_readin_issues


class LessonsPolicyEvaluatorReadingEstimateProcessor:
    """Institutional Policy Evaluator processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 83
    LSN_READING_ESTIMATE_FACTOR = 1.66

    def __init__(self):
        self._lsn_poev_readin_registry: Dict[str, LessonsPolicyEvaluatorReadingEstimateRecord] = {}
        self._lsn_poev_readin_audit: List[str] = []

    def upsert_reading_estimate_poev(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsPolicyEvaluatorReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in policy_evaluator."""
        lsn_poev_readin_rec = LessonsPolicyEvaluatorReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_poev_stage=stage,
            scroll_depth_poev=float(value),
        )
        self._lsn_poev_readin_registry[rec_id] = lsn_poev_readin_rec
        self._lsn_poev_readin_audit.append(f"LSN:poev:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_poev_readin_rec

    def quantiles_reading_estimate_band(self, lsn_poev_readin_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReadingEstimate scroll_depth."""
        if not lsn_poev_readin_values:
            return {"entity": "ReadingEstimate", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_poev_readin_sorted = sorted(round(v * self.LSN_READING_ESTIMATE_FACTOR + 4.1, 4) for v in lsn_poev_readin_values)
        lsn_poev_readin_k = len(lsn_poev_readin_sorted) - 1
        lsn_poev_readin_p25 = lsn_poev_readin_sorted[int(0.25 * lsn_poev_readin_k)]
        lsn_poev_readin_p50 = lsn_poev_readin_sorted[int(0.50 * lsn_poev_readin_k)]
        lsn_poev_readin_p90 = lsn_poev_readin_sorted[int(0.90 * lsn_poev_readin_k)]
        return {
            "entity": "ReadingEstimate",
            "metric": "scroll_depth",
            "p25": lsn_poev_readin_p25,
            "p50": lsn_poev_readin_p50,
            "p90": lsn_poev_readin_p90,
        }

    def filter_reading_estimate_above_poev(self, min_scroll_depth: float = 19.5) -> List[LessonsPolicyEvaluatorReadingEstimateRecord]:
        """Return ReadingEstimate records in policy_evaluator where scroll_depth_poev >= threshold."""
        return [r for r in self._lsn_poev_readin_registry.values() if r.scroll_depth_poev >= min_scroll_depth]

    def export_reading_estimate_snapshot_poev(self) -> str:
        """Serialize ReadingEstimate policy_evaluator registry state as JSON snapshot."""
        lsn_poev_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_poev_stage,
                "scroll_depth": r.scroll_depth_poev,
                "score": r.compute_reading_estimate_score_poev(),
            }
            for r in self._lsn_poev_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "policy_evaluator", "entity": "ReadingEstimate", "rows": lsn_poev_readin_rows}, indent=2)

@dataclass
class LessonsPolicyEvaluatorLabCheckpointRecord:
    """Institutional Policy Evaluator record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_poev_stage: str = "PUBLISHED"
    checkpoint_pct_poev: float = 3.6
    lsn_poev_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "poev", "lab_checkpoint"])
    lsn_poev_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_poev(self, weight: float = 1.83) -> float:
        """Evaluate poev weighted checkpoint_pct score for LabCheckpoint."""
        lsn_poev_lab_ch_raw = (self.checkpoint_pct_poev * weight) + 1.6
        lsn_poev_lab_ch_clamped = max(2.0, min(112.0, lsn_poev_lab_ch_raw))
        return round(lsn_poev_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint policy_evaluator invariants and checkpoint_pct bounds [2.0, 112.0]."""
        lsn_poev_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_poev_lab_ch_issues.append("LSN-poev-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_poev < 2.0 or self.checkpoint_pct_poev > 112.0:
            lsn_poev_lab_ch_issues.append(f"LSN-poev-03: checkpoint_pct={self.checkpoint_pct_poev} outside [2.0, 112.0]")
        if self.lessons_poev_stage not in LSN_POLICY_EVALUATOR_STATES:
            lsn_poev_lab_ch_issues.append(f"LSN-poev-03: invalid stage {self.lessons_poev_stage}")
        return len(lsn_poev_lab_ch_issues) == 0, lsn_poev_lab_ch_issues


class LessonsPolicyEvaluatorLabCheckpointProcessor:
    """Institutional Policy Evaluator processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 112
    LSN_LAB_CHECKPOINT_FACTOR = 1.83

    def __init__(self):
        self._lsn_poev_lab_ch_registry: Dict[str, LessonsPolicyEvaluatorLabCheckpointRecord] = {}
        self._lsn_poev_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_poev(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsPolicyEvaluatorLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in policy_evaluator."""
        lsn_poev_lab_ch_rec = LessonsPolicyEvaluatorLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_poev_stage=stage,
            checkpoint_pct_poev=float(value),
        )
        self._lsn_poev_lab_ch_registry[rec_id] = lsn_poev_lab_ch_rec
        self._lsn_poev_lab_ch_audit.append(f"LSN:poev:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_poev_lab_ch_rec

    def audit_lab_checkpoint_drift(self, lsn_poev_lab_ch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LabCheckpoint threshold drift and integrity digest."""
        lsn_poev_lab_ch_breaches = [x for x in lsn_poev_lab_ch_obs if x < 2.0 or x > 112.0]
        lsn_poev_lab_ch_digest_src = f"LSN:poev:LabCheckpoint:{len(lsn_poev_lab_ch_obs)}:{len(lsn_poev_lab_ch_breaches)}"
        lsn_poev_lab_ch_digest = hashlib.sha256(lsn_poev_lab_ch_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_poev_lab_ch_ratio = round(len(lsn_poev_lab_ch_breaches) / float(len(lsn_poev_lab_ch_obs)), 4) if lsn_poev_lab_ch_obs else 0.0
        return {
            "entity": "LabCheckpoint",
            "total": len(lsn_poev_lab_ch_obs),
            "breaches": len(lsn_poev_lab_ch_breaches),
            "breach_ratio": lsn_poev_lab_ch_ratio,
            "digest": lsn_poev_lab_ch_digest,
        }

    def filter_lab_checkpoint_above_poev(self, min_checkpoint_pct: float = 9.0) -> List[LessonsPolicyEvaluatorLabCheckpointRecord]:
        """Return LabCheckpoint records in policy_evaluator where checkpoint_pct_poev >= threshold."""
        return [r for r in self._lsn_poev_lab_ch_registry.values() if r.checkpoint_pct_poev >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_poev(self) -> str:
        """Serialize LabCheckpoint policy_evaluator registry state as JSON snapshot."""
        lsn_poev_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_poev_stage,
                "checkpoint_pct": r.checkpoint_pct_poev,
                "score": r.compute_lab_checkpoint_score_poev(),
            }
            for r in self._lsn_poev_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "policy_evaluator", "entity": "LabCheckpoint", "rows": lsn_poev_lab_ch_rows}, indent=2)

@dataclass
class LessonsPolicyEvaluatorCaptionTrackRecord:
    """Institutional Policy Evaluator record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_poev_stage: str = "COMPLETED"
    media_bitrate_poev: float = 16.8
    lsn_poev_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "poev", "caption_track"])
    lsn_poev_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_poev(self, weight: float = 1.15) -> float:
        """Evaluate poev weighted media_bitrate score for CaptionTrack."""
        lsn_poev_captio_raw = (self.media_bitrate_poev * weight) + 3.8
        lsn_poev_captio_clamped = max(13.0, min(141.0, lsn_poev_captio_raw))
        return round(lsn_poev_captio_clamped, 4)

    def validate_caption_track_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack policy_evaluator invariants and media_bitrate bounds [13.0, 141.0]."""
        lsn_poev_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_poev_captio_issues.append("LSN-poev-04: missing caption_track_id")
        if self.media_bitrate_poev < 13.0 or self.media_bitrate_poev > 141.0:
            lsn_poev_captio_issues.append(f"LSN-poev-04: media_bitrate={self.media_bitrate_poev} outside [13.0, 141.0]")
        if self.lessons_poev_stage not in LSN_POLICY_EVALUATOR_STATES:
            lsn_poev_captio_issues.append(f"LSN-poev-04: invalid stage {self.lessons_poev_stage}")
        return len(lsn_poev_captio_issues) == 0, lsn_poev_captio_issues


class LessonsPolicyEvaluatorCaptionTrackProcessor:
    """Institutional Policy Evaluator processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 141
    LSN_CAPTION_TRACK_FACTOR = 1.15

    def __init__(self):
        self._lsn_poev_captio_registry: Dict[str, LessonsPolicyEvaluatorCaptionTrackRecord] = {}
        self._lsn_poev_captio_audit: List[str] = []

    def upsert_caption_track_poev(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsPolicyEvaluatorCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in policy_evaluator."""
        lsn_poev_captio_rec = LessonsPolicyEvaluatorCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_poev_stage=stage,
            media_bitrate_poev=float(value),
        )
        self._lsn_poev_captio_registry[rec_id] = lsn_poev_captio_rec
        self._lsn_poev_captio_audit.append(f"LSN:poev:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_poev_captio_rec

    def entropy_caption_track_buckets(self, lsn_poev_captio_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for CaptionTrack."""
        if not lsn_poev_captio_points:
            return {"entity": "CaptionTrack", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        lsn_poev_captio_lo, lsn_poev_captio_hi = min(lsn_poev_captio_points), max(lsn_poev_captio_points)
        lsn_poev_captio_span = (lsn_poev_captio_hi - lsn_poev_captio_lo) or 1.0
        lsn_poev_captio_hist = [0] * bins
        for lsn_poev_captio_p in lsn_poev_captio_points:
            lsn_poev_captio_bi = min(bins - 1, int(((lsn_poev_captio_p - lsn_poev_captio_lo) / lsn_poev_captio_span) * bins))
            lsn_poev_captio_hist[lsn_poev_captio_bi] += 1
        lsn_poev_captio_tot = float(len(lsn_poev_captio_points))
        lsn_poev_captio_ent = -sum((c / lsn_poev_captio_tot) * math.log2(c / lsn_poev_captio_tot) for c in lsn_poev_captio_hist if c > 0)
        return {
            "entity": "CaptionTrack",
            "bins": lsn_poev_captio_hist,
            "entropy": round(lsn_poev_captio_ent, 4),
        }

    def filter_caption_track_above_poev(self, min_media_bitrate: float = 23.5) -> List[LessonsPolicyEvaluatorCaptionTrackRecord]:
        """Return CaptionTrack records in policy_evaluator where media_bitrate_poev >= threshold."""
        return [r for r in self._lsn_poev_captio_registry.values() if r.media_bitrate_poev >= min_media_bitrate]

    def export_caption_track_snapshot_poev(self) -> str:
        """Serialize CaptionTrack policy_evaluator registry state as JSON snapshot."""
        lsn_poev_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_poev_stage,
                "media_bitrate": r.media_bitrate_poev,
                "score": r.compute_caption_track_score_poev(),
            }
            for r in self._lsn_poev_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "policy_evaluator", "entity": "CaptionTrack", "rows": lsn_poev_captio_rows}, indent=2)

@dataclass
class LessonsPolicyEvaluatorInteractiveStepRecord:
    """Institutional Policy Evaluator record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_poev_stage: str = "AUTHORED"
    read_minutes_poev: float = 25.3
    lsn_poev_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "poev", "interactive_step"])
    lsn_poev_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_poev(self, weight: float = 1.32) -> float:
        """Evaluate poev weighted read_minutes score for InteractiveStep."""
        lsn_poev_intera_raw = (self.read_minutes_poev * weight) + 1.3
        lsn_poev_intera_clamped = max(24.0, min(170.0, lsn_poev_intera_raw))
        return round(lsn_poev_intera_clamped, 4)

    def validate_interactive_step_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep policy_evaluator invariants and read_minutes bounds [24.0, 170.0]."""
        lsn_poev_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_poev_intera_issues.append("LSN-poev-05: missing interactive_step_id")
        if self.read_minutes_poev < 24.0 or self.read_minutes_poev > 170.0:
            lsn_poev_intera_issues.append(f"LSN-poev-05: read_minutes={self.read_minutes_poev} outside [24.0, 170.0]")
        if self.lessons_poev_stage not in LSN_POLICY_EVALUATOR_STATES:
            lsn_poev_intera_issues.append(f"LSN-poev-05: invalid stage {self.lessons_poev_stage}")
        return len(lsn_poev_intera_issues) == 0, lsn_poev_intera_issues


class LessonsPolicyEvaluatorInteractiveStepProcessor:
    """Institutional Policy Evaluator processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 170
    LSN_INTERACTIVE_STEP_FACTOR = 1.32

    def __init__(self):
        self._lsn_poev_intera_registry: Dict[str, LessonsPolicyEvaluatorInteractiveStepRecord] = {}
        self._lsn_poev_intera_audit: List[str] = []

    def upsert_interactive_step_poev(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsPolicyEvaluatorInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in policy_evaluator."""
        lsn_poev_intera_rec = LessonsPolicyEvaluatorInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_poev_stage=stage,
            read_minutes_poev=float(value),
        )
        self._lsn_poev_intera_registry[rec_id] = lsn_poev_intera_rec
        self._lsn_poev_intera_audit.append(f"LSN:poev:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_poev_intera_rec

    def evaluate_interactive_step_cohort(self, lsn_poev_intera_samples: List[float]) -> Dict[str, Any]:
        """Compute InteractiveStep cohort dispersion and z-score outlier count."""
        if not lsn_poev_intera_samples:
            return {"entity": "InteractiveStep", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_poev_intera_scaled = [round((v * self.LSN_INTERACTIVE_STEP_FACTOR) + 1.3, 4) for v in lsn_poev_intera_samples]
        lsn_poev_intera_n = len(lsn_poev_intera_scaled)
        lsn_poev_intera_mean = sum(lsn_poev_intera_scaled) / float(lsn_poev_intera_n)
        lsn_poev_intera_var = sum((x - lsn_poev_intera_mean) ** 2 for x in lsn_poev_intera_scaled) / float(lsn_poev_intera_n)
        lsn_poev_intera_std = math.sqrt(lsn_poev_intera_var) or 1e-6
        lsn_poev_intera_outliers = sum(1 for x in lsn_poev_intera_scaled if abs(x - lsn_poev_intera_mean) > 2.0 * lsn_poev_intera_std)
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "count": lsn_poev_intera_n,
            "mean": round(lsn_poev_intera_mean, 4),
            "std_dev": round(lsn_poev_intera_std, 4),
            "outliers": lsn_poev_intera_outliers,
        }

    def filter_interactive_step_above_poev(self, min_read_minutes: float = 38.0) -> List[LessonsPolicyEvaluatorInteractiveStepRecord]:
        """Return InteractiveStep records in policy_evaluator where read_minutes_poev >= threshold."""
        return [r for r in self._lsn_poev_intera_registry.values() if r.read_minutes_poev >= min_read_minutes]

    def export_interactive_step_snapshot_poev(self) -> str:
        """Serialize InteractiveStep policy_evaluator registry state as JSON snapshot."""
        lsn_poev_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_poev_stage,
                "read_minutes": r.read_minutes_poev,
                "score": r.compute_interactive_step_score_poev(),
            }
            for r in self._lsn_poev_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "policy_evaluator", "entity": "InteractiveStep", "rows": lsn_poev_intera_rows}, indent=2)

@dataclass
class LessonsPolicyEvaluatorBookmarkPinRecord:
    """Institutional Policy Evaluator record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_poev_stage: str = "REVIEWED"
    scroll_depth_poev: float = 13.5
    lsn_poev_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "poev", "bookmark_pin"])
    lsn_poev_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_poev(self, weight: float = 1.49) -> float:
        """Evaluate poev weighted scroll_depth score for BookmarkPin."""
        lsn_poev_bookma_raw = (self.scroll_depth_poev * weight) + 3.5
        lsn_poev_bookma_clamped = max(10.0, min(199.0, lsn_poev_bookma_raw))
        return round(lsn_poev_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin policy_evaluator invariants and scroll_depth bounds [10.0, 199.0]."""
        lsn_poev_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_poev_bookma_issues.append("LSN-poev-06: missing bookmark_pin_id")
        if self.scroll_depth_poev < 10.0 or self.scroll_depth_poev > 199.0:
            lsn_poev_bookma_issues.append(f"LSN-poev-06: scroll_depth={self.scroll_depth_poev} outside [10.0, 199.0]")
        if self.lessons_poev_stage not in LSN_POLICY_EVALUATOR_STATES:
            lsn_poev_bookma_issues.append(f"LSN-poev-06: invalid stage {self.lessons_poev_stage}")
        return len(lsn_poev_bookma_issues) == 0, lsn_poev_bookma_issues


class LessonsPolicyEvaluatorBookmarkPinProcessor:
    """Institutional Policy Evaluator processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 199
    LSN_BOOKMARK_PIN_FACTOR = 1.49

    def __init__(self):
        self._lsn_poev_bookma_registry: Dict[str, LessonsPolicyEvaluatorBookmarkPinRecord] = {}
        self._lsn_poev_bookma_audit: List[str] = []

    def upsert_bookmark_pin_poev(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsPolicyEvaluatorBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in policy_evaluator."""
        lsn_poev_bookma_rec = LessonsPolicyEvaluatorBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_poev_stage=stage,
            scroll_depth_poev=float(value),
        )
        self._lsn_poev_bookma_registry[rec_id] = lsn_poev_bookma_rec
        self._lsn_poev_bookma_audit.append(f"LSN:poev:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_poev_bookma_rec

    def smooth_bookmark_pin_series(self, lsn_poev_bookma_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over BookmarkPin scroll_depth time series."""
        if not lsn_poev_bookma_series:
            return {"entity": "BookmarkPin", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        lsn_poev_bookma_ema = lsn_poev_bookma_series[0] * self.LSN_BOOKMARK_PIN_FACTOR
        lsn_poev_bookma_prev = lsn_poev_bookma_ema
        for lsn_poev_bookma_pt in lsn_poev_bookma_series[1:]:
            lsn_poev_bookma_prev = lsn_poev_bookma_ema
            lsn_poev_bookma_adj = (lsn_poev_bookma_pt * self.LSN_BOOKMARK_PIN_FACTOR) + 3.5
            lsn_poev_bookma_ema = (alpha * lsn_poev_bookma_adj) + ((1.0 - alpha) * lsn_poev_bookma_ema)
        return {
            "entity": "BookmarkPin",
            "metric": "scroll_depth",
            "ema": round(lsn_poev_bookma_ema, 4),
            "slope": round(lsn_poev_bookma_ema - lsn_poev_bookma_prev, 4),
        }

    def filter_bookmark_pin_above_poev(self, min_scroll_depth: float = 27.5) -> List[LessonsPolicyEvaluatorBookmarkPinRecord]:
        """Return BookmarkPin records in policy_evaluator where scroll_depth_poev >= threshold."""
        return [r for r in self._lsn_poev_bookma_registry.values() if r.scroll_depth_poev >= min_scroll_depth]

    def export_bookmark_pin_snapshot_poev(self) -> str:
        """Serialize BookmarkPin policy_evaluator registry state as JSON snapshot."""
        lsn_poev_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_poev_stage,
                "scroll_depth": r.scroll_depth_poev,
                "score": r.compute_bookmark_pin_score_poev(),
            }
            for r in self._lsn_poev_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "policy_evaluator", "entity": "BookmarkPin", "rows": lsn_poev_bookma_rows}, indent=2)
