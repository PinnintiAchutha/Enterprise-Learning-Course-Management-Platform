"""Enterprise LMS Lessons: REST API Endpoint Controller.

Domain Code: LSN | Module: lessons.rest_controller
Implements request validation, route dispatch, and structured response envelopes for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_REST_CONTROLLER_VERSION = "2.6.0"
LSN_REST_CONTROLLER_SEED = 290
LSN_REST_CONTROLLER_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_REST_CONTROLLER_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsRestControllerDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.65
    scroll_depth: float = 2.0
    checkpoint_pct: float = 30.0
    media_bitrate: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_rest_controller_290"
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

class LessonsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Lessons (LSN)."""

    def __init__(self, capacity: int = 390):
        self.capacity = capacity
        self._lessons_rest_controller_items: Dict[str, LessonsRestControllerDescriptor] = {}
        self._lessons_rest_controller_events: List[str] = []

    def register_media_unit_lsn(self, item: LessonsRestControllerDescriptor) -> LessonsRestControllerDescriptor:
        """Register MediaUnit descriptor inside Lessons rest_controller."""
        uid = item.lessons_uid
        self._lessons_rest_controller_items[uid] = item
        self._lessons_rest_controller_events.append(f"LSN:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_reading_estimate_lsn(self) -> Dict[str, Any]:
        """Summarize read_minutes and scroll_depth across registered ReadingEstimate records."""
        items = list(self._lessons_rest_controller_items.values())
        if not items:
            return {"domain": "lessons", "archetype": "rest_controller", "count": 0, "read_minutes_avg": 0.0}
        avg_m0 = sum(getattr(it, "read_minutes", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scroll_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "lessons",
            "archetype": "rest_controller",
            "count": len(items),
            "read_minutes_avg": round(avg_m0, 4),
            "scroll_depth_avg": round(avg_m1, 4),
        }

@dataclass
class LessonsRestControllerMediaUnitRecord:
    """REST API Endpoint Controller record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_reco_stage: str = "AUTHORED"
    read_minutes_reco: float = 18.4
    lsn_reco_media__tags: List[str] = field(default_factory=lambda: ["LSN", "reco", "media_unit"])
    lsn_reco_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_reco(self, weight: float = 1.35) -> float:
        """Evaluate reco weighted read_minutes score for MediaUnit."""
        lsn_reco_media__raw = (self.read_minutes_reco * weight) + 2.4
        lsn_reco_media__clamped = max(16.0, min(190.0, lsn_reco_media__raw))
        return round(lsn_reco_media__clamped, 4)

    def validate_media_unit_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit rest_controller invariants and read_minutes bounds [16.0, 190.0]."""
        lsn_reco_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_reco_media__issues.append("LSN-reco-01: missing media_unit_id")
        if self.read_minutes_reco < 16.0 or self.read_minutes_reco > 190.0:
            lsn_reco_media__issues.append(f"LSN-reco-01: read_minutes={self.read_minutes_reco} outside [16.0, 190.0]")
        if self.lessons_reco_stage not in LSN_REST_CONTROLLER_STATES:
            lsn_reco_media__issues.append(f"LSN-reco-01: invalid stage {self.lessons_reco_stage}")
        return len(lsn_reco_media__issues) == 0, lsn_reco_media__issues


class LessonsRestControllerMediaUnitProcessor:
    """REST API Endpoint Controller processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 190
    LSN_MEDIA_UNIT_FACTOR = 1.35

    def __init__(self):
        self._lsn_reco_media__registry: Dict[str, LessonsRestControllerMediaUnitRecord] = {}
        self._lsn_reco_media__audit: List[str] = []

    def upsert_media_unit_reco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsRestControllerMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in rest_controller."""
        lsn_reco_media__rec = LessonsRestControllerMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_reco_stage=stage,
            read_minutes_reco=float(value),
        )
        self._lsn_reco_media__registry[rec_id] = lsn_reco_media__rec
        self._lsn_reco_media__audit.append(f"LSN:reco:MediaUnit:{rec_id}={value:.2f}")
        return lsn_reco_media__rec

    def entropy_media_unit_buckets(self, lsn_reco_media__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for MediaUnit."""
        if not lsn_reco_media__points:
            return {"entity": "MediaUnit", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        lsn_reco_media__lo, lsn_reco_media__hi = min(lsn_reco_media__points), max(lsn_reco_media__points)
        lsn_reco_media__span = (lsn_reco_media__hi - lsn_reco_media__lo) or 1.0
        lsn_reco_media__hist = [0] * bins
        for lsn_reco_media__p in lsn_reco_media__points:
            lsn_reco_media__bi = min(bins - 1, int(((lsn_reco_media__p - lsn_reco_media__lo) / lsn_reco_media__span) * bins))
            lsn_reco_media__hist[lsn_reco_media__bi] += 1
        lsn_reco_media__tot = float(len(lsn_reco_media__points))
        lsn_reco_media__ent = -sum((c / lsn_reco_media__tot) * math.log2(c / lsn_reco_media__tot) for c in lsn_reco_media__hist if c > 0)
        return {
            "entity": "MediaUnit",
            "bins": lsn_reco_media__hist,
            "entropy": round(lsn_reco_media__ent, 4),
        }

    def filter_media_unit_above_reco(self, min_read_minutes: float = 16.0) -> List[LessonsRestControllerMediaUnitRecord]:
        """Return MediaUnit records in rest_controller where read_minutes_reco >= threshold."""
        return [r for r in self._lsn_reco_media__registry.values() if r.read_minutes_reco >= min_read_minutes]

    def export_media_unit_snapshot_reco(self) -> str:
        """Serialize MediaUnit rest_controller registry state as JSON snapshot."""
        lsn_reco_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_reco_stage,
                "read_minutes": r.read_minutes_reco,
                "score": r.compute_media_unit_score_reco(),
            }
            for r in self._lsn_reco_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "rest_controller", "entity": "MediaUnit", "rows": lsn_reco_media__rows}, indent=2)

@dataclass
class LessonsRestControllerReadingEstimateRecord:
    """REST API Endpoint Controller record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_reco_stage: str = "REVIEWED"
    scroll_depth_reco: float = 5.2
    lsn_reco_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "reco", "reading_estimate"])
    lsn_reco_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_reco(self, weight: float = 1.52) -> float:
        """Evaluate reco weighted scroll_depth score for ReadingEstimate."""
        lsn_reco_readin_raw = (self.scroll_depth_reco * weight) + 3.2
        lsn_reco_readin_clamped = max(2.0, min(69.0, lsn_reco_readin_raw))
        return round(lsn_reco_readin_clamped, 4)

    def validate_reading_estimate_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate rest_controller invariants and scroll_depth bounds [2.0, 69.0]."""
        lsn_reco_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_reco_readin_issues.append("LSN-reco-02: missing reading_estimate_id")
        if self.scroll_depth_reco < 2.0 or self.scroll_depth_reco > 69.0:
            lsn_reco_readin_issues.append(f"LSN-reco-02: scroll_depth={self.scroll_depth_reco} outside [2.0, 69.0]")
        if self.lessons_reco_stage not in LSN_REST_CONTROLLER_STATES:
            lsn_reco_readin_issues.append(f"LSN-reco-02: invalid stage {self.lessons_reco_stage}")
        return len(lsn_reco_readin_issues) == 0, lsn_reco_readin_issues


class LessonsRestControllerReadingEstimateProcessor:
    """REST API Endpoint Controller processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 69
    LSN_READING_ESTIMATE_FACTOR = 1.52

    def __init__(self):
        self._lsn_reco_readin_registry: Dict[str, LessonsRestControllerReadingEstimateRecord] = {}
        self._lsn_reco_readin_audit: List[str] = []

    def upsert_reading_estimate_reco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsRestControllerReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in rest_controller."""
        lsn_reco_readin_rec = LessonsRestControllerReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_reco_stage=stage,
            scroll_depth_reco=float(value),
        )
        self._lsn_reco_readin_registry[rec_id] = lsn_reco_readin_rec
        self._lsn_reco_readin_audit.append(f"LSN:reco:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_reco_readin_rec

    def evaluate_reading_estimate_cohort(self, lsn_reco_readin_samples: List[float]) -> Dict[str, Any]:
        """Compute ReadingEstimate cohort dispersion and z-score outlier count."""
        if not lsn_reco_readin_samples:
            return {"entity": "ReadingEstimate", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_reco_readin_scaled = [round((v * self.LSN_READING_ESTIMATE_FACTOR) + 3.2, 4) for v in lsn_reco_readin_samples]
        lsn_reco_readin_n = len(lsn_reco_readin_scaled)
        lsn_reco_readin_mean = sum(lsn_reco_readin_scaled) / float(lsn_reco_readin_n)
        lsn_reco_readin_var = sum((x - lsn_reco_readin_mean) ** 2 for x in lsn_reco_readin_scaled) / float(lsn_reco_readin_n)
        lsn_reco_readin_std = math.sqrt(lsn_reco_readin_var) or 1e-6
        lsn_reco_readin_outliers = sum(1 for x in lsn_reco_readin_scaled if abs(x - lsn_reco_readin_mean) > 2.0 * lsn_reco_readin_std)
        return {
            "entity": "ReadingEstimate",
            "metric": "scroll_depth",
            "count": lsn_reco_readin_n,
            "mean": round(lsn_reco_readin_mean, 4),
            "std_dev": round(lsn_reco_readin_std, 4),
            "outliers": lsn_reco_readin_outliers,
        }

    def filter_reading_estimate_above_reco(self, min_scroll_depth: float = 5.5) -> List[LessonsRestControllerReadingEstimateRecord]:
        """Return ReadingEstimate records in rest_controller where scroll_depth_reco >= threshold."""
        return [r for r in self._lsn_reco_readin_registry.values() if r.scroll_depth_reco >= min_scroll_depth]

    def export_reading_estimate_snapshot_reco(self) -> str:
        """Serialize ReadingEstimate rest_controller registry state as JSON snapshot."""
        lsn_reco_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_reco_stage,
                "scroll_depth": r.scroll_depth_reco,
                "score": r.compute_reading_estimate_score_reco(),
            }
            for r in self._lsn_reco_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "rest_controller", "entity": "ReadingEstimate", "rows": lsn_reco_readin_rows}, indent=2)

@dataclass
class LessonsRestControllerLabCheckpointRecord:
    """REST API Endpoint Controller record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_reco_stage: str = "PUBLISHED"
    checkpoint_pct_reco: float = 17.0
    lsn_reco_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "reco", "lab_checkpoint"])
    lsn_reco_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_reco(self, weight: float = 1.69) -> float:
        """Evaluate reco weighted checkpoint_pct score for LabCheckpoint."""
        lsn_reco_lab_ch_raw = (self.checkpoint_pct_reco * weight) + 4.0
        lsn_reco_lab_ch_clamped = max(13.0, min(98.0, lsn_reco_lab_ch_raw))
        return round(lsn_reco_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint rest_controller invariants and checkpoint_pct bounds [13.0, 98.0]."""
        lsn_reco_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_reco_lab_ch_issues.append("LSN-reco-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_reco < 13.0 or self.checkpoint_pct_reco > 98.0:
            lsn_reco_lab_ch_issues.append(f"LSN-reco-03: checkpoint_pct={self.checkpoint_pct_reco} outside [13.0, 98.0]")
        if self.lessons_reco_stage not in LSN_REST_CONTROLLER_STATES:
            lsn_reco_lab_ch_issues.append(f"LSN-reco-03: invalid stage {self.lessons_reco_stage}")
        return len(lsn_reco_lab_ch_issues) == 0, lsn_reco_lab_ch_issues


class LessonsRestControllerLabCheckpointProcessor:
    """REST API Endpoint Controller processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 98
    LSN_LAB_CHECKPOINT_FACTOR = 1.69

    def __init__(self):
        self._lsn_reco_lab_ch_registry: Dict[str, LessonsRestControllerLabCheckpointRecord] = {}
        self._lsn_reco_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_reco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsRestControllerLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in rest_controller."""
        lsn_reco_lab_ch_rec = LessonsRestControllerLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_reco_stage=stage,
            checkpoint_pct_reco=float(value),
        )
        self._lsn_reco_lab_ch_registry[rec_id] = lsn_reco_lab_ch_rec
        self._lsn_reco_lab_ch_audit.append(f"LSN:reco:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_reco_lab_ch_rec

    def smooth_lab_checkpoint_series(self, lsn_reco_lab_ch_series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over LabCheckpoint checkpoint_pct time series."""
        if not lsn_reco_lab_ch_series:
            return {"entity": "LabCheckpoint", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        lsn_reco_lab_ch_ema = lsn_reco_lab_ch_series[0] * self.LSN_LAB_CHECKPOINT_FACTOR
        lsn_reco_lab_ch_prev = lsn_reco_lab_ch_ema
        for lsn_reco_lab_ch_pt in lsn_reco_lab_ch_series[1:]:
            lsn_reco_lab_ch_prev = lsn_reco_lab_ch_ema
            lsn_reco_lab_ch_adj = (lsn_reco_lab_ch_pt * self.LSN_LAB_CHECKPOINT_FACTOR) + 4.0
            lsn_reco_lab_ch_ema = (alpha * lsn_reco_lab_ch_adj) + ((1.0 - alpha) * lsn_reco_lab_ch_ema)
        return {
            "entity": "LabCheckpoint",
            "metric": "checkpoint_pct",
            "ema": round(lsn_reco_lab_ch_ema, 4),
            "slope": round(lsn_reco_lab_ch_ema - lsn_reco_lab_ch_prev, 4),
        }

    def filter_lab_checkpoint_above_reco(self, min_checkpoint_pct: float = 20.0) -> List[LessonsRestControllerLabCheckpointRecord]:
        """Return LabCheckpoint records in rest_controller where checkpoint_pct_reco >= threshold."""
        return [r for r in self._lsn_reco_lab_ch_registry.values() if r.checkpoint_pct_reco >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_reco(self) -> str:
        """Serialize LabCheckpoint rest_controller registry state as JSON snapshot."""
        lsn_reco_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_reco_stage,
                "checkpoint_pct": r.checkpoint_pct_reco,
                "score": r.compute_lab_checkpoint_score_reco(),
            }
            for r in self._lsn_reco_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "rest_controller", "entity": "LabCheckpoint", "rows": lsn_reco_lab_ch_rows}, indent=2)

@dataclass
class LessonsRestControllerCaptionTrackRecord:
    """REST API Endpoint Controller record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_reco_stage: str = "COMPLETED"
    media_bitrate_reco: float = 24.1
    lsn_reco_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "reco", "caption_track"])
    lsn_reco_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_reco(self, weight: float = 1.01) -> float:
        """Evaluate reco weighted media_bitrate score for CaptionTrack."""
        lsn_reco_captio_raw = (self.media_bitrate_reco * weight) + 0.1
        lsn_reco_captio_clamped = max(24.0, min(127.0, lsn_reco_captio_raw))
        return round(lsn_reco_captio_clamped, 4)

    def validate_caption_track_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack rest_controller invariants and media_bitrate bounds [24.0, 127.0]."""
        lsn_reco_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_reco_captio_issues.append("LSN-reco-04: missing caption_track_id")
        if self.media_bitrate_reco < 24.0 or self.media_bitrate_reco > 127.0:
            lsn_reco_captio_issues.append(f"LSN-reco-04: media_bitrate={self.media_bitrate_reco} outside [24.0, 127.0]")
        if self.lessons_reco_stage not in LSN_REST_CONTROLLER_STATES:
            lsn_reco_captio_issues.append(f"LSN-reco-04: invalid stage {self.lessons_reco_stage}")
        return len(lsn_reco_captio_issues) == 0, lsn_reco_captio_issues


class LessonsRestControllerCaptionTrackProcessor:
    """REST API Endpoint Controller processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 127
    LSN_CAPTION_TRACK_FACTOR = 1.01

    def __init__(self):
        self._lsn_reco_captio_registry: Dict[str, LessonsRestControllerCaptionTrackRecord] = {}
        self._lsn_reco_captio_audit: List[str] = []

    def upsert_caption_track_reco(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsRestControllerCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in rest_controller."""
        lsn_reco_captio_rec = LessonsRestControllerCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_reco_stage=stage,
            media_bitrate_reco=float(value),
        )
        self._lsn_reco_captio_registry[rec_id] = lsn_reco_captio_rec
        self._lsn_reco_captio_audit.append(f"LSN:reco:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_reco_captio_rec

    def quantiles_caption_track_band(self, lsn_reco_captio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CaptionTrack media_bitrate."""
        if not lsn_reco_captio_values:
            return {"entity": "CaptionTrack", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_reco_captio_sorted = sorted(round(v * self.LSN_CAPTION_TRACK_FACTOR + 0.1, 4) for v in lsn_reco_captio_values)
        lsn_reco_captio_k = len(lsn_reco_captio_sorted) - 1
        lsn_reco_captio_p25 = lsn_reco_captio_sorted[int(0.25 * lsn_reco_captio_k)]
        lsn_reco_captio_p50 = lsn_reco_captio_sorted[int(0.50 * lsn_reco_captio_k)]
        lsn_reco_captio_p90 = lsn_reco_captio_sorted[int(0.90 * lsn_reco_captio_k)]
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "p25": lsn_reco_captio_p25,
            "p50": lsn_reco_captio_p50,
            "p90": lsn_reco_captio_p90,
        }

    def filter_caption_track_above_reco(self, min_media_bitrate: float = 34.5) -> List[LessonsRestControllerCaptionTrackRecord]:
        """Return CaptionTrack records in rest_controller where media_bitrate_reco >= threshold."""
        return [r for r in self._lsn_reco_captio_registry.values() if r.media_bitrate_reco >= min_media_bitrate]

    def export_caption_track_snapshot_reco(self) -> str:
        """Serialize CaptionTrack rest_controller registry state as JSON snapshot."""
        lsn_reco_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_reco_stage,
                "media_bitrate": r.media_bitrate_reco,
                "score": r.compute_caption_track_score_reco(),
            }
            for r in self._lsn_reco_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "rest_controller", "entity": "CaptionTrack", "rows": lsn_reco_captio_rows}, indent=2)

@dataclass
class LessonsRestControllerInteractiveStepRecord:
    """REST API Endpoint Controller record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_reco_stage: str = "AUTHORED"
    read_minutes_reco: float = 10.9
    lsn_reco_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "reco", "interactive_step"])
    lsn_reco_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_reco(self, weight: float = 1.18) -> float:
        """Evaluate reco weighted read_minutes score for InteractiveStep."""
        lsn_reco_intera_raw = (self.read_minutes_reco * weight) + 0.9
        lsn_reco_intera_clamped = max(10.0, min(156.0, lsn_reco_intera_raw))
        return round(lsn_reco_intera_clamped, 4)

    def validate_interactive_step_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep rest_controller invariants and read_minutes bounds [10.0, 156.0]."""
        lsn_reco_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_reco_intera_issues.append("LSN-reco-05: missing interactive_step_id")
        if self.read_minutes_reco < 10.0 or self.read_minutes_reco > 156.0:
            lsn_reco_intera_issues.append(f"LSN-reco-05: read_minutes={self.read_minutes_reco} outside [10.0, 156.0]")
        if self.lessons_reco_stage not in LSN_REST_CONTROLLER_STATES:
            lsn_reco_intera_issues.append(f"LSN-reco-05: invalid stage {self.lessons_reco_stage}")
        return len(lsn_reco_intera_issues) == 0, lsn_reco_intera_issues


class LessonsRestControllerInteractiveStepProcessor:
    """REST API Endpoint Controller processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 156
    LSN_INTERACTIVE_STEP_FACTOR = 1.18

    def __init__(self):
        self._lsn_reco_intera_registry: Dict[str, LessonsRestControllerInteractiveStepRecord] = {}
        self._lsn_reco_intera_audit: List[str] = []

    def upsert_interactive_step_reco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsRestControllerInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in rest_controller."""
        lsn_reco_intera_rec = LessonsRestControllerInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_reco_stage=stage,
            read_minutes_reco=float(value),
        )
        self._lsn_reco_intera_registry[rec_id] = lsn_reco_intera_rec
        self._lsn_reco_intera_audit.append(f"LSN:reco:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_reco_intera_rec

    def audit_interactive_step_drift(self, lsn_reco_intera_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InteractiveStep threshold drift and integrity digest."""
        lsn_reco_intera_breaches = [x for x in lsn_reco_intera_obs if x < 10.0 or x > 156.0]
        lsn_reco_intera_digest_src = f"LSN:reco:InteractiveStep:{len(lsn_reco_intera_obs)}:{len(lsn_reco_intera_breaches)}"
        lsn_reco_intera_digest = hashlib.sha256(lsn_reco_intera_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_reco_intera_ratio = round(len(lsn_reco_intera_breaches) / float(len(lsn_reco_intera_obs)), 4) if lsn_reco_intera_obs else 0.0
        return {
            "entity": "InteractiveStep",
            "total": len(lsn_reco_intera_obs),
            "breaches": len(lsn_reco_intera_breaches),
            "breach_ratio": lsn_reco_intera_ratio,
            "digest": lsn_reco_intera_digest,
        }

    def filter_interactive_step_above_reco(self, min_read_minutes: float = 24.0) -> List[LessonsRestControllerInteractiveStepRecord]:
        """Return InteractiveStep records in rest_controller where read_minutes_reco >= threshold."""
        return [r for r in self._lsn_reco_intera_registry.values() if r.read_minutes_reco >= min_read_minutes]

    def export_interactive_step_snapshot_reco(self) -> str:
        """Serialize InteractiveStep rest_controller registry state as JSON snapshot."""
        lsn_reco_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_reco_stage,
                "read_minutes": r.read_minutes_reco,
                "score": r.compute_interactive_step_score_reco(),
            }
            for r in self._lsn_reco_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "rest_controller", "entity": "InteractiveStep", "rows": lsn_reco_intera_rows}, indent=2)

@dataclass
class LessonsRestControllerBookmarkPinRecord:
    """REST API Endpoint Controller record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_reco_stage: str = "REVIEWED"
    scroll_depth_reco: float = 22.7
    lsn_reco_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "reco", "bookmark_pin"])
    lsn_reco_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_reco(self, weight: float = 1.35) -> float:
        """Evaluate reco weighted scroll_depth score for BookmarkPin."""
        lsn_reco_bookma_raw = (self.scroll_depth_reco * weight) + 1.7
        lsn_reco_bookma_clamped = max(21.0, min(185.0, lsn_reco_bookma_raw))
        return round(lsn_reco_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin rest_controller invariants and scroll_depth bounds [21.0, 185.0]."""
        lsn_reco_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_reco_bookma_issues.append("LSN-reco-06: missing bookmark_pin_id")
        if self.scroll_depth_reco < 21.0 or self.scroll_depth_reco > 185.0:
            lsn_reco_bookma_issues.append(f"LSN-reco-06: scroll_depth={self.scroll_depth_reco} outside [21.0, 185.0]")
        if self.lessons_reco_stage not in LSN_REST_CONTROLLER_STATES:
            lsn_reco_bookma_issues.append(f"LSN-reco-06: invalid stage {self.lessons_reco_stage}")
        return len(lsn_reco_bookma_issues) == 0, lsn_reco_bookma_issues


class LessonsRestControllerBookmarkPinProcessor:
    """REST API Endpoint Controller processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 185
    LSN_BOOKMARK_PIN_FACTOR = 1.35

    def __init__(self):
        self._lsn_reco_bookma_registry: Dict[str, LessonsRestControllerBookmarkPinRecord] = {}
        self._lsn_reco_bookma_audit: List[str] = []

    def upsert_bookmark_pin_reco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsRestControllerBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in rest_controller."""
        lsn_reco_bookma_rec = LessonsRestControllerBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_reco_stage=stage,
            scroll_depth_reco=float(value),
        )
        self._lsn_reco_bookma_registry[rec_id] = lsn_reco_bookma_rec
        self._lsn_reco_bookma_audit.append(f"LSN:reco:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_reco_bookma_rec

    def entropy_bookmark_pin_buckets(self, lsn_reco_bookma_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BookmarkPin."""
        if not lsn_reco_bookma_points:
            return {"entity": "BookmarkPin", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        lsn_reco_bookma_lo, lsn_reco_bookma_hi = min(lsn_reco_bookma_points), max(lsn_reco_bookma_points)
        lsn_reco_bookma_span = (lsn_reco_bookma_hi - lsn_reco_bookma_lo) or 1.0
        lsn_reco_bookma_hist = [0] * bins
        for lsn_reco_bookma_p in lsn_reco_bookma_points:
            lsn_reco_bookma_bi = min(bins - 1, int(((lsn_reco_bookma_p - lsn_reco_bookma_lo) / lsn_reco_bookma_span) * bins))
            lsn_reco_bookma_hist[lsn_reco_bookma_bi] += 1
        lsn_reco_bookma_tot = float(len(lsn_reco_bookma_points))
        lsn_reco_bookma_ent = -sum((c / lsn_reco_bookma_tot) * math.log2(c / lsn_reco_bookma_tot) for c in lsn_reco_bookma_hist if c > 0)
        return {
            "entity": "BookmarkPin",
            "bins": lsn_reco_bookma_hist,
            "entropy": round(lsn_reco_bookma_ent, 4),
        }

    def filter_bookmark_pin_above_reco(self, min_scroll_depth: float = 38.5) -> List[LessonsRestControllerBookmarkPinRecord]:
        """Return BookmarkPin records in rest_controller where scroll_depth_reco >= threshold."""
        return [r for r in self._lsn_reco_bookma_registry.values() if r.scroll_depth_reco >= min_scroll_depth]

    def export_bookmark_pin_snapshot_reco(self) -> str:
        """Serialize BookmarkPin rest_controller registry state as JSON snapshot."""
        lsn_reco_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_reco_stage,
                "scroll_depth": r.scroll_depth_reco,
                "score": r.compute_bookmark_pin_score_reco(),
            }
            for r in self._lsn_reco_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "rest_controller", "entity": "BookmarkPin", "rows": lsn_reco_bookma_rows}, indent=2)
