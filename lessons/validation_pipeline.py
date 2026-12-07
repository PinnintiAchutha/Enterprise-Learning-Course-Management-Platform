"""Enterprise LMS Lessons: Business Invariant Validator.

Domain Code: LSN | Module: lessons.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_VALIDATION_PIPELINE_VERSION = "2.6.5"
LSN_VALIDATION_PIPELINE_SEED = 255
LSN_VALIDATION_PIPELINE_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_VALIDATION_PIPELINE_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsValidationPipelineDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.3
    scroll_depth: float = 1.75
    checkpoint_pct: float = 85.0
    media_bitrate: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_validation_pipeline_255"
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

class LessonsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Lessons (LSN)."""

    def __init__(self, capacity: int = 355):
        self.capacity = capacity
        self._lessons_validation_pipeline_items: Dict[str, LessonsValidationPipelineDescriptor] = {}
        self._lessons_validation_pipeline_events: List[str] = []

    def register_media_unit_lsn(self, item: LessonsValidationPipelineDescriptor) -> LessonsValidationPipelineDescriptor:
        """Register MediaUnit descriptor inside Lessons validation_pipeline."""
        uid = item.lessons_uid
        self._lessons_validation_pipeline_items[uid] = item
        self._lessons_validation_pipeline_events.append(f"LSN:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_reading_estimate_lsn(self) -> Dict[str, Any]:
        """Summarize read_minutes and scroll_depth across registered ReadingEstimate records."""
        items = list(self._lessons_validation_pipeline_items.values())
        if not items:
            return {"domain": "lessons", "archetype": "validation_pipeline", "count": 0, "read_minutes_avg": 0.0}
        avg_m0 = sum(getattr(it, "read_minutes", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scroll_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "lessons",
            "archetype": "validation_pipeline",
            "count": len(items),
            "read_minutes_avg": round(avg_m0, 4),
            "scroll_depth_avg": round(avg_m1, 4),
        }

@dataclass
class LessonsValidationPipelineMediaUnitRecord:
    """Business Invariant Validator record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_vapi_stage: str = "AUTHORED"
    read_minutes_vapi: float = 7.3
    lsn_vapi_media__tags: List[str] = field(default_factory=lambda: ["LSN", "vapi", "media_unit"])
    lsn_vapi_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_vapi(self, weight: float = 1.0) -> float:
        """Evaluate vapi weighted read_minutes score for MediaUnit."""
        lsn_vapi_media__raw = (self.read_minutes_vapi * weight) + 1.3
        lsn_vapi_media__clamped = max(6.0, min(155.0, lsn_vapi_media__raw))
        return round(lsn_vapi_media__clamped, 4)

    def validate_media_unit_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit validation_pipeline invariants and read_minutes bounds [6.0, 155.0]."""
        lsn_vapi_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_vapi_media__issues.append("LSN-vapi-01: missing media_unit_id")
        if self.read_minutes_vapi < 6.0 or self.read_minutes_vapi > 155.0:
            lsn_vapi_media__issues.append(f"LSN-vapi-01: read_minutes={self.read_minutes_vapi} outside [6.0, 155.0]")
        if self.lessons_vapi_stage not in LSN_VALIDATION_PIPELINE_STATES:
            lsn_vapi_media__issues.append(f"LSN-vapi-01: invalid stage {self.lessons_vapi_stage}")
        return len(lsn_vapi_media__issues) == 0, lsn_vapi_media__issues


class LessonsValidationPipelineMediaUnitProcessor:
    """Business Invariant Validator processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 155
    LSN_MEDIA_UNIT_FACTOR = 1.0

    def __init__(self):
        self._lsn_vapi_media__registry: Dict[str, LessonsValidationPipelineMediaUnitRecord] = {}
        self._lsn_vapi_media__audit: List[str] = []

    def upsert_media_unit_vapi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsValidationPipelineMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in validation_pipeline."""
        lsn_vapi_media__rec = LessonsValidationPipelineMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_vapi_stage=stage,
            read_minutes_vapi=float(value),
        )
        self._lsn_vapi_media__registry[rec_id] = lsn_vapi_media__rec
        self._lsn_vapi_media__audit.append(f"LSN:vapi:MediaUnit:{rec_id}={value:.2f}")
        return lsn_vapi_media__rec

    def entropy_media_unit_buckets(self, lsn_vapi_media__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for MediaUnit."""
        if not lsn_vapi_media__points:
            return {"entity": "MediaUnit", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        lsn_vapi_media__lo, lsn_vapi_media__hi = min(lsn_vapi_media__points), max(lsn_vapi_media__points)
        lsn_vapi_media__span = (lsn_vapi_media__hi - lsn_vapi_media__lo) or 1.0
        lsn_vapi_media__hist = [0] * bins
        for lsn_vapi_media__p in lsn_vapi_media__points:
            lsn_vapi_media__bi = min(bins - 1, int(((lsn_vapi_media__p - lsn_vapi_media__lo) / lsn_vapi_media__span) * bins))
            lsn_vapi_media__hist[lsn_vapi_media__bi] += 1
        lsn_vapi_media__tot = float(len(lsn_vapi_media__points))
        lsn_vapi_media__ent = -sum((c / lsn_vapi_media__tot) * math.log2(c / lsn_vapi_media__tot) for c in lsn_vapi_media__hist if c > 0)
        return {
            "entity": "MediaUnit",
            "bins": lsn_vapi_media__hist,
            "entropy": round(lsn_vapi_media__ent, 4),
        }

    def filter_media_unit_above_vapi(self, min_read_minutes: float = 6.0) -> List[LessonsValidationPipelineMediaUnitRecord]:
        """Return MediaUnit records in validation_pipeline where read_minutes_vapi >= threshold."""
        return [r for r in self._lsn_vapi_media__registry.values() if r.read_minutes_vapi >= min_read_minutes]

    def export_media_unit_snapshot_vapi(self) -> str:
        """Serialize MediaUnit validation_pipeline registry state as JSON snapshot."""
        lsn_vapi_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_vapi_stage,
                "read_minutes": r.read_minutes_vapi,
                "score": r.compute_media_unit_score_vapi(),
            }
            for r in self._lsn_vapi_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "validation_pipeline", "entity": "MediaUnit", "rows": lsn_vapi_media__rows}, indent=2)

@dataclass
class LessonsValidationPipelineReadingEstimateRecord:
    """Business Invariant Validator record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_vapi_stage: str = "REVIEWED"
    scroll_depth_vapi: float = 20.3
    lsn_vapi_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "vapi", "reading_estimate"])
    lsn_vapi_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_vapi(self, weight: float = 1.17) -> float:
        """Evaluate vapi weighted scroll_depth score for ReadingEstimate."""
        lsn_vapi_readin_raw = (self.scroll_depth_vapi * weight) + 3.3
        lsn_vapi_readin_clamped = max(17.0, min(184.0, lsn_vapi_readin_raw))
        return round(lsn_vapi_readin_clamped, 4)

    def validate_reading_estimate_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate validation_pipeline invariants and scroll_depth bounds [17.0, 184.0]."""
        lsn_vapi_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_vapi_readin_issues.append("LSN-vapi-02: missing reading_estimate_id")
        if self.scroll_depth_vapi < 17.0 or self.scroll_depth_vapi > 184.0:
            lsn_vapi_readin_issues.append(f"LSN-vapi-02: scroll_depth={self.scroll_depth_vapi} outside [17.0, 184.0]")
        if self.lessons_vapi_stage not in LSN_VALIDATION_PIPELINE_STATES:
            lsn_vapi_readin_issues.append(f"LSN-vapi-02: invalid stage {self.lessons_vapi_stage}")
        return len(lsn_vapi_readin_issues) == 0, lsn_vapi_readin_issues


class LessonsValidationPipelineReadingEstimateProcessor:
    """Business Invariant Validator processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 184
    LSN_READING_ESTIMATE_FACTOR = 1.17

    def __init__(self):
        self._lsn_vapi_readin_registry: Dict[str, LessonsValidationPipelineReadingEstimateRecord] = {}
        self._lsn_vapi_readin_audit: List[str] = []

    def upsert_reading_estimate_vapi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsValidationPipelineReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in validation_pipeline."""
        lsn_vapi_readin_rec = LessonsValidationPipelineReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_vapi_stage=stage,
            scroll_depth_vapi=float(value),
        )
        self._lsn_vapi_readin_registry[rec_id] = lsn_vapi_readin_rec
        self._lsn_vapi_readin_audit.append(f"LSN:vapi:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_vapi_readin_rec

    def evaluate_reading_estimate_cohort(self, lsn_vapi_readin_samples: List[float]) -> Dict[str, Any]:
        """Compute ReadingEstimate cohort dispersion and z-score outlier count."""
        if not lsn_vapi_readin_samples:
            return {"entity": "ReadingEstimate", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_vapi_readin_scaled = [round((v * self.LSN_READING_ESTIMATE_FACTOR) + 3.3, 4) for v in lsn_vapi_readin_samples]
        lsn_vapi_readin_n = len(lsn_vapi_readin_scaled)
        lsn_vapi_readin_mean = sum(lsn_vapi_readin_scaled) / float(lsn_vapi_readin_n)
        lsn_vapi_readin_var = sum((x - lsn_vapi_readin_mean) ** 2 for x in lsn_vapi_readin_scaled) / float(lsn_vapi_readin_n)
        lsn_vapi_readin_std = math.sqrt(lsn_vapi_readin_var) or 1e-6
        lsn_vapi_readin_outliers = sum(1 for x in lsn_vapi_readin_scaled if abs(x - lsn_vapi_readin_mean) > 2.0 * lsn_vapi_readin_std)
        return {
            "entity": "ReadingEstimate",
            "metric": "scroll_depth",
            "count": lsn_vapi_readin_n,
            "mean": round(lsn_vapi_readin_mean, 4),
            "std_dev": round(lsn_vapi_readin_std, 4),
            "outliers": lsn_vapi_readin_outliers,
        }

    def filter_reading_estimate_above_vapi(self, min_scroll_depth: float = 20.5) -> List[LessonsValidationPipelineReadingEstimateRecord]:
        """Return ReadingEstimate records in validation_pipeline where scroll_depth_vapi >= threshold."""
        return [r for r in self._lsn_vapi_readin_registry.values() if r.scroll_depth_vapi >= min_scroll_depth]

    def export_reading_estimate_snapshot_vapi(self) -> str:
        """Serialize ReadingEstimate validation_pipeline registry state as JSON snapshot."""
        lsn_vapi_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_vapi_stage,
                "scroll_depth": r.scroll_depth_vapi,
                "score": r.compute_reading_estimate_score_vapi(),
            }
            for r in self._lsn_vapi_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "validation_pipeline", "entity": "ReadingEstimate", "rows": lsn_vapi_readin_rows}, indent=2)

@dataclass
class LessonsValidationPipelineLabCheckpointRecord:
    """Business Invariant Validator record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_vapi_stage: str = "PUBLISHED"
    checkpoint_pct_vapi: float = 3.6
    lsn_vapi_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "vapi", "lab_checkpoint"])
    lsn_vapi_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_vapi(self, weight: float = 1.34) -> float:
        """Evaluate vapi weighted checkpoint_pct score for LabCheckpoint."""
        lsn_vapi_lab_ch_raw = (self.checkpoint_pct_vapi * weight) + 0.6
        lsn_vapi_lab_ch_clamped = max(3.0, min(63.0, lsn_vapi_lab_ch_raw))
        return round(lsn_vapi_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint validation_pipeline invariants and checkpoint_pct bounds [3.0, 63.0]."""
        lsn_vapi_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_vapi_lab_ch_issues.append("LSN-vapi-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_vapi < 3.0 or self.checkpoint_pct_vapi > 63.0:
            lsn_vapi_lab_ch_issues.append(f"LSN-vapi-03: checkpoint_pct={self.checkpoint_pct_vapi} outside [3.0, 63.0]")
        if self.lessons_vapi_stage not in LSN_VALIDATION_PIPELINE_STATES:
            lsn_vapi_lab_ch_issues.append(f"LSN-vapi-03: invalid stage {self.lessons_vapi_stage}")
        return len(lsn_vapi_lab_ch_issues) == 0, lsn_vapi_lab_ch_issues


class LessonsValidationPipelineLabCheckpointProcessor:
    """Business Invariant Validator processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 63
    LSN_LAB_CHECKPOINT_FACTOR = 1.34

    def __init__(self):
        self._lsn_vapi_lab_ch_registry: Dict[str, LessonsValidationPipelineLabCheckpointRecord] = {}
        self._lsn_vapi_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_vapi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsValidationPipelineLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in validation_pipeline."""
        lsn_vapi_lab_ch_rec = LessonsValidationPipelineLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_vapi_stage=stage,
            checkpoint_pct_vapi=float(value),
        )
        self._lsn_vapi_lab_ch_registry[rec_id] = lsn_vapi_lab_ch_rec
        self._lsn_vapi_lab_ch_audit.append(f"LSN:vapi:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_vapi_lab_ch_rec

    def smooth_lab_checkpoint_series(self, lsn_vapi_lab_ch_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over LabCheckpoint checkpoint_pct time series."""
        if not lsn_vapi_lab_ch_series:
            return {"entity": "LabCheckpoint", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        lsn_vapi_lab_ch_ema = lsn_vapi_lab_ch_series[0] * self.LSN_LAB_CHECKPOINT_FACTOR
        lsn_vapi_lab_ch_prev = lsn_vapi_lab_ch_ema
        for lsn_vapi_lab_ch_pt in lsn_vapi_lab_ch_series[1:]:
            lsn_vapi_lab_ch_prev = lsn_vapi_lab_ch_ema
            lsn_vapi_lab_ch_adj = (lsn_vapi_lab_ch_pt * self.LSN_LAB_CHECKPOINT_FACTOR) + 0.6
            lsn_vapi_lab_ch_ema = (alpha * lsn_vapi_lab_ch_adj) + ((1.0 - alpha) * lsn_vapi_lab_ch_ema)
        return {
            "entity": "LabCheckpoint",
            "metric": "checkpoint_pct",
            "ema": round(lsn_vapi_lab_ch_ema, 4),
            "slope": round(lsn_vapi_lab_ch_ema - lsn_vapi_lab_ch_prev, 4),
        }

    def filter_lab_checkpoint_above_vapi(self, min_checkpoint_pct: float = 10.0) -> List[LessonsValidationPipelineLabCheckpointRecord]:
        """Return LabCheckpoint records in validation_pipeline where checkpoint_pct_vapi >= threshold."""
        return [r for r in self._lsn_vapi_lab_ch_registry.values() if r.checkpoint_pct_vapi >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_vapi(self) -> str:
        """Serialize LabCheckpoint validation_pipeline registry state as JSON snapshot."""
        lsn_vapi_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_vapi_stage,
                "checkpoint_pct": r.checkpoint_pct_vapi,
                "score": r.compute_lab_checkpoint_score_vapi(),
            }
            for r in self._lsn_vapi_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "validation_pipeline", "entity": "LabCheckpoint", "rows": lsn_vapi_lab_ch_rows}, indent=2)

@dataclass
class LessonsValidationPipelineCaptionTrackRecord:
    """Business Invariant Validator record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_vapi_stage: str = "COMPLETED"
    media_bitrate_vapi: float = 16.6
    lsn_vapi_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "vapi", "caption_track"])
    lsn_vapi_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_vapi(self, weight: float = 1.51) -> float:
        """Evaluate vapi weighted media_bitrate score for CaptionTrack."""
        lsn_vapi_captio_raw = (self.media_bitrate_vapi * weight) + 2.6
        lsn_vapi_captio_clamped = max(14.0, min(92.0, lsn_vapi_captio_raw))
        return round(lsn_vapi_captio_clamped, 4)

    def validate_caption_track_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack validation_pipeline invariants and media_bitrate bounds [14.0, 92.0]."""
        lsn_vapi_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_vapi_captio_issues.append("LSN-vapi-04: missing caption_track_id")
        if self.media_bitrate_vapi < 14.0 or self.media_bitrate_vapi > 92.0:
            lsn_vapi_captio_issues.append(f"LSN-vapi-04: media_bitrate={self.media_bitrate_vapi} outside [14.0, 92.0]")
        if self.lessons_vapi_stage not in LSN_VALIDATION_PIPELINE_STATES:
            lsn_vapi_captio_issues.append(f"LSN-vapi-04: invalid stage {self.lessons_vapi_stage}")
        return len(lsn_vapi_captio_issues) == 0, lsn_vapi_captio_issues


class LessonsValidationPipelineCaptionTrackProcessor:
    """Business Invariant Validator processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 92
    LSN_CAPTION_TRACK_FACTOR = 1.51

    def __init__(self):
        self._lsn_vapi_captio_registry: Dict[str, LessonsValidationPipelineCaptionTrackRecord] = {}
        self._lsn_vapi_captio_audit: List[str] = []

    def upsert_caption_track_vapi(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsValidationPipelineCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in validation_pipeline."""
        lsn_vapi_captio_rec = LessonsValidationPipelineCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_vapi_stage=stage,
            media_bitrate_vapi=float(value),
        )
        self._lsn_vapi_captio_registry[rec_id] = lsn_vapi_captio_rec
        self._lsn_vapi_captio_audit.append(f"LSN:vapi:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_vapi_captio_rec

    def quantiles_caption_track_band(self, lsn_vapi_captio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CaptionTrack media_bitrate."""
        if not lsn_vapi_captio_values:
            return {"entity": "CaptionTrack", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_vapi_captio_sorted = sorted(round(v * self.LSN_CAPTION_TRACK_FACTOR + 2.6, 4) for v in lsn_vapi_captio_values)
        lsn_vapi_captio_k = len(lsn_vapi_captio_sorted) - 1
        lsn_vapi_captio_p25 = lsn_vapi_captio_sorted[int(0.25 * lsn_vapi_captio_k)]
        lsn_vapi_captio_p50 = lsn_vapi_captio_sorted[int(0.50 * lsn_vapi_captio_k)]
        lsn_vapi_captio_p90 = lsn_vapi_captio_sorted[int(0.90 * lsn_vapi_captio_k)]
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "p25": lsn_vapi_captio_p25,
            "p50": lsn_vapi_captio_p50,
            "p90": lsn_vapi_captio_p90,
        }

    def filter_caption_track_above_vapi(self, min_media_bitrate: float = 24.5) -> List[LessonsValidationPipelineCaptionTrackRecord]:
        """Return CaptionTrack records in validation_pipeline where media_bitrate_vapi >= threshold."""
        return [r for r in self._lsn_vapi_captio_registry.values() if r.media_bitrate_vapi >= min_media_bitrate]

    def export_caption_track_snapshot_vapi(self) -> str:
        """Serialize CaptionTrack validation_pipeline registry state as JSON snapshot."""
        lsn_vapi_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_vapi_stage,
                "media_bitrate": r.media_bitrate_vapi,
                "score": r.compute_caption_track_score_vapi(),
            }
            for r in self._lsn_vapi_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "validation_pipeline", "entity": "CaptionTrack", "rows": lsn_vapi_captio_rows}, indent=2)

@dataclass
class LessonsValidationPipelineInteractiveStepRecord:
    """Business Invariant Validator record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_vapi_stage: str = "AUTHORED"
    read_minutes_vapi: float = 29.6
    lsn_vapi_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "vapi", "interactive_step"])
    lsn_vapi_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_vapi(self, weight: float = 1.68) -> float:
        """Evaluate vapi weighted read_minutes score for InteractiveStep."""
        lsn_vapi_intera_raw = (self.read_minutes_vapi * weight) + 4.6
        lsn_vapi_intera_clamped = max(25.0, min(121.0, lsn_vapi_intera_raw))
        return round(lsn_vapi_intera_clamped, 4)

    def validate_interactive_step_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep validation_pipeline invariants and read_minutes bounds [25.0, 121.0]."""
        lsn_vapi_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_vapi_intera_issues.append("LSN-vapi-05: missing interactive_step_id")
        if self.read_minutes_vapi < 25.0 or self.read_minutes_vapi > 121.0:
            lsn_vapi_intera_issues.append(f"LSN-vapi-05: read_minutes={self.read_minutes_vapi} outside [25.0, 121.0]")
        if self.lessons_vapi_stage not in LSN_VALIDATION_PIPELINE_STATES:
            lsn_vapi_intera_issues.append(f"LSN-vapi-05: invalid stage {self.lessons_vapi_stage}")
        return len(lsn_vapi_intera_issues) == 0, lsn_vapi_intera_issues


class LessonsValidationPipelineInteractiveStepProcessor:
    """Business Invariant Validator processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 121
    LSN_INTERACTIVE_STEP_FACTOR = 1.68

    def __init__(self):
        self._lsn_vapi_intera_registry: Dict[str, LessonsValidationPipelineInteractiveStepRecord] = {}
        self._lsn_vapi_intera_audit: List[str] = []

    def upsert_interactive_step_vapi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsValidationPipelineInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in validation_pipeline."""
        lsn_vapi_intera_rec = LessonsValidationPipelineInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_vapi_stage=stage,
            read_minutes_vapi=float(value),
        )
        self._lsn_vapi_intera_registry[rec_id] = lsn_vapi_intera_rec
        self._lsn_vapi_intera_audit.append(f"LSN:vapi:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_vapi_intera_rec

    def audit_interactive_step_drift(self, lsn_vapi_intera_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InteractiveStep threshold drift and integrity digest."""
        lsn_vapi_intera_breaches = [x for x in lsn_vapi_intera_obs if x < 25.0 or x > 121.0]
        lsn_vapi_intera_digest_src = f"LSN:vapi:InteractiveStep:{len(lsn_vapi_intera_obs)}:{len(lsn_vapi_intera_breaches)}"
        lsn_vapi_intera_digest = hashlib.sha256(lsn_vapi_intera_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_vapi_intera_ratio = round(len(lsn_vapi_intera_breaches) / float(len(lsn_vapi_intera_obs)), 4) if lsn_vapi_intera_obs else 0.0
        return {
            "entity": "InteractiveStep",
            "total": len(lsn_vapi_intera_obs),
            "breaches": len(lsn_vapi_intera_breaches),
            "breach_ratio": lsn_vapi_intera_ratio,
            "digest": lsn_vapi_intera_digest,
        }

    def filter_interactive_step_above_vapi(self, min_read_minutes: float = 39.0) -> List[LessonsValidationPipelineInteractiveStepRecord]:
        """Return InteractiveStep records in validation_pipeline where read_minutes_vapi >= threshold."""
        return [r for r in self._lsn_vapi_intera_registry.values() if r.read_minutes_vapi >= min_read_minutes]

    def export_interactive_step_snapshot_vapi(self) -> str:
        """Serialize InteractiveStep validation_pipeline registry state as JSON snapshot."""
        lsn_vapi_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_vapi_stage,
                "read_minutes": r.read_minutes_vapi,
                "score": r.compute_interactive_step_score_vapi(),
            }
            for r in self._lsn_vapi_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "validation_pipeline", "entity": "InteractiveStep", "rows": lsn_vapi_intera_rows}, indent=2)

@dataclass
class LessonsValidationPipelineBookmarkPinRecord:
    """Business Invariant Validator record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_vapi_stage: str = "REVIEWED"
    scroll_depth_vapi: float = 12.9
    lsn_vapi_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "vapi", "bookmark_pin"])
    lsn_vapi_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_vapi(self, weight: float = 1.0) -> float:
        """Evaluate vapi weighted scroll_depth score for BookmarkPin."""
        lsn_vapi_bookma_raw = (self.scroll_depth_vapi * weight) + 1.9
        lsn_vapi_bookma_clamped = max(11.0, min(150.0, lsn_vapi_bookma_raw))
        return round(lsn_vapi_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin validation_pipeline invariants and scroll_depth bounds [11.0, 150.0]."""
        lsn_vapi_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_vapi_bookma_issues.append("LSN-vapi-06: missing bookmark_pin_id")
        if self.scroll_depth_vapi < 11.0 or self.scroll_depth_vapi > 150.0:
            lsn_vapi_bookma_issues.append(f"LSN-vapi-06: scroll_depth={self.scroll_depth_vapi} outside [11.0, 150.0]")
        if self.lessons_vapi_stage not in LSN_VALIDATION_PIPELINE_STATES:
            lsn_vapi_bookma_issues.append(f"LSN-vapi-06: invalid stage {self.lessons_vapi_stage}")
        return len(lsn_vapi_bookma_issues) == 0, lsn_vapi_bookma_issues


class LessonsValidationPipelineBookmarkPinProcessor:
    """Business Invariant Validator processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 150
    LSN_BOOKMARK_PIN_FACTOR = 1.0

    def __init__(self):
        self._lsn_vapi_bookma_registry: Dict[str, LessonsValidationPipelineBookmarkPinRecord] = {}
        self._lsn_vapi_bookma_audit: List[str] = []

    def upsert_bookmark_pin_vapi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsValidationPipelineBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in validation_pipeline."""
        lsn_vapi_bookma_rec = LessonsValidationPipelineBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_vapi_stage=stage,
            scroll_depth_vapi=float(value),
        )
        self._lsn_vapi_bookma_registry[rec_id] = lsn_vapi_bookma_rec
        self._lsn_vapi_bookma_audit.append(f"LSN:vapi:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_vapi_bookma_rec

    def entropy_bookmark_pin_buckets(self, lsn_vapi_bookma_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BookmarkPin."""
        if not lsn_vapi_bookma_points:
            return {"entity": "BookmarkPin", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        lsn_vapi_bookma_lo, lsn_vapi_bookma_hi = min(lsn_vapi_bookma_points), max(lsn_vapi_bookma_points)
        lsn_vapi_bookma_span = (lsn_vapi_bookma_hi - lsn_vapi_bookma_lo) or 1.0
        lsn_vapi_bookma_hist = [0] * bins
        for lsn_vapi_bookma_p in lsn_vapi_bookma_points:
            lsn_vapi_bookma_bi = min(bins - 1, int(((lsn_vapi_bookma_p - lsn_vapi_bookma_lo) / lsn_vapi_bookma_span) * bins))
            lsn_vapi_bookma_hist[lsn_vapi_bookma_bi] += 1
        lsn_vapi_bookma_tot = float(len(lsn_vapi_bookma_points))
        lsn_vapi_bookma_ent = -sum((c / lsn_vapi_bookma_tot) * math.log2(c / lsn_vapi_bookma_tot) for c in lsn_vapi_bookma_hist if c > 0)
        return {
            "entity": "BookmarkPin",
            "bins": lsn_vapi_bookma_hist,
            "entropy": round(lsn_vapi_bookma_ent, 4),
        }

    def filter_bookmark_pin_above_vapi(self, min_scroll_depth: float = 28.5) -> List[LessonsValidationPipelineBookmarkPinRecord]:
        """Return BookmarkPin records in validation_pipeline where scroll_depth_vapi >= threshold."""
        return [r for r in self._lsn_vapi_bookma_registry.values() if r.scroll_depth_vapi >= min_scroll_depth]

    def export_bookmark_pin_snapshot_vapi(self) -> str:
        """Serialize BookmarkPin validation_pipeline registry state as JSON snapshot."""
        lsn_vapi_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_vapi_stage,
                "scroll_depth": r.scroll_depth_vapi,
                "score": r.compute_bookmark_pin_score_vapi(),
            }
            for r in self._lsn_vapi_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "validation_pipeline", "entity": "BookmarkPin", "rows": lsn_vapi_bookma_rows}, indent=2)
