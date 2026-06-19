"""Enterprise LMS Lessons: Analytical Report Aggregator.

Domain Code: LSN | Module: lessons.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_REPORT_AGGREGATOR_VERSION = "2.6.9"
LSN_REPORT_AGGREGATOR_SEED = 269
LSN_REPORT_AGGREGATOR_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_REPORT_AGGREGATOR_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsReportAggregatorDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.44
    scroll_depth: float = 2.45
    checkpoint_pct: float = 99.0
    media_bitrate: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_report_aggregator_269"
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

class LessonsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Lessons (LSN)."""

    def __init__(self, capacity: int = 369):
        self.capacity = capacity
        self._lessons_report_aggregator_items: Dict[str, LessonsReportAggregatorDescriptor] = {}
        self._lessons_report_aggregator_events: List[str] = []

    def register_media_unit_lsn(self, item: LessonsReportAggregatorDescriptor) -> LessonsReportAggregatorDescriptor:
        """Register MediaUnit descriptor inside Lessons report_aggregator."""
        uid = item.lessons_uid
        self._lessons_report_aggregator_items[uid] = item
        self._lessons_report_aggregator_events.append(f"LSN:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_reading_estimate_lsn(self) -> Dict[str, Any]:
        """Summarize read_minutes and scroll_depth across registered ReadingEstimate records."""
        items = list(self._lessons_report_aggregator_items.values())
        if not items:
            return {"domain": "lessons", "archetype": "report_aggregator", "count": 0, "read_minutes_avg": 0.0}
        avg_m0 = sum(getattr(it, "read_minutes", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scroll_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "lessons",
            "archetype": "report_aggregator",
            "count": len(items),
            "read_minutes_avg": round(avg_m0, 4),
            "scroll_depth_avg": round(avg_m1, 4),
        }

@dataclass
class LessonsReportAggregatorMediaUnitRecord:
    """Analytical Report Aggregator record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_reag_stage: str = "AUTHORED"
    read_minutes_reag: float = 20.8
    lsn_reag_media__tags: List[str] = field(default_factory=lambda: ["LSN", "reag", "media_unit"])
    lsn_reag_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_reag(self, weight: float = 1.14) -> float:
        """Evaluate reag weighted read_minutes score for MediaUnit."""
        lsn_reag_media__raw = (self.read_minutes_reag * weight) + 0.8
        lsn_reag_media__clamped = max(20.0, min(169.0, lsn_reag_media__raw))
        return round(lsn_reag_media__clamped, 4)

    def validate_media_unit_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit report_aggregator invariants and read_minutes bounds [20.0, 169.0]."""
        lsn_reag_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_reag_media__issues.append("LSN-reag-01: missing media_unit_id")
        if self.read_minutes_reag < 20.0 or self.read_minutes_reag > 169.0:
            lsn_reag_media__issues.append(f"LSN-reag-01: read_minutes={self.read_minutes_reag} outside [20.0, 169.0]")
        if self.lessons_reag_stage not in LSN_REPORT_AGGREGATOR_STATES:
            lsn_reag_media__issues.append(f"LSN-reag-01: invalid stage {self.lessons_reag_stage}")
        return len(lsn_reag_media__issues) == 0, lsn_reag_media__issues


class LessonsReportAggregatorMediaUnitProcessor:
    """Analytical Report Aggregator processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 169
    LSN_MEDIA_UNIT_FACTOR = 1.14

    def __init__(self):
        self._lsn_reag_media__registry: Dict[str, LessonsReportAggregatorMediaUnitRecord] = {}
        self._lsn_reag_media__audit: List[str] = []

    def upsert_media_unit_reag(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsReportAggregatorMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in report_aggregator."""
        lsn_reag_media__rec = LessonsReportAggregatorMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_reag_stage=stage,
            read_minutes_reag=float(value),
        )
        self._lsn_reag_media__registry[rec_id] = lsn_reag_media__rec
        self._lsn_reag_media__audit.append(f"LSN:reag:MediaUnit:{rec_id}={value:.2f}")
        return lsn_reag_media__rec

    def smooth_media_unit_series(self, lsn_reag_media__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over MediaUnit read_minutes time series."""
        if not lsn_reag_media__series:
            return {"entity": "MediaUnit", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        lsn_reag_media__ema = lsn_reag_media__series[0] * self.LSN_MEDIA_UNIT_FACTOR
        lsn_reag_media__prev = lsn_reag_media__ema
        for lsn_reag_media__pt in lsn_reag_media__series[1:]:
            lsn_reag_media__prev = lsn_reag_media__ema
            lsn_reag_media__adj = (lsn_reag_media__pt * self.LSN_MEDIA_UNIT_FACTOR) + 0.8
            lsn_reag_media__ema = (alpha * lsn_reag_media__adj) + ((1.0 - alpha) * lsn_reag_media__ema)
        return {
            "entity": "MediaUnit",
            "metric": "read_minutes",
            "ema": round(lsn_reag_media__ema, 4),
            "slope": round(lsn_reag_media__ema - lsn_reag_media__prev, 4),
        }

    def filter_media_unit_above_reag(self, min_read_minutes: float = 20.0) -> List[LessonsReportAggregatorMediaUnitRecord]:
        """Return MediaUnit records in report_aggregator where read_minutes_reag >= threshold."""
        return [r for r in self._lsn_reag_media__registry.values() if r.read_minutes_reag >= min_read_minutes]

    def export_media_unit_snapshot_reag(self) -> str:
        """Serialize MediaUnit report_aggregator registry state as JSON snapshot."""
        lsn_reag_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_reag_stage,
                "read_minutes": r.read_minutes_reag,
                "score": r.compute_media_unit_score_reag(),
            }
            for r in self._lsn_reag_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "report_aggregator", "entity": "MediaUnit", "rows": lsn_reag_media__rows}, indent=2)

@dataclass
class LessonsReportAggregatorReadingEstimateRecord:
    """Analytical Report Aggregator record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_reag_stage: str = "REVIEWED"
    scroll_depth_reag: float = 10.2
    lsn_reag_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "reag", "reading_estimate"])
    lsn_reag_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_reag(self, weight: float = 1.31) -> float:
        """Evaluate reag weighted scroll_depth score for ReadingEstimate."""
        lsn_reag_readin_raw = (self.scroll_depth_reag * weight) + 4.2
        lsn_reag_readin_clamped = max(6.0, min(198.0, lsn_reag_readin_raw))
        return round(lsn_reag_readin_clamped, 4)

    def validate_reading_estimate_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate report_aggregator invariants and scroll_depth bounds [6.0, 198.0]."""
        lsn_reag_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_reag_readin_issues.append("LSN-reag-02: missing reading_estimate_id")
        if self.scroll_depth_reag < 6.0 or self.scroll_depth_reag > 198.0:
            lsn_reag_readin_issues.append(f"LSN-reag-02: scroll_depth={self.scroll_depth_reag} outside [6.0, 198.0]")
        if self.lessons_reag_stage not in LSN_REPORT_AGGREGATOR_STATES:
            lsn_reag_readin_issues.append(f"LSN-reag-02: invalid stage {self.lessons_reag_stage}")
        return len(lsn_reag_readin_issues) == 0, lsn_reag_readin_issues


class LessonsReportAggregatorReadingEstimateProcessor:
    """Analytical Report Aggregator processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 198
    LSN_READING_ESTIMATE_FACTOR = 1.31

    def __init__(self):
        self._lsn_reag_readin_registry: Dict[str, LessonsReportAggregatorReadingEstimateRecord] = {}
        self._lsn_reag_readin_audit: List[str] = []

    def upsert_reading_estimate_reag(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsReportAggregatorReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in report_aggregator."""
        lsn_reag_readin_rec = LessonsReportAggregatorReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_reag_stage=stage,
            scroll_depth_reag=float(value),
        )
        self._lsn_reag_readin_registry[rec_id] = lsn_reag_readin_rec
        self._lsn_reag_readin_audit.append(f"LSN:reag:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_reag_readin_rec

    def quantiles_reading_estimate_band(self, lsn_reag_readin_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReadingEstimate scroll_depth."""
        if not lsn_reag_readin_values:
            return {"entity": "ReadingEstimate", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_reag_readin_sorted = sorted(round(v * self.LSN_READING_ESTIMATE_FACTOR + 4.2, 4) for v in lsn_reag_readin_values)
        lsn_reag_readin_k = len(lsn_reag_readin_sorted) - 1
        lsn_reag_readin_p25 = lsn_reag_readin_sorted[int(0.25 * lsn_reag_readin_k)]
        lsn_reag_readin_p50 = lsn_reag_readin_sorted[int(0.50 * lsn_reag_readin_k)]
        lsn_reag_readin_p90 = lsn_reag_readin_sorted[int(0.90 * lsn_reag_readin_k)]
        return {
            "entity": "ReadingEstimate",
            "metric": "scroll_depth",
            "p25": lsn_reag_readin_p25,
            "p50": lsn_reag_readin_p50,
            "p90": lsn_reag_readin_p90,
        }

    def filter_reading_estimate_above_reag(self, min_scroll_depth: float = 9.5) -> List[LessonsReportAggregatorReadingEstimateRecord]:
        """Return ReadingEstimate records in report_aggregator where scroll_depth_reag >= threshold."""
        return [r for r in self._lsn_reag_readin_registry.values() if r.scroll_depth_reag >= min_scroll_depth]

    def export_reading_estimate_snapshot_reag(self) -> str:
        """Serialize ReadingEstimate report_aggregator registry state as JSON snapshot."""
        lsn_reag_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_reag_stage,
                "scroll_depth": r.scroll_depth_reag,
                "score": r.compute_reading_estimate_score_reag(),
            }
            for r in self._lsn_reag_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "report_aggregator", "entity": "ReadingEstimate", "rows": lsn_reag_readin_rows}, indent=2)

@dataclass
class LessonsReportAggregatorLabCheckpointRecord:
    """Analytical Report Aggregator record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_reag_stage: str = "PUBLISHED"
    checkpoint_pct_reag: float = 19.9
    lsn_reag_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "reag", "lab_checkpoint"])
    lsn_reag_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_reag(self, weight: float = 1.48) -> float:
        """Evaluate reag weighted checkpoint_pct score for LabCheckpoint."""
        lsn_reag_lab_ch_raw = (self.checkpoint_pct_reag * weight) + 2.9
        lsn_reag_lab_ch_clamped = max(17.0, min(77.0, lsn_reag_lab_ch_raw))
        return round(lsn_reag_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint report_aggregator invariants and checkpoint_pct bounds [17.0, 77.0]."""
        lsn_reag_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_reag_lab_ch_issues.append("LSN-reag-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_reag < 17.0 or self.checkpoint_pct_reag > 77.0:
            lsn_reag_lab_ch_issues.append(f"LSN-reag-03: checkpoint_pct={self.checkpoint_pct_reag} outside [17.0, 77.0]")
        if self.lessons_reag_stage not in LSN_REPORT_AGGREGATOR_STATES:
            lsn_reag_lab_ch_issues.append(f"LSN-reag-03: invalid stage {self.lessons_reag_stage}")
        return len(lsn_reag_lab_ch_issues) == 0, lsn_reag_lab_ch_issues


class LessonsReportAggregatorLabCheckpointProcessor:
    """Analytical Report Aggregator processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 77
    LSN_LAB_CHECKPOINT_FACTOR = 1.48

    def __init__(self):
        self._lsn_reag_lab_ch_registry: Dict[str, LessonsReportAggregatorLabCheckpointRecord] = {}
        self._lsn_reag_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_reag(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsReportAggregatorLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in report_aggregator."""
        lsn_reag_lab_ch_rec = LessonsReportAggregatorLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_reag_stage=stage,
            checkpoint_pct_reag=float(value),
        )
        self._lsn_reag_lab_ch_registry[rec_id] = lsn_reag_lab_ch_rec
        self._lsn_reag_lab_ch_audit.append(f"LSN:reag:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_reag_lab_ch_rec

    def audit_lab_checkpoint_drift(self, lsn_reag_lab_ch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LabCheckpoint threshold drift and integrity digest."""
        lsn_reag_lab_ch_breaches = [x for x in lsn_reag_lab_ch_obs if x < 17.0 or x > 77.0]
        lsn_reag_lab_ch_digest_src = f"LSN:reag:LabCheckpoint:{len(lsn_reag_lab_ch_obs)}:{len(lsn_reag_lab_ch_breaches)}"
        lsn_reag_lab_ch_digest = hashlib.sha256(lsn_reag_lab_ch_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_reag_lab_ch_ratio = round(len(lsn_reag_lab_ch_breaches) / float(len(lsn_reag_lab_ch_obs)), 4) if lsn_reag_lab_ch_obs else 0.0
        return {
            "entity": "LabCheckpoint",
            "total": len(lsn_reag_lab_ch_obs),
            "breaches": len(lsn_reag_lab_ch_breaches),
            "breach_ratio": lsn_reag_lab_ch_ratio,
            "digest": lsn_reag_lab_ch_digest,
        }

    def filter_lab_checkpoint_above_reag(self, min_checkpoint_pct: float = 24.0) -> List[LessonsReportAggregatorLabCheckpointRecord]:
        """Return LabCheckpoint records in report_aggregator where checkpoint_pct_reag >= threshold."""
        return [r for r in self._lsn_reag_lab_ch_registry.values() if r.checkpoint_pct_reag >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_reag(self) -> str:
        """Serialize LabCheckpoint report_aggregator registry state as JSON snapshot."""
        lsn_reag_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_reag_stage,
                "checkpoint_pct": r.checkpoint_pct_reag,
                "score": r.compute_lab_checkpoint_score_reag(),
            }
            for r in self._lsn_reag_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "report_aggregator", "entity": "LabCheckpoint", "rows": lsn_reag_lab_ch_rows}, indent=2)

@dataclass
class LessonsReportAggregatorCaptionTrackRecord:
    """Analytical Report Aggregator record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_reag_stage: str = "COMPLETED"
    media_bitrate_reag: float = 4.6
    lsn_reag_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "reag", "caption_track"])
    lsn_reag_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_reag(self, weight: float = 1.65) -> float:
        """Evaluate reag weighted media_bitrate score for CaptionTrack."""
        lsn_reag_captio_raw = (self.media_bitrate_reag * weight) + 1.6
        lsn_reag_captio_clamped = max(3.0, min(106.0, lsn_reag_captio_raw))
        return round(lsn_reag_captio_clamped, 4)

    def validate_caption_track_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack report_aggregator invariants and media_bitrate bounds [3.0, 106.0]."""
        lsn_reag_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_reag_captio_issues.append("LSN-reag-04: missing caption_track_id")
        if self.media_bitrate_reag < 3.0 or self.media_bitrate_reag > 106.0:
            lsn_reag_captio_issues.append(f"LSN-reag-04: media_bitrate={self.media_bitrate_reag} outside [3.0, 106.0]")
        if self.lessons_reag_stage not in LSN_REPORT_AGGREGATOR_STATES:
            lsn_reag_captio_issues.append(f"LSN-reag-04: invalid stage {self.lessons_reag_stage}")
        return len(lsn_reag_captio_issues) == 0, lsn_reag_captio_issues


class LessonsReportAggregatorCaptionTrackProcessor:
    """Analytical Report Aggregator processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 106
    LSN_CAPTION_TRACK_FACTOR = 1.65

    def __init__(self):
        self._lsn_reag_captio_registry: Dict[str, LessonsReportAggregatorCaptionTrackRecord] = {}
        self._lsn_reag_captio_audit: List[str] = []

    def upsert_caption_track_reag(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsReportAggregatorCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in report_aggregator."""
        lsn_reag_captio_rec = LessonsReportAggregatorCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_reag_stage=stage,
            media_bitrate_reag=float(value),
        )
        self._lsn_reag_captio_registry[rec_id] = lsn_reag_captio_rec
        self._lsn_reag_captio_audit.append(f"LSN:reag:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_reag_captio_rec

    def entropy_caption_track_buckets(self, lsn_reag_captio_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for CaptionTrack."""
        if not lsn_reag_captio_points:
            return {"entity": "CaptionTrack", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        lsn_reag_captio_lo, lsn_reag_captio_hi = min(lsn_reag_captio_points), max(lsn_reag_captio_points)
        lsn_reag_captio_span = (lsn_reag_captio_hi - lsn_reag_captio_lo) or 1.0
        lsn_reag_captio_hist = [0] * bins
        for lsn_reag_captio_p in lsn_reag_captio_points:
            lsn_reag_captio_bi = min(bins - 1, int(((lsn_reag_captio_p - lsn_reag_captio_lo) / lsn_reag_captio_span) * bins))
            lsn_reag_captio_hist[lsn_reag_captio_bi] += 1
        lsn_reag_captio_tot = float(len(lsn_reag_captio_points))
        lsn_reag_captio_ent = -sum((c / lsn_reag_captio_tot) * math.log2(c / lsn_reag_captio_tot) for c in lsn_reag_captio_hist if c > 0)
        return {
            "entity": "CaptionTrack",
            "bins": lsn_reag_captio_hist,
            "entropy": round(lsn_reag_captio_ent, 4),
        }

    def filter_caption_track_above_reag(self, min_media_bitrate: float = 13.5) -> List[LessonsReportAggregatorCaptionTrackRecord]:
        """Return CaptionTrack records in report_aggregator where media_bitrate_reag >= threshold."""
        return [r for r in self._lsn_reag_captio_registry.values() if r.media_bitrate_reag >= min_media_bitrate]

    def export_caption_track_snapshot_reag(self) -> str:
        """Serialize CaptionTrack report_aggregator registry state as JSON snapshot."""
        lsn_reag_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_reag_stage,
                "media_bitrate": r.media_bitrate_reag,
                "score": r.compute_caption_track_score_reag(),
            }
            for r in self._lsn_reag_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "report_aggregator", "entity": "CaptionTrack", "rows": lsn_reag_captio_rows}, indent=2)

@dataclass
class LessonsReportAggregatorInteractiveStepRecord:
    """Analytical Report Aggregator record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_reag_stage: str = "AUTHORED"
    read_minutes_reag: float = 14.3
    lsn_reag_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "reag", "interactive_step"])
    lsn_reag_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_reag(self, weight: float = 1.82) -> float:
        """Evaluate reag weighted read_minutes score for InteractiveStep."""
        lsn_reag_intera_raw = (self.read_minutes_reag * weight) + 0.3
        lsn_reag_intera_clamped = max(14.0, min(135.0, lsn_reag_intera_raw))
        return round(lsn_reag_intera_clamped, 4)

    def validate_interactive_step_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep report_aggregator invariants and read_minutes bounds [14.0, 135.0]."""
        lsn_reag_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_reag_intera_issues.append("LSN-reag-05: missing interactive_step_id")
        if self.read_minutes_reag < 14.0 or self.read_minutes_reag > 135.0:
            lsn_reag_intera_issues.append(f"LSN-reag-05: read_minutes={self.read_minutes_reag} outside [14.0, 135.0]")
        if self.lessons_reag_stage not in LSN_REPORT_AGGREGATOR_STATES:
            lsn_reag_intera_issues.append(f"LSN-reag-05: invalid stage {self.lessons_reag_stage}")
        return len(lsn_reag_intera_issues) == 0, lsn_reag_intera_issues


class LessonsReportAggregatorInteractiveStepProcessor:
    """Analytical Report Aggregator processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 135
    LSN_INTERACTIVE_STEP_FACTOR = 1.82

    def __init__(self):
        self._lsn_reag_intera_registry: Dict[str, LessonsReportAggregatorInteractiveStepRecord] = {}
        self._lsn_reag_intera_audit: List[str] = []

    def upsert_interactive_step_reag(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsReportAggregatorInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in report_aggregator."""
        lsn_reag_intera_rec = LessonsReportAggregatorInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_reag_stage=stage,
            read_minutes_reag=float(value),
        )
        self._lsn_reag_intera_registry[rec_id] = lsn_reag_intera_rec
        self._lsn_reag_intera_audit.append(f"LSN:reag:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_reag_intera_rec

    def evaluate_interactive_step_cohort(self, lsn_reag_intera_samples: List[float]) -> Dict[str, Any]:
        """Compute InteractiveStep cohort dispersion and z-score outlier count."""
        if not lsn_reag_intera_samples:
            return {"entity": "InteractiveStep", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_reag_intera_scaled = [round((v * self.LSN_INTERACTIVE_STEP_FACTOR) + 0.3, 4) for v in lsn_reag_intera_samples]
        lsn_reag_intera_n = len(lsn_reag_intera_scaled)
        lsn_reag_intera_mean = sum(lsn_reag_intera_scaled) / float(lsn_reag_intera_n)
        lsn_reag_intera_var = sum((x - lsn_reag_intera_mean) ** 2 for x in lsn_reag_intera_scaled) / float(lsn_reag_intera_n)
        lsn_reag_intera_std = math.sqrt(lsn_reag_intera_var) or 1e-6
        lsn_reag_intera_outliers = sum(1 for x in lsn_reag_intera_scaled if abs(x - lsn_reag_intera_mean) > 2.0 * lsn_reag_intera_std)
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "count": lsn_reag_intera_n,
            "mean": round(lsn_reag_intera_mean, 4),
            "std_dev": round(lsn_reag_intera_std, 4),
            "outliers": lsn_reag_intera_outliers,
        }

    def filter_interactive_step_above_reag(self, min_read_minutes: float = 28.0) -> List[LessonsReportAggregatorInteractiveStepRecord]:
        """Return InteractiveStep records in report_aggregator where read_minutes_reag >= threshold."""
        return [r for r in self._lsn_reag_intera_registry.values() if r.read_minutes_reag >= min_read_minutes]

    def export_interactive_step_snapshot_reag(self) -> str:
        """Serialize InteractiveStep report_aggregator registry state as JSON snapshot."""
        lsn_reag_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_reag_stage,
                "read_minutes": r.read_minutes_reag,
                "score": r.compute_interactive_step_score_reag(),
            }
            for r in self._lsn_reag_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "report_aggregator", "entity": "InteractiveStep", "rows": lsn_reag_intera_rows}, indent=2)

@dataclass
class LessonsReportAggregatorBookmarkPinRecord:
    """Analytical Report Aggregator record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_reag_stage: str = "REVIEWED"
    scroll_depth_reag: float = 28.7
    lsn_reag_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "reag", "bookmark_pin"])
    lsn_reag_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_reag(self, weight: float = 1.14) -> float:
        """Evaluate reag weighted scroll_depth score for BookmarkPin."""
        lsn_reag_bookma_raw = (self.scroll_depth_reag * weight) + 3.7
        lsn_reag_bookma_clamped = max(25.0, min(164.0, lsn_reag_bookma_raw))
        return round(lsn_reag_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin report_aggregator invariants and scroll_depth bounds [25.0, 164.0]."""
        lsn_reag_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_reag_bookma_issues.append("LSN-reag-06: missing bookmark_pin_id")
        if self.scroll_depth_reag < 25.0 or self.scroll_depth_reag > 164.0:
            lsn_reag_bookma_issues.append(f"LSN-reag-06: scroll_depth={self.scroll_depth_reag} outside [25.0, 164.0]")
        if self.lessons_reag_stage not in LSN_REPORT_AGGREGATOR_STATES:
            lsn_reag_bookma_issues.append(f"LSN-reag-06: invalid stage {self.lessons_reag_stage}")
        return len(lsn_reag_bookma_issues) == 0, lsn_reag_bookma_issues


class LessonsReportAggregatorBookmarkPinProcessor:
    """Analytical Report Aggregator processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 164
    LSN_BOOKMARK_PIN_FACTOR = 1.14

    def __init__(self):
        self._lsn_reag_bookma_registry: Dict[str, LessonsReportAggregatorBookmarkPinRecord] = {}
        self._lsn_reag_bookma_audit: List[str] = []

    def upsert_bookmark_pin_reag(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsReportAggregatorBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in report_aggregator."""
        lsn_reag_bookma_rec = LessonsReportAggregatorBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_reag_stage=stage,
            scroll_depth_reag=float(value),
        )
        self._lsn_reag_bookma_registry[rec_id] = lsn_reag_bookma_rec
        self._lsn_reag_bookma_audit.append(f"LSN:reag:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_reag_bookma_rec

    def smooth_bookmark_pin_series(self, lsn_reag_bookma_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over BookmarkPin scroll_depth time series."""
        if not lsn_reag_bookma_series:
            return {"entity": "BookmarkPin", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        lsn_reag_bookma_ema = lsn_reag_bookma_series[0] * self.LSN_BOOKMARK_PIN_FACTOR
        lsn_reag_bookma_prev = lsn_reag_bookma_ema
        for lsn_reag_bookma_pt in lsn_reag_bookma_series[1:]:
            lsn_reag_bookma_prev = lsn_reag_bookma_ema
            lsn_reag_bookma_adj = (lsn_reag_bookma_pt * self.LSN_BOOKMARK_PIN_FACTOR) + 3.7
            lsn_reag_bookma_ema = (alpha * lsn_reag_bookma_adj) + ((1.0 - alpha) * lsn_reag_bookma_ema)
        return {
            "entity": "BookmarkPin",
            "metric": "scroll_depth",
            "ema": round(lsn_reag_bookma_ema, 4),
            "slope": round(lsn_reag_bookma_ema - lsn_reag_bookma_prev, 4),
        }

    def filter_bookmark_pin_above_reag(self, min_scroll_depth: float = 42.5) -> List[LessonsReportAggregatorBookmarkPinRecord]:
        """Return BookmarkPin records in report_aggregator where scroll_depth_reag >= threshold."""
        return [r for r in self._lsn_reag_bookma_registry.values() if r.scroll_depth_reag >= min_scroll_depth]

    def export_bookmark_pin_snapshot_reag(self) -> str:
        """Serialize BookmarkPin report_aggregator registry state as JSON snapshot."""
        lsn_reag_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_reag_stage,
                "scroll_depth": r.scroll_depth_reag,
                "score": r.compute_bookmark_pin_score_reag(),
            }
            for r in self._lsn_reag_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "report_aggregator", "entity": "BookmarkPin", "rows": lsn_reag_bookma_rows}, indent=2)
