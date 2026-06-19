"""Enterprise LMS Lessons: Domain Event Bus Subscriber.

Domain Code: LSN | Module: lessons.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
LSN_EVENT_BUS_SUBSCRIBER_SEED = 248
LSN_EVENT_BUS_SUBSCRIBER_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_EVENT_BUS_SUBSCRIBER_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsEventBusSubscriberDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.73
    scroll_depth: float = 1.4
    checkpoint_pct: float = 78.0
    media_bitrate: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_event_bus_subscriber_248"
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

class LessonsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Lessons (LSN)."""

    def __init__(self, capacity: int = 348):
        self.capacity = capacity
        self._lessons_event_bus_subscriber_items: Dict[str, LessonsEventBusSubscriberDescriptor] = {}
        self._lessons_event_bus_subscriber_events: List[str] = []

    def register_media_unit_lsn(self, item: LessonsEventBusSubscriberDescriptor) -> LessonsEventBusSubscriberDescriptor:
        """Register MediaUnit descriptor inside Lessons event_bus_subscriber."""
        uid = item.lessons_uid
        self._lessons_event_bus_subscriber_items[uid] = item
        self._lessons_event_bus_subscriber_events.append(f"LSN:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_reading_estimate_lsn(self) -> Dict[str, Any]:
        """Summarize read_minutes and scroll_depth across registered ReadingEstimate records."""
        items = list(self._lessons_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "lessons", "archetype": "event_bus_subscriber", "count": 0, "read_minutes_avg": 0.0}
        avg_m0 = sum(getattr(it, "read_minutes", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scroll_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "lessons",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "read_minutes_avg": round(avg_m0, 4),
            "scroll_depth_avg": round(avg_m1, 4),
        }

@dataclass
class LessonsEventBusSubscriberMediaUnitRecord:
    """Domain Event Bus Subscriber record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_evbusu_stage: str = "AUTHORED"
    read_minutes_evbusu: float = 27.9
    lsn_evbusu_media__tags: List[str] = field(default_factory=lambda: ["LSN", "evbusu", "media_unit"])
    lsn_evbusu_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_evbusu(self, weight: float = 1.78) -> float:
        """Evaluate evbusu weighted read_minutes score for MediaUnit."""
        lsn_evbusu_media__raw = (self.read_minutes_evbusu * weight) + 3.9
        lsn_evbusu_media__clamped = max(24.0, min(148.0, lsn_evbusu_media__raw))
        return round(lsn_evbusu_media__clamped, 4)

    def validate_media_unit_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit event_bus_subscriber invariants and read_minutes bounds [24.0, 148.0]."""
        lsn_evbusu_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_evbusu_media__issues.append("LSN-evbusu-01: missing media_unit_id")
        if self.read_minutes_evbusu < 24.0 or self.read_minutes_evbusu > 148.0:
            lsn_evbusu_media__issues.append(f"LSN-evbusu-01: read_minutes={self.read_minutes_evbusu} outside [24.0, 148.0]")
        if self.lessons_evbusu_stage not in LSN_EVENT_BUS_SUBSCRIBER_STATES:
            lsn_evbusu_media__issues.append(f"LSN-evbusu-01: invalid stage {self.lessons_evbusu_stage}")
        return len(lsn_evbusu_media__issues) == 0, lsn_evbusu_media__issues


class LessonsEventBusSubscriberMediaUnitProcessor:
    """Domain Event Bus Subscriber processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 148
    LSN_MEDIA_UNIT_FACTOR = 1.78

    def __init__(self):
        self._lsn_evbusu_media__registry: Dict[str, LessonsEventBusSubscriberMediaUnitRecord] = {}
        self._lsn_evbusu_media__audit: List[str] = []

    def upsert_media_unit_evbusu(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsEventBusSubscriberMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in event_bus_subscriber."""
        lsn_evbusu_media__rec = LessonsEventBusSubscriberMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_evbusu_stage=stage,
            read_minutes_evbusu=float(value),
        )
        self._lsn_evbusu_media__registry[rec_id] = lsn_evbusu_media__rec
        self._lsn_evbusu_media__audit.append(f"LSN:evbusu:MediaUnit:{rec_id}={value:.2f}")
        return lsn_evbusu_media__rec

    def audit_media_unit_drift(self, lsn_evbusu_media__obs: List[float]) -> Dict[str, Any]:
        """Evaluate MediaUnit threshold drift and integrity digest."""
        lsn_evbusu_media__breaches = [x for x in lsn_evbusu_media__obs if x < 24.0 or x > 148.0]
        lsn_evbusu_media__digest_src = f"LSN:evbusu:MediaUnit:{len(lsn_evbusu_media__obs)}:{len(lsn_evbusu_media__breaches)}"
        lsn_evbusu_media__digest = hashlib.sha256(lsn_evbusu_media__digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_evbusu_media__ratio = round(len(lsn_evbusu_media__breaches) / float(len(lsn_evbusu_media__obs)), 4) if lsn_evbusu_media__obs else 0.0
        return {
            "entity": "MediaUnit",
            "total": len(lsn_evbusu_media__obs),
            "breaches": len(lsn_evbusu_media__breaches),
            "breach_ratio": lsn_evbusu_media__ratio,
            "digest": lsn_evbusu_media__digest,
        }

    def filter_media_unit_above_evbusu(self, min_read_minutes: float = 24.0) -> List[LessonsEventBusSubscriberMediaUnitRecord]:
        """Return MediaUnit records in event_bus_subscriber where read_minutes_evbusu >= threshold."""
        return [r for r in self._lsn_evbusu_media__registry.values() if r.read_minutes_evbusu >= min_read_minutes]

    def export_media_unit_snapshot_evbusu(self) -> str:
        """Serialize MediaUnit event_bus_subscriber registry state as JSON snapshot."""
        lsn_evbusu_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_evbusu_stage,
                "read_minutes": r.read_minutes_evbusu,
                "score": r.compute_media_unit_score_evbusu(),
            }
            for r in self._lsn_evbusu_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "event_bus_subscriber", "entity": "MediaUnit", "rows": lsn_evbusu_media__rows}, indent=2)

@dataclass
class LessonsEventBusSubscriberReadingEstimateRecord:
    """Domain Event Bus Subscriber record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_evbusu_stage: str = "REVIEWED"
    scroll_depth_evbusu: float = 10.5
    lsn_evbusu_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "evbusu", "reading_estimate"])
    lsn_evbusu_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_evbusu(self, weight: float = 1.1) -> float:
        """Evaluate evbusu weighted scroll_depth score for ReadingEstimate."""
        lsn_evbusu_readin_raw = (self.scroll_depth_evbusu * weight) + 0.5
        lsn_evbusu_readin_clamped = max(10.0, min(177.0, lsn_evbusu_readin_raw))
        return round(lsn_evbusu_readin_clamped, 4)

    def validate_reading_estimate_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate event_bus_subscriber invariants and scroll_depth bounds [10.0, 177.0]."""
        lsn_evbusu_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_evbusu_readin_issues.append("LSN-evbusu-02: missing reading_estimate_id")
        if self.scroll_depth_evbusu < 10.0 or self.scroll_depth_evbusu > 177.0:
            lsn_evbusu_readin_issues.append(f"LSN-evbusu-02: scroll_depth={self.scroll_depth_evbusu} outside [10.0, 177.0]")
        if self.lessons_evbusu_stage not in LSN_EVENT_BUS_SUBSCRIBER_STATES:
            lsn_evbusu_readin_issues.append(f"LSN-evbusu-02: invalid stage {self.lessons_evbusu_stage}")
        return len(lsn_evbusu_readin_issues) == 0, lsn_evbusu_readin_issues


class LessonsEventBusSubscriberReadingEstimateProcessor:
    """Domain Event Bus Subscriber processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 177
    LSN_READING_ESTIMATE_FACTOR = 1.1

    def __init__(self):
        self._lsn_evbusu_readin_registry: Dict[str, LessonsEventBusSubscriberReadingEstimateRecord] = {}
        self._lsn_evbusu_readin_audit: List[str] = []

    def upsert_reading_estimate_evbusu(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsEventBusSubscriberReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in event_bus_subscriber."""
        lsn_evbusu_readin_rec = LessonsEventBusSubscriberReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_evbusu_stage=stage,
            scroll_depth_evbusu=float(value),
        )
        self._lsn_evbusu_readin_registry[rec_id] = lsn_evbusu_readin_rec
        self._lsn_evbusu_readin_audit.append(f"LSN:evbusu:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_evbusu_readin_rec

    def entropy_reading_estimate_buckets(self, lsn_evbusu_readin_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReadingEstimate."""
        if not lsn_evbusu_readin_points:
            return {"entity": "ReadingEstimate", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        lsn_evbusu_readin_lo, lsn_evbusu_readin_hi = min(lsn_evbusu_readin_points), max(lsn_evbusu_readin_points)
        lsn_evbusu_readin_span = (lsn_evbusu_readin_hi - lsn_evbusu_readin_lo) or 1.0
        lsn_evbusu_readin_hist = [0] * bins
        for lsn_evbusu_readin_p in lsn_evbusu_readin_points:
            lsn_evbusu_readin_bi = min(bins - 1, int(((lsn_evbusu_readin_p - lsn_evbusu_readin_lo) / lsn_evbusu_readin_span) * bins))
            lsn_evbusu_readin_hist[lsn_evbusu_readin_bi] += 1
        lsn_evbusu_readin_tot = float(len(lsn_evbusu_readin_points))
        lsn_evbusu_readin_ent = -sum((c / lsn_evbusu_readin_tot) * math.log2(c / lsn_evbusu_readin_tot) for c in lsn_evbusu_readin_hist if c > 0)
        return {
            "entity": "ReadingEstimate",
            "bins": lsn_evbusu_readin_hist,
            "entropy": round(lsn_evbusu_readin_ent, 4),
        }

    def filter_reading_estimate_above_evbusu(self, min_scroll_depth: float = 13.5) -> List[LessonsEventBusSubscriberReadingEstimateRecord]:
        """Return ReadingEstimate records in event_bus_subscriber where scroll_depth_evbusu >= threshold."""
        return [r for r in self._lsn_evbusu_readin_registry.values() if r.scroll_depth_evbusu >= min_scroll_depth]

    def export_reading_estimate_snapshot_evbusu(self) -> str:
        """Serialize ReadingEstimate event_bus_subscriber registry state as JSON snapshot."""
        lsn_evbusu_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_evbusu_stage,
                "scroll_depth": r.scroll_depth_evbusu,
                "score": r.compute_reading_estimate_score_evbusu(),
            }
            for r in self._lsn_evbusu_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "event_bus_subscriber", "entity": "ReadingEstimate", "rows": lsn_evbusu_readin_rows}, indent=2)

@dataclass
class LessonsEventBusSubscriberLabCheckpointRecord:
    """Domain Event Bus Subscriber record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_evbusu_stage: str = "PUBLISHED"
    checkpoint_pct_evbusu: float = 22.8
    lsn_evbusu_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "evbusu", "lab_checkpoint"])
    lsn_evbusu_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_evbusu(self, weight: float = 1.27) -> float:
        """Evaluate evbusu weighted checkpoint_pct score for LabCheckpoint."""
        lsn_evbusu_lab_ch_raw = (self.checkpoint_pct_evbusu * weight) + 1.8
        lsn_evbusu_lab_ch_clamped = max(21.0, min(56.0, lsn_evbusu_lab_ch_raw))
        return round(lsn_evbusu_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint event_bus_subscriber invariants and checkpoint_pct bounds [21.0, 56.0]."""
        lsn_evbusu_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_evbusu_lab_ch_issues.append("LSN-evbusu-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_evbusu < 21.0 or self.checkpoint_pct_evbusu > 56.0:
            lsn_evbusu_lab_ch_issues.append(f"LSN-evbusu-03: checkpoint_pct={self.checkpoint_pct_evbusu} outside [21.0, 56.0]")
        if self.lessons_evbusu_stage not in LSN_EVENT_BUS_SUBSCRIBER_STATES:
            lsn_evbusu_lab_ch_issues.append(f"LSN-evbusu-03: invalid stage {self.lessons_evbusu_stage}")
        return len(lsn_evbusu_lab_ch_issues) == 0, lsn_evbusu_lab_ch_issues


class LessonsEventBusSubscriberLabCheckpointProcessor:
    """Domain Event Bus Subscriber processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 56
    LSN_LAB_CHECKPOINT_FACTOR = 1.27

    def __init__(self):
        self._lsn_evbusu_lab_ch_registry: Dict[str, LessonsEventBusSubscriberLabCheckpointRecord] = {}
        self._lsn_evbusu_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_evbusu(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsEventBusSubscriberLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in event_bus_subscriber."""
        lsn_evbusu_lab_ch_rec = LessonsEventBusSubscriberLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_evbusu_stage=stage,
            checkpoint_pct_evbusu=float(value),
        )
        self._lsn_evbusu_lab_ch_registry[rec_id] = lsn_evbusu_lab_ch_rec
        self._lsn_evbusu_lab_ch_audit.append(f"LSN:evbusu:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_evbusu_lab_ch_rec

    def evaluate_lab_checkpoint_cohort(self, lsn_evbusu_lab_ch_samples: List[float]) -> Dict[str, Any]:
        """Compute LabCheckpoint cohort dispersion and z-score outlier count."""
        if not lsn_evbusu_lab_ch_samples:
            return {"entity": "LabCheckpoint", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_evbusu_lab_ch_scaled = [round((v * self.LSN_LAB_CHECKPOINT_FACTOR) + 1.8, 4) for v in lsn_evbusu_lab_ch_samples]
        lsn_evbusu_lab_ch_n = len(lsn_evbusu_lab_ch_scaled)
        lsn_evbusu_lab_ch_mean = sum(lsn_evbusu_lab_ch_scaled) / float(lsn_evbusu_lab_ch_n)
        lsn_evbusu_lab_ch_var = sum((x - lsn_evbusu_lab_ch_mean) ** 2 for x in lsn_evbusu_lab_ch_scaled) / float(lsn_evbusu_lab_ch_n)
        lsn_evbusu_lab_ch_std = math.sqrt(lsn_evbusu_lab_ch_var) or 1e-6
        lsn_evbusu_lab_ch_outliers = sum(1 for x in lsn_evbusu_lab_ch_scaled if abs(x - lsn_evbusu_lab_ch_mean) > 2.0 * lsn_evbusu_lab_ch_std)
        return {
            "entity": "LabCheckpoint",
            "metric": "checkpoint_pct",
            "count": lsn_evbusu_lab_ch_n,
            "mean": round(lsn_evbusu_lab_ch_mean, 4),
            "std_dev": round(lsn_evbusu_lab_ch_std, 4),
            "outliers": lsn_evbusu_lab_ch_outliers,
        }

    def filter_lab_checkpoint_above_evbusu(self, min_checkpoint_pct: float = 28.0) -> List[LessonsEventBusSubscriberLabCheckpointRecord]:
        """Return LabCheckpoint records in event_bus_subscriber where checkpoint_pct_evbusu >= threshold."""
        return [r for r in self._lsn_evbusu_lab_ch_registry.values() if r.checkpoint_pct_evbusu >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_evbusu(self) -> str:
        """Serialize LabCheckpoint event_bus_subscriber registry state as JSON snapshot."""
        lsn_evbusu_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_evbusu_stage,
                "checkpoint_pct": r.checkpoint_pct_evbusu,
                "score": r.compute_lab_checkpoint_score_evbusu(),
            }
            for r in self._lsn_evbusu_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "event_bus_subscriber", "entity": "LabCheckpoint", "rows": lsn_evbusu_lab_ch_rows}, indent=2)

@dataclass
class LessonsEventBusSubscriberCaptionTrackRecord:
    """Domain Event Bus Subscriber record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_evbusu_stage: str = "COMPLETED"
    media_bitrate_evbusu: float = 10.1
    lsn_evbusu_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "evbusu", "caption_track"])
    lsn_evbusu_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_evbusu(self, weight: float = 1.44) -> float:
        """Evaluate evbusu weighted media_bitrate score for CaptionTrack."""
        lsn_evbusu_captio_raw = (self.media_bitrate_evbusu * weight) + 3.1
        lsn_evbusu_captio_clamped = max(7.0, min(85.0, lsn_evbusu_captio_raw))
        return round(lsn_evbusu_captio_clamped, 4)

    def validate_caption_track_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack event_bus_subscriber invariants and media_bitrate bounds [7.0, 85.0]."""
        lsn_evbusu_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_evbusu_captio_issues.append("LSN-evbusu-04: missing caption_track_id")
        if self.media_bitrate_evbusu < 7.0 or self.media_bitrate_evbusu > 85.0:
            lsn_evbusu_captio_issues.append(f"LSN-evbusu-04: media_bitrate={self.media_bitrate_evbusu} outside [7.0, 85.0]")
        if self.lessons_evbusu_stage not in LSN_EVENT_BUS_SUBSCRIBER_STATES:
            lsn_evbusu_captio_issues.append(f"LSN-evbusu-04: invalid stage {self.lessons_evbusu_stage}")
        return len(lsn_evbusu_captio_issues) == 0, lsn_evbusu_captio_issues


class LessonsEventBusSubscriberCaptionTrackProcessor:
    """Domain Event Bus Subscriber processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 85
    LSN_CAPTION_TRACK_FACTOR = 1.44

    def __init__(self):
        self._lsn_evbusu_captio_registry: Dict[str, LessonsEventBusSubscriberCaptionTrackRecord] = {}
        self._lsn_evbusu_captio_audit: List[str] = []

    def upsert_caption_track_evbusu(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsEventBusSubscriberCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in event_bus_subscriber."""
        lsn_evbusu_captio_rec = LessonsEventBusSubscriberCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_evbusu_stage=stage,
            media_bitrate_evbusu=float(value),
        )
        self._lsn_evbusu_captio_registry[rec_id] = lsn_evbusu_captio_rec
        self._lsn_evbusu_captio_audit.append(f"LSN:evbusu:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_evbusu_captio_rec

    def smooth_caption_track_series(self, lsn_evbusu_captio_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over CaptionTrack media_bitrate time series."""
        if not lsn_evbusu_captio_series:
            return {"entity": "CaptionTrack", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        lsn_evbusu_captio_ema = lsn_evbusu_captio_series[0] * self.LSN_CAPTION_TRACK_FACTOR
        lsn_evbusu_captio_prev = lsn_evbusu_captio_ema
        for lsn_evbusu_captio_pt in lsn_evbusu_captio_series[1:]:
            lsn_evbusu_captio_prev = lsn_evbusu_captio_ema
            lsn_evbusu_captio_adj = (lsn_evbusu_captio_pt * self.LSN_CAPTION_TRACK_FACTOR) + 3.1
            lsn_evbusu_captio_ema = (alpha * lsn_evbusu_captio_adj) + ((1.0 - alpha) * lsn_evbusu_captio_ema)
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "ema": round(lsn_evbusu_captio_ema, 4),
            "slope": round(lsn_evbusu_captio_ema - lsn_evbusu_captio_prev, 4),
        }

    def filter_caption_track_above_evbusu(self, min_media_bitrate: float = 17.5) -> List[LessonsEventBusSubscriberCaptionTrackRecord]:
        """Return CaptionTrack records in event_bus_subscriber where media_bitrate_evbusu >= threshold."""
        return [r for r in self._lsn_evbusu_captio_registry.values() if r.media_bitrate_evbusu >= min_media_bitrate]

    def export_caption_track_snapshot_evbusu(self) -> str:
        """Serialize CaptionTrack event_bus_subscriber registry state as JSON snapshot."""
        lsn_evbusu_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_evbusu_stage,
                "media_bitrate": r.media_bitrate_evbusu,
                "score": r.compute_caption_track_score_evbusu(),
            }
            for r in self._lsn_evbusu_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "event_bus_subscriber", "entity": "CaptionTrack", "rows": lsn_evbusu_captio_rows}, indent=2)

@dataclass
class LessonsEventBusSubscriberInteractiveStepRecord:
    """Domain Event Bus Subscriber record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_evbusu_stage: str = "AUTHORED"
    read_minutes_evbusu: float = 22.4
    lsn_evbusu_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "evbusu", "interactive_step"])
    lsn_evbusu_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_evbusu(self, weight: float = 1.61) -> float:
        """Evaluate evbusu weighted read_minutes score for InteractiveStep."""
        lsn_evbusu_intera_raw = (self.read_minutes_evbusu * weight) + 4.4
        lsn_evbusu_intera_clamped = max(18.0, min(114.0, lsn_evbusu_intera_raw))
        return round(lsn_evbusu_intera_clamped, 4)

    def validate_interactive_step_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep event_bus_subscriber invariants and read_minutes bounds [18.0, 114.0]."""
        lsn_evbusu_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_evbusu_intera_issues.append("LSN-evbusu-05: missing interactive_step_id")
        if self.read_minutes_evbusu < 18.0 or self.read_minutes_evbusu > 114.0:
            lsn_evbusu_intera_issues.append(f"LSN-evbusu-05: read_minutes={self.read_minutes_evbusu} outside [18.0, 114.0]")
        if self.lessons_evbusu_stage not in LSN_EVENT_BUS_SUBSCRIBER_STATES:
            lsn_evbusu_intera_issues.append(f"LSN-evbusu-05: invalid stage {self.lessons_evbusu_stage}")
        return len(lsn_evbusu_intera_issues) == 0, lsn_evbusu_intera_issues


class LessonsEventBusSubscriberInteractiveStepProcessor:
    """Domain Event Bus Subscriber processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 114
    LSN_INTERACTIVE_STEP_FACTOR = 1.61

    def __init__(self):
        self._lsn_evbusu_intera_registry: Dict[str, LessonsEventBusSubscriberInteractiveStepRecord] = {}
        self._lsn_evbusu_intera_audit: List[str] = []

    def upsert_interactive_step_evbusu(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsEventBusSubscriberInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in event_bus_subscriber."""
        lsn_evbusu_intera_rec = LessonsEventBusSubscriberInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_evbusu_stage=stage,
            read_minutes_evbusu=float(value),
        )
        self._lsn_evbusu_intera_registry[rec_id] = lsn_evbusu_intera_rec
        self._lsn_evbusu_intera_audit.append(f"LSN:evbusu:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_evbusu_intera_rec

    def quantiles_interactive_step_band(self, lsn_evbusu_intera_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InteractiveStep read_minutes."""
        if not lsn_evbusu_intera_values:
            return {"entity": "InteractiveStep", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_evbusu_intera_sorted = sorted(round(v * self.LSN_INTERACTIVE_STEP_FACTOR + 4.4, 4) for v in lsn_evbusu_intera_values)
        lsn_evbusu_intera_k = len(lsn_evbusu_intera_sorted) - 1
        lsn_evbusu_intera_p25 = lsn_evbusu_intera_sorted[int(0.25 * lsn_evbusu_intera_k)]
        lsn_evbusu_intera_p50 = lsn_evbusu_intera_sorted[int(0.50 * lsn_evbusu_intera_k)]
        lsn_evbusu_intera_p90 = lsn_evbusu_intera_sorted[int(0.90 * lsn_evbusu_intera_k)]
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "p25": lsn_evbusu_intera_p25,
            "p50": lsn_evbusu_intera_p50,
            "p90": lsn_evbusu_intera_p90,
        }

    def filter_interactive_step_above_evbusu(self, min_read_minutes: float = 32.0) -> List[LessonsEventBusSubscriberInteractiveStepRecord]:
        """Return InteractiveStep records in event_bus_subscriber where read_minutes_evbusu >= threshold."""
        return [r for r in self._lsn_evbusu_intera_registry.values() if r.read_minutes_evbusu >= min_read_minutes]

    def export_interactive_step_snapshot_evbusu(self) -> str:
        """Serialize InteractiveStep event_bus_subscriber registry state as JSON snapshot."""
        lsn_evbusu_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_evbusu_stage,
                "read_minutes": r.read_minutes_evbusu,
                "score": r.compute_interactive_step_score_evbusu(),
            }
            for r in self._lsn_evbusu_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "event_bus_subscriber", "entity": "InteractiveStep", "rows": lsn_evbusu_intera_rows}, indent=2)

@dataclass
class LessonsEventBusSubscriberBookmarkPinRecord:
    """Domain Event Bus Subscriber record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_evbusu_stage: str = "REVIEWED"
    scroll_depth_evbusu: float = 5.0
    lsn_evbusu_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "evbusu", "bookmark_pin"])
    lsn_evbusu_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_evbusu(self, weight: float = 1.78) -> float:
        """Evaluate evbusu weighted scroll_depth score for BookmarkPin."""
        lsn_evbusu_bookma_raw = (self.scroll_depth_evbusu * weight) + 1.0
        lsn_evbusu_bookma_clamped = max(4.0, min(143.0, lsn_evbusu_bookma_raw))
        return round(lsn_evbusu_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin event_bus_subscriber invariants and scroll_depth bounds [4.0, 143.0]."""
        lsn_evbusu_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_evbusu_bookma_issues.append("LSN-evbusu-06: missing bookmark_pin_id")
        if self.scroll_depth_evbusu < 4.0 or self.scroll_depth_evbusu > 143.0:
            lsn_evbusu_bookma_issues.append(f"LSN-evbusu-06: scroll_depth={self.scroll_depth_evbusu} outside [4.0, 143.0]")
        if self.lessons_evbusu_stage not in LSN_EVENT_BUS_SUBSCRIBER_STATES:
            lsn_evbusu_bookma_issues.append(f"LSN-evbusu-06: invalid stage {self.lessons_evbusu_stage}")
        return len(lsn_evbusu_bookma_issues) == 0, lsn_evbusu_bookma_issues


class LessonsEventBusSubscriberBookmarkPinProcessor:
    """Domain Event Bus Subscriber processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 143
    LSN_BOOKMARK_PIN_FACTOR = 1.78

    def __init__(self):
        self._lsn_evbusu_bookma_registry: Dict[str, LessonsEventBusSubscriberBookmarkPinRecord] = {}
        self._lsn_evbusu_bookma_audit: List[str] = []

    def upsert_bookmark_pin_evbusu(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsEventBusSubscriberBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in event_bus_subscriber."""
        lsn_evbusu_bookma_rec = LessonsEventBusSubscriberBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_evbusu_stage=stage,
            scroll_depth_evbusu=float(value),
        )
        self._lsn_evbusu_bookma_registry[rec_id] = lsn_evbusu_bookma_rec
        self._lsn_evbusu_bookma_audit.append(f"LSN:evbusu:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_evbusu_bookma_rec

    def audit_bookmark_pin_drift(self, lsn_evbusu_bookma_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BookmarkPin threshold drift and integrity digest."""
        lsn_evbusu_bookma_breaches = [x for x in lsn_evbusu_bookma_obs if x < 4.0 or x > 143.0]
        lsn_evbusu_bookma_digest_src = f"LSN:evbusu:BookmarkPin:{len(lsn_evbusu_bookma_obs)}:{len(lsn_evbusu_bookma_breaches)}"
        lsn_evbusu_bookma_digest = hashlib.sha256(lsn_evbusu_bookma_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_evbusu_bookma_ratio = round(len(lsn_evbusu_bookma_breaches) / float(len(lsn_evbusu_bookma_obs)), 4) if lsn_evbusu_bookma_obs else 0.0
        return {
            "entity": "BookmarkPin",
            "total": len(lsn_evbusu_bookma_obs),
            "breaches": len(lsn_evbusu_bookma_breaches),
            "breach_ratio": lsn_evbusu_bookma_ratio,
            "digest": lsn_evbusu_bookma_digest,
        }

    def filter_bookmark_pin_above_evbusu(self, min_scroll_depth: float = 21.5) -> List[LessonsEventBusSubscriberBookmarkPinRecord]:
        """Return BookmarkPin records in event_bus_subscriber where scroll_depth_evbusu >= threshold."""
        return [r for r in self._lsn_evbusu_bookma_registry.values() if r.scroll_depth_evbusu >= min_scroll_depth]

    def export_bookmark_pin_snapshot_evbusu(self) -> str:
        """Serialize BookmarkPin event_bus_subscriber registry state as JSON snapshot."""
        lsn_evbusu_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_evbusu_stage,
                "scroll_depth": r.scroll_depth_evbusu,
                "score": r.compute_bookmark_pin_score_evbusu(),
            }
            for r in self._lsn_evbusu_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "event_bus_subscriber", "entity": "BookmarkPin", "rows": lsn_evbusu_bookma_rows}, indent=2)
