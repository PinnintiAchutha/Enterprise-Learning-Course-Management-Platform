"""Enterprise LMS Lessons: Alert & Notification Dispatcher.

Domain Code: LSN | Module: lessons.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
LSN_NOTIFICATION_DISPATCHER_SEED = 346
LSN_NOTIFICATION_DISPATCHER_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_NOTIFICATION_DISPATCHER_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsNotificationDispatcherDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.71
    scroll_depth: float = 1.8
    checkpoint_pct: float = 86.0
    media_bitrate: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_notification_dispatcher_346"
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

class LessonsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Lessons (LSN)."""

    def __init__(self, capacity: int = 446):
        self.capacity = capacity
        self._lessons_notification_dispatcher_items: Dict[str, LessonsNotificationDispatcherDescriptor] = {}
        self._lessons_notification_dispatcher_events: List[str] = []

    def register_media_unit_lsn(self, item: LessonsNotificationDispatcherDescriptor) -> LessonsNotificationDispatcherDescriptor:
        """Register MediaUnit descriptor inside Lessons notification_dispatcher."""
        uid = item.lessons_uid
        self._lessons_notification_dispatcher_items[uid] = item
        self._lessons_notification_dispatcher_events.append(f"LSN:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_reading_estimate_lsn(self) -> Dict[str, Any]:
        """Summarize read_minutes and scroll_depth across registered ReadingEstimate records."""
        items = list(self._lessons_notification_dispatcher_items.values())
        if not items:
            return {"domain": "lessons", "archetype": "notification_dispatcher", "count": 0, "read_minutes_avg": 0.0}
        avg_m0 = sum(getattr(it, "read_minutes", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scroll_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "lessons",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "read_minutes_avg": round(avg_m0, 4),
            "scroll_depth_avg": round(avg_m1, 4),
        }

@dataclass
class LessonsNotificationDispatcherMediaUnitRecord:
    """Alert & Notification Dispatcher record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_nodi_stage: str = "AUTHORED"
    read_minutes_nodi: float = 22.4
    lsn_nodi_media__tags: List[str] = field(default_factory=lambda: ["LSN", "nodi", "media_unit"])
    lsn_nodi_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_nodi(self, weight: float = 1.06) -> float:
        """Evaluate nodi weighted read_minutes score for MediaUnit."""
        lsn_nodi_media__raw = (self.read_minutes_nodi * weight) + 0.4
        lsn_nodi_media__clamped = max(22.0, min(96.0, lsn_nodi_media__raw))
        return round(lsn_nodi_media__clamped, 4)

    def validate_media_unit_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit notification_dispatcher invariants and read_minutes bounds [22.0, 96.0]."""
        lsn_nodi_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_nodi_media__issues.append("LSN-nodi-01: missing media_unit_id")
        if self.read_minutes_nodi < 22.0 or self.read_minutes_nodi > 96.0:
            lsn_nodi_media__issues.append(f"LSN-nodi-01: read_minutes={self.read_minutes_nodi} outside [22.0, 96.0]")
        if self.lessons_nodi_stage not in LSN_NOTIFICATION_DISPATCHER_STATES:
            lsn_nodi_media__issues.append(f"LSN-nodi-01: invalid stage {self.lessons_nodi_stage}")
        return len(lsn_nodi_media__issues) == 0, lsn_nodi_media__issues


class LessonsNotificationDispatcherMediaUnitProcessor:
    """Alert & Notification Dispatcher processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 96
    LSN_MEDIA_UNIT_FACTOR = 1.06

    def __init__(self):
        self._lsn_nodi_media__registry: Dict[str, LessonsNotificationDispatcherMediaUnitRecord] = {}
        self._lsn_nodi_media__audit: List[str] = []

    def upsert_media_unit_nodi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsNotificationDispatcherMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in notification_dispatcher."""
        lsn_nodi_media__rec = LessonsNotificationDispatcherMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_nodi_stage=stage,
            read_minutes_nodi=float(value),
        )
        self._lsn_nodi_media__registry[rec_id] = lsn_nodi_media__rec
        self._lsn_nodi_media__audit.append(f"LSN:nodi:MediaUnit:{rec_id}={value:.2f}")
        return lsn_nodi_media__rec

    def quantiles_media_unit_band(self, lsn_nodi_media__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MediaUnit read_minutes."""
        if not lsn_nodi_media__values:
            return {"entity": "MediaUnit", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_nodi_media__sorted = sorted(round(v * self.LSN_MEDIA_UNIT_FACTOR + 0.4, 4) for v in lsn_nodi_media__values)
        lsn_nodi_media__k = len(lsn_nodi_media__sorted) - 1
        lsn_nodi_media__p25 = lsn_nodi_media__sorted[int(0.25 * lsn_nodi_media__k)]
        lsn_nodi_media__p50 = lsn_nodi_media__sorted[int(0.50 * lsn_nodi_media__k)]
        lsn_nodi_media__p90 = lsn_nodi_media__sorted[int(0.90 * lsn_nodi_media__k)]
        return {
            "entity": "MediaUnit",
            "metric": "read_minutes",
            "p25": lsn_nodi_media__p25,
            "p50": lsn_nodi_media__p50,
            "p90": lsn_nodi_media__p90,
        }

    def filter_media_unit_above_nodi(self, min_read_minutes: float = 22.0) -> List[LessonsNotificationDispatcherMediaUnitRecord]:
        """Return MediaUnit records in notification_dispatcher where read_minutes_nodi >= threshold."""
        return [r for r in self._lsn_nodi_media__registry.values() if r.read_minutes_nodi >= min_read_minutes]

    def export_media_unit_snapshot_nodi(self) -> str:
        """Serialize MediaUnit notification_dispatcher registry state as JSON snapshot."""
        lsn_nodi_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_nodi_stage,
                "read_minutes": r.read_minutes_nodi,
                "score": r.compute_media_unit_score_nodi(),
            }
            for r in self._lsn_nodi_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "notification_dispatcher", "entity": "MediaUnit", "rows": lsn_nodi_media__rows}, indent=2)

@dataclass
class LessonsNotificationDispatcherReadingEstimateRecord:
    """Alert & Notification Dispatcher record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_nodi_stage: str = "REVIEWED"
    scroll_depth_nodi: float = 10.1
    lsn_nodi_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "nodi", "reading_estimate"])
    lsn_nodi_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_nodi(self, weight: float = 1.23) -> float:
        """Evaluate nodi weighted scroll_depth score for ReadingEstimate."""
        lsn_nodi_readin_raw = (self.scroll_depth_nodi * weight) + 2.1
        lsn_nodi_readin_clamped = max(8.0, min(125.0, lsn_nodi_readin_raw))
        return round(lsn_nodi_readin_clamped, 4)

    def validate_reading_estimate_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate notification_dispatcher invariants and scroll_depth bounds [8.0, 125.0]."""
        lsn_nodi_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_nodi_readin_issues.append("LSN-nodi-02: missing reading_estimate_id")
        if self.scroll_depth_nodi < 8.0 or self.scroll_depth_nodi > 125.0:
            lsn_nodi_readin_issues.append(f"LSN-nodi-02: scroll_depth={self.scroll_depth_nodi} outside [8.0, 125.0]")
        if self.lessons_nodi_stage not in LSN_NOTIFICATION_DISPATCHER_STATES:
            lsn_nodi_readin_issues.append(f"LSN-nodi-02: invalid stage {self.lessons_nodi_stage}")
        return len(lsn_nodi_readin_issues) == 0, lsn_nodi_readin_issues


class LessonsNotificationDispatcherReadingEstimateProcessor:
    """Alert & Notification Dispatcher processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 125
    LSN_READING_ESTIMATE_FACTOR = 1.23

    def __init__(self):
        self._lsn_nodi_readin_registry: Dict[str, LessonsNotificationDispatcherReadingEstimateRecord] = {}
        self._lsn_nodi_readin_audit: List[str] = []

    def upsert_reading_estimate_nodi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsNotificationDispatcherReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in notification_dispatcher."""
        lsn_nodi_readin_rec = LessonsNotificationDispatcherReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_nodi_stage=stage,
            scroll_depth_nodi=float(value),
        )
        self._lsn_nodi_readin_registry[rec_id] = lsn_nodi_readin_rec
        self._lsn_nodi_readin_audit.append(f"LSN:nodi:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_nodi_readin_rec

    def audit_reading_estimate_drift(self, lsn_nodi_readin_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReadingEstimate threshold drift and integrity digest."""
        lsn_nodi_readin_breaches = [x for x in lsn_nodi_readin_obs if x < 8.0 or x > 125.0]
        lsn_nodi_readin_digest_src = f"LSN:nodi:ReadingEstimate:{len(lsn_nodi_readin_obs)}:{len(lsn_nodi_readin_breaches)}"
        lsn_nodi_readin_digest = hashlib.sha256(lsn_nodi_readin_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_nodi_readin_ratio = round(len(lsn_nodi_readin_breaches) / float(len(lsn_nodi_readin_obs)), 4) if lsn_nodi_readin_obs else 0.0
        return {
            "entity": "ReadingEstimate",
            "total": len(lsn_nodi_readin_obs),
            "breaches": len(lsn_nodi_readin_breaches),
            "breach_ratio": lsn_nodi_readin_ratio,
            "digest": lsn_nodi_readin_digest,
        }

    def filter_reading_estimate_above_nodi(self, min_scroll_depth: float = 11.5) -> List[LessonsNotificationDispatcherReadingEstimateRecord]:
        """Return ReadingEstimate records in notification_dispatcher where scroll_depth_nodi >= threshold."""
        return [r for r in self._lsn_nodi_readin_registry.values() if r.scroll_depth_nodi >= min_scroll_depth]

    def export_reading_estimate_snapshot_nodi(self) -> str:
        """Serialize ReadingEstimate notification_dispatcher registry state as JSON snapshot."""
        lsn_nodi_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_nodi_stage,
                "scroll_depth": r.scroll_depth_nodi,
                "score": r.compute_reading_estimate_score_nodi(),
            }
            for r in self._lsn_nodi_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "notification_dispatcher", "entity": "ReadingEstimate", "rows": lsn_nodi_readin_rows}, indent=2)

@dataclass
class LessonsNotificationDispatcherLabCheckpointRecord:
    """Alert & Notification Dispatcher record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_nodi_stage: str = "PUBLISHED"
    checkpoint_pct_nodi: float = 22.8
    lsn_nodi_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "nodi", "lab_checkpoint"])
    lsn_nodi_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_nodi(self, weight: float = 1.4) -> float:
        """Evaluate nodi weighted checkpoint_pct score for LabCheckpoint."""
        lsn_nodi_lab_ch_raw = (self.checkpoint_pct_nodi * weight) + 3.8
        lsn_nodi_lab_ch_clamped = max(19.0, min(154.0, lsn_nodi_lab_ch_raw))
        return round(lsn_nodi_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint notification_dispatcher invariants and checkpoint_pct bounds [19.0, 154.0]."""
        lsn_nodi_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_nodi_lab_ch_issues.append("LSN-nodi-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_nodi < 19.0 or self.checkpoint_pct_nodi > 154.0:
            lsn_nodi_lab_ch_issues.append(f"LSN-nodi-03: checkpoint_pct={self.checkpoint_pct_nodi} outside [19.0, 154.0]")
        if self.lessons_nodi_stage not in LSN_NOTIFICATION_DISPATCHER_STATES:
            lsn_nodi_lab_ch_issues.append(f"LSN-nodi-03: invalid stage {self.lessons_nodi_stage}")
        return len(lsn_nodi_lab_ch_issues) == 0, lsn_nodi_lab_ch_issues


class LessonsNotificationDispatcherLabCheckpointProcessor:
    """Alert & Notification Dispatcher processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 154
    LSN_LAB_CHECKPOINT_FACTOR = 1.4

    def __init__(self):
        self._lsn_nodi_lab_ch_registry: Dict[str, LessonsNotificationDispatcherLabCheckpointRecord] = {}
        self._lsn_nodi_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_nodi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsNotificationDispatcherLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in notification_dispatcher."""
        lsn_nodi_lab_ch_rec = LessonsNotificationDispatcherLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_nodi_stage=stage,
            checkpoint_pct_nodi=float(value),
        )
        self._lsn_nodi_lab_ch_registry[rec_id] = lsn_nodi_lab_ch_rec
        self._lsn_nodi_lab_ch_audit.append(f"LSN:nodi:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_nodi_lab_ch_rec

    def entropy_lab_checkpoint_buckets(self, lsn_nodi_lab_ch_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for LabCheckpoint."""
        if not lsn_nodi_lab_ch_points:
            return {"entity": "LabCheckpoint", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        lsn_nodi_lab_ch_lo, lsn_nodi_lab_ch_hi = min(lsn_nodi_lab_ch_points), max(lsn_nodi_lab_ch_points)
        lsn_nodi_lab_ch_span = (lsn_nodi_lab_ch_hi - lsn_nodi_lab_ch_lo) or 1.0
        lsn_nodi_lab_ch_hist = [0] * bins
        for lsn_nodi_lab_ch_p in lsn_nodi_lab_ch_points:
            lsn_nodi_lab_ch_bi = min(bins - 1, int(((lsn_nodi_lab_ch_p - lsn_nodi_lab_ch_lo) / lsn_nodi_lab_ch_span) * bins))
            lsn_nodi_lab_ch_hist[lsn_nodi_lab_ch_bi] += 1
        lsn_nodi_lab_ch_tot = float(len(lsn_nodi_lab_ch_points))
        lsn_nodi_lab_ch_ent = -sum((c / lsn_nodi_lab_ch_tot) * math.log2(c / lsn_nodi_lab_ch_tot) for c in lsn_nodi_lab_ch_hist if c > 0)
        return {
            "entity": "LabCheckpoint",
            "bins": lsn_nodi_lab_ch_hist,
            "entropy": round(lsn_nodi_lab_ch_ent, 4),
        }

    def filter_lab_checkpoint_above_nodi(self, min_checkpoint_pct: float = 26.0) -> List[LessonsNotificationDispatcherLabCheckpointRecord]:
        """Return LabCheckpoint records in notification_dispatcher where checkpoint_pct_nodi >= threshold."""
        return [r for r in self._lsn_nodi_lab_ch_registry.values() if r.checkpoint_pct_nodi >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_nodi(self) -> str:
        """Serialize LabCheckpoint notification_dispatcher registry state as JSON snapshot."""
        lsn_nodi_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_nodi_stage,
                "checkpoint_pct": r.checkpoint_pct_nodi,
                "score": r.compute_lab_checkpoint_score_nodi(),
            }
            for r in self._lsn_nodi_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "notification_dispatcher", "entity": "LabCheckpoint", "rows": lsn_nodi_lab_ch_rows}, indent=2)

@dataclass
class LessonsNotificationDispatcherCaptionTrackRecord:
    """Alert & Notification Dispatcher record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_nodi_stage: str = "COMPLETED"
    media_bitrate_nodi: float = 5.8
    lsn_nodi_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "nodi", "caption_track"])
    lsn_nodi_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_nodi(self, weight: float = 1.57) -> float:
        """Evaluate nodi weighted media_bitrate score for CaptionTrack."""
        lsn_nodi_captio_raw = (self.media_bitrate_nodi * weight) + 0.8
        lsn_nodi_captio_clamped = max(5.0, min(183.0, lsn_nodi_captio_raw))
        return round(lsn_nodi_captio_clamped, 4)

    def validate_caption_track_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack notification_dispatcher invariants and media_bitrate bounds [5.0, 183.0]."""
        lsn_nodi_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_nodi_captio_issues.append("LSN-nodi-04: missing caption_track_id")
        if self.media_bitrate_nodi < 5.0 or self.media_bitrate_nodi > 183.0:
            lsn_nodi_captio_issues.append(f"LSN-nodi-04: media_bitrate={self.media_bitrate_nodi} outside [5.0, 183.0]")
        if self.lessons_nodi_stage not in LSN_NOTIFICATION_DISPATCHER_STATES:
            lsn_nodi_captio_issues.append(f"LSN-nodi-04: invalid stage {self.lessons_nodi_stage}")
        return len(lsn_nodi_captio_issues) == 0, lsn_nodi_captio_issues


class LessonsNotificationDispatcherCaptionTrackProcessor:
    """Alert & Notification Dispatcher processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 183
    LSN_CAPTION_TRACK_FACTOR = 1.57

    def __init__(self):
        self._lsn_nodi_captio_registry: Dict[str, LessonsNotificationDispatcherCaptionTrackRecord] = {}
        self._lsn_nodi_captio_audit: List[str] = []

    def upsert_caption_track_nodi(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsNotificationDispatcherCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in notification_dispatcher."""
        lsn_nodi_captio_rec = LessonsNotificationDispatcherCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_nodi_stage=stage,
            media_bitrate_nodi=float(value),
        )
        self._lsn_nodi_captio_registry[rec_id] = lsn_nodi_captio_rec
        self._lsn_nodi_captio_audit.append(f"LSN:nodi:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_nodi_captio_rec

    def evaluate_caption_track_cohort(self, lsn_nodi_captio_samples: List[float]) -> Dict[str, Any]:
        """Compute CaptionTrack cohort dispersion and z-score outlier count."""
        if not lsn_nodi_captio_samples:
            return {"entity": "CaptionTrack", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_nodi_captio_scaled = [round((v * self.LSN_CAPTION_TRACK_FACTOR) + 0.8, 4) for v in lsn_nodi_captio_samples]
        lsn_nodi_captio_n = len(lsn_nodi_captio_scaled)
        lsn_nodi_captio_mean = sum(lsn_nodi_captio_scaled) / float(lsn_nodi_captio_n)
        lsn_nodi_captio_var = sum((x - lsn_nodi_captio_mean) ** 2 for x in lsn_nodi_captio_scaled) / float(lsn_nodi_captio_n)
        lsn_nodi_captio_std = math.sqrt(lsn_nodi_captio_var) or 1e-6
        lsn_nodi_captio_outliers = sum(1 for x in lsn_nodi_captio_scaled if abs(x - lsn_nodi_captio_mean) > 2.0 * lsn_nodi_captio_std)
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "count": lsn_nodi_captio_n,
            "mean": round(lsn_nodi_captio_mean, 4),
            "std_dev": round(lsn_nodi_captio_std, 4),
            "outliers": lsn_nodi_captio_outliers,
        }

    def filter_caption_track_above_nodi(self, min_media_bitrate: float = 15.5) -> List[LessonsNotificationDispatcherCaptionTrackRecord]:
        """Return CaptionTrack records in notification_dispatcher where media_bitrate_nodi >= threshold."""
        return [r for r in self._lsn_nodi_captio_registry.values() if r.media_bitrate_nodi >= min_media_bitrate]

    def export_caption_track_snapshot_nodi(self) -> str:
        """Serialize CaptionTrack notification_dispatcher registry state as JSON snapshot."""
        lsn_nodi_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_nodi_stage,
                "media_bitrate": r.media_bitrate_nodi,
                "score": r.compute_caption_track_score_nodi(),
            }
            for r in self._lsn_nodi_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "notification_dispatcher", "entity": "CaptionTrack", "rows": lsn_nodi_captio_rows}, indent=2)

@dataclass
class LessonsNotificationDispatcherInteractiveStepRecord:
    """Alert & Notification Dispatcher record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_nodi_stage: str = "AUTHORED"
    read_minutes_nodi: float = 18.5
    lsn_nodi_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "nodi", "interactive_step"])
    lsn_nodi_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_nodi(self, weight: float = 1.74) -> float:
        """Evaluate nodi weighted read_minutes score for InteractiveStep."""
        lsn_nodi_intera_raw = (self.read_minutes_nodi * weight) + 2.5
        lsn_nodi_intera_clamped = max(16.0, min(62.0, lsn_nodi_intera_raw))
        return round(lsn_nodi_intera_clamped, 4)

    def validate_interactive_step_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep notification_dispatcher invariants and read_minutes bounds [16.0, 62.0]."""
        lsn_nodi_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_nodi_intera_issues.append("LSN-nodi-05: missing interactive_step_id")
        if self.read_minutes_nodi < 16.0 or self.read_minutes_nodi > 62.0:
            lsn_nodi_intera_issues.append(f"LSN-nodi-05: read_minutes={self.read_minutes_nodi} outside [16.0, 62.0]")
        if self.lessons_nodi_stage not in LSN_NOTIFICATION_DISPATCHER_STATES:
            lsn_nodi_intera_issues.append(f"LSN-nodi-05: invalid stage {self.lessons_nodi_stage}")
        return len(lsn_nodi_intera_issues) == 0, lsn_nodi_intera_issues


class LessonsNotificationDispatcherInteractiveStepProcessor:
    """Alert & Notification Dispatcher processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 62
    LSN_INTERACTIVE_STEP_FACTOR = 1.74

    def __init__(self):
        self._lsn_nodi_intera_registry: Dict[str, LessonsNotificationDispatcherInteractiveStepRecord] = {}
        self._lsn_nodi_intera_audit: List[str] = []

    def upsert_interactive_step_nodi(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsNotificationDispatcherInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in notification_dispatcher."""
        lsn_nodi_intera_rec = LessonsNotificationDispatcherInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_nodi_stage=stage,
            read_minutes_nodi=float(value),
        )
        self._lsn_nodi_intera_registry[rec_id] = lsn_nodi_intera_rec
        self._lsn_nodi_intera_audit.append(f"LSN:nodi:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_nodi_intera_rec

    def smooth_interactive_step_series(self, lsn_nodi_intera_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over InteractiveStep read_minutes time series."""
        if not lsn_nodi_intera_series:
            return {"entity": "InteractiveStep", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        lsn_nodi_intera_ema = lsn_nodi_intera_series[0] * self.LSN_INTERACTIVE_STEP_FACTOR
        lsn_nodi_intera_prev = lsn_nodi_intera_ema
        for lsn_nodi_intera_pt in lsn_nodi_intera_series[1:]:
            lsn_nodi_intera_prev = lsn_nodi_intera_ema
            lsn_nodi_intera_adj = (lsn_nodi_intera_pt * self.LSN_INTERACTIVE_STEP_FACTOR) + 2.5
            lsn_nodi_intera_ema = (alpha * lsn_nodi_intera_adj) + ((1.0 - alpha) * lsn_nodi_intera_ema)
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "ema": round(lsn_nodi_intera_ema, 4),
            "slope": round(lsn_nodi_intera_ema - lsn_nodi_intera_prev, 4),
        }

    def filter_interactive_step_above_nodi(self, min_read_minutes: float = 30.0) -> List[LessonsNotificationDispatcherInteractiveStepRecord]:
        """Return InteractiveStep records in notification_dispatcher where read_minutes_nodi >= threshold."""
        return [r for r in self._lsn_nodi_intera_registry.values() if r.read_minutes_nodi >= min_read_minutes]

    def export_interactive_step_snapshot_nodi(self) -> str:
        """Serialize InteractiveStep notification_dispatcher registry state as JSON snapshot."""
        lsn_nodi_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_nodi_stage,
                "read_minutes": r.read_minutes_nodi,
                "score": r.compute_interactive_step_score_nodi(),
            }
            for r in self._lsn_nodi_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "notification_dispatcher", "entity": "InteractiveStep", "rows": lsn_nodi_intera_rows}, indent=2)

@dataclass
class LessonsNotificationDispatcherBookmarkPinRecord:
    """Alert & Notification Dispatcher record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_nodi_stage: str = "REVIEWED"
    scroll_depth_nodi: float = 6.2
    lsn_nodi_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "nodi", "bookmark_pin"])
    lsn_nodi_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_nodi(self, weight: float = 1.06) -> float:
        """Evaluate nodi weighted scroll_depth score for BookmarkPin."""
        lsn_nodi_bookma_raw = (self.scroll_depth_nodi * weight) + 4.2
        lsn_nodi_bookma_clamped = max(2.0, min(91.0, lsn_nodi_bookma_raw))
        return round(lsn_nodi_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin notification_dispatcher invariants and scroll_depth bounds [2.0, 91.0]."""
        lsn_nodi_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_nodi_bookma_issues.append("LSN-nodi-06: missing bookmark_pin_id")
        if self.scroll_depth_nodi < 2.0 or self.scroll_depth_nodi > 91.0:
            lsn_nodi_bookma_issues.append(f"LSN-nodi-06: scroll_depth={self.scroll_depth_nodi} outside [2.0, 91.0]")
        if self.lessons_nodi_stage not in LSN_NOTIFICATION_DISPATCHER_STATES:
            lsn_nodi_bookma_issues.append(f"LSN-nodi-06: invalid stage {self.lessons_nodi_stage}")
        return len(lsn_nodi_bookma_issues) == 0, lsn_nodi_bookma_issues


class LessonsNotificationDispatcherBookmarkPinProcessor:
    """Alert & Notification Dispatcher processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 91
    LSN_BOOKMARK_PIN_FACTOR = 1.06

    def __init__(self):
        self._lsn_nodi_bookma_registry: Dict[str, LessonsNotificationDispatcherBookmarkPinRecord] = {}
        self._lsn_nodi_bookma_audit: List[str] = []

    def upsert_bookmark_pin_nodi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsNotificationDispatcherBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in notification_dispatcher."""
        lsn_nodi_bookma_rec = LessonsNotificationDispatcherBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_nodi_stage=stage,
            scroll_depth_nodi=float(value),
        )
        self._lsn_nodi_bookma_registry[rec_id] = lsn_nodi_bookma_rec
        self._lsn_nodi_bookma_audit.append(f"LSN:nodi:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_nodi_bookma_rec

    def quantiles_bookmark_pin_band(self, lsn_nodi_bookma_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BookmarkPin scroll_depth."""
        if not lsn_nodi_bookma_values:
            return {"entity": "BookmarkPin", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_nodi_bookma_sorted = sorted(round(v * self.LSN_BOOKMARK_PIN_FACTOR + 4.2, 4) for v in lsn_nodi_bookma_values)
        lsn_nodi_bookma_k = len(lsn_nodi_bookma_sorted) - 1
        lsn_nodi_bookma_p25 = lsn_nodi_bookma_sorted[int(0.25 * lsn_nodi_bookma_k)]
        lsn_nodi_bookma_p50 = lsn_nodi_bookma_sorted[int(0.50 * lsn_nodi_bookma_k)]
        lsn_nodi_bookma_p90 = lsn_nodi_bookma_sorted[int(0.90 * lsn_nodi_bookma_k)]
        return {
            "entity": "BookmarkPin",
            "metric": "scroll_depth",
            "p25": lsn_nodi_bookma_p25,
            "p50": lsn_nodi_bookma_p50,
            "p90": lsn_nodi_bookma_p90,
        }

    def filter_bookmark_pin_above_nodi(self, min_scroll_depth: float = 19.5) -> List[LessonsNotificationDispatcherBookmarkPinRecord]:
        """Return BookmarkPin records in notification_dispatcher where scroll_depth_nodi >= threshold."""
        return [r for r in self._lsn_nodi_bookma_registry.values() if r.scroll_depth_nodi >= min_scroll_depth]

    def export_bookmark_pin_snapshot_nodi(self) -> str:
        """Serialize BookmarkPin notification_dispatcher registry state as JSON snapshot."""
        lsn_nodi_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_nodi_stage,
                "scroll_depth": r.scroll_depth_nodi,
                "score": r.compute_bookmark_pin_score_nodi(),
            }
            for r in self._lsn_nodi_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "notification_dispatcher", "entity": "BookmarkPin", "rows": lsn_nodi_bookma_rows}, indent=2)
