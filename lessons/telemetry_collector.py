"""Enterprise LMS Lessons: Performance Telemetry Collector.

Domain Code: LSN | Module: lessons.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
LSN_TELEMETRY_COLLECTOR_SEED = 311
LSN_TELEMETRY_COLLECTOR_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_TELEMETRY_COLLECTOR_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsTelemetryCollectorDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.36
    scroll_depth: float = 1.55
    checkpoint_pct: float = 51.0
    media_bitrate: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_telemetry_collector_311"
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

class LessonsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Lessons (LSN)."""

    def __init__(self, window_limit: int = 211):
        self.window_limit = window_limit
        self._lessons_samples: Dict[str, List[float]] = defaultdict(list)
        self._lessons_counters: Dict[str, int] = defaultdict(int)

    def record_media_unit_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._lessons_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._lessons_counters[operation] += 1

    def percentiles_reading_estimate(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for ReadingEstimate."""
        vals = sorted(self._lessons_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class LessonsTelemetryCollectorMediaUnitRecord:
    """Performance Telemetry Collector record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_teco_stage: str = "AUTHORED"
    read_minutes_teco: float = 16.0
    lsn_teco_media__tags: List[str] = field(default_factory=lambda: ["LSN", "teco", "media_unit"])
    lsn_teco_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_teco(self, weight: float = 1.56) -> float:
        """Evaluate teco weighted read_minutes score for MediaUnit."""
        lsn_teco_media__raw = (self.read_minutes_teco * weight) + 4.0
        lsn_teco_media__clamped = max(12.0, min(61.0, lsn_teco_media__raw))
        return round(lsn_teco_media__clamped, 4)

    def validate_media_unit_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit telemetry_collector invariants and read_minutes bounds [12.0, 61.0]."""
        lsn_teco_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_teco_media__issues.append("LSN-teco-01: missing media_unit_id")
        if self.read_minutes_teco < 12.0 or self.read_minutes_teco > 61.0:
            lsn_teco_media__issues.append(f"LSN-teco-01: read_minutes={self.read_minutes_teco} outside [12.0, 61.0]")
        if self.lessons_teco_stage not in LSN_TELEMETRY_COLLECTOR_STATES:
            lsn_teco_media__issues.append(f"LSN-teco-01: invalid stage {self.lessons_teco_stage}")
        return len(lsn_teco_media__issues) == 0, lsn_teco_media__issues


class LessonsTelemetryCollectorMediaUnitProcessor:
    """Performance Telemetry Collector processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 61
    LSN_MEDIA_UNIT_FACTOR = 1.56

    def __init__(self):
        self._lsn_teco_media__registry: Dict[str, LessonsTelemetryCollectorMediaUnitRecord] = {}
        self._lsn_teco_media__audit: List[str] = []

    def upsert_media_unit_teco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsTelemetryCollectorMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in telemetry_collector."""
        lsn_teco_media__rec = LessonsTelemetryCollectorMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_teco_stage=stage,
            read_minutes_teco=float(value),
        )
        self._lsn_teco_media__registry[rec_id] = lsn_teco_media__rec
        self._lsn_teco_media__audit.append(f"LSN:teco:MediaUnit:{rec_id}={value:.2f}")
        return lsn_teco_media__rec

    def quantiles_media_unit_band(self, lsn_teco_media__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MediaUnit read_minutes."""
        if not lsn_teco_media__values:
            return {"entity": "MediaUnit", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_teco_media__sorted = sorted(round(v * self.LSN_MEDIA_UNIT_FACTOR + 4.0, 4) for v in lsn_teco_media__values)
        lsn_teco_media__k = len(lsn_teco_media__sorted) - 1
        lsn_teco_media__p25 = lsn_teco_media__sorted[int(0.25 * lsn_teco_media__k)]
        lsn_teco_media__p50 = lsn_teco_media__sorted[int(0.50 * lsn_teco_media__k)]
        lsn_teco_media__p90 = lsn_teco_media__sorted[int(0.90 * lsn_teco_media__k)]
        return {
            "entity": "MediaUnit",
            "metric": "read_minutes",
            "p25": lsn_teco_media__p25,
            "p50": lsn_teco_media__p50,
            "p90": lsn_teco_media__p90,
        }

    def filter_media_unit_above_teco(self, min_read_minutes: float = 12.0) -> List[LessonsTelemetryCollectorMediaUnitRecord]:
        """Return MediaUnit records in telemetry_collector where read_minutes_teco >= threshold."""
        return [r for r in self._lsn_teco_media__registry.values() if r.read_minutes_teco >= min_read_minutes]

    def export_media_unit_snapshot_teco(self) -> str:
        """Serialize MediaUnit telemetry_collector registry state as JSON snapshot."""
        lsn_teco_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_teco_stage,
                "read_minutes": r.read_minutes_teco,
                "score": r.compute_media_unit_score_teco(),
            }
            for r in self._lsn_teco_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "telemetry_collector", "entity": "MediaUnit", "rows": lsn_teco_media__rows}, indent=2)

@dataclass
class LessonsTelemetryCollectorReadingEstimateRecord:
    """Performance Telemetry Collector record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_teco_stage: str = "REVIEWED"
    scroll_depth_teco: float = 25.2
    lsn_teco_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "teco", "reading_estimate"])
    lsn_teco_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_teco(self, weight: float = 1.73) -> float:
        """Evaluate teco weighted scroll_depth score for ReadingEstimate."""
        lsn_teco_readin_raw = (self.scroll_depth_teco * weight) + 2.2
        lsn_teco_readin_clamped = max(23.0, min(90.0, lsn_teco_readin_raw))
        return round(lsn_teco_readin_clamped, 4)

    def validate_reading_estimate_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate telemetry_collector invariants and scroll_depth bounds [23.0, 90.0]."""
        lsn_teco_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_teco_readin_issues.append("LSN-teco-02: missing reading_estimate_id")
        if self.scroll_depth_teco < 23.0 or self.scroll_depth_teco > 90.0:
            lsn_teco_readin_issues.append(f"LSN-teco-02: scroll_depth={self.scroll_depth_teco} outside [23.0, 90.0]")
        if self.lessons_teco_stage not in LSN_TELEMETRY_COLLECTOR_STATES:
            lsn_teco_readin_issues.append(f"LSN-teco-02: invalid stage {self.lessons_teco_stage}")
        return len(lsn_teco_readin_issues) == 0, lsn_teco_readin_issues


class LessonsTelemetryCollectorReadingEstimateProcessor:
    """Performance Telemetry Collector processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 90
    LSN_READING_ESTIMATE_FACTOR = 1.73

    def __init__(self):
        self._lsn_teco_readin_registry: Dict[str, LessonsTelemetryCollectorReadingEstimateRecord] = {}
        self._lsn_teco_readin_audit: List[str] = []

    def upsert_reading_estimate_teco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsTelemetryCollectorReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in telemetry_collector."""
        lsn_teco_readin_rec = LessonsTelemetryCollectorReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_teco_stage=stage,
            scroll_depth_teco=float(value),
        )
        self._lsn_teco_readin_registry[rec_id] = lsn_teco_readin_rec
        self._lsn_teco_readin_audit.append(f"LSN:teco:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_teco_readin_rec

    def audit_reading_estimate_drift(self, lsn_teco_readin_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReadingEstimate threshold drift and integrity digest."""
        lsn_teco_readin_breaches = [x for x in lsn_teco_readin_obs if x < 23.0 or x > 90.0]
        lsn_teco_readin_digest_src = f"LSN:teco:ReadingEstimate:{len(lsn_teco_readin_obs)}:{len(lsn_teco_readin_breaches)}"
        lsn_teco_readin_digest = hashlib.sha256(lsn_teco_readin_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_teco_readin_ratio = round(len(lsn_teco_readin_breaches) / float(len(lsn_teco_readin_obs)), 4) if lsn_teco_readin_obs else 0.0
        return {
            "entity": "ReadingEstimate",
            "total": len(lsn_teco_readin_obs),
            "breaches": len(lsn_teco_readin_breaches),
            "breach_ratio": lsn_teco_readin_ratio,
            "digest": lsn_teco_readin_digest,
        }

    def filter_reading_estimate_above_teco(self, min_scroll_depth: float = 26.5) -> List[LessonsTelemetryCollectorReadingEstimateRecord]:
        """Return ReadingEstimate records in telemetry_collector where scroll_depth_teco >= threshold."""
        return [r for r in self._lsn_teco_readin_registry.values() if r.scroll_depth_teco >= min_scroll_depth]

    def export_reading_estimate_snapshot_teco(self) -> str:
        """Serialize ReadingEstimate telemetry_collector registry state as JSON snapshot."""
        lsn_teco_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_teco_stage,
                "scroll_depth": r.scroll_depth_teco,
                "score": r.compute_reading_estimate_score_teco(),
            }
            for r in self._lsn_teco_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "telemetry_collector", "entity": "ReadingEstimate", "rows": lsn_teco_readin_rows}, indent=2)

@dataclass
class LessonsTelemetryCollectorLabCheckpointRecord:
    """Performance Telemetry Collector record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_teco_stage: str = "PUBLISHED"
    checkpoint_pct_teco: float = 9.4
    lsn_teco_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "teco", "lab_checkpoint"])
    lsn_teco_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_teco(self, weight: float = 1.05) -> float:
        """Evaluate teco weighted checkpoint_pct score for LabCheckpoint."""
        lsn_teco_lab_ch_raw = (self.checkpoint_pct_teco * weight) + 0.4
        lsn_teco_lab_ch_clamped = max(9.0, min(119.0, lsn_teco_lab_ch_raw))
        return round(lsn_teco_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint telemetry_collector invariants and checkpoint_pct bounds [9.0, 119.0]."""
        lsn_teco_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_teco_lab_ch_issues.append("LSN-teco-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_teco < 9.0 or self.checkpoint_pct_teco > 119.0:
            lsn_teco_lab_ch_issues.append(f"LSN-teco-03: checkpoint_pct={self.checkpoint_pct_teco} outside [9.0, 119.0]")
        if self.lessons_teco_stage not in LSN_TELEMETRY_COLLECTOR_STATES:
            lsn_teco_lab_ch_issues.append(f"LSN-teco-03: invalid stage {self.lessons_teco_stage}")
        return len(lsn_teco_lab_ch_issues) == 0, lsn_teco_lab_ch_issues


class LessonsTelemetryCollectorLabCheckpointProcessor:
    """Performance Telemetry Collector processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 119
    LSN_LAB_CHECKPOINT_FACTOR = 1.05

    def __init__(self):
        self._lsn_teco_lab_ch_registry: Dict[str, LessonsTelemetryCollectorLabCheckpointRecord] = {}
        self._lsn_teco_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_teco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsTelemetryCollectorLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in telemetry_collector."""
        lsn_teco_lab_ch_rec = LessonsTelemetryCollectorLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_teco_stage=stage,
            checkpoint_pct_teco=float(value),
        )
        self._lsn_teco_lab_ch_registry[rec_id] = lsn_teco_lab_ch_rec
        self._lsn_teco_lab_ch_audit.append(f"LSN:teco:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_teco_lab_ch_rec

    def entropy_lab_checkpoint_buckets(self, lsn_teco_lab_ch_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for LabCheckpoint."""
        if not lsn_teco_lab_ch_points:
            return {"entity": "LabCheckpoint", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        lsn_teco_lab_ch_lo, lsn_teco_lab_ch_hi = min(lsn_teco_lab_ch_points), max(lsn_teco_lab_ch_points)
        lsn_teco_lab_ch_span = (lsn_teco_lab_ch_hi - lsn_teco_lab_ch_lo) or 1.0
        lsn_teco_lab_ch_hist = [0] * bins
        for lsn_teco_lab_ch_p in lsn_teco_lab_ch_points:
            lsn_teco_lab_ch_bi = min(bins - 1, int(((lsn_teco_lab_ch_p - lsn_teco_lab_ch_lo) / lsn_teco_lab_ch_span) * bins))
            lsn_teco_lab_ch_hist[lsn_teco_lab_ch_bi] += 1
        lsn_teco_lab_ch_tot = float(len(lsn_teco_lab_ch_points))
        lsn_teco_lab_ch_ent = -sum((c / lsn_teco_lab_ch_tot) * math.log2(c / lsn_teco_lab_ch_tot) for c in lsn_teco_lab_ch_hist if c > 0)
        return {
            "entity": "LabCheckpoint",
            "bins": lsn_teco_lab_ch_hist,
            "entropy": round(lsn_teco_lab_ch_ent, 4),
        }

    def filter_lab_checkpoint_above_teco(self, min_checkpoint_pct: float = 16.0) -> List[LessonsTelemetryCollectorLabCheckpointRecord]:
        """Return LabCheckpoint records in telemetry_collector where checkpoint_pct_teco >= threshold."""
        return [r for r in self._lsn_teco_lab_ch_registry.values() if r.checkpoint_pct_teco >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_teco(self) -> str:
        """Serialize LabCheckpoint telemetry_collector registry state as JSON snapshot."""
        lsn_teco_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_teco_stage,
                "checkpoint_pct": r.checkpoint_pct_teco,
                "score": r.compute_lab_checkpoint_score_teco(),
            }
            for r in self._lsn_teco_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "telemetry_collector", "entity": "LabCheckpoint", "rows": lsn_teco_lab_ch_rows}, indent=2)

@dataclass
class LessonsTelemetryCollectorCaptionTrackRecord:
    """Performance Telemetry Collector record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_teco_stage: str = "COMPLETED"
    media_bitrate_teco: float = 23.3
    lsn_teco_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "teco", "caption_track"])
    lsn_teco_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_teco(self, weight: float = 1.22) -> float:
        """Evaluate teco weighted media_bitrate score for CaptionTrack."""
        lsn_teco_captio_raw = (self.media_bitrate_teco * weight) + 3.3
        lsn_teco_captio_clamped = max(20.0, min(148.0, lsn_teco_captio_raw))
        return round(lsn_teco_captio_clamped, 4)

    def validate_caption_track_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack telemetry_collector invariants and media_bitrate bounds [20.0, 148.0]."""
        lsn_teco_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_teco_captio_issues.append("LSN-teco-04: missing caption_track_id")
        if self.media_bitrate_teco < 20.0 or self.media_bitrate_teco > 148.0:
            lsn_teco_captio_issues.append(f"LSN-teco-04: media_bitrate={self.media_bitrate_teco} outside [20.0, 148.0]")
        if self.lessons_teco_stage not in LSN_TELEMETRY_COLLECTOR_STATES:
            lsn_teco_captio_issues.append(f"LSN-teco-04: invalid stage {self.lessons_teco_stage}")
        return len(lsn_teco_captio_issues) == 0, lsn_teco_captio_issues


class LessonsTelemetryCollectorCaptionTrackProcessor:
    """Performance Telemetry Collector processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 148
    LSN_CAPTION_TRACK_FACTOR = 1.22

    def __init__(self):
        self._lsn_teco_captio_registry: Dict[str, LessonsTelemetryCollectorCaptionTrackRecord] = {}
        self._lsn_teco_captio_audit: List[str] = []

    def upsert_caption_track_teco(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsTelemetryCollectorCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in telemetry_collector."""
        lsn_teco_captio_rec = LessonsTelemetryCollectorCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_teco_stage=stage,
            media_bitrate_teco=float(value),
        )
        self._lsn_teco_captio_registry[rec_id] = lsn_teco_captio_rec
        self._lsn_teco_captio_audit.append(f"LSN:teco:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_teco_captio_rec

    def evaluate_caption_track_cohort(self, lsn_teco_captio_samples: List[float]) -> Dict[str, Any]:
        """Compute CaptionTrack cohort dispersion and z-score outlier count."""
        if not lsn_teco_captio_samples:
            return {"entity": "CaptionTrack", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_teco_captio_scaled = [round((v * self.LSN_CAPTION_TRACK_FACTOR) + 3.3, 4) for v in lsn_teco_captio_samples]
        lsn_teco_captio_n = len(lsn_teco_captio_scaled)
        lsn_teco_captio_mean = sum(lsn_teco_captio_scaled) / float(lsn_teco_captio_n)
        lsn_teco_captio_var = sum((x - lsn_teco_captio_mean) ** 2 for x in lsn_teco_captio_scaled) / float(lsn_teco_captio_n)
        lsn_teco_captio_std = math.sqrt(lsn_teco_captio_var) or 1e-6
        lsn_teco_captio_outliers = sum(1 for x in lsn_teco_captio_scaled if abs(x - lsn_teco_captio_mean) > 2.0 * lsn_teco_captio_std)
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "count": lsn_teco_captio_n,
            "mean": round(lsn_teco_captio_mean, 4),
            "std_dev": round(lsn_teco_captio_std, 4),
            "outliers": lsn_teco_captio_outliers,
        }

    def filter_caption_track_above_teco(self, min_media_bitrate: float = 30.5) -> List[LessonsTelemetryCollectorCaptionTrackRecord]:
        """Return CaptionTrack records in telemetry_collector where media_bitrate_teco >= threshold."""
        return [r for r in self._lsn_teco_captio_registry.values() if r.media_bitrate_teco >= min_media_bitrate]

    def export_caption_track_snapshot_teco(self) -> str:
        """Serialize CaptionTrack telemetry_collector registry state as JSON snapshot."""
        lsn_teco_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_teco_stage,
                "media_bitrate": r.media_bitrate_teco,
                "score": r.compute_caption_track_score_teco(),
            }
            for r in self._lsn_teco_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "telemetry_collector", "entity": "CaptionTrack", "rows": lsn_teco_captio_rows}, indent=2)

@dataclass
class LessonsTelemetryCollectorInteractiveStepRecord:
    """Performance Telemetry Collector record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_teco_stage: str = "AUTHORED"
    read_minutes_teco: float = 7.5
    lsn_teco_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "teco", "interactive_step"])
    lsn_teco_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_teco(self, weight: float = 1.39) -> float:
        """Evaluate teco weighted read_minutes score for InteractiveStep."""
        lsn_teco_intera_raw = (self.read_minutes_teco * weight) + 1.5
        lsn_teco_intera_clamped = max(6.0, min(177.0, lsn_teco_intera_raw))
        return round(lsn_teco_intera_clamped, 4)

    def validate_interactive_step_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep telemetry_collector invariants and read_minutes bounds [6.0, 177.0]."""
        lsn_teco_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_teco_intera_issues.append("LSN-teco-05: missing interactive_step_id")
        if self.read_minutes_teco < 6.0 or self.read_minutes_teco > 177.0:
            lsn_teco_intera_issues.append(f"LSN-teco-05: read_minutes={self.read_minutes_teco} outside [6.0, 177.0]")
        if self.lessons_teco_stage not in LSN_TELEMETRY_COLLECTOR_STATES:
            lsn_teco_intera_issues.append(f"LSN-teco-05: invalid stage {self.lessons_teco_stage}")
        return len(lsn_teco_intera_issues) == 0, lsn_teco_intera_issues


class LessonsTelemetryCollectorInteractiveStepProcessor:
    """Performance Telemetry Collector processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 177
    LSN_INTERACTIVE_STEP_FACTOR = 1.39

    def __init__(self):
        self._lsn_teco_intera_registry: Dict[str, LessonsTelemetryCollectorInteractiveStepRecord] = {}
        self._lsn_teco_intera_audit: List[str] = []

    def upsert_interactive_step_teco(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsTelemetryCollectorInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in telemetry_collector."""
        lsn_teco_intera_rec = LessonsTelemetryCollectorInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_teco_stage=stage,
            read_minutes_teco=float(value),
        )
        self._lsn_teco_intera_registry[rec_id] = lsn_teco_intera_rec
        self._lsn_teco_intera_audit.append(f"LSN:teco:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_teco_intera_rec

    def smooth_interactive_step_series(self, lsn_teco_intera_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over InteractiveStep read_minutes time series."""
        if not lsn_teco_intera_series:
            return {"entity": "InteractiveStep", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        lsn_teco_intera_ema = lsn_teco_intera_series[0] * self.LSN_INTERACTIVE_STEP_FACTOR
        lsn_teco_intera_prev = lsn_teco_intera_ema
        for lsn_teco_intera_pt in lsn_teco_intera_series[1:]:
            lsn_teco_intera_prev = lsn_teco_intera_ema
            lsn_teco_intera_adj = (lsn_teco_intera_pt * self.LSN_INTERACTIVE_STEP_FACTOR) + 1.5
            lsn_teco_intera_ema = (alpha * lsn_teco_intera_adj) + ((1.0 - alpha) * lsn_teco_intera_ema)
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "ema": round(lsn_teco_intera_ema, 4),
            "slope": round(lsn_teco_intera_ema - lsn_teco_intera_prev, 4),
        }

    def filter_interactive_step_above_teco(self, min_read_minutes: float = 20.0) -> List[LessonsTelemetryCollectorInteractiveStepRecord]:
        """Return InteractiveStep records in telemetry_collector where read_minutes_teco >= threshold."""
        return [r for r in self._lsn_teco_intera_registry.values() if r.read_minutes_teco >= min_read_minutes]

    def export_interactive_step_snapshot_teco(self) -> str:
        """Serialize InteractiveStep telemetry_collector registry state as JSON snapshot."""
        lsn_teco_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_teco_stage,
                "read_minutes": r.read_minutes_teco,
                "score": r.compute_interactive_step_score_teco(),
            }
            for r in self._lsn_teco_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "telemetry_collector", "entity": "InteractiveStep", "rows": lsn_teco_intera_rows}, indent=2)

@dataclass
class LessonsTelemetryCollectorBookmarkPinRecord:
    """Performance Telemetry Collector record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_teco_stage: str = "REVIEWED"
    scroll_depth_teco: float = 21.4
    lsn_teco_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "teco", "bookmark_pin"])
    lsn_teco_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_teco(self, weight: float = 1.56) -> float:
        """Evaluate teco weighted scroll_depth score for BookmarkPin."""
        lsn_teco_bookma_raw = (self.scroll_depth_teco * weight) + 4.4
        lsn_teco_bookma_clamped = max(17.0, min(56.0, lsn_teco_bookma_raw))
        return round(lsn_teco_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin telemetry_collector invariants and scroll_depth bounds [17.0, 56.0]."""
        lsn_teco_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_teco_bookma_issues.append("LSN-teco-06: missing bookmark_pin_id")
        if self.scroll_depth_teco < 17.0 or self.scroll_depth_teco > 56.0:
            lsn_teco_bookma_issues.append(f"LSN-teco-06: scroll_depth={self.scroll_depth_teco} outside [17.0, 56.0]")
        if self.lessons_teco_stage not in LSN_TELEMETRY_COLLECTOR_STATES:
            lsn_teco_bookma_issues.append(f"LSN-teco-06: invalid stage {self.lessons_teco_stage}")
        return len(lsn_teco_bookma_issues) == 0, lsn_teco_bookma_issues


class LessonsTelemetryCollectorBookmarkPinProcessor:
    """Performance Telemetry Collector processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 56
    LSN_BOOKMARK_PIN_FACTOR = 1.56

    def __init__(self):
        self._lsn_teco_bookma_registry: Dict[str, LessonsTelemetryCollectorBookmarkPinRecord] = {}
        self._lsn_teco_bookma_audit: List[str] = []

    def upsert_bookmark_pin_teco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsTelemetryCollectorBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in telemetry_collector."""
        lsn_teco_bookma_rec = LessonsTelemetryCollectorBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_teco_stage=stage,
            scroll_depth_teco=float(value),
        )
        self._lsn_teco_bookma_registry[rec_id] = lsn_teco_bookma_rec
        self._lsn_teco_bookma_audit.append(f"LSN:teco:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_teco_bookma_rec

    def quantiles_bookmark_pin_band(self, lsn_teco_bookma_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BookmarkPin scroll_depth."""
        if not lsn_teco_bookma_values:
            return {"entity": "BookmarkPin", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_teco_bookma_sorted = sorted(round(v * self.LSN_BOOKMARK_PIN_FACTOR + 4.4, 4) for v in lsn_teco_bookma_values)
        lsn_teco_bookma_k = len(lsn_teco_bookma_sorted) - 1
        lsn_teco_bookma_p25 = lsn_teco_bookma_sorted[int(0.25 * lsn_teco_bookma_k)]
        lsn_teco_bookma_p50 = lsn_teco_bookma_sorted[int(0.50 * lsn_teco_bookma_k)]
        lsn_teco_bookma_p90 = lsn_teco_bookma_sorted[int(0.90 * lsn_teco_bookma_k)]
        return {
            "entity": "BookmarkPin",
            "metric": "scroll_depth",
            "p25": lsn_teco_bookma_p25,
            "p50": lsn_teco_bookma_p50,
            "p90": lsn_teco_bookma_p90,
        }

    def filter_bookmark_pin_above_teco(self, min_scroll_depth: float = 34.5) -> List[LessonsTelemetryCollectorBookmarkPinRecord]:
        """Return BookmarkPin records in telemetry_collector where scroll_depth_teco >= threshold."""
        return [r for r in self._lsn_teco_bookma_registry.values() if r.scroll_depth_teco >= min_scroll_depth]

    def export_bookmark_pin_snapshot_teco(self) -> str:
        """Serialize BookmarkPin telemetry_collector registry state as JSON snapshot."""
        lsn_teco_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_teco_stage,
                "scroll_depth": r.scroll_depth_teco,
                "score": r.compute_bookmark_pin_score_teco(),
            }
            for r in self._lsn_teco_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "telemetry_collector", "entity": "BookmarkPin", "rows": lsn_teco_bookma_rows}, indent=2)
