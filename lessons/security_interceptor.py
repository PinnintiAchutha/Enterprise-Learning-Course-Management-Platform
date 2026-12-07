"""Enterprise LMS Lessons: Security Boundary Interceptor.

Domain Code: LSN | Module: lessons.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
LSN_SECURITY_INTERCEPTOR_SEED = 325
LSN_SECURITY_INTERCEPTOR_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_SECURITY_INTERCEPTOR_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsSecurityInterceptorDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.5
    scroll_depth: float = 2.25
    checkpoint_pct: float = 65.0
    media_bitrate: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_security_interceptor_325"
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

class LessonsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Lessons (LSN)."""

    def __init__(self, capacity: float = 25.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._lessons_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_media_unit_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for MediaUnit actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._lessons_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._lessons_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._lessons_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_reading_estimate_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from ReadingEstimate input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class LessonsSecurityInterceptorMediaUnitRecord:
    """Security Boundary Interceptor record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_sein_stage: str = "AUTHORED"
    read_minutes_sein: float = 4.5
    lsn_sein_media__tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "media_unit"])
    lsn_sein_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_sein(self, weight: float = 1.7) -> float:
        """Evaluate sein weighted read_minutes score for MediaUnit."""
        lsn_sein_media__raw = (self.read_minutes_sein * weight) + 3.5
        lsn_sein_media__clamped = max(1.0, min(75.0, lsn_sein_media__raw))
        return round(lsn_sein_media__clamped, 4)

    def validate_media_unit_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit security_interceptor invariants and read_minutes bounds [1.0, 75.0]."""
        lsn_sein_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_sein_media__issues.append("LSN-sein-01: missing media_unit_id")
        if self.read_minutes_sein < 1.0 or self.read_minutes_sein > 75.0:
            lsn_sein_media__issues.append(f"LSN-sein-01: read_minutes={self.read_minutes_sein} outside [1.0, 75.0]")
        if self.lessons_sein_stage not in LSN_SECURITY_INTERCEPTOR_STATES:
            lsn_sein_media__issues.append(f"LSN-sein-01: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_media__issues) == 0, lsn_sein_media__issues


class LessonsSecurityInterceptorMediaUnitProcessor:
    """Security Boundary Interceptor processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 75
    LSN_MEDIA_UNIT_FACTOR = 1.7

    def __init__(self):
        self._lsn_sein_media__registry: Dict[str, LessonsSecurityInterceptorMediaUnitRecord] = {}
        self._lsn_sein_media__audit: List[str] = []

    def upsert_media_unit_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsSecurityInterceptorMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in security_interceptor."""
        lsn_sein_media__rec = LessonsSecurityInterceptorMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_sein_stage=stage,
            read_minutes_sein=float(value),
        )
        self._lsn_sein_media__registry[rec_id] = lsn_sein_media__rec
        self._lsn_sein_media__audit.append(f"LSN:sein:MediaUnit:{rec_id}={value:.2f}")
        return lsn_sein_media__rec

    def entropy_media_unit_buckets(self, lsn_sein_media__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for MediaUnit."""
        if not lsn_sein_media__points:
            return {"entity": "MediaUnit", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lsn_sein_media__lo, lsn_sein_media__hi = min(lsn_sein_media__points), max(lsn_sein_media__points)
        lsn_sein_media__span = (lsn_sein_media__hi - lsn_sein_media__lo) or 1.0
        lsn_sein_media__hist = [0] * bins
        for lsn_sein_media__p in lsn_sein_media__points:
            lsn_sein_media__bi = min(bins - 1, int(((lsn_sein_media__p - lsn_sein_media__lo) / lsn_sein_media__span) * bins))
            lsn_sein_media__hist[lsn_sein_media__bi] += 1
        lsn_sein_media__tot = float(len(lsn_sein_media__points))
        lsn_sein_media__ent = -sum((c / lsn_sein_media__tot) * math.log2(c / lsn_sein_media__tot) for c in lsn_sein_media__hist if c > 0)
        return {
            "entity": "MediaUnit",
            "bins": lsn_sein_media__hist,
            "entropy": round(lsn_sein_media__ent, 4),
        }

    def filter_media_unit_above_sein(self, min_read_minutes: float = 1.0) -> List[LessonsSecurityInterceptorMediaUnitRecord]:
        """Return MediaUnit records in security_interceptor where read_minutes_sein >= threshold."""
        return [r for r in self._lsn_sein_media__registry.values() if r.read_minutes_sein >= min_read_minutes]

    def export_media_unit_snapshot_sein(self) -> str:
        """Serialize MediaUnit security_interceptor registry state as JSON snapshot."""
        lsn_sein_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_sein_stage,
                "read_minutes": r.read_minutes_sein,
                "score": r.compute_media_unit_score_sein(),
            }
            for r in self._lsn_sein_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "security_interceptor", "entity": "MediaUnit", "rows": lsn_sein_media__rows}, indent=2)

@dataclass
class LessonsSecurityInterceptorReadingEstimateRecord:
    """Security Boundary Interceptor record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_sein_stage: str = "REVIEWED"
    scroll_depth_sein: float = 15.1
    lsn_sein_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "reading_estimate"])
    lsn_sein_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_sein(self, weight: float = 1.02) -> float:
        """Evaluate sein weighted scroll_depth score for ReadingEstimate."""
        lsn_sein_readin_raw = (self.scroll_depth_sein * weight) + 3.1
        lsn_sein_readin_clamped = max(12.0, min(104.0, lsn_sein_readin_raw))
        return round(lsn_sein_readin_clamped, 4)

    def validate_reading_estimate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate security_interceptor invariants and scroll_depth bounds [12.0, 104.0]."""
        lsn_sein_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_sein_readin_issues.append("LSN-sein-02: missing reading_estimate_id")
        if self.scroll_depth_sein < 12.0 or self.scroll_depth_sein > 104.0:
            lsn_sein_readin_issues.append(f"LSN-sein-02: scroll_depth={self.scroll_depth_sein} outside [12.0, 104.0]")
        if self.lessons_sein_stage not in LSN_SECURITY_INTERCEPTOR_STATES:
            lsn_sein_readin_issues.append(f"LSN-sein-02: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_readin_issues) == 0, lsn_sein_readin_issues


class LessonsSecurityInterceptorReadingEstimateProcessor:
    """Security Boundary Interceptor processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 104
    LSN_READING_ESTIMATE_FACTOR = 1.02

    def __init__(self):
        self._lsn_sein_readin_registry: Dict[str, LessonsSecurityInterceptorReadingEstimateRecord] = {}
        self._lsn_sein_readin_audit: List[str] = []

    def upsert_reading_estimate_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsSecurityInterceptorReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in security_interceptor."""
        lsn_sein_readin_rec = LessonsSecurityInterceptorReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_sein_stage=stage,
            scroll_depth_sein=float(value),
        )
        self._lsn_sein_readin_registry[rec_id] = lsn_sein_readin_rec
        self._lsn_sein_readin_audit.append(f"LSN:sein:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_sein_readin_rec

    def evaluate_reading_estimate_cohort(self, lsn_sein_readin_samples: List[float]) -> Dict[str, Any]:
        """Compute ReadingEstimate cohort dispersion and z-score outlier count."""
        if not lsn_sein_readin_samples:
            return {"entity": "ReadingEstimate", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_sein_readin_scaled = [round((v * self.LSN_READING_ESTIMATE_FACTOR) + 3.1, 4) for v in lsn_sein_readin_samples]
        lsn_sein_readin_n = len(lsn_sein_readin_scaled)
        lsn_sein_readin_mean = sum(lsn_sein_readin_scaled) / float(lsn_sein_readin_n)
        lsn_sein_readin_var = sum((x - lsn_sein_readin_mean) ** 2 for x in lsn_sein_readin_scaled) / float(lsn_sein_readin_n)
        lsn_sein_readin_std = math.sqrt(lsn_sein_readin_var) or 1e-6
        lsn_sein_readin_outliers = sum(1 for x in lsn_sein_readin_scaled if abs(x - lsn_sein_readin_mean) > 2.0 * lsn_sein_readin_std)
        return {
            "entity": "ReadingEstimate",
            "metric": "scroll_depth",
            "count": lsn_sein_readin_n,
            "mean": round(lsn_sein_readin_mean, 4),
            "std_dev": round(lsn_sein_readin_std, 4),
            "outliers": lsn_sein_readin_outliers,
        }

    def filter_reading_estimate_above_sein(self, min_scroll_depth: float = 15.5) -> List[LessonsSecurityInterceptorReadingEstimateRecord]:
        """Return ReadingEstimate records in security_interceptor where scroll_depth_sein >= threshold."""
        return [r for r in self._lsn_sein_readin_registry.values() if r.scroll_depth_sein >= min_scroll_depth]

    def export_reading_estimate_snapshot_sein(self) -> str:
        """Serialize ReadingEstimate security_interceptor registry state as JSON snapshot."""
        lsn_sein_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_sein_stage,
                "scroll_depth": r.scroll_depth_sein,
                "score": r.compute_reading_estimate_score_sein(),
            }
            for r in self._lsn_sein_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "security_interceptor", "entity": "ReadingEstimate", "rows": lsn_sein_readin_rows}, indent=2)

@dataclass
class LessonsSecurityInterceptorLabCheckpointRecord:
    """Security Boundary Interceptor record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_sein_stage: str = "PUBLISHED"
    checkpoint_pct_sein: float = 25.7
    lsn_sein_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "lab_checkpoint"])
    lsn_sein_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_sein(self, weight: float = 1.19) -> float:
        """Evaluate sein weighted checkpoint_pct score for LabCheckpoint."""
        lsn_sein_lab_ch_raw = (self.checkpoint_pct_sein * weight) + 2.7
        lsn_sein_lab_ch_clamped = max(23.0, min(133.0, lsn_sein_lab_ch_raw))
        return round(lsn_sein_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint security_interceptor invariants and checkpoint_pct bounds [23.0, 133.0]."""
        lsn_sein_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_sein_lab_ch_issues.append("LSN-sein-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_sein < 23.0 or self.checkpoint_pct_sein > 133.0:
            lsn_sein_lab_ch_issues.append(f"LSN-sein-03: checkpoint_pct={self.checkpoint_pct_sein} outside [23.0, 133.0]")
        if self.lessons_sein_stage not in LSN_SECURITY_INTERCEPTOR_STATES:
            lsn_sein_lab_ch_issues.append(f"LSN-sein-03: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_lab_ch_issues) == 0, lsn_sein_lab_ch_issues


class LessonsSecurityInterceptorLabCheckpointProcessor:
    """Security Boundary Interceptor processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 133
    LSN_LAB_CHECKPOINT_FACTOR = 1.19

    def __init__(self):
        self._lsn_sein_lab_ch_registry: Dict[str, LessonsSecurityInterceptorLabCheckpointRecord] = {}
        self._lsn_sein_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsSecurityInterceptorLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in security_interceptor."""
        lsn_sein_lab_ch_rec = LessonsSecurityInterceptorLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_sein_stage=stage,
            checkpoint_pct_sein=float(value),
        )
        self._lsn_sein_lab_ch_registry[rec_id] = lsn_sein_lab_ch_rec
        self._lsn_sein_lab_ch_audit.append(f"LSN:sein:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_sein_lab_ch_rec

    def smooth_lab_checkpoint_series(self, lsn_sein_lab_ch_series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over LabCheckpoint checkpoint_pct time series."""
        if not lsn_sein_lab_ch_series:
            return {"entity": "LabCheckpoint", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        lsn_sein_lab_ch_ema = lsn_sein_lab_ch_series[0] * self.LSN_LAB_CHECKPOINT_FACTOR
        lsn_sein_lab_ch_prev = lsn_sein_lab_ch_ema
        for lsn_sein_lab_ch_pt in lsn_sein_lab_ch_series[1:]:
            lsn_sein_lab_ch_prev = lsn_sein_lab_ch_ema
            lsn_sein_lab_ch_adj = (lsn_sein_lab_ch_pt * self.LSN_LAB_CHECKPOINT_FACTOR) + 2.7
            lsn_sein_lab_ch_ema = (alpha * lsn_sein_lab_ch_adj) + ((1.0 - alpha) * lsn_sein_lab_ch_ema)
        return {
            "entity": "LabCheckpoint",
            "metric": "checkpoint_pct",
            "ema": round(lsn_sein_lab_ch_ema, 4),
            "slope": round(lsn_sein_lab_ch_ema - lsn_sein_lab_ch_prev, 4),
        }

    def filter_lab_checkpoint_above_sein(self, min_checkpoint_pct: float = 30.0) -> List[LessonsSecurityInterceptorLabCheckpointRecord]:
        """Return LabCheckpoint records in security_interceptor where checkpoint_pct_sein >= threshold."""
        return [r for r in self._lsn_sein_lab_ch_registry.values() if r.checkpoint_pct_sein >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_sein(self) -> str:
        """Serialize LabCheckpoint security_interceptor registry state as JSON snapshot."""
        lsn_sein_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_sein_stage,
                "checkpoint_pct": r.checkpoint_pct_sein,
                "score": r.compute_lab_checkpoint_score_sein(),
            }
            for r in self._lsn_sein_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "security_interceptor", "entity": "LabCheckpoint", "rows": lsn_sein_lab_ch_rows}, indent=2)

@dataclass
class LessonsSecurityInterceptorCaptionTrackRecord:
    """Security Boundary Interceptor record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_sein_stage: str = "COMPLETED"
    media_bitrate_sein: float = 11.3
    lsn_sein_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "caption_track"])
    lsn_sein_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_sein(self, weight: float = 1.36) -> float:
        """Evaluate sein weighted media_bitrate score for CaptionTrack."""
        lsn_sein_captio_raw = (self.media_bitrate_sein * weight) + 2.3
        lsn_sein_captio_clamped = max(9.0, min(162.0, lsn_sein_captio_raw))
        return round(lsn_sein_captio_clamped, 4)

    def validate_caption_track_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack security_interceptor invariants and media_bitrate bounds [9.0, 162.0]."""
        lsn_sein_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_sein_captio_issues.append("LSN-sein-04: missing caption_track_id")
        if self.media_bitrate_sein < 9.0 or self.media_bitrate_sein > 162.0:
            lsn_sein_captio_issues.append(f"LSN-sein-04: media_bitrate={self.media_bitrate_sein} outside [9.0, 162.0]")
        if self.lessons_sein_stage not in LSN_SECURITY_INTERCEPTOR_STATES:
            lsn_sein_captio_issues.append(f"LSN-sein-04: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_captio_issues) == 0, lsn_sein_captio_issues


class LessonsSecurityInterceptorCaptionTrackProcessor:
    """Security Boundary Interceptor processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 162
    LSN_CAPTION_TRACK_FACTOR = 1.36

    def __init__(self):
        self._lsn_sein_captio_registry: Dict[str, LessonsSecurityInterceptorCaptionTrackRecord] = {}
        self._lsn_sein_captio_audit: List[str] = []

    def upsert_caption_track_sein(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsSecurityInterceptorCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in security_interceptor."""
        lsn_sein_captio_rec = LessonsSecurityInterceptorCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_sein_stage=stage,
            media_bitrate_sein=float(value),
        )
        self._lsn_sein_captio_registry[rec_id] = lsn_sein_captio_rec
        self._lsn_sein_captio_audit.append(f"LSN:sein:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_sein_captio_rec

    def quantiles_caption_track_band(self, lsn_sein_captio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CaptionTrack media_bitrate."""
        if not lsn_sein_captio_values:
            return {"entity": "CaptionTrack", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_sein_captio_sorted = sorted(round(v * self.LSN_CAPTION_TRACK_FACTOR + 2.3, 4) for v in lsn_sein_captio_values)
        lsn_sein_captio_k = len(lsn_sein_captio_sorted) - 1
        lsn_sein_captio_p25 = lsn_sein_captio_sorted[int(0.25 * lsn_sein_captio_k)]
        lsn_sein_captio_p50 = lsn_sein_captio_sorted[int(0.50 * lsn_sein_captio_k)]
        lsn_sein_captio_p90 = lsn_sein_captio_sorted[int(0.90 * lsn_sein_captio_k)]
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "p25": lsn_sein_captio_p25,
            "p50": lsn_sein_captio_p50,
            "p90": lsn_sein_captio_p90,
        }

    def filter_caption_track_above_sein(self, min_media_bitrate: float = 19.5) -> List[LessonsSecurityInterceptorCaptionTrackRecord]:
        """Return CaptionTrack records in security_interceptor where media_bitrate_sein >= threshold."""
        return [r for r in self._lsn_sein_captio_registry.values() if r.media_bitrate_sein >= min_media_bitrate]

    def export_caption_track_snapshot_sein(self) -> str:
        """Serialize CaptionTrack security_interceptor registry state as JSON snapshot."""
        lsn_sein_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_sein_stage,
                "media_bitrate": r.media_bitrate_sein,
                "score": r.compute_caption_track_score_sein(),
            }
            for r in self._lsn_sein_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "security_interceptor", "entity": "CaptionTrack", "rows": lsn_sein_captio_rows}, indent=2)

@dataclass
class LessonsSecurityInterceptorInteractiveStepRecord:
    """Security Boundary Interceptor record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_sein_stage: str = "AUTHORED"
    read_minutes_sein: float = 21.9
    lsn_sein_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "interactive_step"])
    lsn_sein_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_sein(self, weight: float = 1.53) -> float:
        """Evaluate sein weighted read_minutes score for InteractiveStep."""
        lsn_sein_intera_raw = (self.read_minutes_sein * weight) + 1.9
        lsn_sein_intera_clamped = max(20.0, min(191.0, lsn_sein_intera_raw))
        return round(lsn_sein_intera_clamped, 4)

    def validate_interactive_step_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep security_interceptor invariants and read_minutes bounds [20.0, 191.0]."""
        lsn_sein_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_sein_intera_issues.append("LSN-sein-05: missing interactive_step_id")
        if self.read_minutes_sein < 20.0 or self.read_minutes_sein > 191.0:
            lsn_sein_intera_issues.append(f"LSN-sein-05: read_minutes={self.read_minutes_sein} outside [20.0, 191.0]")
        if self.lessons_sein_stage not in LSN_SECURITY_INTERCEPTOR_STATES:
            lsn_sein_intera_issues.append(f"LSN-sein-05: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_intera_issues) == 0, lsn_sein_intera_issues


class LessonsSecurityInterceptorInteractiveStepProcessor:
    """Security Boundary Interceptor processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 191
    LSN_INTERACTIVE_STEP_FACTOR = 1.53

    def __init__(self):
        self._lsn_sein_intera_registry: Dict[str, LessonsSecurityInterceptorInteractiveStepRecord] = {}
        self._lsn_sein_intera_audit: List[str] = []

    def upsert_interactive_step_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsSecurityInterceptorInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in security_interceptor."""
        lsn_sein_intera_rec = LessonsSecurityInterceptorInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_sein_stage=stage,
            read_minutes_sein=float(value),
        )
        self._lsn_sein_intera_registry[rec_id] = lsn_sein_intera_rec
        self._lsn_sein_intera_audit.append(f"LSN:sein:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_sein_intera_rec

    def audit_interactive_step_drift(self, lsn_sein_intera_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InteractiveStep threshold drift and integrity digest."""
        lsn_sein_intera_breaches = [x for x in lsn_sein_intera_obs if x < 20.0 or x > 191.0]
        lsn_sein_intera_digest_src = f"LSN:sein:InteractiveStep:{len(lsn_sein_intera_obs)}:{len(lsn_sein_intera_breaches)}"
        lsn_sein_intera_digest = hashlib.sha256(lsn_sein_intera_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_sein_intera_ratio = round(len(lsn_sein_intera_breaches) / float(len(lsn_sein_intera_obs)), 4) if lsn_sein_intera_obs else 0.0
        return {
            "entity": "InteractiveStep",
            "total": len(lsn_sein_intera_obs),
            "breaches": len(lsn_sein_intera_breaches),
            "breach_ratio": lsn_sein_intera_ratio,
            "digest": lsn_sein_intera_digest,
        }

    def filter_interactive_step_above_sein(self, min_read_minutes: float = 34.0) -> List[LessonsSecurityInterceptorInteractiveStepRecord]:
        """Return InteractiveStep records in security_interceptor where read_minutes_sein >= threshold."""
        return [r for r in self._lsn_sein_intera_registry.values() if r.read_minutes_sein >= min_read_minutes]

    def export_interactive_step_snapshot_sein(self) -> str:
        """Serialize InteractiveStep security_interceptor registry state as JSON snapshot."""
        lsn_sein_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_sein_stage,
                "read_minutes": r.read_minutes_sein,
                "score": r.compute_interactive_step_score_sein(),
            }
            for r in self._lsn_sein_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "security_interceptor", "entity": "InteractiveStep", "rows": lsn_sein_intera_rows}, indent=2)

@dataclass
class LessonsSecurityInterceptorBookmarkPinRecord:
    """Security Boundary Interceptor record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_sein_stage: str = "REVIEWED"
    scroll_depth_sein: float = 7.5
    lsn_sein_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "bookmark_pin"])
    lsn_sein_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_sein(self, weight: float = 1.7) -> float:
        """Evaluate sein weighted scroll_depth score for BookmarkPin."""
        lsn_sein_bookma_raw = (self.scroll_depth_sein * weight) + 1.5
        lsn_sein_bookma_clamped = max(6.0, min(70.0, lsn_sein_bookma_raw))
        return round(lsn_sein_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin security_interceptor invariants and scroll_depth bounds [6.0, 70.0]."""
        lsn_sein_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_sein_bookma_issues.append("LSN-sein-06: missing bookmark_pin_id")
        if self.scroll_depth_sein < 6.0 or self.scroll_depth_sein > 70.0:
            lsn_sein_bookma_issues.append(f"LSN-sein-06: scroll_depth={self.scroll_depth_sein} outside [6.0, 70.0]")
        if self.lessons_sein_stage not in LSN_SECURITY_INTERCEPTOR_STATES:
            lsn_sein_bookma_issues.append(f"LSN-sein-06: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_bookma_issues) == 0, lsn_sein_bookma_issues


class LessonsSecurityInterceptorBookmarkPinProcessor:
    """Security Boundary Interceptor processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 70
    LSN_BOOKMARK_PIN_FACTOR = 1.7

    def __init__(self):
        self._lsn_sein_bookma_registry: Dict[str, LessonsSecurityInterceptorBookmarkPinRecord] = {}
        self._lsn_sein_bookma_audit: List[str] = []

    def upsert_bookmark_pin_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsSecurityInterceptorBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in security_interceptor."""
        lsn_sein_bookma_rec = LessonsSecurityInterceptorBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_sein_stage=stage,
            scroll_depth_sein=float(value),
        )
        self._lsn_sein_bookma_registry[rec_id] = lsn_sein_bookma_rec
        self._lsn_sein_bookma_audit.append(f"LSN:sein:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_sein_bookma_rec

    def entropy_bookmark_pin_buckets(self, lsn_sein_bookma_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for BookmarkPin."""
        if not lsn_sein_bookma_points:
            return {"entity": "BookmarkPin", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lsn_sein_bookma_lo, lsn_sein_bookma_hi = min(lsn_sein_bookma_points), max(lsn_sein_bookma_points)
        lsn_sein_bookma_span = (lsn_sein_bookma_hi - lsn_sein_bookma_lo) or 1.0
        lsn_sein_bookma_hist = [0] * bins
        for lsn_sein_bookma_p in lsn_sein_bookma_points:
            lsn_sein_bookma_bi = min(bins - 1, int(((lsn_sein_bookma_p - lsn_sein_bookma_lo) / lsn_sein_bookma_span) * bins))
            lsn_sein_bookma_hist[lsn_sein_bookma_bi] += 1
        lsn_sein_bookma_tot = float(len(lsn_sein_bookma_points))
        lsn_sein_bookma_ent = -sum((c / lsn_sein_bookma_tot) * math.log2(c / lsn_sein_bookma_tot) for c in lsn_sein_bookma_hist if c > 0)
        return {
            "entity": "BookmarkPin",
            "bins": lsn_sein_bookma_hist,
            "entropy": round(lsn_sein_bookma_ent, 4),
        }

    def filter_bookmark_pin_above_sein(self, min_scroll_depth: float = 23.5) -> List[LessonsSecurityInterceptorBookmarkPinRecord]:
        """Return BookmarkPin records in security_interceptor where scroll_depth_sein >= threshold."""
        return [r for r in self._lsn_sein_bookma_registry.values() if r.scroll_depth_sein >= min_scroll_depth]

    def export_bookmark_pin_snapshot_sein(self) -> str:
        """Serialize BookmarkPin security_interceptor registry state as JSON snapshot."""
        lsn_sein_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_sein_stage,
                "scroll_depth": r.scroll_depth_sein,
                "score": r.compute_bookmark_pin_score_sein(),
            }
            for r in self._lsn_sein_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "security_interceptor", "entity": "BookmarkPin", "rows": lsn_sein_bookma_rows}, indent=2)
