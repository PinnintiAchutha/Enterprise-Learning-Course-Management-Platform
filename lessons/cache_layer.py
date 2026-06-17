"""Enterprise LMS Lessons: Distributed Cache Adapter.

Domain Code: LSN | Module: lessons.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_CACHE_LAYER_VERSION = "2.6.6"
LSN_CACHE_LAYER_SEED = 276
LSN_CACHE_LAYER_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_CACHE_LAYER_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsCacheLayerDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.51
    scroll_depth: float = 1.3
    checkpoint_pct: float = 16.0
    media_bitrate: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_cache_layer_276"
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

class LessonsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Lessons (LSN)."""

    def __init__(self, max_entries: int = 532, default_ttl: float = 216.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._lessons_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_media_unit(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store MediaUnit payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._lessons_store:
            self._lessons_store.move_to_end(key)
        self._lessons_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._lessons_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._lessons_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_media_unit(self, key: str, default: Any = None) -> Any:
        """Fetch cached MediaUnit entry if present and unexpired."""
        entry = self._lessons_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._lessons_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._lessons_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_reading_estimate_tag(self, tag: str) -> int:
        """Invalidate all ReadingEstimate keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._lessons_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_lsn(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "lessons",
            "entries": len(self._lessons_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class LessonsCacheLayerMediaUnitRecord:
    """Distributed Cache Adapter record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_cala_stage: str = "AUTHORED"
    read_minutes_cala: float = 4.9
    lsn_cala_media__tags: List[str] = field(default_factory=lambda: ["LSN", "cala", "media_unit"])
    lsn_cala_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_cala(self, weight: float = 1.21) -> float:
        """Evaluate cala weighted read_minutes score for MediaUnit."""
        lsn_cala_media__raw = (self.read_minutes_cala * weight) + 2.9
        lsn_cala_media__clamped = max(2.0, min(176.0, lsn_cala_media__raw))
        return round(lsn_cala_media__clamped, 4)

    def validate_media_unit_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit cache_layer invariants and read_minutes bounds [2.0, 176.0]."""
        lsn_cala_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_cala_media__issues.append("LSN-cala-01: missing media_unit_id")
        if self.read_minutes_cala < 2.0 or self.read_minutes_cala > 176.0:
            lsn_cala_media__issues.append(f"LSN-cala-01: read_minutes={self.read_minutes_cala} outside [2.0, 176.0]")
        if self.lessons_cala_stage not in LSN_CACHE_LAYER_STATES:
            lsn_cala_media__issues.append(f"LSN-cala-01: invalid stage {self.lessons_cala_stage}")
        return len(lsn_cala_media__issues) == 0, lsn_cala_media__issues


class LessonsCacheLayerMediaUnitProcessor:
    """Distributed Cache Adapter processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 176
    LSN_MEDIA_UNIT_FACTOR = 1.21

    def __init__(self):
        self._lsn_cala_media__registry: Dict[str, LessonsCacheLayerMediaUnitRecord] = {}
        self._lsn_cala_media__audit: List[str] = []

    def upsert_media_unit_cala(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsCacheLayerMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in cache_layer."""
        lsn_cala_media__rec = LessonsCacheLayerMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_cala_stage=stage,
            read_minutes_cala=float(value),
        )
        self._lsn_cala_media__registry[rec_id] = lsn_cala_media__rec
        self._lsn_cala_media__audit.append(f"LSN:cala:MediaUnit:{rec_id}={value:.2f}")
        return lsn_cala_media__rec

    def quantiles_media_unit_band(self, lsn_cala_media__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MediaUnit read_minutes."""
        if not lsn_cala_media__values:
            return {"entity": "MediaUnit", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_cala_media__sorted = sorted(round(v * self.LSN_MEDIA_UNIT_FACTOR + 2.9, 4) for v in lsn_cala_media__values)
        lsn_cala_media__k = len(lsn_cala_media__sorted) - 1
        lsn_cala_media__p25 = lsn_cala_media__sorted[int(0.25 * lsn_cala_media__k)]
        lsn_cala_media__p50 = lsn_cala_media__sorted[int(0.50 * lsn_cala_media__k)]
        lsn_cala_media__p90 = lsn_cala_media__sorted[int(0.90 * lsn_cala_media__k)]
        return {
            "entity": "MediaUnit",
            "metric": "read_minutes",
            "p25": lsn_cala_media__p25,
            "p50": lsn_cala_media__p50,
            "p90": lsn_cala_media__p90,
        }

    def filter_media_unit_above_cala(self, min_read_minutes: float = 2.0) -> List[LessonsCacheLayerMediaUnitRecord]:
        """Return MediaUnit records in cache_layer where read_minutes_cala >= threshold."""
        return [r for r in self._lsn_cala_media__registry.values() if r.read_minutes_cala >= min_read_minutes]

    def export_media_unit_snapshot_cala(self) -> str:
        """Serialize MediaUnit cache_layer registry state as JSON snapshot."""
        lsn_cala_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_cala_stage,
                "read_minutes": r.read_minutes_cala,
                "score": r.compute_media_unit_score_cala(),
            }
            for r in self._lsn_cala_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "cache_layer", "entity": "MediaUnit", "rows": lsn_cala_media__rows}, indent=2)

@dataclass
class LessonsCacheLayerReadingEstimateRecord:
    """Distributed Cache Adapter record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_cala_stage: str = "REVIEWED"
    scroll_depth_cala: float = 15.3
    lsn_cala_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "cala", "reading_estimate"])
    lsn_cala_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_cala(self, weight: float = 1.38) -> float:
        """Evaluate cala weighted scroll_depth score for ReadingEstimate."""
        lsn_cala_readin_raw = (self.scroll_depth_cala * weight) + 2.3
        lsn_cala_readin_clamped = max(13.0, min(55.0, lsn_cala_readin_raw))
        return round(lsn_cala_readin_clamped, 4)

    def validate_reading_estimate_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate cache_layer invariants and scroll_depth bounds [13.0, 55.0]."""
        lsn_cala_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_cala_readin_issues.append("LSN-cala-02: missing reading_estimate_id")
        if self.scroll_depth_cala < 13.0 or self.scroll_depth_cala > 55.0:
            lsn_cala_readin_issues.append(f"LSN-cala-02: scroll_depth={self.scroll_depth_cala} outside [13.0, 55.0]")
        if self.lessons_cala_stage not in LSN_CACHE_LAYER_STATES:
            lsn_cala_readin_issues.append(f"LSN-cala-02: invalid stage {self.lessons_cala_stage}")
        return len(lsn_cala_readin_issues) == 0, lsn_cala_readin_issues


class LessonsCacheLayerReadingEstimateProcessor:
    """Distributed Cache Adapter processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 55
    LSN_READING_ESTIMATE_FACTOR = 1.38

    def __init__(self):
        self._lsn_cala_readin_registry: Dict[str, LessonsCacheLayerReadingEstimateRecord] = {}
        self._lsn_cala_readin_audit: List[str] = []

    def upsert_reading_estimate_cala(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsCacheLayerReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in cache_layer."""
        lsn_cala_readin_rec = LessonsCacheLayerReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_cala_stage=stage,
            scroll_depth_cala=float(value),
        )
        self._lsn_cala_readin_registry[rec_id] = lsn_cala_readin_rec
        self._lsn_cala_readin_audit.append(f"LSN:cala:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_cala_readin_rec

    def audit_reading_estimate_drift(self, lsn_cala_readin_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReadingEstimate threshold drift and integrity digest."""
        lsn_cala_readin_breaches = [x for x in lsn_cala_readin_obs if x < 13.0 or x > 55.0]
        lsn_cala_readin_digest_src = f"LSN:cala:ReadingEstimate:{len(lsn_cala_readin_obs)}:{len(lsn_cala_readin_breaches)}"
        lsn_cala_readin_digest = hashlib.sha256(lsn_cala_readin_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_cala_readin_ratio = round(len(lsn_cala_readin_breaches) / float(len(lsn_cala_readin_obs)), 4) if lsn_cala_readin_obs else 0.0
        return {
            "entity": "ReadingEstimate",
            "total": len(lsn_cala_readin_obs),
            "breaches": len(lsn_cala_readin_breaches),
            "breach_ratio": lsn_cala_readin_ratio,
            "digest": lsn_cala_readin_digest,
        }

    def filter_reading_estimate_above_cala(self, min_scroll_depth: float = 16.5) -> List[LessonsCacheLayerReadingEstimateRecord]:
        """Return ReadingEstimate records in cache_layer where scroll_depth_cala >= threshold."""
        return [r for r in self._lsn_cala_readin_registry.values() if r.scroll_depth_cala >= min_scroll_depth]

    def export_reading_estimate_snapshot_cala(self) -> str:
        """Serialize ReadingEstimate cache_layer registry state as JSON snapshot."""
        lsn_cala_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_cala_stage,
                "scroll_depth": r.scroll_depth_cala,
                "score": r.compute_reading_estimate_score_cala(),
            }
            for r in self._lsn_cala_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "cache_layer", "entity": "ReadingEstimate", "rows": lsn_cala_readin_rows}, indent=2)

@dataclass
class LessonsCacheLayerLabCheckpointRecord:
    """Distributed Cache Adapter record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_cala_stage: str = "PUBLISHED"
    checkpoint_pct_cala: float = 25.7
    lsn_cala_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "cala", "lab_checkpoint"])
    lsn_cala_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_cala(self, weight: float = 1.55) -> float:
        """Evaluate cala weighted checkpoint_pct score for LabCheckpoint."""
        lsn_cala_lab_ch_raw = (self.checkpoint_pct_cala * weight) + 1.7
        lsn_cala_lab_ch_clamped = max(24.0, min(84.0, lsn_cala_lab_ch_raw))
        return round(lsn_cala_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint cache_layer invariants and checkpoint_pct bounds [24.0, 84.0]."""
        lsn_cala_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_cala_lab_ch_issues.append("LSN-cala-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_cala < 24.0 or self.checkpoint_pct_cala > 84.0:
            lsn_cala_lab_ch_issues.append(f"LSN-cala-03: checkpoint_pct={self.checkpoint_pct_cala} outside [24.0, 84.0]")
        if self.lessons_cala_stage not in LSN_CACHE_LAYER_STATES:
            lsn_cala_lab_ch_issues.append(f"LSN-cala-03: invalid stage {self.lessons_cala_stage}")
        return len(lsn_cala_lab_ch_issues) == 0, lsn_cala_lab_ch_issues


class LessonsCacheLayerLabCheckpointProcessor:
    """Distributed Cache Adapter processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 84
    LSN_LAB_CHECKPOINT_FACTOR = 1.55

    def __init__(self):
        self._lsn_cala_lab_ch_registry: Dict[str, LessonsCacheLayerLabCheckpointRecord] = {}
        self._lsn_cala_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_cala(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsCacheLayerLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in cache_layer."""
        lsn_cala_lab_ch_rec = LessonsCacheLayerLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_cala_stage=stage,
            checkpoint_pct_cala=float(value),
        )
        self._lsn_cala_lab_ch_registry[rec_id] = lsn_cala_lab_ch_rec
        self._lsn_cala_lab_ch_audit.append(f"LSN:cala:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_cala_lab_ch_rec

    def entropy_lab_checkpoint_buckets(self, lsn_cala_lab_ch_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for LabCheckpoint."""
        if not lsn_cala_lab_ch_points:
            return {"entity": "LabCheckpoint", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        lsn_cala_lab_ch_lo, lsn_cala_lab_ch_hi = min(lsn_cala_lab_ch_points), max(lsn_cala_lab_ch_points)
        lsn_cala_lab_ch_span = (lsn_cala_lab_ch_hi - lsn_cala_lab_ch_lo) or 1.0
        lsn_cala_lab_ch_hist = [0] * bins
        for lsn_cala_lab_ch_p in lsn_cala_lab_ch_points:
            lsn_cala_lab_ch_bi = min(bins - 1, int(((lsn_cala_lab_ch_p - lsn_cala_lab_ch_lo) / lsn_cala_lab_ch_span) * bins))
            lsn_cala_lab_ch_hist[lsn_cala_lab_ch_bi] += 1
        lsn_cala_lab_ch_tot = float(len(lsn_cala_lab_ch_points))
        lsn_cala_lab_ch_ent = -sum((c / lsn_cala_lab_ch_tot) * math.log2(c / lsn_cala_lab_ch_tot) for c in lsn_cala_lab_ch_hist if c > 0)
        return {
            "entity": "LabCheckpoint",
            "bins": lsn_cala_lab_ch_hist,
            "entropy": round(lsn_cala_lab_ch_ent, 4),
        }

    def filter_lab_checkpoint_above_cala(self, min_checkpoint_pct: float = 31.0) -> List[LessonsCacheLayerLabCheckpointRecord]:
        """Return LabCheckpoint records in cache_layer where checkpoint_pct_cala >= threshold."""
        return [r for r in self._lsn_cala_lab_ch_registry.values() if r.checkpoint_pct_cala >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_cala(self) -> str:
        """Serialize LabCheckpoint cache_layer registry state as JSON snapshot."""
        lsn_cala_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_cala_stage,
                "checkpoint_pct": r.checkpoint_pct_cala,
                "score": r.compute_lab_checkpoint_score_cala(),
            }
            for r in self._lsn_cala_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "cache_layer", "entity": "LabCheckpoint", "rows": lsn_cala_lab_ch_rows}, indent=2)

@dataclass
class LessonsCacheLayerCaptionTrackRecord:
    """Distributed Cache Adapter record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_cala_stage: str = "COMPLETED"
    media_bitrate_cala: float = 11.1
    lsn_cala_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "cala", "caption_track"])
    lsn_cala_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_cala(self, weight: float = 1.72) -> float:
        """Evaluate cala weighted media_bitrate score for CaptionTrack."""
        lsn_cala_captio_raw = (self.media_bitrate_cala * weight) + 1.1
        lsn_cala_captio_clamped = max(10.0, min(113.0, lsn_cala_captio_raw))
        return round(lsn_cala_captio_clamped, 4)

    def validate_caption_track_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack cache_layer invariants and media_bitrate bounds [10.0, 113.0]."""
        lsn_cala_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_cala_captio_issues.append("LSN-cala-04: missing caption_track_id")
        if self.media_bitrate_cala < 10.0 or self.media_bitrate_cala > 113.0:
            lsn_cala_captio_issues.append(f"LSN-cala-04: media_bitrate={self.media_bitrate_cala} outside [10.0, 113.0]")
        if self.lessons_cala_stage not in LSN_CACHE_LAYER_STATES:
            lsn_cala_captio_issues.append(f"LSN-cala-04: invalid stage {self.lessons_cala_stage}")
        return len(lsn_cala_captio_issues) == 0, lsn_cala_captio_issues


class LessonsCacheLayerCaptionTrackProcessor:
    """Distributed Cache Adapter processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 113
    LSN_CAPTION_TRACK_FACTOR = 1.72

    def __init__(self):
        self._lsn_cala_captio_registry: Dict[str, LessonsCacheLayerCaptionTrackRecord] = {}
        self._lsn_cala_captio_audit: List[str] = []

    def upsert_caption_track_cala(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsCacheLayerCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in cache_layer."""
        lsn_cala_captio_rec = LessonsCacheLayerCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_cala_stage=stage,
            media_bitrate_cala=float(value),
        )
        self._lsn_cala_captio_registry[rec_id] = lsn_cala_captio_rec
        self._lsn_cala_captio_audit.append(f"LSN:cala:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_cala_captio_rec

    def evaluate_caption_track_cohort(self, lsn_cala_captio_samples: List[float]) -> Dict[str, Any]:
        """Compute CaptionTrack cohort dispersion and z-score outlier count."""
        if not lsn_cala_captio_samples:
            return {"entity": "CaptionTrack", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_cala_captio_scaled = [round((v * self.LSN_CAPTION_TRACK_FACTOR) + 1.1, 4) for v in lsn_cala_captio_samples]
        lsn_cala_captio_n = len(lsn_cala_captio_scaled)
        lsn_cala_captio_mean = sum(lsn_cala_captio_scaled) / float(lsn_cala_captio_n)
        lsn_cala_captio_var = sum((x - lsn_cala_captio_mean) ** 2 for x in lsn_cala_captio_scaled) / float(lsn_cala_captio_n)
        lsn_cala_captio_std = math.sqrt(lsn_cala_captio_var) or 1e-6
        lsn_cala_captio_outliers = sum(1 for x in lsn_cala_captio_scaled if abs(x - lsn_cala_captio_mean) > 2.0 * lsn_cala_captio_std)
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "count": lsn_cala_captio_n,
            "mean": round(lsn_cala_captio_mean, 4),
            "std_dev": round(lsn_cala_captio_std, 4),
            "outliers": lsn_cala_captio_outliers,
        }

    def filter_caption_track_above_cala(self, min_media_bitrate: float = 20.5) -> List[LessonsCacheLayerCaptionTrackRecord]:
        """Return CaptionTrack records in cache_layer where media_bitrate_cala >= threshold."""
        return [r for r in self._lsn_cala_captio_registry.values() if r.media_bitrate_cala >= min_media_bitrate]

    def export_caption_track_snapshot_cala(self) -> str:
        """Serialize CaptionTrack cache_layer registry state as JSON snapshot."""
        lsn_cala_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_cala_stage,
                "media_bitrate": r.media_bitrate_cala,
                "score": r.compute_caption_track_score_cala(),
            }
            for r in self._lsn_cala_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "cache_layer", "entity": "CaptionTrack", "rows": lsn_cala_captio_rows}, indent=2)

@dataclass
class LessonsCacheLayerInteractiveStepRecord:
    """Distributed Cache Adapter record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_cala_stage: str = "AUTHORED"
    read_minutes_cala: float = 21.5
    lsn_cala_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "cala", "interactive_step"])
    lsn_cala_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_cala(self, weight: float = 1.04) -> float:
        """Evaluate cala weighted read_minutes score for InteractiveStep."""
        lsn_cala_intera_raw = (self.read_minutes_cala * weight) + 0.5
        lsn_cala_intera_clamped = max(21.0, min(142.0, lsn_cala_intera_raw))
        return round(lsn_cala_intera_clamped, 4)

    def validate_interactive_step_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep cache_layer invariants and read_minutes bounds [21.0, 142.0]."""
        lsn_cala_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_cala_intera_issues.append("LSN-cala-05: missing interactive_step_id")
        if self.read_minutes_cala < 21.0 or self.read_minutes_cala > 142.0:
            lsn_cala_intera_issues.append(f"LSN-cala-05: read_minutes={self.read_minutes_cala} outside [21.0, 142.0]")
        if self.lessons_cala_stage not in LSN_CACHE_LAYER_STATES:
            lsn_cala_intera_issues.append(f"LSN-cala-05: invalid stage {self.lessons_cala_stage}")
        return len(lsn_cala_intera_issues) == 0, lsn_cala_intera_issues


class LessonsCacheLayerInteractiveStepProcessor:
    """Distributed Cache Adapter processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 142
    LSN_INTERACTIVE_STEP_FACTOR = 1.04

    def __init__(self):
        self._lsn_cala_intera_registry: Dict[str, LessonsCacheLayerInteractiveStepRecord] = {}
        self._lsn_cala_intera_audit: List[str] = []

    def upsert_interactive_step_cala(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsCacheLayerInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in cache_layer."""
        lsn_cala_intera_rec = LessonsCacheLayerInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_cala_stage=stage,
            read_minutes_cala=float(value),
        )
        self._lsn_cala_intera_registry[rec_id] = lsn_cala_intera_rec
        self._lsn_cala_intera_audit.append(f"LSN:cala:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_cala_intera_rec

    def smooth_interactive_step_series(self, lsn_cala_intera_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over InteractiveStep read_minutes time series."""
        if not lsn_cala_intera_series:
            return {"entity": "InteractiveStep", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        lsn_cala_intera_ema = lsn_cala_intera_series[0] * self.LSN_INTERACTIVE_STEP_FACTOR
        lsn_cala_intera_prev = lsn_cala_intera_ema
        for lsn_cala_intera_pt in lsn_cala_intera_series[1:]:
            lsn_cala_intera_prev = lsn_cala_intera_ema
            lsn_cala_intera_adj = (lsn_cala_intera_pt * self.LSN_INTERACTIVE_STEP_FACTOR) + 0.5
            lsn_cala_intera_ema = (alpha * lsn_cala_intera_adj) + ((1.0 - alpha) * lsn_cala_intera_ema)
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "ema": round(lsn_cala_intera_ema, 4),
            "slope": round(lsn_cala_intera_ema - lsn_cala_intera_prev, 4),
        }

    def filter_interactive_step_above_cala(self, min_read_minutes: float = 35.0) -> List[LessonsCacheLayerInteractiveStepRecord]:
        """Return InteractiveStep records in cache_layer where read_minutes_cala >= threshold."""
        return [r for r in self._lsn_cala_intera_registry.values() if r.read_minutes_cala >= min_read_minutes]

    def export_interactive_step_snapshot_cala(self) -> str:
        """Serialize InteractiveStep cache_layer registry state as JSON snapshot."""
        lsn_cala_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_cala_stage,
                "read_minutes": r.read_minutes_cala,
                "score": r.compute_interactive_step_score_cala(),
            }
            for r in self._lsn_cala_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "cache_layer", "entity": "InteractiveStep", "rows": lsn_cala_intera_rows}, indent=2)

@dataclass
class LessonsCacheLayerBookmarkPinRecord:
    """Distributed Cache Adapter record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_cala_stage: str = "REVIEWED"
    scroll_depth_cala: float = 11.6
    lsn_cala_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "cala", "bookmark_pin"])
    lsn_cala_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_cala(self, weight: float = 1.21) -> float:
        """Evaluate cala weighted scroll_depth score for BookmarkPin."""
        lsn_cala_bookma_raw = (self.scroll_depth_cala * weight) + 4.6
        lsn_cala_bookma_clamped = max(7.0, min(171.0, lsn_cala_bookma_raw))
        return round(lsn_cala_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin cache_layer invariants and scroll_depth bounds [7.0, 171.0]."""
        lsn_cala_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_cala_bookma_issues.append("LSN-cala-06: missing bookmark_pin_id")
        if self.scroll_depth_cala < 7.0 or self.scroll_depth_cala > 171.0:
            lsn_cala_bookma_issues.append(f"LSN-cala-06: scroll_depth={self.scroll_depth_cala} outside [7.0, 171.0]")
        if self.lessons_cala_stage not in LSN_CACHE_LAYER_STATES:
            lsn_cala_bookma_issues.append(f"LSN-cala-06: invalid stage {self.lessons_cala_stage}")
        return len(lsn_cala_bookma_issues) == 0, lsn_cala_bookma_issues


class LessonsCacheLayerBookmarkPinProcessor:
    """Distributed Cache Adapter processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 171
    LSN_BOOKMARK_PIN_FACTOR = 1.21

    def __init__(self):
        self._lsn_cala_bookma_registry: Dict[str, LessonsCacheLayerBookmarkPinRecord] = {}
        self._lsn_cala_bookma_audit: List[str] = []

    def upsert_bookmark_pin_cala(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsCacheLayerBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in cache_layer."""
        lsn_cala_bookma_rec = LessonsCacheLayerBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_cala_stage=stage,
            scroll_depth_cala=float(value),
        )
        self._lsn_cala_bookma_registry[rec_id] = lsn_cala_bookma_rec
        self._lsn_cala_bookma_audit.append(f"LSN:cala:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_cala_bookma_rec

    def quantiles_bookmark_pin_band(self, lsn_cala_bookma_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BookmarkPin scroll_depth."""
        if not lsn_cala_bookma_values:
            return {"entity": "BookmarkPin", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_cala_bookma_sorted = sorted(round(v * self.LSN_BOOKMARK_PIN_FACTOR + 4.6, 4) for v in lsn_cala_bookma_values)
        lsn_cala_bookma_k = len(lsn_cala_bookma_sorted) - 1
        lsn_cala_bookma_p25 = lsn_cala_bookma_sorted[int(0.25 * lsn_cala_bookma_k)]
        lsn_cala_bookma_p50 = lsn_cala_bookma_sorted[int(0.50 * lsn_cala_bookma_k)]
        lsn_cala_bookma_p90 = lsn_cala_bookma_sorted[int(0.90 * lsn_cala_bookma_k)]
        return {
            "entity": "BookmarkPin",
            "metric": "scroll_depth",
            "p25": lsn_cala_bookma_p25,
            "p50": lsn_cala_bookma_p50,
            "p90": lsn_cala_bookma_p90,
        }

    def filter_bookmark_pin_above_cala(self, min_scroll_depth: float = 24.5) -> List[LessonsCacheLayerBookmarkPinRecord]:
        """Return BookmarkPin records in cache_layer where scroll_depth_cala >= threshold."""
        return [r for r in self._lsn_cala_bookma_registry.values() if r.scroll_depth_cala >= min_scroll_depth]

    def export_bookmark_pin_snapshot_cala(self) -> str:
        """Serialize BookmarkPin cache_layer registry state as JSON snapshot."""
        lsn_cala_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_cala_stage,
                "scroll_depth": r.scroll_depth_cala,
                "score": r.compute_bookmark_pin_score_cala(),
            }
            for r in self._lsn_cala_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "cache_layer", "entity": "BookmarkPin", "rows": lsn_cala_bookma_rows}, indent=2)
