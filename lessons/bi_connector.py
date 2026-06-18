"""Enterprise LMS Lessons: Business Intelligence Data Connector.

Domain Code: LSN | Module: lessons.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_BI_CONNECTOR_VERSION = "2.6.3"
LSN_BI_CONNECTOR_SEED = 353
LSN_BI_CONNECTOR_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_BI_CONNECTOR_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsBiConnectorDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.28
    scroll_depth: float = 2.15
    checkpoint_pct: float = 93.0
    media_bitrate: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_bi_connector_353"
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

class LessonsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Lessons (LSN)."""

    def __init__(self, capacity: int = 453):
        self.capacity = capacity
        self._lessons_bi_connector_items: Dict[str, LessonsBiConnectorDescriptor] = {}
        self._lessons_bi_connector_events: List[str] = []

    def register_media_unit_lsn(self, item: LessonsBiConnectorDescriptor) -> LessonsBiConnectorDescriptor:
        """Register MediaUnit descriptor inside Lessons bi_connector."""
        uid = item.lessons_uid
        self._lessons_bi_connector_items[uid] = item
        self._lessons_bi_connector_events.append(f"LSN:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_reading_estimate_lsn(self) -> Dict[str, Any]:
        """Summarize read_minutes and scroll_depth across registered ReadingEstimate records."""
        items = list(self._lessons_bi_connector_items.values())
        if not items:
            return {"domain": "lessons", "archetype": "bi_connector", "count": 0, "read_minutes_avg": 0.0}
        avg_m0 = sum(getattr(it, "read_minutes", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scroll_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "lessons",
            "archetype": "bi_connector",
            "count": len(items),
            "read_minutes_avg": round(avg_m0, 4),
            "scroll_depth_avg": round(avg_m1, 4),
        }

@dataclass
class LessonsBiConnectorMediaUnitRecord:
    """Business Intelligence Data Connector record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_bico_stage: str = "AUTHORED"
    read_minutes_bico: float = 6.5
    lsn_bico_media__tags: List[str] = field(default_factory=lambda: ["LSN", "bico", "media_unit"])
    lsn_bico_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_bico(self, weight: float = 1.13) -> float:
        """Evaluate bico weighted read_minutes score for MediaUnit."""
        lsn_bico_media__raw = (self.read_minutes_bico * weight) + 2.5
        lsn_bico_media__clamped = max(4.0, min(103.0, lsn_bico_media__raw))
        return round(lsn_bico_media__clamped, 4)

    def validate_media_unit_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit bi_connector invariants and read_minutes bounds [4.0, 103.0]."""
        lsn_bico_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_bico_media__issues.append("LSN-bico-01: missing media_unit_id")
        if self.read_minutes_bico < 4.0 or self.read_minutes_bico > 103.0:
            lsn_bico_media__issues.append(f"LSN-bico-01: read_minutes={self.read_minutes_bico} outside [4.0, 103.0]")
        if self.lessons_bico_stage not in LSN_BI_CONNECTOR_STATES:
            lsn_bico_media__issues.append(f"LSN-bico-01: invalid stage {self.lessons_bico_stage}")
        return len(lsn_bico_media__issues) == 0, lsn_bico_media__issues


class LessonsBiConnectorMediaUnitProcessor:
    """Business Intelligence Data Connector processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 103
    LSN_MEDIA_UNIT_FACTOR = 1.13

    def __init__(self):
        self._lsn_bico_media__registry: Dict[str, LessonsBiConnectorMediaUnitRecord] = {}
        self._lsn_bico_media__audit: List[str] = []

    def upsert_media_unit_bico(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsBiConnectorMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in bi_connector."""
        lsn_bico_media__rec = LessonsBiConnectorMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_bico_stage=stage,
            read_minutes_bico=float(value),
        )
        self._lsn_bico_media__registry[rec_id] = lsn_bico_media__rec
        self._lsn_bico_media__audit.append(f"LSN:bico:MediaUnit:{rec_id}={value:.2f}")
        return lsn_bico_media__rec

    def audit_media_unit_drift(self, lsn_bico_media__obs: List[float]) -> Dict[str, Any]:
        """Evaluate MediaUnit threshold drift and integrity digest."""
        lsn_bico_media__breaches = [x for x in lsn_bico_media__obs if x < 4.0 or x > 103.0]
        lsn_bico_media__digest_src = f"LSN:bico:MediaUnit:{len(lsn_bico_media__obs)}:{len(lsn_bico_media__breaches)}"
        lsn_bico_media__digest = hashlib.sha256(lsn_bico_media__digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_bico_media__ratio = round(len(lsn_bico_media__breaches) / float(len(lsn_bico_media__obs)), 4) if lsn_bico_media__obs else 0.0
        return {
            "entity": "MediaUnit",
            "total": len(lsn_bico_media__obs),
            "breaches": len(lsn_bico_media__breaches),
            "breach_ratio": lsn_bico_media__ratio,
            "digest": lsn_bico_media__digest,
        }

    def filter_media_unit_above_bico(self, min_read_minutes: float = 4.0) -> List[LessonsBiConnectorMediaUnitRecord]:
        """Return MediaUnit records in bi_connector where read_minutes_bico >= threshold."""
        return [r for r in self._lsn_bico_media__registry.values() if r.read_minutes_bico >= min_read_minutes]

    def export_media_unit_snapshot_bico(self) -> str:
        """Serialize MediaUnit bi_connector registry state as JSON snapshot."""
        lsn_bico_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_bico_stage,
                "read_minutes": r.read_minutes_bico,
                "score": r.compute_media_unit_score_bico(),
            }
            for r in self._lsn_bico_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "bi_connector", "entity": "MediaUnit", "rows": lsn_bico_media__rows}, indent=2)

@dataclass
class LessonsBiConnectorReadingEstimateRecord:
    """Business Intelligence Data Connector record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_bico_stage: str = "REVIEWED"
    scroll_depth_bico: float = 15.2
    lsn_bico_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "bico", "reading_estimate"])
    lsn_bico_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_bico(self, weight: float = 1.3) -> float:
        """Evaluate bico weighted scroll_depth score for ReadingEstimate."""
        lsn_bico_readin_raw = (self.scroll_depth_bico * weight) + 0.2
        lsn_bico_readin_clamped = max(15.0, min(132.0, lsn_bico_readin_raw))
        return round(lsn_bico_readin_clamped, 4)

    def validate_reading_estimate_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate bi_connector invariants and scroll_depth bounds [15.0, 132.0]."""
        lsn_bico_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_bico_readin_issues.append("LSN-bico-02: missing reading_estimate_id")
        if self.scroll_depth_bico < 15.0 or self.scroll_depth_bico > 132.0:
            lsn_bico_readin_issues.append(f"LSN-bico-02: scroll_depth={self.scroll_depth_bico} outside [15.0, 132.0]")
        if self.lessons_bico_stage not in LSN_BI_CONNECTOR_STATES:
            lsn_bico_readin_issues.append(f"LSN-bico-02: invalid stage {self.lessons_bico_stage}")
        return len(lsn_bico_readin_issues) == 0, lsn_bico_readin_issues


class LessonsBiConnectorReadingEstimateProcessor:
    """Business Intelligence Data Connector processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 132
    LSN_READING_ESTIMATE_FACTOR = 1.3

    def __init__(self):
        self._lsn_bico_readin_registry: Dict[str, LessonsBiConnectorReadingEstimateRecord] = {}
        self._lsn_bico_readin_audit: List[str] = []

    def upsert_reading_estimate_bico(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsBiConnectorReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in bi_connector."""
        lsn_bico_readin_rec = LessonsBiConnectorReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_bico_stage=stage,
            scroll_depth_bico=float(value),
        )
        self._lsn_bico_readin_registry[rec_id] = lsn_bico_readin_rec
        self._lsn_bico_readin_audit.append(f"LSN:bico:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_bico_readin_rec

    def entropy_reading_estimate_buckets(self, lsn_bico_readin_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReadingEstimate."""
        if not lsn_bico_readin_points:
            return {"entity": "ReadingEstimate", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        lsn_bico_readin_lo, lsn_bico_readin_hi = min(lsn_bico_readin_points), max(lsn_bico_readin_points)
        lsn_bico_readin_span = (lsn_bico_readin_hi - lsn_bico_readin_lo) or 1.0
        lsn_bico_readin_hist = [0] * bins
        for lsn_bico_readin_p in lsn_bico_readin_points:
            lsn_bico_readin_bi = min(bins - 1, int(((lsn_bico_readin_p - lsn_bico_readin_lo) / lsn_bico_readin_span) * bins))
            lsn_bico_readin_hist[lsn_bico_readin_bi] += 1
        lsn_bico_readin_tot = float(len(lsn_bico_readin_points))
        lsn_bico_readin_ent = -sum((c / lsn_bico_readin_tot) * math.log2(c / lsn_bico_readin_tot) for c in lsn_bico_readin_hist if c > 0)
        return {
            "entity": "ReadingEstimate",
            "bins": lsn_bico_readin_hist,
            "entropy": round(lsn_bico_readin_ent, 4),
        }

    def filter_reading_estimate_above_bico(self, min_scroll_depth: float = 18.5) -> List[LessonsBiConnectorReadingEstimateRecord]:
        """Return ReadingEstimate records in bi_connector where scroll_depth_bico >= threshold."""
        return [r for r in self._lsn_bico_readin_registry.values() if r.scroll_depth_bico >= min_scroll_depth]

    def export_reading_estimate_snapshot_bico(self) -> str:
        """Serialize ReadingEstimate bi_connector registry state as JSON snapshot."""
        lsn_bico_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_bico_stage,
                "scroll_depth": r.scroll_depth_bico,
                "score": r.compute_reading_estimate_score_bico(),
            }
            for r in self._lsn_bico_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "bi_connector", "entity": "ReadingEstimate", "rows": lsn_bico_readin_rows}, indent=2)

@dataclass
class LessonsBiConnectorLabCheckpointRecord:
    """Business Intelligence Data Connector record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_bico_stage: str = "PUBLISHED"
    checkpoint_pct_bico: float = 3.6
    lsn_bico_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "bico", "lab_checkpoint"])
    lsn_bico_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_bico(self, weight: float = 1.47) -> float:
        """Evaluate bico weighted checkpoint_pct score for LabCheckpoint."""
        lsn_bico_lab_ch_raw = (self.checkpoint_pct_bico * weight) + 2.6
        lsn_bico_lab_ch_clamped = max(1.0, min(161.0, lsn_bico_lab_ch_raw))
        return round(lsn_bico_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint bi_connector invariants and checkpoint_pct bounds [1.0, 161.0]."""
        lsn_bico_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_bico_lab_ch_issues.append("LSN-bico-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_bico < 1.0 or self.checkpoint_pct_bico > 161.0:
            lsn_bico_lab_ch_issues.append(f"LSN-bico-03: checkpoint_pct={self.checkpoint_pct_bico} outside [1.0, 161.0]")
        if self.lessons_bico_stage not in LSN_BI_CONNECTOR_STATES:
            lsn_bico_lab_ch_issues.append(f"LSN-bico-03: invalid stage {self.lessons_bico_stage}")
        return len(lsn_bico_lab_ch_issues) == 0, lsn_bico_lab_ch_issues


class LessonsBiConnectorLabCheckpointProcessor:
    """Business Intelligence Data Connector processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 161
    LSN_LAB_CHECKPOINT_FACTOR = 1.47

    def __init__(self):
        self._lsn_bico_lab_ch_registry: Dict[str, LessonsBiConnectorLabCheckpointRecord] = {}
        self._lsn_bico_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_bico(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsBiConnectorLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in bi_connector."""
        lsn_bico_lab_ch_rec = LessonsBiConnectorLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_bico_stage=stage,
            checkpoint_pct_bico=float(value),
        )
        self._lsn_bico_lab_ch_registry[rec_id] = lsn_bico_lab_ch_rec
        self._lsn_bico_lab_ch_audit.append(f"LSN:bico:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_bico_lab_ch_rec

    def evaluate_lab_checkpoint_cohort(self, lsn_bico_lab_ch_samples: List[float]) -> Dict[str, Any]:
        """Compute LabCheckpoint cohort dispersion and z-score outlier count."""
        if not lsn_bico_lab_ch_samples:
            return {"entity": "LabCheckpoint", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_bico_lab_ch_scaled = [round((v * self.LSN_LAB_CHECKPOINT_FACTOR) + 2.6, 4) for v in lsn_bico_lab_ch_samples]
        lsn_bico_lab_ch_n = len(lsn_bico_lab_ch_scaled)
        lsn_bico_lab_ch_mean = sum(lsn_bico_lab_ch_scaled) / float(lsn_bico_lab_ch_n)
        lsn_bico_lab_ch_var = sum((x - lsn_bico_lab_ch_mean) ** 2 for x in lsn_bico_lab_ch_scaled) / float(lsn_bico_lab_ch_n)
        lsn_bico_lab_ch_std = math.sqrt(lsn_bico_lab_ch_var) or 1e-6
        lsn_bico_lab_ch_outliers = sum(1 for x in lsn_bico_lab_ch_scaled if abs(x - lsn_bico_lab_ch_mean) > 2.0 * lsn_bico_lab_ch_std)
        return {
            "entity": "LabCheckpoint",
            "metric": "checkpoint_pct",
            "count": lsn_bico_lab_ch_n,
            "mean": round(lsn_bico_lab_ch_mean, 4),
            "std_dev": round(lsn_bico_lab_ch_std, 4),
            "outliers": lsn_bico_lab_ch_outliers,
        }

    def filter_lab_checkpoint_above_bico(self, min_checkpoint_pct: float = 8.0) -> List[LessonsBiConnectorLabCheckpointRecord]:
        """Return LabCheckpoint records in bi_connector where checkpoint_pct_bico >= threshold."""
        return [r for r in self._lsn_bico_lab_ch_registry.values() if r.checkpoint_pct_bico >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_bico(self) -> str:
        """Serialize LabCheckpoint bi_connector registry state as JSON snapshot."""
        lsn_bico_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_bico_stage,
                "checkpoint_pct": r.checkpoint_pct_bico,
                "score": r.compute_lab_checkpoint_score_bico(),
            }
            for r in self._lsn_bico_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "bi_connector", "entity": "LabCheckpoint", "rows": lsn_bico_lab_ch_rows}, indent=2)

@dataclass
class LessonsBiConnectorCaptionTrackRecord:
    """Business Intelligence Data Connector record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_bico_stage: str = "COMPLETED"
    media_bitrate_bico: float = 12.3
    lsn_bico_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "bico", "caption_track"])
    lsn_bico_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_bico(self, weight: float = 1.64) -> float:
        """Evaluate bico weighted media_bitrate score for CaptionTrack."""
        lsn_bico_captio_raw = (self.media_bitrate_bico * weight) + 0.3
        lsn_bico_captio_clamped = max(12.0, min(190.0, lsn_bico_captio_raw))
        return round(lsn_bico_captio_clamped, 4)

    def validate_caption_track_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack bi_connector invariants and media_bitrate bounds [12.0, 190.0]."""
        lsn_bico_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_bico_captio_issues.append("LSN-bico-04: missing caption_track_id")
        if self.media_bitrate_bico < 12.0 or self.media_bitrate_bico > 190.0:
            lsn_bico_captio_issues.append(f"LSN-bico-04: media_bitrate={self.media_bitrate_bico} outside [12.0, 190.0]")
        if self.lessons_bico_stage not in LSN_BI_CONNECTOR_STATES:
            lsn_bico_captio_issues.append(f"LSN-bico-04: invalid stage {self.lessons_bico_stage}")
        return len(lsn_bico_captio_issues) == 0, lsn_bico_captio_issues


class LessonsBiConnectorCaptionTrackProcessor:
    """Business Intelligence Data Connector processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 190
    LSN_CAPTION_TRACK_FACTOR = 1.64

    def __init__(self):
        self._lsn_bico_captio_registry: Dict[str, LessonsBiConnectorCaptionTrackRecord] = {}
        self._lsn_bico_captio_audit: List[str] = []

    def upsert_caption_track_bico(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsBiConnectorCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in bi_connector."""
        lsn_bico_captio_rec = LessonsBiConnectorCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_bico_stage=stage,
            media_bitrate_bico=float(value),
        )
        self._lsn_bico_captio_registry[rec_id] = lsn_bico_captio_rec
        self._lsn_bico_captio_audit.append(f"LSN:bico:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_bico_captio_rec

    def smooth_caption_track_series(self, lsn_bico_captio_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over CaptionTrack media_bitrate time series."""
        if not lsn_bico_captio_series:
            return {"entity": "CaptionTrack", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        lsn_bico_captio_ema = lsn_bico_captio_series[0] * self.LSN_CAPTION_TRACK_FACTOR
        lsn_bico_captio_prev = lsn_bico_captio_ema
        for lsn_bico_captio_pt in lsn_bico_captio_series[1:]:
            lsn_bico_captio_prev = lsn_bico_captio_ema
            lsn_bico_captio_adj = (lsn_bico_captio_pt * self.LSN_CAPTION_TRACK_FACTOR) + 0.3
            lsn_bico_captio_ema = (alpha * lsn_bico_captio_adj) + ((1.0 - alpha) * lsn_bico_captio_ema)
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "ema": round(lsn_bico_captio_ema, 4),
            "slope": round(lsn_bico_captio_ema - lsn_bico_captio_prev, 4),
        }

    def filter_caption_track_above_bico(self, min_media_bitrate: float = 22.5) -> List[LessonsBiConnectorCaptionTrackRecord]:
        """Return CaptionTrack records in bi_connector where media_bitrate_bico >= threshold."""
        return [r for r in self._lsn_bico_captio_registry.values() if r.media_bitrate_bico >= min_media_bitrate]

    def export_caption_track_snapshot_bico(self) -> str:
        """Serialize CaptionTrack bi_connector registry state as JSON snapshot."""
        lsn_bico_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_bico_stage,
                "media_bitrate": r.media_bitrate_bico,
                "score": r.compute_caption_track_score_bico(),
            }
            for r in self._lsn_bico_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "bi_connector", "entity": "CaptionTrack", "rows": lsn_bico_captio_rows}, indent=2)

@dataclass
class LessonsBiConnectorInteractiveStepRecord:
    """Business Intelligence Data Connector record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_bico_stage: str = "AUTHORED"
    read_minutes_bico: float = 25.7
    lsn_bico_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "bico", "interactive_step"])
    lsn_bico_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_bico(self, weight: float = 1.81) -> float:
        """Evaluate bico weighted read_minutes score for InteractiveStep."""
        lsn_bico_intera_raw = (self.read_minutes_bico * weight) + 2.7
        lsn_bico_intera_clamped = max(23.0, min(69.0, lsn_bico_intera_raw))
        return round(lsn_bico_intera_clamped, 4)

    def validate_interactive_step_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep bi_connector invariants and read_minutes bounds [23.0, 69.0]."""
        lsn_bico_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_bico_intera_issues.append("LSN-bico-05: missing interactive_step_id")
        if self.read_minutes_bico < 23.0 or self.read_minutes_bico > 69.0:
            lsn_bico_intera_issues.append(f"LSN-bico-05: read_minutes={self.read_minutes_bico} outside [23.0, 69.0]")
        if self.lessons_bico_stage not in LSN_BI_CONNECTOR_STATES:
            lsn_bico_intera_issues.append(f"LSN-bico-05: invalid stage {self.lessons_bico_stage}")
        return len(lsn_bico_intera_issues) == 0, lsn_bico_intera_issues


class LessonsBiConnectorInteractiveStepProcessor:
    """Business Intelligence Data Connector processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 69
    LSN_INTERACTIVE_STEP_FACTOR = 1.81

    def __init__(self):
        self._lsn_bico_intera_registry: Dict[str, LessonsBiConnectorInteractiveStepRecord] = {}
        self._lsn_bico_intera_audit: List[str] = []

    def upsert_interactive_step_bico(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsBiConnectorInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in bi_connector."""
        lsn_bico_intera_rec = LessonsBiConnectorInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_bico_stage=stage,
            read_minutes_bico=float(value),
        )
        self._lsn_bico_intera_registry[rec_id] = lsn_bico_intera_rec
        self._lsn_bico_intera_audit.append(f"LSN:bico:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_bico_intera_rec

    def quantiles_interactive_step_band(self, lsn_bico_intera_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InteractiveStep read_minutes."""
        if not lsn_bico_intera_values:
            return {"entity": "InteractiveStep", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_bico_intera_sorted = sorted(round(v * self.LSN_INTERACTIVE_STEP_FACTOR + 2.7, 4) for v in lsn_bico_intera_values)
        lsn_bico_intera_k = len(lsn_bico_intera_sorted) - 1
        lsn_bico_intera_p25 = lsn_bico_intera_sorted[int(0.25 * lsn_bico_intera_k)]
        lsn_bico_intera_p50 = lsn_bico_intera_sorted[int(0.50 * lsn_bico_intera_k)]
        lsn_bico_intera_p90 = lsn_bico_intera_sorted[int(0.90 * lsn_bico_intera_k)]
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "p25": lsn_bico_intera_p25,
            "p50": lsn_bico_intera_p50,
            "p90": lsn_bico_intera_p90,
        }

    def filter_interactive_step_above_bico(self, min_read_minutes: float = 37.0) -> List[LessonsBiConnectorInteractiveStepRecord]:
        """Return InteractiveStep records in bi_connector where read_minutes_bico >= threshold."""
        return [r for r in self._lsn_bico_intera_registry.values() if r.read_minutes_bico >= min_read_minutes]

    def export_interactive_step_snapshot_bico(self) -> str:
        """Serialize InteractiveStep bi_connector registry state as JSON snapshot."""
        lsn_bico_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_bico_stage,
                "read_minutes": r.read_minutes_bico,
                "score": r.compute_interactive_step_score_bico(),
            }
            for r in self._lsn_bico_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "bi_connector", "entity": "InteractiveStep", "rows": lsn_bico_intera_rows}, indent=2)

@dataclass
class LessonsBiConnectorBookmarkPinRecord:
    """Business Intelligence Data Connector record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_bico_stage: str = "REVIEWED"
    scroll_depth_bico: float = 9.4
    lsn_bico_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "bico", "bookmark_pin"])
    lsn_bico_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_bico(self, weight: float = 1.13) -> float:
        """Evaluate bico weighted scroll_depth score for BookmarkPin."""
        lsn_bico_bookma_raw = (self.scroll_depth_bico * weight) + 0.4
        lsn_bico_bookma_clamped = max(9.0, min(98.0, lsn_bico_bookma_raw))
        return round(lsn_bico_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin bi_connector invariants and scroll_depth bounds [9.0, 98.0]."""
        lsn_bico_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_bico_bookma_issues.append("LSN-bico-06: missing bookmark_pin_id")
        if self.scroll_depth_bico < 9.0 or self.scroll_depth_bico > 98.0:
            lsn_bico_bookma_issues.append(f"LSN-bico-06: scroll_depth={self.scroll_depth_bico} outside [9.0, 98.0]")
        if self.lessons_bico_stage not in LSN_BI_CONNECTOR_STATES:
            lsn_bico_bookma_issues.append(f"LSN-bico-06: invalid stage {self.lessons_bico_stage}")
        return len(lsn_bico_bookma_issues) == 0, lsn_bico_bookma_issues


class LessonsBiConnectorBookmarkPinProcessor:
    """Business Intelligence Data Connector processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 98
    LSN_BOOKMARK_PIN_FACTOR = 1.13

    def __init__(self):
        self._lsn_bico_bookma_registry: Dict[str, LessonsBiConnectorBookmarkPinRecord] = {}
        self._lsn_bico_bookma_audit: List[str] = []

    def upsert_bookmark_pin_bico(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsBiConnectorBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in bi_connector."""
        lsn_bico_bookma_rec = LessonsBiConnectorBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_bico_stage=stage,
            scroll_depth_bico=float(value),
        )
        self._lsn_bico_bookma_registry[rec_id] = lsn_bico_bookma_rec
        self._lsn_bico_bookma_audit.append(f"LSN:bico:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_bico_bookma_rec

    def audit_bookmark_pin_drift(self, lsn_bico_bookma_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BookmarkPin threshold drift and integrity digest."""
        lsn_bico_bookma_breaches = [x for x in lsn_bico_bookma_obs if x < 9.0 or x > 98.0]
        lsn_bico_bookma_digest_src = f"LSN:bico:BookmarkPin:{len(lsn_bico_bookma_obs)}:{len(lsn_bico_bookma_breaches)}"
        lsn_bico_bookma_digest = hashlib.sha256(lsn_bico_bookma_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_bico_bookma_ratio = round(len(lsn_bico_bookma_breaches) / float(len(lsn_bico_bookma_obs)), 4) if lsn_bico_bookma_obs else 0.0
        return {
            "entity": "BookmarkPin",
            "total": len(lsn_bico_bookma_obs),
            "breaches": len(lsn_bico_bookma_breaches),
            "breach_ratio": lsn_bico_bookma_ratio,
            "digest": lsn_bico_bookma_digest,
        }

    def filter_bookmark_pin_above_bico(self, min_scroll_depth: float = 26.5) -> List[LessonsBiConnectorBookmarkPinRecord]:
        """Return BookmarkPin records in bi_connector where scroll_depth_bico >= threshold."""
        return [r for r in self._lsn_bico_bookma_registry.values() if r.scroll_depth_bico >= min_scroll_depth]

    def export_bookmark_pin_snapshot_bico(self) -> str:
        """Serialize BookmarkPin bi_connector registry state as JSON snapshot."""
        lsn_bico_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_bico_stage,
                "scroll_depth": r.scroll_depth_bico,
                "score": r.compute_bookmark_pin_score_bico(),
            }
            for r in self._lsn_bico_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "bi_connector", "entity": "BookmarkPin", "rows": lsn_bico_bookma_rows}, indent=2)
