"""Enterprise LMS Lessons: Full-Text Search Indexer.

Domain Code: LSN | Module: lessons.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_SEARCH_INDEXER_VERSION = "2.6.2"
LSN_SEARCH_INDEXER_SEED = 332
LSN_SEARCH_INDEXER_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_SEARCH_INDEXER_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsSearchIndexerDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.57
    scroll_depth: float = 1.1
    checkpoint_pct: float = 72.0
    media_bitrate: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_search_indexer_332"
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

class LessonsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Lessons (LSN)."""

    def __init__(self):
        self._lessons_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_lsn(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_media_unit(self, doc_id: str, text: str) -> int:
        """Index MediaUnit document text into inverted postings."""
        tokens = self._tokenize_lsn(text)
        self._lessons_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_reading_estimate(self, query: str, limit: int = 12) -> List[Tuple[str, float]]:
        """Rank matching ReadingEstimate documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_lsn(query)
        n_docs = len(self._lessons_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class LessonsSearchIndexerMediaUnitRecord:
    """Full-Text Search Indexer record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_sein_stage: str = "AUTHORED"
    read_minutes_sein: float = 8.9
    lsn_sein_media__tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "media_unit"])
    lsn_sein_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_sein(self, weight: float = 1.77) -> float:
        """Evaluate sein weighted read_minutes score for MediaUnit."""
        lsn_sein_media__raw = (self.read_minutes_sein * weight) + 0.9
        lsn_sein_media__clamped = max(8.0, min(82.0, lsn_sein_media__raw))
        return round(lsn_sein_media__clamped, 4)

    def validate_media_unit_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit search_indexer invariants and read_minutes bounds [8.0, 82.0]."""
        lsn_sein_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_sein_media__issues.append("LSN-sein-01: missing media_unit_id")
        if self.read_minutes_sein < 8.0 or self.read_minutes_sein > 82.0:
            lsn_sein_media__issues.append(f"LSN-sein-01: read_minutes={self.read_minutes_sein} outside [8.0, 82.0]")
        if self.lessons_sein_stage not in LSN_SEARCH_INDEXER_STATES:
            lsn_sein_media__issues.append(f"LSN-sein-01: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_media__issues) == 0, lsn_sein_media__issues


class LessonsSearchIndexerMediaUnitProcessor:
    """Full-Text Search Indexer processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 82
    LSN_MEDIA_UNIT_FACTOR = 1.77

    def __init__(self):
        self._lsn_sein_media__registry: Dict[str, LessonsSearchIndexerMediaUnitRecord] = {}
        self._lsn_sein_media__audit: List[str] = []

    def upsert_media_unit_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsSearchIndexerMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in search_indexer."""
        lsn_sein_media__rec = LessonsSearchIndexerMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_sein_stage=stage,
            read_minutes_sein=float(value),
        )
        self._lsn_sein_media__registry[rec_id] = lsn_sein_media__rec
        self._lsn_sein_media__audit.append(f"LSN:sein:MediaUnit:{rec_id}={value:.2f}")
        return lsn_sein_media__rec

    def evaluate_media_unit_cohort(self, lsn_sein_media__samples: List[float]) -> Dict[str, Any]:
        """Compute MediaUnit cohort dispersion and z-score outlier count."""
        if not lsn_sein_media__samples:
            return {"entity": "MediaUnit", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_sein_media__scaled = [round((v * self.LSN_MEDIA_UNIT_FACTOR) + 0.9, 4) for v in lsn_sein_media__samples]
        lsn_sein_media__n = len(lsn_sein_media__scaled)
        lsn_sein_media__mean = sum(lsn_sein_media__scaled) / float(lsn_sein_media__n)
        lsn_sein_media__var = sum((x - lsn_sein_media__mean) ** 2 for x in lsn_sein_media__scaled) / float(lsn_sein_media__n)
        lsn_sein_media__std = math.sqrt(lsn_sein_media__var) or 1e-6
        lsn_sein_media__outliers = sum(1 for x in lsn_sein_media__scaled if abs(x - lsn_sein_media__mean) > 2.0 * lsn_sein_media__std)
        return {
            "entity": "MediaUnit",
            "metric": "read_minutes",
            "count": lsn_sein_media__n,
            "mean": round(lsn_sein_media__mean, 4),
            "std_dev": round(lsn_sein_media__std, 4),
            "outliers": lsn_sein_media__outliers,
        }

    def filter_media_unit_above_sein(self, min_read_minutes: float = 8.0) -> List[LessonsSearchIndexerMediaUnitRecord]:
        """Return MediaUnit records in search_indexer where read_minutes_sein >= threshold."""
        return [r for r in self._lsn_sein_media__registry.values() if r.read_minutes_sein >= min_read_minutes]

    def export_media_unit_snapshot_sein(self) -> str:
        """Serialize MediaUnit search_indexer registry state as JSON snapshot."""
        lsn_sein_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_sein_stage,
                "read_minutes": r.read_minutes_sein,
                "score": r.compute_media_unit_score_sein(),
            }
            for r in self._lsn_sein_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "search_indexer", "entity": "MediaUnit", "rows": lsn_sein_media__rows}, indent=2)

@dataclass
class LessonsSearchIndexerReadingEstimateRecord:
    """Full-Text Search Indexer record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_sein_stage: str = "REVIEWED"
    scroll_depth_sein: float = 20.2
    lsn_sein_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "reading_estimate"])
    lsn_sein_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_sein(self, weight: float = 1.09) -> float:
        """Evaluate sein weighted scroll_depth score for ReadingEstimate."""
        lsn_sein_readin_raw = (self.scroll_depth_sein * weight) + 1.2
        lsn_sein_readin_clamped = max(19.0, min(111.0, lsn_sein_readin_raw))
        return round(lsn_sein_readin_clamped, 4)

    def validate_reading_estimate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate search_indexer invariants and scroll_depth bounds [19.0, 111.0]."""
        lsn_sein_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_sein_readin_issues.append("LSN-sein-02: missing reading_estimate_id")
        if self.scroll_depth_sein < 19.0 or self.scroll_depth_sein > 111.0:
            lsn_sein_readin_issues.append(f"LSN-sein-02: scroll_depth={self.scroll_depth_sein} outside [19.0, 111.0]")
        if self.lessons_sein_stage not in LSN_SEARCH_INDEXER_STATES:
            lsn_sein_readin_issues.append(f"LSN-sein-02: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_readin_issues) == 0, lsn_sein_readin_issues


class LessonsSearchIndexerReadingEstimateProcessor:
    """Full-Text Search Indexer processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 111
    LSN_READING_ESTIMATE_FACTOR = 1.09

    def __init__(self):
        self._lsn_sein_readin_registry: Dict[str, LessonsSearchIndexerReadingEstimateRecord] = {}
        self._lsn_sein_readin_audit: List[str] = []

    def upsert_reading_estimate_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsSearchIndexerReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in search_indexer."""
        lsn_sein_readin_rec = LessonsSearchIndexerReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_sein_stage=stage,
            scroll_depth_sein=float(value),
        )
        self._lsn_sein_readin_registry[rec_id] = lsn_sein_readin_rec
        self._lsn_sein_readin_audit.append(f"LSN:sein:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_sein_readin_rec

    def smooth_reading_estimate_series(self, lsn_sein_readin_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over ReadingEstimate scroll_depth time series."""
        if not lsn_sein_readin_series:
            return {"entity": "ReadingEstimate", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        lsn_sein_readin_ema = lsn_sein_readin_series[0] * self.LSN_READING_ESTIMATE_FACTOR
        lsn_sein_readin_prev = lsn_sein_readin_ema
        for lsn_sein_readin_pt in lsn_sein_readin_series[1:]:
            lsn_sein_readin_prev = lsn_sein_readin_ema
            lsn_sein_readin_adj = (lsn_sein_readin_pt * self.LSN_READING_ESTIMATE_FACTOR) + 1.2
            lsn_sein_readin_ema = (alpha * lsn_sein_readin_adj) + ((1.0 - alpha) * lsn_sein_readin_ema)
        return {
            "entity": "ReadingEstimate",
            "metric": "scroll_depth",
            "ema": round(lsn_sein_readin_ema, 4),
            "slope": round(lsn_sein_readin_ema - lsn_sein_readin_prev, 4),
        }

    def filter_reading_estimate_above_sein(self, min_scroll_depth: float = 22.5) -> List[LessonsSearchIndexerReadingEstimateRecord]:
        """Return ReadingEstimate records in search_indexer where scroll_depth_sein >= threshold."""
        return [r for r in self._lsn_sein_readin_registry.values() if r.scroll_depth_sein >= min_scroll_depth]

    def export_reading_estimate_snapshot_sein(self) -> str:
        """Serialize ReadingEstimate search_indexer registry state as JSON snapshot."""
        lsn_sein_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_sein_stage,
                "scroll_depth": r.scroll_depth_sein,
                "score": r.compute_reading_estimate_score_sein(),
            }
            for r in self._lsn_sein_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "search_indexer", "entity": "ReadingEstimate", "rows": lsn_sein_readin_rows}, indent=2)

@dataclass
class LessonsSearchIndexerLabCheckpointRecord:
    """Full-Text Search Indexer record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_sein_stage: str = "PUBLISHED"
    checkpoint_pct_sein: float = 6.5
    lsn_sein_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "lab_checkpoint"])
    lsn_sein_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_sein(self, weight: float = 1.26) -> float:
        """Evaluate sein weighted checkpoint_pct score for LabCheckpoint."""
        lsn_sein_lab_ch_raw = (self.checkpoint_pct_sein * weight) + 1.5
        lsn_sein_lab_ch_clamped = max(5.0, min(140.0, lsn_sein_lab_ch_raw))
        return round(lsn_sein_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint search_indexer invariants and checkpoint_pct bounds [5.0, 140.0]."""
        lsn_sein_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_sein_lab_ch_issues.append("LSN-sein-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_sein < 5.0 or self.checkpoint_pct_sein > 140.0:
            lsn_sein_lab_ch_issues.append(f"LSN-sein-03: checkpoint_pct={self.checkpoint_pct_sein} outside [5.0, 140.0]")
        if self.lessons_sein_stage not in LSN_SEARCH_INDEXER_STATES:
            lsn_sein_lab_ch_issues.append(f"LSN-sein-03: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_lab_ch_issues) == 0, lsn_sein_lab_ch_issues


class LessonsSearchIndexerLabCheckpointProcessor:
    """Full-Text Search Indexer processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 140
    LSN_LAB_CHECKPOINT_FACTOR = 1.26

    def __init__(self):
        self._lsn_sein_lab_ch_registry: Dict[str, LessonsSearchIndexerLabCheckpointRecord] = {}
        self._lsn_sein_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsSearchIndexerLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in search_indexer."""
        lsn_sein_lab_ch_rec = LessonsSearchIndexerLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_sein_stage=stage,
            checkpoint_pct_sein=float(value),
        )
        self._lsn_sein_lab_ch_registry[rec_id] = lsn_sein_lab_ch_rec
        self._lsn_sein_lab_ch_audit.append(f"LSN:sein:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_sein_lab_ch_rec

    def quantiles_lab_checkpoint_band(self, lsn_sein_lab_ch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LabCheckpoint checkpoint_pct."""
        if not lsn_sein_lab_ch_values:
            return {"entity": "LabCheckpoint", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_sein_lab_ch_sorted = sorted(round(v * self.LSN_LAB_CHECKPOINT_FACTOR + 1.5, 4) for v in lsn_sein_lab_ch_values)
        lsn_sein_lab_ch_k = len(lsn_sein_lab_ch_sorted) - 1
        lsn_sein_lab_ch_p25 = lsn_sein_lab_ch_sorted[int(0.25 * lsn_sein_lab_ch_k)]
        lsn_sein_lab_ch_p50 = lsn_sein_lab_ch_sorted[int(0.50 * lsn_sein_lab_ch_k)]
        lsn_sein_lab_ch_p90 = lsn_sein_lab_ch_sorted[int(0.90 * lsn_sein_lab_ch_k)]
        return {
            "entity": "LabCheckpoint",
            "metric": "checkpoint_pct",
            "p25": lsn_sein_lab_ch_p25,
            "p50": lsn_sein_lab_ch_p50,
            "p90": lsn_sein_lab_ch_p90,
        }

    def filter_lab_checkpoint_above_sein(self, min_checkpoint_pct: float = 12.0) -> List[LessonsSearchIndexerLabCheckpointRecord]:
        """Return LabCheckpoint records in search_indexer where checkpoint_pct_sein >= threshold."""
        return [r for r in self._lsn_sein_lab_ch_registry.values() if r.checkpoint_pct_sein >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_sein(self) -> str:
        """Serialize LabCheckpoint search_indexer registry state as JSON snapshot."""
        lsn_sein_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_sein_stage,
                "checkpoint_pct": r.checkpoint_pct_sein,
                "score": r.compute_lab_checkpoint_score_sein(),
            }
            for r in self._lsn_sein_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "search_indexer", "entity": "LabCheckpoint", "rows": lsn_sein_lab_ch_rows}, indent=2)

@dataclass
class LessonsSearchIndexerCaptionTrackRecord:
    """Full-Text Search Indexer record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_sein_stage: str = "COMPLETED"
    media_bitrate_sein: float = 17.8
    lsn_sein_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "caption_track"])
    lsn_sein_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_sein(self, weight: float = 1.43) -> float:
        """Evaluate sein weighted media_bitrate score for CaptionTrack."""
        lsn_sein_captio_raw = (self.media_bitrate_sein * weight) + 1.8
        lsn_sein_captio_clamped = max(16.0, min(169.0, lsn_sein_captio_raw))
        return round(lsn_sein_captio_clamped, 4)

    def validate_caption_track_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack search_indexer invariants and media_bitrate bounds [16.0, 169.0]."""
        lsn_sein_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_sein_captio_issues.append("LSN-sein-04: missing caption_track_id")
        if self.media_bitrate_sein < 16.0 or self.media_bitrate_sein > 169.0:
            lsn_sein_captio_issues.append(f"LSN-sein-04: media_bitrate={self.media_bitrate_sein} outside [16.0, 169.0]")
        if self.lessons_sein_stage not in LSN_SEARCH_INDEXER_STATES:
            lsn_sein_captio_issues.append(f"LSN-sein-04: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_captio_issues) == 0, lsn_sein_captio_issues


class LessonsSearchIndexerCaptionTrackProcessor:
    """Full-Text Search Indexer processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 169
    LSN_CAPTION_TRACK_FACTOR = 1.43

    def __init__(self):
        self._lsn_sein_captio_registry: Dict[str, LessonsSearchIndexerCaptionTrackRecord] = {}
        self._lsn_sein_captio_audit: List[str] = []

    def upsert_caption_track_sein(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsSearchIndexerCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in search_indexer."""
        lsn_sein_captio_rec = LessonsSearchIndexerCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_sein_stage=stage,
            media_bitrate_sein=float(value),
        )
        self._lsn_sein_captio_registry[rec_id] = lsn_sein_captio_rec
        self._lsn_sein_captio_audit.append(f"LSN:sein:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_sein_captio_rec

    def audit_caption_track_drift(self, lsn_sein_captio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CaptionTrack threshold drift and integrity digest."""
        lsn_sein_captio_breaches = [x for x in lsn_sein_captio_obs if x < 16.0 or x > 169.0]
        lsn_sein_captio_digest_src = f"LSN:sein:CaptionTrack:{len(lsn_sein_captio_obs)}:{len(lsn_sein_captio_breaches)}"
        lsn_sein_captio_digest = hashlib.sha256(lsn_sein_captio_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_sein_captio_ratio = round(len(lsn_sein_captio_breaches) / float(len(lsn_sein_captio_obs)), 4) if lsn_sein_captio_obs else 0.0
        return {
            "entity": "CaptionTrack",
            "total": len(lsn_sein_captio_obs),
            "breaches": len(lsn_sein_captio_breaches),
            "breach_ratio": lsn_sein_captio_ratio,
            "digest": lsn_sein_captio_digest,
        }

    def filter_caption_track_above_sein(self, min_media_bitrate: float = 26.5) -> List[LessonsSearchIndexerCaptionTrackRecord]:
        """Return CaptionTrack records in search_indexer where media_bitrate_sein >= threshold."""
        return [r for r in self._lsn_sein_captio_registry.values() if r.media_bitrate_sein >= min_media_bitrate]

    def export_caption_track_snapshot_sein(self) -> str:
        """Serialize CaptionTrack search_indexer registry state as JSON snapshot."""
        lsn_sein_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_sein_stage,
                "media_bitrate": r.media_bitrate_sein,
                "score": r.compute_caption_track_score_sein(),
            }
            for r in self._lsn_sein_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "search_indexer", "entity": "CaptionTrack", "rows": lsn_sein_captio_rows}, indent=2)

@dataclass
class LessonsSearchIndexerInteractiveStepRecord:
    """Full-Text Search Indexer record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_sein_stage: str = "AUTHORED"
    read_minutes_sein: float = 4.1
    lsn_sein_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "interactive_step"])
    lsn_sein_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_sein(self, weight: float = 1.6) -> float:
        """Evaluate sein weighted read_minutes score for InteractiveStep."""
        lsn_sein_intera_raw = (self.read_minutes_sein * weight) + 2.1
        lsn_sein_intera_clamped = max(2.0, min(198.0, lsn_sein_intera_raw))
        return round(lsn_sein_intera_clamped, 4)

    def validate_interactive_step_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep search_indexer invariants and read_minutes bounds [2.0, 198.0]."""
        lsn_sein_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_sein_intera_issues.append("LSN-sein-05: missing interactive_step_id")
        if self.read_minutes_sein < 2.0 or self.read_minutes_sein > 198.0:
            lsn_sein_intera_issues.append(f"LSN-sein-05: read_minutes={self.read_minutes_sein} outside [2.0, 198.0]")
        if self.lessons_sein_stage not in LSN_SEARCH_INDEXER_STATES:
            lsn_sein_intera_issues.append(f"LSN-sein-05: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_intera_issues) == 0, lsn_sein_intera_issues


class LessonsSearchIndexerInteractiveStepProcessor:
    """Full-Text Search Indexer processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 198
    LSN_INTERACTIVE_STEP_FACTOR = 1.6

    def __init__(self):
        self._lsn_sein_intera_registry: Dict[str, LessonsSearchIndexerInteractiveStepRecord] = {}
        self._lsn_sein_intera_audit: List[str] = []

    def upsert_interactive_step_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsSearchIndexerInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in search_indexer."""
        lsn_sein_intera_rec = LessonsSearchIndexerInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_sein_stage=stage,
            read_minutes_sein=float(value),
        )
        self._lsn_sein_intera_registry[rec_id] = lsn_sein_intera_rec
        self._lsn_sein_intera_audit.append(f"LSN:sein:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_sein_intera_rec

    def entropy_interactive_step_buckets(self, lsn_sein_intera_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for InteractiveStep."""
        if not lsn_sein_intera_points:
            return {"entity": "InteractiveStep", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lsn_sein_intera_lo, lsn_sein_intera_hi = min(lsn_sein_intera_points), max(lsn_sein_intera_points)
        lsn_sein_intera_span = (lsn_sein_intera_hi - lsn_sein_intera_lo) or 1.0
        lsn_sein_intera_hist = [0] * bins
        for lsn_sein_intera_p in lsn_sein_intera_points:
            lsn_sein_intera_bi = min(bins - 1, int(((lsn_sein_intera_p - lsn_sein_intera_lo) / lsn_sein_intera_span) * bins))
            lsn_sein_intera_hist[lsn_sein_intera_bi] += 1
        lsn_sein_intera_tot = float(len(lsn_sein_intera_points))
        lsn_sein_intera_ent = -sum((c / lsn_sein_intera_tot) * math.log2(c / lsn_sein_intera_tot) for c in lsn_sein_intera_hist if c > 0)
        return {
            "entity": "InteractiveStep",
            "bins": lsn_sein_intera_hist,
            "entropy": round(lsn_sein_intera_ent, 4),
        }

    def filter_interactive_step_above_sein(self, min_read_minutes: float = 16.0) -> List[LessonsSearchIndexerInteractiveStepRecord]:
        """Return InteractiveStep records in search_indexer where read_minutes_sein >= threshold."""
        return [r for r in self._lsn_sein_intera_registry.values() if r.read_minutes_sein >= min_read_minutes]

    def export_interactive_step_snapshot_sein(self) -> str:
        """Serialize InteractiveStep search_indexer registry state as JSON snapshot."""
        lsn_sein_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_sein_stage,
                "read_minutes": r.read_minutes_sein,
                "score": r.compute_interactive_step_score_sein(),
            }
            for r in self._lsn_sein_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "search_indexer", "entity": "InteractiveStep", "rows": lsn_sein_intera_rows}, indent=2)

@dataclass
class LessonsSearchIndexerBookmarkPinRecord:
    """Full-Text Search Indexer record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_sein_stage: str = "REVIEWED"
    scroll_depth_sein: float = 15.4
    lsn_sein_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "sein", "bookmark_pin"])
    lsn_sein_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_sein(self, weight: float = 1.77) -> float:
        """Evaluate sein weighted scroll_depth score for BookmarkPin."""
        lsn_sein_bookma_raw = (self.scroll_depth_sein * weight) + 2.4
        lsn_sein_bookma_clamped = max(13.0, min(77.0, lsn_sein_bookma_raw))
        return round(lsn_sein_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin search_indexer invariants and scroll_depth bounds [13.0, 77.0]."""
        lsn_sein_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_sein_bookma_issues.append("LSN-sein-06: missing bookmark_pin_id")
        if self.scroll_depth_sein < 13.0 or self.scroll_depth_sein > 77.0:
            lsn_sein_bookma_issues.append(f"LSN-sein-06: scroll_depth={self.scroll_depth_sein} outside [13.0, 77.0]")
        if self.lessons_sein_stage not in LSN_SEARCH_INDEXER_STATES:
            lsn_sein_bookma_issues.append(f"LSN-sein-06: invalid stage {self.lessons_sein_stage}")
        return len(lsn_sein_bookma_issues) == 0, lsn_sein_bookma_issues


class LessonsSearchIndexerBookmarkPinProcessor:
    """Full-Text Search Indexer processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 77
    LSN_BOOKMARK_PIN_FACTOR = 1.77

    def __init__(self):
        self._lsn_sein_bookma_registry: Dict[str, LessonsSearchIndexerBookmarkPinRecord] = {}
        self._lsn_sein_bookma_audit: List[str] = []

    def upsert_bookmark_pin_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsSearchIndexerBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in search_indexer."""
        lsn_sein_bookma_rec = LessonsSearchIndexerBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_sein_stage=stage,
            scroll_depth_sein=float(value),
        )
        self._lsn_sein_bookma_registry[rec_id] = lsn_sein_bookma_rec
        self._lsn_sein_bookma_audit.append(f"LSN:sein:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_sein_bookma_rec

    def evaluate_bookmark_pin_cohort(self, lsn_sein_bookma_samples: List[float]) -> Dict[str, Any]:
        """Compute BookmarkPin cohort dispersion and z-score outlier count."""
        if not lsn_sein_bookma_samples:
            return {"entity": "BookmarkPin", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_sein_bookma_scaled = [round((v * self.LSN_BOOKMARK_PIN_FACTOR) + 2.4, 4) for v in lsn_sein_bookma_samples]
        lsn_sein_bookma_n = len(lsn_sein_bookma_scaled)
        lsn_sein_bookma_mean = sum(lsn_sein_bookma_scaled) / float(lsn_sein_bookma_n)
        lsn_sein_bookma_var = sum((x - lsn_sein_bookma_mean) ** 2 for x in lsn_sein_bookma_scaled) / float(lsn_sein_bookma_n)
        lsn_sein_bookma_std = math.sqrt(lsn_sein_bookma_var) or 1e-6
        lsn_sein_bookma_outliers = sum(1 for x in lsn_sein_bookma_scaled if abs(x - lsn_sein_bookma_mean) > 2.0 * lsn_sein_bookma_std)
        return {
            "entity": "BookmarkPin",
            "metric": "scroll_depth",
            "count": lsn_sein_bookma_n,
            "mean": round(lsn_sein_bookma_mean, 4),
            "std_dev": round(lsn_sein_bookma_std, 4),
            "outliers": lsn_sein_bookma_outliers,
        }

    def filter_bookmark_pin_above_sein(self, min_scroll_depth: float = 30.5) -> List[LessonsSearchIndexerBookmarkPinRecord]:
        """Return BookmarkPin records in search_indexer where scroll_depth_sein >= threshold."""
        return [r for r in self._lsn_sein_bookma_registry.values() if r.scroll_depth_sein >= min_scroll_depth]

    def export_bookmark_pin_snapshot_sein(self) -> str:
        """Serialize BookmarkPin search_indexer registry state as JSON snapshot."""
        lsn_sein_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_sein_stage,
                "scroll_depth": r.scroll_depth_sein,
                "score": r.compute_bookmark_pin_score_sein(),
            }
            for r in self._lsn_sein_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "search_indexer", "entity": "BookmarkPin", "rows": lsn_sein_bookma_rows}, indent=2)
