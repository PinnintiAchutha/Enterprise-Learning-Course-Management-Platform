"""Enterprise LMS Lessons: Cryptographic Audit Recorder.

Domain Code: LSN | Module: lessons.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_AUDIT_RECORDER_VERSION = "2.6.3"
LSN_AUDIT_RECORDER_SEED = 283
LSN_AUDIT_RECORDER_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_AUDIT_RECORDER_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsAuditRecorderDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.58
    scroll_depth: float = 1.65
    checkpoint_pct: float = 23.0
    media_bitrate: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_audit_recorder_283"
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

class LessonsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Lessons (LSN)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"lsn_audit_recorder_283_genesis").hexdigest()
        self._lessons_blocks: List[Dict[str, Any]] = []

    def append_media_unit_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable MediaUnit audit block linked to previous SHA-256 digest."""
        prev = self._lessons_blocks[-1]["block_hash"] if self._lessons_blocks else self._genesis
        seq = len(self._lessons_blocks) + 1
        body = {
            "seq": seq,
            "domain": "lessons",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._lessons_blocks.append(body)
        return body

    def verify_reading_estimate_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full ReadingEstimate ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._lessons_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class LessonsAuditRecorderMediaUnitRecord:
    """Cryptographic Audit Recorder record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_aure_stage: str = "AUTHORED"
    read_minutes_aure: float = 9.3
    lsn_aure_media__tags: List[str] = field(default_factory=lambda: ["LSN", "aure", "media_unit"])
    lsn_aure_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_aure(self, weight: float = 1.28) -> float:
        """Evaluate aure weighted read_minutes score for MediaUnit."""
        lsn_aure_media__raw = (self.read_minutes_aure * weight) + 0.3
        lsn_aure_media__clamped = max(9.0, min(183.0, lsn_aure_media__raw))
        return round(lsn_aure_media__clamped, 4)

    def validate_media_unit_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit audit_recorder invariants and read_minutes bounds [9.0, 183.0]."""
        lsn_aure_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_aure_media__issues.append("LSN-aure-01: missing media_unit_id")
        if self.read_minutes_aure < 9.0 or self.read_minutes_aure > 183.0:
            lsn_aure_media__issues.append(f"LSN-aure-01: read_minutes={self.read_minutes_aure} outside [9.0, 183.0]")
        if self.lessons_aure_stage not in LSN_AUDIT_RECORDER_STATES:
            lsn_aure_media__issues.append(f"LSN-aure-01: invalid stage {self.lessons_aure_stage}")
        return len(lsn_aure_media__issues) == 0, lsn_aure_media__issues


class LessonsAuditRecorderMediaUnitProcessor:
    """Cryptographic Audit Recorder processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 183
    LSN_MEDIA_UNIT_FACTOR = 1.28

    def __init__(self):
        self._lsn_aure_media__registry: Dict[str, LessonsAuditRecorderMediaUnitRecord] = {}
        self._lsn_aure_media__audit: List[str] = []

    def upsert_media_unit_aure(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsAuditRecorderMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in audit_recorder."""
        lsn_aure_media__rec = LessonsAuditRecorderMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_aure_stage=stage,
            read_minutes_aure=float(value),
        )
        self._lsn_aure_media__registry[rec_id] = lsn_aure_media__rec
        self._lsn_aure_media__audit.append(f"LSN:aure:MediaUnit:{rec_id}={value:.2f}")
        return lsn_aure_media__rec

    def audit_media_unit_drift(self, lsn_aure_media__obs: List[float]) -> Dict[str, Any]:
        """Evaluate MediaUnit threshold drift and integrity digest."""
        lsn_aure_media__breaches = [x for x in lsn_aure_media__obs if x < 9.0 or x > 183.0]
        lsn_aure_media__digest_src = f"LSN:aure:MediaUnit:{len(lsn_aure_media__obs)}:{len(lsn_aure_media__breaches)}"
        lsn_aure_media__digest = hashlib.sha256(lsn_aure_media__digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_aure_media__ratio = round(len(lsn_aure_media__breaches) / float(len(lsn_aure_media__obs)), 4) if lsn_aure_media__obs else 0.0
        return {
            "entity": "MediaUnit",
            "total": len(lsn_aure_media__obs),
            "breaches": len(lsn_aure_media__breaches),
            "breach_ratio": lsn_aure_media__ratio,
            "digest": lsn_aure_media__digest,
        }

    def filter_media_unit_above_aure(self, min_read_minutes: float = 9.0) -> List[LessonsAuditRecorderMediaUnitRecord]:
        """Return MediaUnit records in audit_recorder where read_minutes_aure >= threshold."""
        return [r for r in self._lsn_aure_media__registry.values() if r.read_minutes_aure >= min_read_minutes]

    def export_media_unit_snapshot_aure(self) -> str:
        """Serialize MediaUnit audit_recorder registry state as JSON snapshot."""
        lsn_aure_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_aure_stage,
                "read_minutes": r.read_minutes_aure,
                "score": r.compute_media_unit_score_aure(),
            }
            for r in self._lsn_aure_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "audit_recorder", "entity": "MediaUnit", "rows": lsn_aure_media__rows}, indent=2)

@dataclass
class LessonsAuditRecorderReadingEstimateRecord:
    """Cryptographic Audit Recorder record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_aure_stage: str = "REVIEWED"
    scroll_depth_aure: float = 20.4
    lsn_aure_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "aure", "reading_estimate"])
    lsn_aure_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_aure(self, weight: float = 1.45) -> float:
        """Evaluate aure weighted scroll_depth score for ReadingEstimate."""
        lsn_aure_readin_raw = (self.scroll_depth_aure * weight) + 0.4
        lsn_aure_readin_clamped = max(20.0, min(62.0, lsn_aure_readin_raw))
        return round(lsn_aure_readin_clamped, 4)

    def validate_reading_estimate_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate audit_recorder invariants and scroll_depth bounds [20.0, 62.0]."""
        lsn_aure_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_aure_readin_issues.append("LSN-aure-02: missing reading_estimate_id")
        if self.scroll_depth_aure < 20.0 or self.scroll_depth_aure > 62.0:
            lsn_aure_readin_issues.append(f"LSN-aure-02: scroll_depth={self.scroll_depth_aure} outside [20.0, 62.0]")
        if self.lessons_aure_stage not in LSN_AUDIT_RECORDER_STATES:
            lsn_aure_readin_issues.append(f"LSN-aure-02: invalid stage {self.lessons_aure_stage}")
        return len(lsn_aure_readin_issues) == 0, lsn_aure_readin_issues


class LessonsAuditRecorderReadingEstimateProcessor:
    """Cryptographic Audit Recorder processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 62
    LSN_READING_ESTIMATE_FACTOR = 1.45

    def __init__(self):
        self._lsn_aure_readin_registry: Dict[str, LessonsAuditRecorderReadingEstimateRecord] = {}
        self._lsn_aure_readin_audit: List[str] = []

    def upsert_reading_estimate_aure(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsAuditRecorderReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in audit_recorder."""
        lsn_aure_readin_rec = LessonsAuditRecorderReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_aure_stage=stage,
            scroll_depth_aure=float(value),
        )
        self._lsn_aure_readin_registry[rec_id] = lsn_aure_readin_rec
        self._lsn_aure_readin_audit.append(f"LSN:aure:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_aure_readin_rec

    def entropy_reading_estimate_buckets(self, lsn_aure_readin_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReadingEstimate."""
        if not lsn_aure_readin_points:
            return {"entity": "ReadingEstimate", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        lsn_aure_readin_lo, lsn_aure_readin_hi = min(lsn_aure_readin_points), max(lsn_aure_readin_points)
        lsn_aure_readin_span = (lsn_aure_readin_hi - lsn_aure_readin_lo) or 1.0
        lsn_aure_readin_hist = [0] * bins
        for lsn_aure_readin_p in lsn_aure_readin_points:
            lsn_aure_readin_bi = min(bins - 1, int(((lsn_aure_readin_p - lsn_aure_readin_lo) / lsn_aure_readin_span) * bins))
            lsn_aure_readin_hist[lsn_aure_readin_bi] += 1
        lsn_aure_readin_tot = float(len(lsn_aure_readin_points))
        lsn_aure_readin_ent = -sum((c / lsn_aure_readin_tot) * math.log2(c / lsn_aure_readin_tot) for c in lsn_aure_readin_hist if c > 0)
        return {
            "entity": "ReadingEstimate",
            "bins": lsn_aure_readin_hist,
            "entropy": round(lsn_aure_readin_ent, 4),
        }

    def filter_reading_estimate_above_aure(self, min_scroll_depth: float = 23.5) -> List[LessonsAuditRecorderReadingEstimateRecord]:
        """Return ReadingEstimate records in audit_recorder where scroll_depth_aure >= threshold."""
        return [r for r in self._lsn_aure_readin_registry.values() if r.scroll_depth_aure >= min_scroll_depth]

    def export_reading_estimate_snapshot_aure(self) -> str:
        """Serialize ReadingEstimate audit_recorder registry state as JSON snapshot."""
        lsn_aure_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_aure_stage,
                "scroll_depth": r.scroll_depth_aure,
                "score": r.compute_reading_estimate_score_aure(),
            }
            for r in self._lsn_aure_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "audit_recorder", "entity": "ReadingEstimate", "rows": lsn_aure_readin_rows}, indent=2)

@dataclass
class LessonsAuditRecorderLabCheckpointRecord:
    """Cryptographic Audit Recorder record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_aure_stage: str = "PUBLISHED"
    checkpoint_pct_aure: float = 6.5
    lsn_aure_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "aure", "lab_checkpoint"])
    lsn_aure_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_aure(self, weight: float = 1.62) -> float:
        """Evaluate aure weighted checkpoint_pct score for LabCheckpoint."""
        lsn_aure_lab_ch_raw = (self.checkpoint_pct_aure * weight) + 0.5
        lsn_aure_lab_ch_clamped = max(6.0, min(91.0, lsn_aure_lab_ch_raw))
        return round(lsn_aure_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint audit_recorder invariants and checkpoint_pct bounds [6.0, 91.0]."""
        lsn_aure_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_aure_lab_ch_issues.append("LSN-aure-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_aure < 6.0 or self.checkpoint_pct_aure > 91.0:
            lsn_aure_lab_ch_issues.append(f"LSN-aure-03: checkpoint_pct={self.checkpoint_pct_aure} outside [6.0, 91.0]")
        if self.lessons_aure_stage not in LSN_AUDIT_RECORDER_STATES:
            lsn_aure_lab_ch_issues.append(f"LSN-aure-03: invalid stage {self.lessons_aure_stage}")
        return len(lsn_aure_lab_ch_issues) == 0, lsn_aure_lab_ch_issues


class LessonsAuditRecorderLabCheckpointProcessor:
    """Cryptographic Audit Recorder processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 91
    LSN_LAB_CHECKPOINT_FACTOR = 1.62

    def __init__(self):
        self._lsn_aure_lab_ch_registry: Dict[str, LessonsAuditRecorderLabCheckpointRecord] = {}
        self._lsn_aure_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_aure(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsAuditRecorderLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in audit_recorder."""
        lsn_aure_lab_ch_rec = LessonsAuditRecorderLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_aure_stage=stage,
            checkpoint_pct_aure=float(value),
        )
        self._lsn_aure_lab_ch_registry[rec_id] = lsn_aure_lab_ch_rec
        self._lsn_aure_lab_ch_audit.append(f"LSN:aure:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_aure_lab_ch_rec

    def evaluate_lab_checkpoint_cohort(self, lsn_aure_lab_ch_samples: List[float]) -> Dict[str, Any]:
        """Compute LabCheckpoint cohort dispersion and z-score outlier count."""
        if not lsn_aure_lab_ch_samples:
            return {"entity": "LabCheckpoint", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_aure_lab_ch_scaled = [round((v * self.LSN_LAB_CHECKPOINT_FACTOR) + 0.5, 4) for v in lsn_aure_lab_ch_samples]
        lsn_aure_lab_ch_n = len(lsn_aure_lab_ch_scaled)
        lsn_aure_lab_ch_mean = sum(lsn_aure_lab_ch_scaled) / float(lsn_aure_lab_ch_n)
        lsn_aure_lab_ch_var = sum((x - lsn_aure_lab_ch_mean) ** 2 for x in lsn_aure_lab_ch_scaled) / float(lsn_aure_lab_ch_n)
        lsn_aure_lab_ch_std = math.sqrt(lsn_aure_lab_ch_var) or 1e-6
        lsn_aure_lab_ch_outliers = sum(1 for x in lsn_aure_lab_ch_scaled if abs(x - lsn_aure_lab_ch_mean) > 2.0 * lsn_aure_lab_ch_std)
        return {
            "entity": "LabCheckpoint",
            "metric": "checkpoint_pct",
            "count": lsn_aure_lab_ch_n,
            "mean": round(lsn_aure_lab_ch_mean, 4),
            "std_dev": round(lsn_aure_lab_ch_std, 4),
            "outliers": lsn_aure_lab_ch_outliers,
        }

    def filter_lab_checkpoint_above_aure(self, min_checkpoint_pct: float = 13.0) -> List[LessonsAuditRecorderLabCheckpointRecord]:
        """Return LabCheckpoint records in audit_recorder where checkpoint_pct_aure >= threshold."""
        return [r for r in self._lsn_aure_lab_ch_registry.values() if r.checkpoint_pct_aure >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_aure(self) -> str:
        """Serialize LabCheckpoint audit_recorder registry state as JSON snapshot."""
        lsn_aure_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_aure_stage,
                "checkpoint_pct": r.checkpoint_pct_aure,
                "score": r.compute_lab_checkpoint_score_aure(),
            }
            for r in self._lsn_aure_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "audit_recorder", "entity": "LabCheckpoint", "rows": lsn_aure_lab_ch_rows}, indent=2)

@dataclass
class LessonsAuditRecorderCaptionTrackRecord:
    """Cryptographic Audit Recorder record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_aure_stage: str = "COMPLETED"
    media_bitrate_aure: float = 17.6
    lsn_aure_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "aure", "caption_track"])
    lsn_aure_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_aure(self, weight: float = 1.79) -> float:
        """Evaluate aure weighted media_bitrate score for CaptionTrack."""
        lsn_aure_captio_raw = (self.media_bitrate_aure * weight) + 0.6
        lsn_aure_captio_clamped = max(17.0, min(120.0, lsn_aure_captio_raw))
        return round(lsn_aure_captio_clamped, 4)

    def validate_caption_track_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack audit_recorder invariants and media_bitrate bounds [17.0, 120.0]."""
        lsn_aure_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_aure_captio_issues.append("LSN-aure-04: missing caption_track_id")
        if self.media_bitrate_aure < 17.0 or self.media_bitrate_aure > 120.0:
            lsn_aure_captio_issues.append(f"LSN-aure-04: media_bitrate={self.media_bitrate_aure} outside [17.0, 120.0]")
        if self.lessons_aure_stage not in LSN_AUDIT_RECORDER_STATES:
            lsn_aure_captio_issues.append(f"LSN-aure-04: invalid stage {self.lessons_aure_stage}")
        return len(lsn_aure_captio_issues) == 0, lsn_aure_captio_issues


class LessonsAuditRecorderCaptionTrackProcessor:
    """Cryptographic Audit Recorder processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 120
    LSN_CAPTION_TRACK_FACTOR = 1.79

    def __init__(self):
        self._lsn_aure_captio_registry: Dict[str, LessonsAuditRecorderCaptionTrackRecord] = {}
        self._lsn_aure_captio_audit: List[str] = []

    def upsert_caption_track_aure(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsAuditRecorderCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in audit_recorder."""
        lsn_aure_captio_rec = LessonsAuditRecorderCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_aure_stage=stage,
            media_bitrate_aure=float(value),
        )
        self._lsn_aure_captio_registry[rec_id] = lsn_aure_captio_rec
        self._lsn_aure_captio_audit.append(f"LSN:aure:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_aure_captio_rec

    def smooth_caption_track_series(self, lsn_aure_captio_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over CaptionTrack media_bitrate time series."""
        if not lsn_aure_captio_series:
            return {"entity": "CaptionTrack", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        lsn_aure_captio_ema = lsn_aure_captio_series[0] * self.LSN_CAPTION_TRACK_FACTOR
        lsn_aure_captio_prev = lsn_aure_captio_ema
        for lsn_aure_captio_pt in lsn_aure_captio_series[1:]:
            lsn_aure_captio_prev = lsn_aure_captio_ema
            lsn_aure_captio_adj = (lsn_aure_captio_pt * self.LSN_CAPTION_TRACK_FACTOR) + 0.6
            lsn_aure_captio_ema = (alpha * lsn_aure_captio_adj) + ((1.0 - alpha) * lsn_aure_captio_ema)
        return {
            "entity": "CaptionTrack",
            "metric": "media_bitrate",
            "ema": round(lsn_aure_captio_ema, 4),
            "slope": round(lsn_aure_captio_ema - lsn_aure_captio_prev, 4),
        }

    def filter_caption_track_above_aure(self, min_media_bitrate: float = 27.5) -> List[LessonsAuditRecorderCaptionTrackRecord]:
        """Return CaptionTrack records in audit_recorder where media_bitrate_aure >= threshold."""
        return [r for r in self._lsn_aure_captio_registry.values() if r.media_bitrate_aure >= min_media_bitrate]

    def export_caption_track_snapshot_aure(self) -> str:
        """Serialize CaptionTrack audit_recorder registry state as JSON snapshot."""
        lsn_aure_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_aure_stage,
                "media_bitrate": r.media_bitrate_aure,
                "score": r.compute_caption_track_score_aure(),
            }
            for r in self._lsn_aure_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "audit_recorder", "entity": "CaptionTrack", "rows": lsn_aure_captio_rows}, indent=2)

@dataclass
class LessonsAuditRecorderInteractiveStepRecord:
    """Cryptographic Audit Recorder record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_aure_stage: str = "AUTHORED"
    read_minutes_aure: float = 3.7
    lsn_aure_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "aure", "interactive_step"])
    lsn_aure_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_aure(self, weight: float = 1.11) -> float:
        """Evaluate aure weighted read_minutes score for InteractiveStep."""
        lsn_aure_intera_raw = (self.read_minutes_aure * weight) + 0.7
        lsn_aure_intera_clamped = max(3.0, min(149.0, lsn_aure_intera_raw))
        return round(lsn_aure_intera_clamped, 4)

    def validate_interactive_step_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep audit_recorder invariants and read_minutes bounds [3.0, 149.0]."""
        lsn_aure_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_aure_intera_issues.append("LSN-aure-05: missing interactive_step_id")
        if self.read_minutes_aure < 3.0 or self.read_minutes_aure > 149.0:
            lsn_aure_intera_issues.append(f"LSN-aure-05: read_minutes={self.read_minutes_aure} outside [3.0, 149.0]")
        if self.lessons_aure_stage not in LSN_AUDIT_RECORDER_STATES:
            lsn_aure_intera_issues.append(f"LSN-aure-05: invalid stage {self.lessons_aure_stage}")
        return len(lsn_aure_intera_issues) == 0, lsn_aure_intera_issues


class LessonsAuditRecorderInteractiveStepProcessor:
    """Cryptographic Audit Recorder processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 149
    LSN_INTERACTIVE_STEP_FACTOR = 1.11

    def __init__(self):
        self._lsn_aure_intera_registry: Dict[str, LessonsAuditRecorderInteractiveStepRecord] = {}
        self._lsn_aure_intera_audit: List[str] = []

    def upsert_interactive_step_aure(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsAuditRecorderInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in audit_recorder."""
        lsn_aure_intera_rec = LessonsAuditRecorderInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_aure_stage=stage,
            read_minutes_aure=float(value),
        )
        self._lsn_aure_intera_registry[rec_id] = lsn_aure_intera_rec
        self._lsn_aure_intera_audit.append(f"LSN:aure:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_aure_intera_rec

    def quantiles_interactive_step_band(self, lsn_aure_intera_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InteractiveStep read_minutes."""
        if not lsn_aure_intera_values:
            return {"entity": "InteractiveStep", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_aure_intera_sorted = sorted(round(v * self.LSN_INTERACTIVE_STEP_FACTOR + 0.7, 4) for v in lsn_aure_intera_values)
        lsn_aure_intera_k = len(lsn_aure_intera_sorted) - 1
        lsn_aure_intera_p25 = lsn_aure_intera_sorted[int(0.25 * lsn_aure_intera_k)]
        lsn_aure_intera_p50 = lsn_aure_intera_sorted[int(0.50 * lsn_aure_intera_k)]
        lsn_aure_intera_p90 = lsn_aure_intera_sorted[int(0.90 * lsn_aure_intera_k)]
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "p25": lsn_aure_intera_p25,
            "p50": lsn_aure_intera_p50,
            "p90": lsn_aure_intera_p90,
        }

    def filter_interactive_step_above_aure(self, min_read_minutes: float = 17.0) -> List[LessonsAuditRecorderInteractiveStepRecord]:
        """Return InteractiveStep records in audit_recorder where read_minutes_aure >= threshold."""
        return [r for r in self._lsn_aure_intera_registry.values() if r.read_minutes_aure >= min_read_minutes]

    def export_interactive_step_snapshot_aure(self) -> str:
        """Serialize InteractiveStep audit_recorder registry state as JSON snapshot."""
        lsn_aure_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_aure_stage,
                "read_minutes": r.read_minutes_aure,
                "score": r.compute_interactive_step_score_aure(),
            }
            for r in self._lsn_aure_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "audit_recorder", "entity": "InteractiveStep", "rows": lsn_aure_intera_rows}, indent=2)

@dataclass
class LessonsAuditRecorderBookmarkPinRecord:
    """Cryptographic Audit Recorder record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_aure_stage: str = "REVIEWED"
    scroll_depth_aure: float = 14.8
    lsn_aure_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "aure", "bookmark_pin"])
    lsn_aure_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_aure(self, weight: float = 1.28) -> float:
        """Evaluate aure weighted scroll_depth score for BookmarkPin."""
        lsn_aure_bookma_raw = (self.scroll_depth_aure * weight) + 0.8
        lsn_aure_bookma_clamped = max(14.0, min(178.0, lsn_aure_bookma_raw))
        return round(lsn_aure_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin audit_recorder invariants and scroll_depth bounds [14.0, 178.0]."""
        lsn_aure_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_aure_bookma_issues.append("LSN-aure-06: missing bookmark_pin_id")
        if self.scroll_depth_aure < 14.0 or self.scroll_depth_aure > 178.0:
            lsn_aure_bookma_issues.append(f"LSN-aure-06: scroll_depth={self.scroll_depth_aure} outside [14.0, 178.0]")
        if self.lessons_aure_stage not in LSN_AUDIT_RECORDER_STATES:
            lsn_aure_bookma_issues.append(f"LSN-aure-06: invalid stage {self.lessons_aure_stage}")
        return len(lsn_aure_bookma_issues) == 0, lsn_aure_bookma_issues


class LessonsAuditRecorderBookmarkPinProcessor:
    """Cryptographic Audit Recorder processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 178
    LSN_BOOKMARK_PIN_FACTOR = 1.28

    def __init__(self):
        self._lsn_aure_bookma_registry: Dict[str, LessonsAuditRecorderBookmarkPinRecord] = {}
        self._lsn_aure_bookma_audit: List[str] = []

    def upsert_bookmark_pin_aure(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsAuditRecorderBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in audit_recorder."""
        lsn_aure_bookma_rec = LessonsAuditRecorderBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_aure_stage=stage,
            scroll_depth_aure=float(value),
        )
        self._lsn_aure_bookma_registry[rec_id] = lsn_aure_bookma_rec
        self._lsn_aure_bookma_audit.append(f"LSN:aure:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_aure_bookma_rec

    def audit_bookmark_pin_drift(self, lsn_aure_bookma_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BookmarkPin threshold drift and integrity digest."""
        lsn_aure_bookma_breaches = [x for x in lsn_aure_bookma_obs if x < 14.0 or x > 178.0]
        lsn_aure_bookma_digest_src = f"LSN:aure:BookmarkPin:{len(lsn_aure_bookma_obs)}:{len(lsn_aure_bookma_breaches)}"
        lsn_aure_bookma_digest = hashlib.sha256(lsn_aure_bookma_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_aure_bookma_ratio = round(len(lsn_aure_bookma_breaches) / float(len(lsn_aure_bookma_obs)), 4) if lsn_aure_bookma_obs else 0.0
        return {
            "entity": "BookmarkPin",
            "total": len(lsn_aure_bookma_obs),
            "breaches": len(lsn_aure_bookma_breaches),
            "breach_ratio": lsn_aure_bookma_ratio,
            "digest": lsn_aure_bookma_digest,
        }

    def filter_bookmark_pin_above_aure(self, min_scroll_depth: float = 31.5) -> List[LessonsAuditRecorderBookmarkPinRecord]:
        """Return BookmarkPin records in audit_recorder where scroll_depth_aure >= threshold."""
        return [r for r in self._lsn_aure_bookma_registry.values() if r.scroll_depth_aure >= min_scroll_depth]

    def export_bookmark_pin_snapshot_aure(self) -> str:
        """Serialize BookmarkPin audit_recorder registry state as JSON snapshot."""
        lsn_aure_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_aure_stage,
                "scroll_depth": r.scroll_depth_aure,
                "score": r.compute_bookmark_pin_score_aure(),
            }
            for r in self._lsn_aure_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "audit_recorder", "entity": "BookmarkPin", "rows": lsn_aure_bookma_rows}, indent=2)
