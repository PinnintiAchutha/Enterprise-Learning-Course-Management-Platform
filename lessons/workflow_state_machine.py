"""Enterprise LMS Lessons: Finite State Machine Engine.

Domain Code: LSN | Module: lessons.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for MediaUnit, ReadingEstimate, and LabCheckpoint.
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

LSN_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
LSN_WORKFLOW_STATE_MACHINE_SEED = 339
LSN_WORKFLOW_STATE_MACHINE_STATES = ('AUTHORED', 'REVIEWED', 'PUBLISHED', 'COMPLETED')
LSN_WORKFLOW_STATE_MACHINE_METRICS = ('read_minutes', 'scroll_depth', 'checkpoint_pct', 'media_bitrate')


@dataclass
class LessonsWorkflowStateMachineDescriptor:
    """Typed descriptor for Lessons MediaUnit (LSN)."""
    lessons_uid: str = field(default_factory=lambda: f"LSN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "MediaUnit"
    lifecycle_state: str = "AUTHORED"
    read_minutes: float = 0.64
    scroll_depth: float = 1.45
    checkpoint_pct: float = 79.0
    media_bitrate: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["lessons", "lsn", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lsn(self) -> str:
        """Generate deterministic SHA-256 signature for MediaUnit."""
        raw_str = f"{self.lessons_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.read_minutes:.4f}|lsn_workflow_state_machine_339"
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

class LessonsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Lessons (LSN)."""

    TRANSITIONS_LSN: Dict[str, Set[str]] = {
        "AUTHORED": {"REVIEWED", "COMPLETED"},
        "REVIEWED": {"PUBLISHED", "COMPLETED"},
        "PUBLISHED": {"COMPLETED", "REVIEWED"},
        "COMPLETED": set(),
    }

    def __init__(self):
        self._lessons_states: Dict[str, str] = {}
        self._lessons_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_media_unit_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_reading_estimate(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for ReadingEstimate to target_state."""
        current = self._lessons_states.get(entity_id, "AUTHORED")
        allowed = self.TRANSITIONS_LSN.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed lessons transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked lessons transition {current} -> {target_state}"
        self._lessons_states[entity_id] = target_state
        self._lessons_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class LessonsWorkflowStateMachineMediaUnitRecord:
    """Finite State Machine Engine record for MediaUnit in Lessons (LSN)."""
    media_unit_id: str
    lessons_wostma_stage: str = "AUTHORED"
    read_minutes_wostma: float = 18.0
    lsn_wostma_media__tags: List[str] = field(default_factory=lambda: ["LSN", "wostma", "media_unit"])
    lsn_wostma_media__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_media_unit_score_wostma(self, weight: float = 1.84) -> float:
        """Evaluate wostma weighted read_minutes score for MediaUnit."""
        lsn_wostma_media__raw = (self.read_minutes_wostma * weight) + 3.0
        lsn_wostma_media__clamped = max(15.0, min(89.0, lsn_wostma_media__raw))
        return round(lsn_wostma_media__clamped, 4)

    def validate_media_unit_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MediaUnit workflow_state_machine invariants and read_minutes bounds [15.0, 89.0]."""
        lsn_wostma_media__issues: List[str] = []
        if not self.media_unit_id:
            lsn_wostma_media__issues.append("LSN-wostma-01: missing media_unit_id")
        if self.read_minutes_wostma < 15.0 or self.read_minutes_wostma > 89.0:
            lsn_wostma_media__issues.append(f"LSN-wostma-01: read_minutes={self.read_minutes_wostma} outside [15.0, 89.0]")
        if self.lessons_wostma_stage not in LSN_WORKFLOW_STATE_MACHINE_STATES:
            lsn_wostma_media__issues.append(f"LSN-wostma-01: invalid stage {self.lessons_wostma_stage}")
        return len(lsn_wostma_media__issues) == 0, lsn_wostma_media__issues


class LessonsWorkflowStateMachineMediaUnitProcessor:
    """Finite State Machine Engine processor for MediaUnit within Lessons (LSN)."""

    LSN_MEDIA_UNIT_LIMIT = 89
    LSN_MEDIA_UNIT_FACTOR = 1.84

    def __init__(self):
        self._lsn_wostma_media__registry: Dict[str, LessonsWorkflowStateMachineMediaUnitRecord] = {}
        self._lsn_wostma_media__audit: List[str] = []

    def upsert_media_unit_wostma(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsWorkflowStateMachineMediaUnitRecord:
        """Create or update MediaUnit record with read_minutes in workflow_state_machine."""
        lsn_wostma_media__rec = LessonsWorkflowStateMachineMediaUnitRecord(
            media_unit_id=rec_id,
            lessons_wostma_stage=stage,
            read_minutes_wostma=float(value),
        )
        self._lsn_wostma_media__registry[rec_id] = lsn_wostma_media__rec
        self._lsn_wostma_media__audit.append(f"LSN:wostma:MediaUnit:{rec_id}={value:.2f}")
        return lsn_wostma_media__rec

    def smooth_media_unit_series(self, lsn_wostma_media__series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over MediaUnit read_minutes time series."""
        if not lsn_wostma_media__series:
            return {"entity": "MediaUnit", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        lsn_wostma_media__ema = lsn_wostma_media__series[0] * self.LSN_MEDIA_UNIT_FACTOR
        lsn_wostma_media__prev = lsn_wostma_media__ema
        for lsn_wostma_media__pt in lsn_wostma_media__series[1:]:
            lsn_wostma_media__prev = lsn_wostma_media__ema
            lsn_wostma_media__adj = (lsn_wostma_media__pt * self.LSN_MEDIA_UNIT_FACTOR) + 3.0
            lsn_wostma_media__ema = (alpha * lsn_wostma_media__adj) + ((1.0 - alpha) * lsn_wostma_media__ema)
        return {
            "entity": "MediaUnit",
            "metric": "read_minutes",
            "ema": round(lsn_wostma_media__ema, 4),
            "slope": round(lsn_wostma_media__ema - lsn_wostma_media__prev, 4),
        }

    def filter_media_unit_above_wostma(self, min_read_minutes: float = 15.0) -> List[LessonsWorkflowStateMachineMediaUnitRecord]:
        """Return MediaUnit records in workflow_state_machine where read_minutes_wostma >= threshold."""
        return [r for r in self._lsn_wostma_media__registry.values() if r.read_minutes_wostma >= min_read_minutes]

    def export_media_unit_snapshot_wostma(self) -> str:
        """Serialize MediaUnit workflow_state_machine registry state as JSON snapshot."""
        lsn_wostma_media__rows = [
            {
                "id": r.media_unit_id,
                "stage": r.lessons_wostma_stage,
                "read_minutes": r.read_minutes_wostma,
                "score": r.compute_media_unit_score_wostma(),
            }
            for r in self._lsn_wostma_media__registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "workflow_state_machine", "entity": "MediaUnit", "rows": lsn_wostma_media__rows}, indent=2)

@dataclass
class LessonsWorkflowStateMachineReadingEstimateRecord:
    """Finite State Machine Engine record for ReadingEstimate in Lessons (LSN)."""
    reading_estimate_id: str
    lessons_wostma_stage: str = "REVIEWED"
    scroll_depth_wostma: float = 5.0
    lsn_wostma_readin_tags: List[str] = field(default_factory=lambda: ["LSN", "wostma", "reading_estimate"])
    lsn_wostma_readin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reading_estimate_score_wostma(self, weight: float = 1.16) -> float:
        """Evaluate wostma weighted scroll_depth score for ReadingEstimate."""
        lsn_wostma_readin_raw = (self.scroll_depth_wostma * weight) + 4.0
        lsn_wostma_readin_clamped = max(1.0, min(118.0, lsn_wostma_readin_raw))
        return round(lsn_wostma_readin_clamped, 4)

    def validate_reading_estimate_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ReadingEstimate workflow_state_machine invariants and scroll_depth bounds [1.0, 118.0]."""
        lsn_wostma_readin_issues: List[str] = []
        if not self.reading_estimate_id:
            lsn_wostma_readin_issues.append("LSN-wostma-02: missing reading_estimate_id")
        if self.scroll_depth_wostma < 1.0 or self.scroll_depth_wostma > 118.0:
            lsn_wostma_readin_issues.append(f"LSN-wostma-02: scroll_depth={self.scroll_depth_wostma} outside [1.0, 118.0]")
        if self.lessons_wostma_stage not in LSN_WORKFLOW_STATE_MACHINE_STATES:
            lsn_wostma_readin_issues.append(f"LSN-wostma-02: invalid stage {self.lessons_wostma_stage}")
        return len(lsn_wostma_readin_issues) == 0, lsn_wostma_readin_issues


class LessonsWorkflowStateMachineReadingEstimateProcessor:
    """Finite State Machine Engine processor for ReadingEstimate within Lessons (LSN)."""

    LSN_READING_ESTIMATE_LIMIT = 118
    LSN_READING_ESTIMATE_FACTOR = 1.16

    def __init__(self):
        self._lsn_wostma_readin_registry: Dict[str, LessonsWorkflowStateMachineReadingEstimateRecord] = {}
        self._lsn_wostma_readin_audit: List[str] = []

    def upsert_reading_estimate_wostma(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsWorkflowStateMachineReadingEstimateRecord:
        """Create or update ReadingEstimate record with scroll_depth in workflow_state_machine."""
        lsn_wostma_readin_rec = LessonsWorkflowStateMachineReadingEstimateRecord(
            reading_estimate_id=rec_id,
            lessons_wostma_stage=stage,
            scroll_depth_wostma=float(value),
        )
        self._lsn_wostma_readin_registry[rec_id] = lsn_wostma_readin_rec
        self._lsn_wostma_readin_audit.append(f"LSN:wostma:ReadingEstimate:{rec_id}={value:.2f}")
        return lsn_wostma_readin_rec

    def quantiles_reading_estimate_band(self, lsn_wostma_readin_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReadingEstimate scroll_depth."""
        if not lsn_wostma_readin_values:
            return {"entity": "ReadingEstimate", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lsn_wostma_readin_sorted = sorted(round(v * self.LSN_READING_ESTIMATE_FACTOR + 4.0, 4) for v in lsn_wostma_readin_values)
        lsn_wostma_readin_k = len(lsn_wostma_readin_sorted) - 1
        lsn_wostma_readin_p25 = lsn_wostma_readin_sorted[int(0.25 * lsn_wostma_readin_k)]
        lsn_wostma_readin_p50 = lsn_wostma_readin_sorted[int(0.50 * lsn_wostma_readin_k)]
        lsn_wostma_readin_p90 = lsn_wostma_readin_sorted[int(0.90 * lsn_wostma_readin_k)]
        return {
            "entity": "ReadingEstimate",
            "metric": "scroll_depth",
            "p25": lsn_wostma_readin_p25,
            "p50": lsn_wostma_readin_p50,
            "p90": lsn_wostma_readin_p90,
        }

    def filter_reading_estimate_above_wostma(self, min_scroll_depth: float = 4.5) -> List[LessonsWorkflowStateMachineReadingEstimateRecord]:
        """Return ReadingEstimate records in workflow_state_machine where scroll_depth_wostma >= threshold."""
        return [r for r in self._lsn_wostma_readin_registry.values() if r.scroll_depth_wostma >= min_scroll_depth]

    def export_reading_estimate_snapshot_wostma(self) -> str:
        """Serialize ReadingEstimate workflow_state_machine registry state as JSON snapshot."""
        lsn_wostma_readin_rows = [
            {
                "id": r.reading_estimate_id,
                "stage": r.lessons_wostma_stage,
                "scroll_depth": r.scroll_depth_wostma,
                "score": r.compute_reading_estimate_score_wostma(),
            }
            for r in self._lsn_wostma_readin_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "workflow_state_machine", "entity": "ReadingEstimate", "rows": lsn_wostma_readin_rows}, indent=2)

@dataclass
class LessonsWorkflowStateMachineLabCheckpointRecord:
    """Finite State Machine Engine record for LabCheckpoint in Lessons (LSN)."""
    lab_checkpoint_id: str
    lessons_wostma_stage: str = "PUBLISHED"
    checkpoint_pct_wostma: float = 12.3
    lsn_wostma_lab_ch_tags: List[str] = field(default_factory=lambda: ["LSN", "wostma", "lab_checkpoint"])
    lsn_wostma_lab_ch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lab_checkpoint_score_wostma(self, weight: float = 1.33) -> float:
        """Evaluate wostma weighted checkpoint_pct score for LabCheckpoint."""
        lsn_wostma_lab_ch_raw = (self.checkpoint_pct_wostma * weight) + 0.3
        lsn_wostma_lab_ch_clamped = max(12.0, min(147.0, lsn_wostma_lab_ch_raw))
        return round(lsn_wostma_lab_ch_clamped, 4)

    def validate_lab_checkpoint_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LabCheckpoint workflow_state_machine invariants and checkpoint_pct bounds [12.0, 147.0]."""
        lsn_wostma_lab_ch_issues: List[str] = []
        if not self.lab_checkpoint_id:
            lsn_wostma_lab_ch_issues.append("LSN-wostma-03: missing lab_checkpoint_id")
        if self.checkpoint_pct_wostma < 12.0 or self.checkpoint_pct_wostma > 147.0:
            lsn_wostma_lab_ch_issues.append(f"LSN-wostma-03: checkpoint_pct={self.checkpoint_pct_wostma} outside [12.0, 147.0]")
        if self.lessons_wostma_stage not in LSN_WORKFLOW_STATE_MACHINE_STATES:
            lsn_wostma_lab_ch_issues.append(f"LSN-wostma-03: invalid stage {self.lessons_wostma_stage}")
        return len(lsn_wostma_lab_ch_issues) == 0, lsn_wostma_lab_ch_issues


class LessonsWorkflowStateMachineLabCheckpointProcessor:
    """Finite State Machine Engine processor for LabCheckpoint within Lessons (LSN)."""

    LSN_LAB_CHECKPOINT_LIMIT = 147
    LSN_LAB_CHECKPOINT_FACTOR = 1.33

    def __init__(self):
        self._lsn_wostma_lab_ch_registry: Dict[str, LessonsWorkflowStateMachineLabCheckpointRecord] = {}
        self._lsn_wostma_lab_ch_audit: List[str] = []

    def upsert_lab_checkpoint_wostma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> LessonsWorkflowStateMachineLabCheckpointRecord:
        """Create or update LabCheckpoint record with checkpoint_pct in workflow_state_machine."""
        lsn_wostma_lab_ch_rec = LessonsWorkflowStateMachineLabCheckpointRecord(
            lab_checkpoint_id=rec_id,
            lessons_wostma_stage=stage,
            checkpoint_pct_wostma=float(value),
        )
        self._lsn_wostma_lab_ch_registry[rec_id] = lsn_wostma_lab_ch_rec
        self._lsn_wostma_lab_ch_audit.append(f"LSN:wostma:LabCheckpoint:{rec_id}={value:.2f}")
        return lsn_wostma_lab_ch_rec

    def audit_lab_checkpoint_drift(self, lsn_wostma_lab_ch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LabCheckpoint threshold drift and integrity digest."""
        lsn_wostma_lab_ch_breaches = [x for x in lsn_wostma_lab_ch_obs if x < 12.0 or x > 147.0]
        lsn_wostma_lab_ch_digest_src = f"LSN:wostma:LabCheckpoint:{len(lsn_wostma_lab_ch_obs)}:{len(lsn_wostma_lab_ch_breaches)}"
        lsn_wostma_lab_ch_digest = hashlib.sha256(lsn_wostma_lab_ch_digest_src.encode("utf-8")).hexdigest()[:16]
        lsn_wostma_lab_ch_ratio = round(len(lsn_wostma_lab_ch_breaches) / float(len(lsn_wostma_lab_ch_obs)), 4) if lsn_wostma_lab_ch_obs else 0.0
        return {
            "entity": "LabCheckpoint",
            "total": len(lsn_wostma_lab_ch_obs),
            "breaches": len(lsn_wostma_lab_ch_breaches),
            "breach_ratio": lsn_wostma_lab_ch_ratio,
            "digest": lsn_wostma_lab_ch_digest,
        }

    def filter_lab_checkpoint_above_wostma(self, min_checkpoint_pct: float = 19.0) -> List[LessonsWorkflowStateMachineLabCheckpointRecord]:
        """Return LabCheckpoint records in workflow_state_machine where checkpoint_pct_wostma >= threshold."""
        return [r for r in self._lsn_wostma_lab_ch_registry.values() if r.checkpoint_pct_wostma >= min_checkpoint_pct]

    def export_lab_checkpoint_snapshot_wostma(self) -> str:
        """Serialize LabCheckpoint workflow_state_machine registry state as JSON snapshot."""
        lsn_wostma_lab_ch_rows = [
            {
                "id": r.lab_checkpoint_id,
                "stage": r.lessons_wostma_stage,
                "checkpoint_pct": r.checkpoint_pct_wostma,
                "score": r.compute_lab_checkpoint_score_wostma(),
            }
            for r in self._lsn_wostma_lab_ch_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "workflow_state_machine", "entity": "LabCheckpoint", "rows": lsn_wostma_lab_ch_rows}, indent=2)

@dataclass
class LessonsWorkflowStateMachineCaptionTrackRecord:
    """Finite State Machine Engine record for CaptionTrack in Lessons (LSN)."""
    caption_track_id: str
    lessons_wostma_stage: str = "COMPLETED"
    media_bitrate_wostma: float = 24.3
    lsn_wostma_captio_tags: List[str] = field(default_factory=lambda: ["LSN", "wostma", "caption_track"])
    lsn_wostma_captio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_caption_track_score_wostma(self, weight: float = 1.5) -> float:
        """Evaluate wostma weighted media_bitrate score for CaptionTrack."""
        lsn_wostma_captio_raw = (self.media_bitrate_wostma * weight) + 1.3
        lsn_wostma_captio_clamped = max(23.0, min(176.0, lsn_wostma_captio_raw))
        return round(lsn_wostma_captio_clamped, 4)

    def validate_caption_track_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CaptionTrack workflow_state_machine invariants and media_bitrate bounds [23.0, 176.0]."""
        lsn_wostma_captio_issues: List[str] = []
        if not self.caption_track_id:
            lsn_wostma_captio_issues.append("LSN-wostma-04: missing caption_track_id")
        if self.media_bitrate_wostma < 23.0 or self.media_bitrate_wostma > 176.0:
            lsn_wostma_captio_issues.append(f"LSN-wostma-04: media_bitrate={self.media_bitrate_wostma} outside [23.0, 176.0]")
        if self.lessons_wostma_stage not in LSN_WORKFLOW_STATE_MACHINE_STATES:
            lsn_wostma_captio_issues.append(f"LSN-wostma-04: invalid stage {self.lessons_wostma_stage}")
        return len(lsn_wostma_captio_issues) == 0, lsn_wostma_captio_issues


class LessonsWorkflowStateMachineCaptionTrackProcessor:
    """Finite State Machine Engine processor for CaptionTrack within Lessons (LSN)."""

    LSN_CAPTION_TRACK_LIMIT = 176
    LSN_CAPTION_TRACK_FACTOR = 1.5

    def __init__(self):
        self._lsn_wostma_captio_registry: Dict[str, LessonsWorkflowStateMachineCaptionTrackRecord] = {}
        self._lsn_wostma_captio_audit: List[str] = []

    def upsert_caption_track_wostma(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LessonsWorkflowStateMachineCaptionTrackRecord:
        """Create or update CaptionTrack record with media_bitrate in workflow_state_machine."""
        lsn_wostma_captio_rec = LessonsWorkflowStateMachineCaptionTrackRecord(
            caption_track_id=rec_id,
            lessons_wostma_stage=stage,
            media_bitrate_wostma=float(value),
        )
        self._lsn_wostma_captio_registry[rec_id] = lsn_wostma_captio_rec
        self._lsn_wostma_captio_audit.append(f"LSN:wostma:CaptionTrack:{rec_id}={value:.2f}")
        return lsn_wostma_captio_rec

    def entropy_caption_track_buckets(self, lsn_wostma_captio_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for CaptionTrack."""
        if not lsn_wostma_captio_points:
            return {"entity": "CaptionTrack", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        lsn_wostma_captio_lo, lsn_wostma_captio_hi = min(lsn_wostma_captio_points), max(lsn_wostma_captio_points)
        lsn_wostma_captio_span = (lsn_wostma_captio_hi - lsn_wostma_captio_lo) or 1.0
        lsn_wostma_captio_hist = [0] * bins
        for lsn_wostma_captio_p in lsn_wostma_captio_points:
            lsn_wostma_captio_bi = min(bins - 1, int(((lsn_wostma_captio_p - lsn_wostma_captio_lo) / lsn_wostma_captio_span) * bins))
            lsn_wostma_captio_hist[lsn_wostma_captio_bi] += 1
        lsn_wostma_captio_tot = float(len(lsn_wostma_captio_points))
        lsn_wostma_captio_ent = -sum((c / lsn_wostma_captio_tot) * math.log2(c / lsn_wostma_captio_tot) for c in lsn_wostma_captio_hist if c > 0)
        return {
            "entity": "CaptionTrack",
            "bins": lsn_wostma_captio_hist,
            "entropy": round(lsn_wostma_captio_ent, 4),
        }

    def filter_caption_track_above_wostma(self, min_media_bitrate: float = 33.5) -> List[LessonsWorkflowStateMachineCaptionTrackRecord]:
        """Return CaptionTrack records in workflow_state_machine where media_bitrate_wostma >= threshold."""
        return [r for r in self._lsn_wostma_captio_registry.values() if r.media_bitrate_wostma >= min_media_bitrate]

    def export_caption_track_snapshot_wostma(self) -> str:
        """Serialize CaptionTrack workflow_state_machine registry state as JSON snapshot."""
        lsn_wostma_captio_rows = [
            {
                "id": r.caption_track_id,
                "stage": r.lessons_wostma_stage,
                "media_bitrate": r.media_bitrate_wostma,
                "score": r.compute_caption_track_score_wostma(),
            }
            for r in self._lsn_wostma_captio_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "workflow_state_machine", "entity": "CaptionTrack", "rows": lsn_wostma_captio_rows}, indent=2)

@dataclass
class LessonsWorkflowStateMachineInteractiveStepRecord:
    """Finite State Machine Engine record for InteractiveStep in Lessons (LSN)."""
    interactive_step_id: str
    lessons_wostma_stage: str = "AUTHORED"
    read_minutes_wostma: float = 11.3
    lsn_wostma_intera_tags: List[str] = field(default_factory=lambda: ["LSN", "wostma", "interactive_step"])
    lsn_wostma_intera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_interactive_step_score_wostma(self, weight: float = 1.67) -> float:
        """Evaluate wostma weighted read_minutes score for InteractiveStep."""
        lsn_wostma_intera_raw = (self.read_minutes_wostma * weight) + 2.3
        lsn_wostma_intera_clamped = max(9.0, min(55.0, lsn_wostma_intera_raw))
        return round(lsn_wostma_intera_clamped, 4)

    def validate_interactive_step_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify InteractiveStep workflow_state_machine invariants and read_minutes bounds [9.0, 55.0]."""
        lsn_wostma_intera_issues: List[str] = []
        if not self.interactive_step_id:
            lsn_wostma_intera_issues.append("LSN-wostma-05: missing interactive_step_id")
        if self.read_minutes_wostma < 9.0 or self.read_minutes_wostma > 55.0:
            lsn_wostma_intera_issues.append(f"LSN-wostma-05: read_minutes={self.read_minutes_wostma} outside [9.0, 55.0]")
        if self.lessons_wostma_stage not in LSN_WORKFLOW_STATE_MACHINE_STATES:
            lsn_wostma_intera_issues.append(f"LSN-wostma-05: invalid stage {self.lessons_wostma_stage}")
        return len(lsn_wostma_intera_issues) == 0, lsn_wostma_intera_issues


class LessonsWorkflowStateMachineInteractiveStepProcessor:
    """Finite State Machine Engine processor for InteractiveStep within Lessons (LSN)."""

    LSN_INTERACTIVE_STEP_LIMIT = 55
    LSN_INTERACTIVE_STEP_FACTOR = 1.67

    def __init__(self):
        self._lsn_wostma_intera_registry: Dict[str, LessonsWorkflowStateMachineInteractiveStepRecord] = {}
        self._lsn_wostma_intera_audit: List[str] = []

    def upsert_interactive_step_wostma(self, rec_id: str, value: float, stage: str = "AUTHORED") -> LessonsWorkflowStateMachineInteractiveStepRecord:
        """Create or update InteractiveStep record with read_minutes in workflow_state_machine."""
        lsn_wostma_intera_rec = LessonsWorkflowStateMachineInteractiveStepRecord(
            interactive_step_id=rec_id,
            lessons_wostma_stage=stage,
            read_minutes_wostma=float(value),
        )
        self._lsn_wostma_intera_registry[rec_id] = lsn_wostma_intera_rec
        self._lsn_wostma_intera_audit.append(f"LSN:wostma:InteractiveStep:{rec_id}={value:.2f}")
        return lsn_wostma_intera_rec

    def evaluate_interactive_step_cohort(self, lsn_wostma_intera_samples: List[float]) -> Dict[str, Any]:
        """Compute InteractiveStep cohort dispersion and z-score outlier count."""
        if not lsn_wostma_intera_samples:
            return {"entity": "InteractiveStep", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        lsn_wostma_intera_scaled = [round((v * self.LSN_INTERACTIVE_STEP_FACTOR) + 2.3, 4) for v in lsn_wostma_intera_samples]
        lsn_wostma_intera_n = len(lsn_wostma_intera_scaled)
        lsn_wostma_intera_mean = sum(lsn_wostma_intera_scaled) / float(lsn_wostma_intera_n)
        lsn_wostma_intera_var = sum((x - lsn_wostma_intera_mean) ** 2 for x in lsn_wostma_intera_scaled) / float(lsn_wostma_intera_n)
        lsn_wostma_intera_std = math.sqrt(lsn_wostma_intera_var) or 1e-6
        lsn_wostma_intera_outliers = sum(1 for x in lsn_wostma_intera_scaled if abs(x - lsn_wostma_intera_mean) > 2.0 * lsn_wostma_intera_std)
        return {
            "entity": "InteractiveStep",
            "metric": "read_minutes",
            "count": lsn_wostma_intera_n,
            "mean": round(lsn_wostma_intera_mean, 4),
            "std_dev": round(lsn_wostma_intera_std, 4),
            "outliers": lsn_wostma_intera_outliers,
        }

    def filter_interactive_step_above_wostma(self, min_read_minutes: float = 23.0) -> List[LessonsWorkflowStateMachineInteractiveStepRecord]:
        """Return InteractiveStep records in workflow_state_machine where read_minutes_wostma >= threshold."""
        return [r for r in self._lsn_wostma_intera_registry.values() if r.read_minutes_wostma >= min_read_minutes]

    def export_interactive_step_snapshot_wostma(self) -> str:
        """Serialize InteractiveStep workflow_state_machine registry state as JSON snapshot."""
        lsn_wostma_intera_rows = [
            {
                "id": r.interactive_step_id,
                "stage": r.lessons_wostma_stage,
                "read_minutes": r.read_minutes_wostma,
                "score": r.compute_interactive_step_score_wostma(),
            }
            for r in self._lsn_wostma_intera_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "workflow_state_machine", "entity": "InteractiveStep", "rows": lsn_wostma_intera_rows}, indent=2)

@dataclass
class LessonsWorkflowStateMachineBookmarkPinRecord:
    """Finite State Machine Engine record for BookmarkPin in Lessons (LSN)."""
    bookmark_pin_id: str
    lessons_wostma_stage: str = "REVIEWED"
    scroll_depth_wostma: float = 23.3
    lsn_wostma_bookma_tags: List[str] = field(default_factory=lambda: ["LSN", "wostma", "bookmark_pin"])
    lsn_wostma_bookma_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bookmark_pin_score_wostma(self, weight: float = 1.84) -> float:
        """Evaluate wostma weighted scroll_depth score for BookmarkPin."""
        lsn_wostma_bookma_raw = (self.scroll_depth_wostma * weight) + 3.3
        lsn_wostma_bookma_clamped = max(20.0, min(84.0, lsn_wostma_bookma_raw))
        return round(lsn_wostma_bookma_clamped, 4)

    def validate_bookmark_pin_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BookmarkPin workflow_state_machine invariants and scroll_depth bounds [20.0, 84.0]."""
        lsn_wostma_bookma_issues: List[str] = []
        if not self.bookmark_pin_id:
            lsn_wostma_bookma_issues.append("LSN-wostma-06: missing bookmark_pin_id")
        if self.scroll_depth_wostma < 20.0 or self.scroll_depth_wostma > 84.0:
            lsn_wostma_bookma_issues.append(f"LSN-wostma-06: scroll_depth={self.scroll_depth_wostma} outside [20.0, 84.0]")
        if self.lessons_wostma_stage not in LSN_WORKFLOW_STATE_MACHINE_STATES:
            lsn_wostma_bookma_issues.append(f"LSN-wostma-06: invalid stage {self.lessons_wostma_stage}")
        return len(lsn_wostma_bookma_issues) == 0, lsn_wostma_bookma_issues


class LessonsWorkflowStateMachineBookmarkPinProcessor:
    """Finite State Machine Engine processor for BookmarkPin within Lessons (LSN)."""

    LSN_BOOKMARK_PIN_LIMIT = 84
    LSN_BOOKMARK_PIN_FACTOR = 1.84

    def __init__(self):
        self._lsn_wostma_bookma_registry: Dict[str, LessonsWorkflowStateMachineBookmarkPinRecord] = {}
        self._lsn_wostma_bookma_audit: List[str] = []

    def upsert_bookmark_pin_wostma(self, rec_id: str, value: float, stage: str = "REVIEWED") -> LessonsWorkflowStateMachineBookmarkPinRecord:
        """Create or update BookmarkPin record with scroll_depth in workflow_state_machine."""
        lsn_wostma_bookma_rec = LessonsWorkflowStateMachineBookmarkPinRecord(
            bookmark_pin_id=rec_id,
            lessons_wostma_stage=stage,
            scroll_depth_wostma=float(value),
        )
        self._lsn_wostma_bookma_registry[rec_id] = lsn_wostma_bookma_rec
        self._lsn_wostma_bookma_audit.append(f"LSN:wostma:BookmarkPin:{rec_id}={value:.2f}")
        return lsn_wostma_bookma_rec

    def smooth_bookmark_pin_series(self, lsn_wostma_bookma_series: List[float], alpha: float = 0.59) -> Dict[str, Any]:
        """Apply exponential smoothing over BookmarkPin scroll_depth time series."""
        if not lsn_wostma_bookma_series:
            return {"entity": "BookmarkPin", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        lsn_wostma_bookma_ema = lsn_wostma_bookma_series[0] * self.LSN_BOOKMARK_PIN_FACTOR
        lsn_wostma_bookma_prev = lsn_wostma_bookma_ema
        for lsn_wostma_bookma_pt in lsn_wostma_bookma_series[1:]:
            lsn_wostma_bookma_prev = lsn_wostma_bookma_ema
            lsn_wostma_bookma_adj = (lsn_wostma_bookma_pt * self.LSN_BOOKMARK_PIN_FACTOR) + 3.3
            lsn_wostma_bookma_ema = (alpha * lsn_wostma_bookma_adj) + ((1.0 - alpha) * lsn_wostma_bookma_ema)
        return {
            "entity": "BookmarkPin",
            "metric": "scroll_depth",
            "ema": round(lsn_wostma_bookma_ema, 4),
            "slope": round(lsn_wostma_bookma_ema - lsn_wostma_bookma_prev, 4),
        }

    def filter_bookmark_pin_above_wostma(self, min_scroll_depth: float = 37.5) -> List[LessonsWorkflowStateMachineBookmarkPinRecord]:
        """Return BookmarkPin records in workflow_state_machine where scroll_depth_wostma >= threshold."""
        return [r for r in self._lsn_wostma_bookma_registry.values() if r.scroll_depth_wostma >= min_scroll_depth]

    def export_bookmark_pin_snapshot_wostma(self) -> str:
        """Serialize BookmarkPin workflow_state_machine registry state as JSON snapshot."""
        lsn_wostma_bookma_rows = [
            {
                "id": r.bookmark_pin_id,
                "stage": r.lessons_wostma_stage,
                "scroll_depth": r.scroll_depth_wostma,
                "score": r.compute_bookmark_pin_score_wostma(),
            }
            for r in self._lsn_wostma_bookma_registry.values()
        ]
        return json.dumps({"domain": "lessons", "module": "workflow_state_machine", "entity": "BookmarkPin", "rows": lsn_wostma_bookma_rows}, indent=2)
