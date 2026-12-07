"""Enterprise LMS Submissions: Domain Event Bus Subscriber.

Domain Code: SUB | Module: submissions.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
SUB_EVENT_BUS_SUBSCRIBER_SEED = 368
SUB_EVENT_BUS_SUBSCRIBER_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_EVENT_BUS_SUBSCRIBER_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsEventBusSubscriberDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.43
    revision_num: float = 1.4
    turnaround_hr: float = 18.0
    late_hours: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_event_bus_subscriber_368"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_sub_map(self) -> Dict[str, Any]:
        """Convert UploadRevision descriptor to canonical dictionary."""
        return {
            "submissions_uid": self.submissions_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "file_kb": self.file_kb,
            "revision_num": self.revision_num,
            "turnaround_hr": self.turnaround_hr,
            "late_hours": self.late_hours,
            "signature": self.signature_sub(),
        }

class SubmissionsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 468):
        self.capacity = capacity
        self._submissions_event_bus_subscriber_items: Dict[str, SubmissionsEventBusSubscriberDescriptor] = {}
        self._submissions_event_bus_subscriber_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsEventBusSubscriberDescriptor) -> SubmissionsEventBusSubscriberDescriptor:
        """Register UploadRevision descriptor inside Submissions event_bus_subscriber."""
        uid = item.submissions_uid
        self._submissions_event_bus_subscriber_items[uid] = item
        self._submissions_event_bus_subscriber_events.append(f"SUB:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "event_bus_subscriber", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsEventBusSubscriberUploadRevisionRecord:
    """Domain Event Bus Subscriber record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_evbusu_stage: str = "UPLOADED"
    file_kb_evbusu: float = 21.3
    sub_evbusu_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "evbusu", "upload_revision"])
    sub_evbusu_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_evbusu(self, weight: float = 1.28) -> float:
        """Evaluate evbusu weighted file_kb score for UploadRevision."""
        sub_evbusu_upload_raw = (self.file_kb_evbusu * weight) + 2.3
        sub_evbusu_upload_clamped = max(19.0, min(118.0, sub_evbusu_upload_raw))
        return round(sub_evbusu_upload_clamped, 4)

    def validate_upload_revision_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision event_bus_subscriber invariants and file_kb bounds [19.0, 118.0]."""
        sub_evbusu_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_evbusu_upload_issues.append("SUB-evbusu-01: missing upload_revision_id")
        if self.file_kb_evbusu < 19.0 or self.file_kb_evbusu > 118.0:
            sub_evbusu_upload_issues.append(f"SUB-evbusu-01: file_kb={self.file_kb_evbusu} outside [19.0, 118.0]")
        if self.submissions_evbusu_stage not in SUB_EVENT_BUS_SUBSCRIBER_STATES:
            sub_evbusu_upload_issues.append(f"SUB-evbusu-01: invalid stage {self.submissions_evbusu_stage}")
        return len(sub_evbusu_upload_issues) == 0, sub_evbusu_upload_issues


class SubmissionsEventBusSubscriberUploadRevisionProcessor:
    """Domain Event Bus Subscriber processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 118
    SUB_UPLOAD_REVISION_FACTOR = 1.28

    def __init__(self):
        self._sub_evbusu_upload_registry: Dict[str, SubmissionsEventBusSubscriberUploadRevisionRecord] = {}
        self._sub_evbusu_upload_audit: List[str] = []

    def upsert_upload_revision_evbusu(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsEventBusSubscriberUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in event_bus_subscriber."""
        sub_evbusu_upload_rec = SubmissionsEventBusSubscriberUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_evbusu_stage=stage,
            file_kb_evbusu=float(value),
        )
        self._sub_evbusu_upload_registry[rec_id] = sub_evbusu_upload_rec
        self._sub_evbusu_upload_audit.append(f"SUB:evbusu:UploadRevision:{rec_id}={value:.2f}")
        return sub_evbusu_upload_rec

    def audit_upload_revision_drift(self, sub_evbusu_upload_obs: List[float]) -> Dict[str, Any]:
        """Evaluate UploadRevision threshold drift and integrity digest."""
        sub_evbusu_upload_breaches = [x for x in sub_evbusu_upload_obs if x < 19.0 or x > 118.0]
        sub_evbusu_upload_digest_src = f"SUB:evbusu:UploadRevision:{len(sub_evbusu_upload_obs)}:{len(sub_evbusu_upload_breaches)}"
        sub_evbusu_upload_digest = hashlib.sha256(sub_evbusu_upload_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_evbusu_upload_ratio = round(len(sub_evbusu_upload_breaches) / float(len(sub_evbusu_upload_obs)), 4) if sub_evbusu_upload_obs else 0.0
        return {
            "entity": "UploadRevision",
            "total": len(sub_evbusu_upload_obs),
            "breaches": len(sub_evbusu_upload_breaches),
            "breach_ratio": sub_evbusu_upload_ratio,
            "digest": sub_evbusu_upload_digest,
        }

    def filter_upload_revision_above_evbusu(self, min_file_kb: float = 19.0) -> List[SubmissionsEventBusSubscriberUploadRevisionRecord]:
        """Return UploadRevision records in event_bus_subscriber where file_kb_evbusu >= threshold."""
        return [r for r in self._sub_evbusu_upload_registry.values() if r.file_kb_evbusu >= min_file_kb]

    def export_upload_revision_snapshot_evbusu(self) -> str:
        """Serialize UploadRevision event_bus_subscriber registry state as JSON snapshot."""
        sub_evbusu_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_evbusu_stage,
                "file_kb": r.file_kb_evbusu,
                "score": r.compute_upload_revision_score_evbusu(),
            }
            for r in self._sub_evbusu_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "event_bus_subscriber", "entity": "UploadRevision", "rows": sub_evbusu_upload_rows}, indent=2)

@dataclass
class SubmissionsEventBusSubscriberChecksumReceiptRecord:
    """Domain Event Bus Subscriber record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_evbusu_stage: str = "CHECKED"
    revision_num_evbusu: float = 6.5
    sub_evbusu_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "evbusu", "checksum_receipt"])
    sub_evbusu_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_evbusu(self, weight: float = 1.45) -> float:
        """Evaluate evbusu weighted revision_num score for ChecksumReceipt."""
        sub_evbusu_checks_raw = (self.revision_num_evbusu * weight) + 1.5
        sub_evbusu_checks_clamped = max(5.0, min(147.0, sub_evbusu_checks_raw))
        return round(sub_evbusu_checks_clamped, 4)

    def validate_checksum_receipt_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt event_bus_subscriber invariants and revision_num bounds [5.0, 147.0]."""
        sub_evbusu_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_evbusu_checks_issues.append("SUB-evbusu-02: missing checksum_receipt_id")
        if self.revision_num_evbusu < 5.0 or self.revision_num_evbusu > 147.0:
            sub_evbusu_checks_issues.append(f"SUB-evbusu-02: revision_num={self.revision_num_evbusu} outside [5.0, 147.0]")
        if self.submissions_evbusu_stage not in SUB_EVENT_BUS_SUBSCRIBER_STATES:
            sub_evbusu_checks_issues.append(f"SUB-evbusu-02: invalid stage {self.submissions_evbusu_stage}")
        return len(sub_evbusu_checks_issues) == 0, sub_evbusu_checks_issues


class SubmissionsEventBusSubscriberChecksumReceiptProcessor:
    """Domain Event Bus Subscriber processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 147
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.45

    def __init__(self):
        self._sub_evbusu_checks_registry: Dict[str, SubmissionsEventBusSubscriberChecksumReceiptRecord] = {}
        self._sub_evbusu_checks_audit: List[str] = []

    def upsert_checksum_receipt_evbusu(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsEventBusSubscriberChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in event_bus_subscriber."""
        sub_evbusu_checks_rec = SubmissionsEventBusSubscriberChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_evbusu_stage=stage,
            revision_num_evbusu=float(value),
        )
        self._sub_evbusu_checks_registry[rec_id] = sub_evbusu_checks_rec
        self._sub_evbusu_checks_audit.append(f"SUB:evbusu:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_evbusu_checks_rec

    def entropy_checksum_receipt_buckets(self, sub_evbusu_checks_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ChecksumReceipt."""
        if not sub_evbusu_checks_points:
            return {"entity": "ChecksumReceipt", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        sub_evbusu_checks_lo, sub_evbusu_checks_hi = min(sub_evbusu_checks_points), max(sub_evbusu_checks_points)
        sub_evbusu_checks_span = (sub_evbusu_checks_hi - sub_evbusu_checks_lo) or 1.0
        sub_evbusu_checks_hist = [0] * bins
        for sub_evbusu_checks_p in sub_evbusu_checks_points:
            sub_evbusu_checks_bi = min(bins - 1, int(((sub_evbusu_checks_p - sub_evbusu_checks_lo) / sub_evbusu_checks_span) * bins))
            sub_evbusu_checks_hist[sub_evbusu_checks_bi] += 1
        sub_evbusu_checks_tot = float(len(sub_evbusu_checks_points))
        sub_evbusu_checks_ent = -sum((c / sub_evbusu_checks_tot) * math.log2(c / sub_evbusu_checks_tot) for c in sub_evbusu_checks_hist if c > 0)
        return {
            "entity": "ChecksumReceipt",
            "bins": sub_evbusu_checks_hist,
            "entropy": round(sub_evbusu_checks_ent, 4),
        }

    def filter_checksum_receipt_above_evbusu(self, min_revision_num: float = 8.5) -> List[SubmissionsEventBusSubscriberChecksumReceiptRecord]:
        """Return ChecksumReceipt records in event_bus_subscriber where revision_num_evbusu >= threshold."""
        return [r for r in self._sub_evbusu_checks_registry.values() if r.revision_num_evbusu >= min_revision_num]

    def export_checksum_receipt_snapshot_evbusu(self) -> str:
        """Serialize ChecksumReceipt event_bus_subscriber registry state as JSON snapshot."""
        sub_evbusu_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_evbusu_stage,
                "revision_num": r.revision_num_evbusu,
                "score": r.compute_checksum_receipt_score_evbusu(),
            }
            for r in self._sub_evbusu_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "event_bus_subscriber", "entity": "ChecksumReceipt", "rows": sub_evbusu_checks_rows}, indent=2)

@dataclass
class SubmissionsEventBusSubscriberInlineNoteRecord:
    """Domain Event Bus Subscriber record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_evbusu_stage: str = "GRADED"
    turnaround_hr_evbusu: float = 16.7
    sub_evbusu_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "evbusu", "inline_note"])
    sub_evbusu_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_evbusu(self, weight: float = 1.62) -> float:
        """Evaluate evbusu weighted turnaround_hr score for InlineNote."""
        sub_evbusu_inline_raw = (self.turnaround_hr_evbusu * weight) + 0.7
        sub_evbusu_inline_clamped = max(16.0, min(176.0, sub_evbusu_inline_raw))
        return round(sub_evbusu_inline_clamped, 4)

    def validate_inline_note_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote event_bus_subscriber invariants and turnaround_hr bounds [16.0, 176.0]."""
        sub_evbusu_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_evbusu_inline_issues.append("SUB-evbusu-03: missing inline_note_id")
        if self.turnaround_hr_evbusu < 16.0 or self.turnaround_hr_evbusu > 176.0:
            sub_evbusu_inline_issues.append(f"SUB-evbusu-03: turnaround_hr={self.turnaround_hr_evbusu} outside [16.0, 176.0]")
        if self.submissions_evbusu_stage not in SUB_EVENT_BUS_SUBSCRIBER_STATES:
            sub_evbusu_inline_issues.append(f"SUB-evbusu-03: invalid stage {self.submissions_evbusu_stage}")
        return len(sub_evbusu_inline_issues) == 0, sub_evbusu_inline_issues


class SubmissionsEventBusSubscriberInlineNoteProcessor:
    """Domain Event Bus Subscriber processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 176
    SUB_INLINE_NOTE_FACTOR = 1.62

    def __init__(self):
        self._sub_evbusu_inline_registry: Dict[str, SubmissionsEventBusSubscriberInlineNoteRecord] = {}
        self._sub_evbusu_inline_audit: List[str] = []

    def upsert_inline_note_evbusu(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsEventBusSubscriberInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in event_bus_subscriber."""
        sub_evbusu_inline_rec = SubmissionsEventBusSubscriberInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_evbusu_stage=stage,
            turnaround_hr_evbusu=float(value),
        )
        self._sub_evbusu_inline_registry[rec_id] = sub_evbusu_inline_rec
        self._sub_evbusu_inline_audit.append(f"SUB:evbusu:InlineNote:{rec_id}={value:.2f}")
        return sub_evbusu_inline_rec

    def evaluate_inline_note_cohort(self, sub_evbusu_inline_samples: List[float]) -> Dict[str, Any]:
        """Compute InlineNote cohort dispersion and z-score outlier count."""
        if not sub_evbusu_inline_samples:
            return {"entity": "InlineNote", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        sub_evbusu_inline_scaled = [round((v * self.SUB_INLINE_NOTE_FACTOR) + 0.7, 4) for v in sub_evbusu_inline_samples]
        sub_evbusu_inline_n = len(sub_evbusu_inline_scaled)
        sub_evbusu_inline_mean = sum(sub_evbusu_inline_scaled) / float(sub_evbusu_inline_n)
        sub_evbusu_inline_var = sum((x - sub_evbusu_inline_mean) ** 2 for x in sub_evbusu_inline_scaled) / float(sub_evbusu_inline_n)
        sub_evbusu_inline_std = math.sqrt(sub_evbusu_inline_var) or 1e-6
        sub_evbusu_inline_outliers = sum(1 for x in sub_evbusu_inline_scaled if abs(x - sub_evbusu_inline_mean) > 2.0 * sub_evbusu_inline_std)
        return {
            "entity": "InlineNote",
            "metric": "turnaround_hr",
            "count": sub_evbusu_inline_n,
            "mean": round(sub_evbusu_inline_mean, 4),
            "std_dev": round(sub_evbusu_inline_std, 4),
            "outliers": sub_evbusu_inline_outliers,
        }

    def filter_inline_note_above_evbusu(self, min_turnaround_hr: float = 23.0) -> List[SubmissionsEventBusSubscriberInlineNoteRecord]:
        """Return InlineNote records in event_bus_subscriber where turnaround_hr_evbusu >= threshold."""
        return [r for r in self._sub_evbusu_inline_registry.values() if r.turnaround_hr_evbusu >= min_turnaround_hr]

    def export_inline_note_snapshot_evbusu(self) -> str:
        """Serialize InlineNote event_bus_subscriber registry state as JSON snapshot."""
        sub_evbusu_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_evbusu_stage,
                "turnaround_hr": r.turnaround_hr_evbusu,
                "score": r.compute_inline_note_score_evbusu(),
            }
            for r in self._sub_evbusu_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "event_bus_subscriber", "entity": "InlineNote", "rows": sub_evbusu_inline_rows}, indent=2)

@dataclass
class SubmissionsEventBusSubscriberLateMarkerRecord:
    """Domain Event Bus Subscriber record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_evbusu_stage: str = "RETURNED"
    late_hours_evbusu: float = 6.6
    sub_evbusu_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "evbusu", "late_marker"])
    sub_evbusu_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_evbusu(self, weight: float = 1.79) -> float:
        """Evaluate evbusu weighted late_hours score for LateMarker."""
        sub_evbusu_late_m_raw = (self.late_hours_evbusu * weight) + 4.6
        sub_evbusu_late_m_clamped = max(2.0, min(55.0, sub_evbusu_late_m_raw))
        return round(sub_evbusu_late_m_clamped, 4)

    def validate_late_marker_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker event_bus_subscriber invariants and late_hours bounds [2.0, 55.0]."""
        sub_evbusu_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_evbusu_late_m_issues.append("SUB-evbusu-04: missing late_marker_id")
        if self.late_hours_evbusu < 2.0 or self.late_hours_evbusu > 55.0:
            sub_evbusu_late_m_issues.append(f"SUB-evbusu-04: late_hours={self.late_hours_evbusu} outside [2.0, 55.0]")
        if self.submissions_evbusu_stage not in SUB_EVENT_BUS_SUBSCRIBER_STATES:
            sub_evbusu_late_m_issues.append(f"SUB-evbusu-04: invalid stage {self.submissions_evbusu_stage}")
        return len(sub_evbusu_late_m_issues) == 0, sub_evbusu_late_m_issues


class SubmissionsEventBusSubscriberLateMarkerProcessor:
    """Domain Event Bus Subscriber processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 55
    SUB_LATE_MARKER_FACTOR = 1.79

    def __init__(self):
        self._sub_evbusu_late_m_registry: Dict[str, SubmissionsEventBusSubscriberLateMarkerRecord] = {}
        self._sub_evbusu_late_m_audit: List[str] = []

    def upsert_late_marker_evbusu(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsEventBusSubscriberLateMarkerRecord:
        """Create or update LateMarker record with late_hours in event_bus_subscriber."""
        sub_evbusu_late_m_rec = SubmissionsEventBusSubscriberLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_evbusu_stage=stage,
            late_hours_evbusu=float(value),
        )
        self._sub_evbusu_late_m_registry[rec_id] = sub_evbusu_late_m_rec
        self._sub_evbusu_late_m_audit.append(f"SUB:evbusu:LateMarker:{rec_id}={value:.2f}")
        return sub_evbusu_late_m_rec

    def smooth_late_marker_series(self, sub_evbusu_late_m_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over LateMarker late_hours time series."""
        if not sub_evbusu_late_m_series:
            return {"entity": "LateMarker", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        sub_evbusu_late_m_ema = sub_evbusu_late_m_series[0] * self.SUB_LATE_MARKER_FACTOR
        sub_evbusu_late_m_prev = sub_evbusu_late_m_ema
        for sub_evbusu_late_m_pt in sub_evbusu_late_m_series[1:]:
            sub_evbusu_late_m_prev = sub_evbusu_late_m_ema
            sub_evbusu_late_m_adj = (sub_evbusu_late_m_pt * self.SUB_LATE_MARKER_FACTOR) + 4.6
            sub_evbusu_late_m_ema = (alpha * sub_evbusu_late_m_adj) + ((1.0 - alpha) * sub_evbusu_late_m_ema)
        return {
            "entity": "LateMarker",
            "metric": "late_hours",
            "ema": round(sub_evbusu_late_m_ema, 4),
            "slope": round(sub_evbusu_late_m_ema - sub_evbusu_late_m_prev, 4),
        }

    def filter_late_marker_above_evbusu(self, min_late_hours: float = 12.5) -> List[SubmissionsEventBusSubscriberLateMarkerRecord]:
        """Return LateMarker records in event_bus_subscriber where late_hours_evbusu >= threshold."""
        return [r for r in self._sub_evbusu_late_m_registry.values() if r.late_hours_evbusu >= min_late_hours]

    def export_late_marker_snapshot_evbusu(self) -> str:
        """Serialize LateMarker event_bus_subscriber registry state as JSON snapshot."""
        sub_evbusu_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_evbusu_stage,
                "late_hours": r.late_hours_evbusu,
                "score": r.compute_late_marker_score_evbusu(),
            }
            for r in self._sub_evbusu_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "event_bus_subscriber", "entity": "LateMarker", "rows": sub_evbusu_late_m_rows}, indent=2)

@dataclass
class SubmissionsEventBusSubscriberArchiveBundleRecord:
    """Domain Event Bus Subscriber record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_evbusu_stage: str = "UPLOADED"
    file_kb_evbusu: float = 16.8
    sub_evbusu_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "evbusu", "archive_bundle"])
    sub_evbusu_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_evbusu(self, weight: float = 1.11) -> float:
        """Evaluate evbusu weighted file_kb score for ArchiveBundle."""
        sub_evbusu_archiv_raw = (self.file_kb_evbusu * weight) + 3.8
        sub_evbusu_archiv_clamped = max(13.0, min(84.0, sub_evbusu_archiv_raw))
        return round(sub_evbusu_archiv_clamped, 4)

    def validate_archive_bundle_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle event_bus_subscriber invariants and file_kb bounds [13.0, 84.0]."""
        sub_evbusu_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_evbusu_archiv_issues.append("SUB-evbusu-05: missing archive_bundle_id")
        if self.file_kb_evbusu < 13.0 or self.file_kb_evbusu > 84.0:
            sub_evbusu_archiv_issues.append(f"SUB-evbusu-05: file_kb={self.file_kb_evbusu} outside [13.0, 84.0]")
        if self.submissions_evbusu_stage not in SUB_EVENT_BUS_SUBSCRIBER_STATES:
            sub_evbusu_archiv_issues.append(f"SUB-evbusu-05: invalid stage {self.submissions_evbusu_stage}")
        return len(sub_evbusu_archiv_issues) == 0, sub_evbusu_archiv_issues


class SubmissionsEventBusSubscriberArchiveBundleProcessor:
    """Domain Event Bus Subscriber processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 84
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.11

    def __init__(self):
        self._sub_evbusu_archiv_registry: Dict[str, SubmissionsEventBusSubscriberArchiveBundleRecord] = {}
        self._sub_evbusu_archiv_audit: List[str] = []

    def upsert_archive_bundle_evbusu(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsEventBusSubscriberArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in event_bus_subscriber."""
        sub_evbusu_archiv_rec = SubmissionsEventBusSubscriberArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_evbusu_stage=stage,
            file_kb_evbusu=float(value),
        )
        self._sub_evbusu_archiv_registry[rec_id] = sub_evbusu_archiv_rec
        self._sub_evbusu_archiv_audit.append(f"SUB:evbusu:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_evbusu_archiv_rec

    def quantiles_archive_bundle_band(self, sub_evbusu_archiv_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ArchiveBundle file_kb."""
        if not sub_evbusu_archiv_values:
            return {"entity": "ArchiveBundle", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_evbusu_archiv_sorted = sorted(round(v * self.SUB_ARCHIVE_BUNDLE_FACTOR + 3.8, 4) for v in sub_evbusu_archiv_values)
        sub_evbusu_archiv_k = len(sub_evbusu_archiv_sorted) - 1
        sub_evbusu_archiv_p25 = sub_evbusu_archiv_sorted[int(0.25 * sub_evbusu_archiv_k)]
        sub_evbusu_archiv_p50 = sub_evbusu_archiv_sorted[int(0.50 * sub_evbusu_archiv_k)]
        sub_evbusu_archiv_p90 = sub_evbusu_archiv_sorted[int(0.90 * sub_evbusu_archiv_k)]
        return {
            "entity": "ArchiveBundle",
            "metric": "file_kb",
            "p25": sub_evbusu_archiv_p25,
            "p50": sub_evbusu_archiv_p50,
            "p90": sub_evbusu_archiv_p90,
        }

    def filter_archive_bundle_above_evbusu(self, min_file_kb: float = 27.0) -> List[SubmissionsEventBusSubscriberArchiveBundleRecord]:
        """Return ArchiveBundle records in event_bus_subscriber where file_kb_evbusu >= threshold."""
        return [r for r in self._sub_evbusu_archiv_registry.values() if r.file_kb_evbusu >= min_file_kb]

    def export_archive_bundle_snapshot_evbusu(self) -> str:
        """Serialize ArchiveBundle event_bus_subscriber registry state as JSON snapshot."""
        sub_evbusu_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_evbusu_stage,
                "file_kb": r.file_kb_evbusu,
                "score": r.compute_archive_bundle_score_evbusu(),
            }
            for r in self._sub_evbusu_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "event_bus_subscriber", "entity": "ArchiveBundle", "rows": sub_evbusu_archiv_rows}, indent=2)

@dataclass
class SubmissionsEventBusSubscriberRubricLinkRecord:
    """Domain Event Bus Subscriber record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_evbusu_stage: str = "CHECKED"
    revision_num_evbusu: float = 27.0
    sub_evbusu_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "evbusu", "rubric_link"])
    sub_evbusu_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_evbusu(self, weight: float = 1.28) -> float:
        """Evaluate evbusu weighted revision_num score for RubricLink."""
        sub_evbusu_rubric_raw = (self.revision_num_evbusu * weight) + 3.0
        sub_evbusu_rubric_clamped = max(24.0, min(113.0, sub_evbusu_rubric_raw))
        return round(sub_evbusu_rubric_clamped, 4)

    def validate_rubric_link_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink event_bus_subscriber invariants and revision_num bounds [24.0, 113.0]."""
        sub_evbusu_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_evbusu_rubric_issues.append("SUB-evbusu-06: missing rubric_link_id")
        if self.revision_num_evbusu < 24.0 or self.revision_num_evbusu > 113.0:
            sub_evbusu_rubric_issues.append(f"SUB-evbusu-06: revision_num={self.revision_num_evbusu} outside [24.0, 113.0]")
        if self.submissions_evbusu_stage not in SUB_EVENT_BUS_SUBSCRIBER_STATES:
            sub_evbusu_rubric_issues.append(f"SUB-evbusu-06: invalid stage {self.submissions_evbusu_stage}")
        return len(sub_evbusu_rubric_issues) == 0, sub_evbusu_rubric_issues


class SubmissionsEventBusSubscriberRubricLinkProcessor:
    """Domain Event Bus Subscriber processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 113
    SUB_RUBRIC_LINK_FACTOR = 1.28

    def __init__(self):
        self._sub_evbusu_rubric_registry: Dict[str, SubmissionsEventBusSubscriberRubricLinkRecord] = {}
        self._sub_evbusu_rubric_audit: List[str] = []

    def upsert_rubric_link_evbusu(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsEventBusSubscriberRubricLinkRecord:
        """Create or update RubricLink record with revision_num in event_bus_subscriber."""
        sub_evbusu_rubric_rec = SubmissionsEventBusSubscriberRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_evbusu_stage=stage,
            revision_num_evbusu=float(value),
        )
        self._sub_evbusu_rubric_registry[rec_id] = sub_evbusu_rubric_rec
        self._sub_evbusu_rubric_audit.append(f"SUB:evbusu:RubricLink:{rec_id}={value:.2f}")
        return sub_evbusu_rubric_rec

    def audit_rubric_link_drift(self, sub_evbusu_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricLink threshold drift and integrity digest."""
        sub_evbusu_rubric_breaches = [x for x in sub_evbusu_rubric_obs if x < 24.0 or x > 113.0]
        sub_evbusu_rubric_digest_src = f"SUB:evbusu:RubricLink:{len(sub_evbusu_rubric_obs)}:{len(sub_evbusu_rubric_breaches)}"
        sub_evbusu_rubric_digest = hashlib.sha256(sub_evbusu_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_evbusu_rubric_ratio = round(len(sub_evbusu_rubric_breaches) / float(len(sub_evbusu_rubric_obs)), 4) if sub_evbusu_rubric_obs else 0.0
        return {
            "entity": "RubricLink",
            "total": len(sub_evbusu_rubric_obs),
            "breaches": len(sub_evbusu_rubric_breaches),
            "breach_ratio": sub_evbusu_rubric_ratio,
            "digest": sub_evbusu_rubric_digest,
        }

    def filter_rubric_link_above_evbusu(self, min_revision_num: float = 41.5) -> List[SubmissionsEventBusSubscriberRubricLinkRecord]:
        """Return RubricLink records in event_bus_subscriber where revision_num_evbusu >= threshold."""
        return [r for r in self._sub_evbusu_rubric_registry.values() if r.revision_num_evbusu >= min_revision_num]

    def export_rubric_link_snapshot_evbusu(self) -> str:
        """Serialize RubricLink event_bus_subscriber registry state as JSON snapshot."""
        sub_evbusu_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_evbusu_stage,
                "revision_num": r.revision_num_evbusu,
                "score": r.compute_rubric_link_score_evbusu(),
            }
            for r in self._sub_evbusu_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "event_bus_subscriber", "entity": "RubricLink", "rows": sub_evbusu_rubric_rows}, indent=2)
