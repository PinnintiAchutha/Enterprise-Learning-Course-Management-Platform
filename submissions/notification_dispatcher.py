"""Enterprise LMS Submissions: Alert & Notification Dispatcher.

Domain Code: SUB | Module: submissions.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
SUB_NOTIFICATION_DISPATCHER_SEED = 466
SUB_NOTIFICATION_DISPATCHER_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_NOTIFICATION_DISPATCHER_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsNotificationDispatcherDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.41
    revision_num: float = 1.8
    turnaround_hr: float = 26.0
    late_hours: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_notification_dispatcher_466"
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

class SubmissionsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 166):
        self.capacity = capacity
        self._submissions_notification_dispatcher_items: Dict[str, SubmissionsNotificationDispatcherDescriptor] = {}
        self._submissions_notification_dispatcher_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsNotificationDispatcherDescriptor) -> SubmissionsNotificationDispatcherDescriptor:
        """Register UploadRevision descriptor inside Submissions notification_dispatcher."""
        uid = item.submissions_uid
        self._submissions_notification_dispatcher_items[uid] = item
        self._submissions_notification_dispatcher_events.append(f"SUB:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_notification_dispatcher_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "notification_dispatcher", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsNotificationDispatcherUploadRevisionRecord:
    """Alert & Notification Dispatcher record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_nodi_stage: str = "UPLOADED"
    file_kb_nodi: float = 20.5
    sub_nodi_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "nodi", "upload_revision"])
    sub_nodi_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_nodi(self, weight: float = 1.41) -> float:
        """Evaluate nodi weighted file_kb score for UploadRevision."""
        sub_nodi_upload_raw = (self.file_kb_nodi * weight) + 3.5
        sub_nodi_upload_clamped = max(17.0, min(66.0, sub_nodi_upload_raw))
        return round(sub_nodi_upload_clamped, 4)

    def validate_upload_revision_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision notification_dispatcher invariants and file_kb bounds [17.0, 66.0]."""
        sub_nodi_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_nodi_upload_issues.append("SUB-nodi-01: missing upload_revision_id")
        if self.file_kb_nodi < 17.0 or self.file_kb_nodi > 66.0:
            sub_nodi_upload_issues.append(f"SUB-nodi-01: file_kb={self.file_kb_nodi} outside [17.0, 66.0]")
        if self.submissions_nodi_stage not in SUB_NOTIFICATION_DISPATCHER_STATES:
            sub_nodi_upload_issues.append(f"SUB-nodi-01: invalid stage {self.submissions_nodi_stage}")
        return len(sub_nodi_upload_issues) == 0, sub_nodi_upload_issues


class SubmissionsNotificationDispatcherUploadRevisionProcessor:
    """Alert & Notification Dispatcher processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 66
    SUB_UPLOAD_REVISION_FACTOR = 1.41

    def __init__(self):
        self._sub_nodi_upload_registry: Dict[str, SubmissionsNotificationDispatcherUploadRevisionRecord] = {}
        self._sub_nodi_upload_audit: List[str] = []

    def upsert_upload_revision_nodi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsNotificationDispatcherUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in notification_dispatcher."""
        sub_nodi_upload_rec = SubmissionsNotificationDispatcherUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_nodi_stage=stage,
            file_kb_nodi=float(value),
        )
        self._sub_nodi_upload_registry[rec_id] = sub_nodi_upload_rec
        self._sub_nodi_upload_audit.append(f"SUB:nodi:UploadRevision:{rec_id}={value:.2f}")
        return sub_nodi_upload_rec

    def quantiles_upload_revision_band(self, sub_nodi_upload_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for UploadRevision file_kb."""
        if not sub_nodi_upload_values:
            return {"entity": "UploadRevision", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_nodi_upload_sorted = sorted(round(v * self.SUB_UPLOAD_REVISION_FACTOR + 3.5, 4) for v in sub_nodi_upload_values)
        sub_nodi_upload_k = len(sub_nodi_upload_sorted) - 1
        sub_nodi_upload_p25 = sub_nodi_upload_sorted[int(0.25 * sub_nodi_upload_k)]
        sub_nodi_upload_p50 = sub_nodi_upload_sorted[int(0.50 * sub_nodi_upload_k)]
        sub_nodi_upload_p90 = sub_nodi_upload_sorted[int(0.90 * sub_nodi_upload_k)]
        return {
            "entity": "UploadRevision",
            "metric": "file_kb",
            "p25": sub_nodi_upload_p25,
            "p50": sub_nodi_upload_p50,
            "p90": sub_nodi_upload_p90,
        }

    def filter_upload_revision_above_nodi(self, min_file_kb: float = 17.0) -> List[SubmissionsNotificationDispatcherUploadRevisionRecord]:
        """Return UploadRevision records in notification_dispatcher where file_kb_nodi >= threshold."""
        return [r for r in self._sub_nodi_upload_registry.values() if r.file_kb_nodi >= min_file_kb]

    def export_upload_revision_snapshot_nodi(self) -> str:
        """Serialize UploadRevision notification_dispatcher registry state as JSON snapshot."""
        sub_nodi_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_nodi_stage,
                "file_kb": r.file_kb_nodi,
                "score": r.compute_upload_revision_score_nodi(),
            }
            for r in self._sub_nodi_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "notification_dispatcher", "entity": "UploadRevision", "rows": sub_nodi_upload_rows}, indent=2)

@dataclass
class SubmissionsNotificationDispatcherChecksumReceiptRecord:
    """Alert & Notification Dispatcher record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_nodi_stage: str = "CHECKED"
    revision_num_nodi: float = 6.1
    sub_nodi_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "nodi", "checksum_receipt"])
    sub_nodi_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_nodi(self, weight: float = 1.58) -> float:
        """Evaluate nodi weighted revision_num score for ChecksumReceipt."""
        sub_nodi_checks_raw = (self.revision_num_nodi * weight) + 3.1
        sub_nodi_checks_clamped = max(3.0, min(95.0, sub_nodi_checks_raw))
        return round(sub_nodi_checks_clamped, 4)

    def validate_checksum_receipt_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt notification_dispatcher invariants and revision_num bounds [3.0, 95.0]."""
        sub_nodi_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_nodi_checks_issues.append("SUB-nodi-02: missing checksum_receipt_id")
        if self.revision_num_nodi < 3.0 or self.revision_num_nodi > 95.0:
            sub_nodi_checks_issues.append(f"SUB-nodi-02: revision_num={self.revision_num_nodi} outside [3.0, 95.0]")
        if self.submissions_nodi_stage not in SUB_NOTIFICATION_DISPATCHER_STATES:
            sub_nodi_checks_issues.append(f"SUB-nodi-02: invalid stage {self.submissions_nodi_stage}")
        return len(sub_nodi_checks_issues) == 0, sub_nodi_checks_issues


class SubmissionsNotificationDispatcherChecksumReceiptProcessor:
    """Alert & Notification Dispatcher processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 95
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.58

    def __init__(self):
        self._sub_nodi_checks_registry: Dict[str, SubmissionsNotificationDispatcherChecksumReceiptRecord] = {}
        self._sub_nodi_checks_audit: List[str] = []

    def upsert_checksum_receipt_nodi(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsNotificationDispatcherChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in notification_dispatcher."""
        sub_nodi_checks_rec = SubmissionsNotificationDispatcherChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_nodi_stage=stage,
            revision_num_nodi=float(value),
        )
        self._sub_nodi_checks_registry[rec_id] = sub_nodi_checks_rec
        self._sub_nodi_checks_audit.append(f"SUB:nodi:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_nodi_checks_rec

    def audit_checksum_receipt_drift(self, sub_nodi_checks_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ChecksumReceipt threshold drift and integrity digest."""
        sub_nodi_checks_breaches = [x for x in sub_nodi_checks_obs if x < 3.0 or x > 95.0]
        sub_nodi_checks_digest_src = f"SUB:nodi:ChecksumReceipt:{len(sub_nodi_checks_obs)}:{len(sub_nodi_checks_breaches)}"
        sub_nodi_checks_digest = hashlib.sha256(sub_nodi_checks_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_nodi_checks_ratio = round(len(sub_nodi_checks_breaches) / float(len(sub_nodi_checks_obs)), 4) if sub_nodi_checks_obs else 0.0
        return {
            "entity": "ChecksumReceipt",
            "total": len(sub_nodi_checks_obs),
            "breaches": len(sub_nodi_checks_breaches),
            "breach_ratio": sub_nodi_checks_ratio,
            "digest": sub_nodi_checks_digest,
        }

    def filter_checksum_receipt_above_nodi(self, min_revision_num: float = 6.5) -> List[SubmissionsNotificationDispatcherChecksumReceiptRecord]:
        """Return ChecksumReceipt records in notification_dispatcher where revision_num_nodi >= threshold."""
        return [r for r in self._sub_nodi_checks_registry.values() if r.revision_num_nodi >= min_revision_num]

    def export_checksum_receipt_snapshot_nodi(self) -> str:
        """Serialize ChecksumReceipt notification_dispatcher registry state as JSON snapshot."""
        sub_nodi_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_nodi_stage,
                "revision_num": r.revision_num_nodi,
                "score": r.compute_checksum_receipt_score_nodi(),
            }
            for r in self._sub_nodi_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "notification_dispatcher", "entity": "ChecksumReceipt", "rows": sub_nodi_checks_rows}, indent=2)

@dataclass
class SubmissionsNotificationDispatcherInlineNoteRecord:
    """Alert & Notification Dispatcher record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_nodi_stage: str = "GRADED"
    turnaround_hr_nodi: float = 16.7
    sub_nodi_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "nodi", "inline_note"])
    sub_nodi_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_nodi(self, weight: float = 1.75) -> float:
        """Evaluate nodi weighted turnaround_hr score for InlineNote."""
        sub_nodi_inline_raw = (self.turnaround_hr_nodi * weight) + 2.7
        sub_nodi_inline_clamped = max(14.0, min(124.0, sub_nodi_inline_raw))
        return round(sub_nodi_inline_clamped, 4)

    def validate_inline_note_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote notification_dispatcher invariants and turnaround_hr bounds [14.0, 124.0]."""
        sub_nodi_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_nodi_inline_issues.append("SUB-nodi-03: missing inline_note_id")
        if self.turnaround_hr_nodi < 14.0 or self.turnaround_hr_nodi > 124.0:
            sub_nodi_inline_issues.append(f"SUB-nodi-03: turnaround_hr={self.turnaround_hr_nodi} outside [14.0, 124.0]")
        if self.submissions_nodi_stage not in SUB_NOTIFICATION_DISPATCHER_STATES:
            sub_nodi_inline_issues.append(f"SUB-nodi-03: invalid stage {self.submissions_nodi_stage}")
        return len(sub_nodi_inline_issues) == 0, sub_nodi_inline_issues


class SubmissionsNotificationDispatcherInlineNoteProcessor:
    """Alert & Notification Dispatcher processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 124
    SUB_INLINE_NOTE_FACTOR = 1.75

    def __init__(self):
        self._sub_nodi_inline_registry: Dict[str, SubmissionsNotificationDispatcherInlineNoteRecord] = {}
        self._sub_nodi_inline_audit: List[str] = []

    def upsert_inline_note_nodi(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsNotificationDispatcherInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in notification_dispatcher."""
        sub_nodi_inline_rec = SubmissionsNotificationDispatcherInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_nodi_stage=stage,
            turnaround_hr_nodi=float(value),
        )
        self._sub_nodi_inline_registry[rec_id] = sub_nodi_inline_rec
        self._sub_nodi_inline_audit.append(f"SUB:nodi:InlineNote:{rec_id}={value:.2f}")
        return sub_nodi_inline_rec

    def entropy_inline_note_buckets(self, sub_nodi_inline_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for InlineNote."""
        if not sub_nodi_inline_points:
            return {"entity": "InlineNote", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        sub_nodi_inline_lo, sub_nodi_inline_hi = min(sub_nodi_inline_points), max(sub_nodi_inline_points)
        sub_nodi_inline_span = (sub_nodi_inline_hi - sub_nodi_inline_lo) or 1.0
        sub_nodi_inline_hist = [0] * bins
        for sub_nodi_inline_p in sub_nodi_inline_points:
            sub_nodi_inline_bi = min(bins - 1, int(((sub_nodi_inline_p - sub_nodi_inline_lo) / sub_nodi_inline_span) * bins))
            sub_nodi_inline_hist[sub_nodi_inline_bi] += 1
        sub_nodi_inline_tot = float(len(sub_nodi_inline_points))
        sub_nodi_inline_ent = -sum((c / sub_nodi_inline_tot) * math.log2(c / sub_nodi_inline_tot) for c in sub_nodi_inline_hist if c > 0)
        return {
            "entity": "InlineNote",
            "bins": sub_nodi_inline_hist,
            "entropy": round(sub_nodi_inline_ent, 4),
        }

    def filter_inline_note_above_nodi(self, min_turnaround_hr: float = 21.0) -> List[SubmissionsNotificationDispatcherInlineNoteRecord]:
        """Return InlineNote records in notification_dispatcher where turnaround_hr_nodi >= threshold."""
        return [r for r in self._sub_nodi_inline_registry.values() if r.turnaround_hr_nodi >= min_turnaround_hr]

    def export_inline_note_snapshot_nodi(self) -> str:
        """Serialize InlineNote notification_dispatcher registry state as JSON snapshot."""
        sub_nodi_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_nodi_stage,
                "turnaround_hr": r.turnaround_hr_nodi,
                "score": r.compute_inline_note_score_nodi(),
            }
            for r in self._sub_nodi_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "notification_dispatcher", "entity": "InlineNote", "rows": sub_nodi_inline_rows}, indent=2)

@dataclass
class SubmissionsNotificationDispatcherLateMarkerRecord:
    """Alert & Notification Dispatcher record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_nodi_stage: str = "RETURNED"
    late_hours_nodi: float = 27.3
    sub_nodi_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "nodi", "late_marker"])
    sub_nodi_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_nodi(self, weight: float = 1.07) -> float:
        """Evaluate nodi weighted late_hours score for LateMarker."""
        sub_nodi_late_m_raw = (self.late_hours_nodi * weight) + 2.3
        sub_nodi_late_m_clamped = max(25.0, min(153.0, sub_nodi_late_m_raw))
        return round(sub_nodi_late_m_clamped, 4)

    def validate_late_marker_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker notification_dispatcher invariants and late_hours bounds [25.0, 153.0]."""
        sub_nodi_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_nodi_late_m_issues.append("SUB-nodi-04: missing late_marker_id")
        if self.late_hours_nodi < 25.0 or self.late_hours_nodi > 153.0:
            sub_nodi_late_m_issues.append(f"SUB-nodi-04: late_hours={self.late_hours_nodi} outside [25.0, 153.0]")
        if self.submissions_nodi_stage not in SUB_NOTIFICATION_DISPATCHER_STATES:
            sub_nodi_late_m_issues.append(f"SUB-nodi-04: invalid stage {self.submissions_nodi_stage}")
        return len(sub_nodi_late_m_issues) == 0, sub_nodi_late_m_issues


class SubmissionsNotificationDispatcherLateMarkerProcessor:
    """Alert & Notification Dispatcher processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 153
    SUB_LATE_MARKER_FACTOR = 1.07

    def __init__(self):
        self._sub_nodi_late_m_registry: Dict[str, SubmissionsNotificationDispatcherLateMarkerRecord] = {}
        self._sub_nodi_late_m_audit: List[str] = []

    def upsert_late_marker_nodi(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsNotificationDispatcherLateMarkerRecord:
        """Create or update LateMarker record with late_hours in notification_dispatcher."""
        sub_nodi_late_m_rec = SubmissionsNotificationDispatcherLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_nodi_stage=stage,
            late_hours_nodi=float(value),
        )
        self._sub_nodi_late_m_registry[rec_id] = sub_nodi_late_m_rec
        self._sub_nodi_late_m_audit.append(f"SUB:nodi:LateMarker:{rec_id}={value:.2f}")
        return sub_nodi_late_m_rec

    def evaluate_late_marker_cohort(self, sub_nodi_late_m_samples: List[float]) -> Dict[str, Any]:
        """Compute LateMarker cohort dispersion and z-score outlier count."""
        if not sub_nodi_late_m_samples:
            return {"entity": "LateMarker", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        sub_nodi_late_m_scaled = [round((v * self.SUB_LATE_MARKER_FACTOR) + 2.3, 4) for v in sub_nodi_late_m_samples]
        sub_nodi_late_m_n = len(sub_nodi_late_m_scaled)
        sub_nodi_late_m_mean = sum(sub_nodi_late_m_scaled) / float(sub_nodi_late_m_n)
        sub_nodi_late_m_var = sum((x - sub_nodi_late_m_mean) ** 2 for x in sub_nodi_late_m_scaled) / float(sub_nodi_late_m_n)
        sub_nodi_late_m_std = math.sqrt(sub_nodi_late_m_var) or 1e-6
        sub_nodi_late_m_outliers = sum(1 for x in sub_nodi_late_m_scaled if abs(x - sub_nodi_late_m_mean) > 2.0 * sub_nodi_late_m_std)
        return {
            "entity": "LateMarker",
            "metric": "late_hours",
            "count": sub_nodi_late_m_n,
            "mean": round(sub_nodi_late_m_mean, 4),
            "std_dev": round(sub_nodi_late_m_std, 4),
            "outliers": sub_nodi_late_m_outliers,
        }

    def filter_late_marker_above_nodi(self, min_late_hours: float = 35.5) -> List[SubmissionsNotificationDispatcherLateMarkerRecord]:
        """Return LateMarker records in notification_dispatcher where late_hours_nodi >= threshold."""
        return [r for r in self._sub_nodi_late_m_registry.values() if r.late_hours_nodi >= min_late_hours]

    def export_late_marker_snapshot_nodi(self) -> str:
        """Serialize LateMarker notification_dispatcher registry state as JSON snapshot."""
        sub_nodi_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_nodi_stage,
                "late_hours": r.late_hours_nodi,
                "score": r.compute_late_marker_score_nodi(),
            }
            for r in self._sub_nodi_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "notification_dispatcher", "entity": "LateMarker", "rows": sub_nodi_late_m_rows}, indent=2)

@dataclass
class SubmissionsNotificationDispatcherArchiveBundleRecord:
    """Alert & Notification Dispatcher record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_nodi_stage: str = "UPLOADED"
    file_kb_nodi: float = 12.9
    sub_nodi_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "nodi", "archive_bundle"])
    sub_nodi_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_nodi(self, weight: float = 1.24) -> float:
        """Evaluate nodi weighted file_kb score for ArchiveBundle."""
        sub_nodi_archiv_raw = (self.file_kb_nodi * weight) + 1.9
        sub_nodi_archiv_clamped = max(11.0, min(182.0, sub_nodi_archiv_raw))
        return round(sub_nodi_archiv_clamped, 4)

    def validate_archive_bundle_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle notification_dispatcher invariants and file_kb bounds [11.0, 182.0]."""
        sub_nodi_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_nodi_archiv_issues.append("SUB-nodi-05: missing archive_bundle_id")
        if self.file_kb_nodi < 11.0 or self.file_kb_nodi > 182.0:
            sub_nodi_archiv_issues.append(f"SUB-nodi-05: file_kb={self.file_kb_nodi} outside [11.0, 182.0]")
        if self.submissions_nodi_stage not in SUB_NOTIFICATION_DISPATCHER_STATES:
            sub_nodi_archiv_issues.append(f"SUB-nodi-05: invalid stage {self.submissions_nodi_stage}")
        return len(sub_nodi_archiv_issues) == 0, sub_nodi_archiv_issues


class SubmissionsNotificationDispatcherArchiveBundleProcessor:
    """Alert & Notification Dispatcher processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 182
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.24

    def __init__(self):
        self._sub_nodi_archiv_registry: Dict[str, SubmissionsNotificationDispatcherArchiveBundleRecord] = {}
        self._sub_nodi_archiv_audit: List[str] = []

    def upsert_archive_bundle_nodi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsNotificationDispatcherArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in notification_dispatcher."""
        sub_nodi_archiv_rec = SubmissionsNotificationDispatcherArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_nodi_stage=stage,
            file_kb_nodi=float(value),
        )
        self._sub_nodi_archiv_registry[rec_id] = sub_nodi_archiv_rec
        self._sub_nodi_archiv_audit.append(f"SUB:nodi:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_nodi_archiv_rec

    def smooth_archive_bundle_series(self, sub_nodi_archiv_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over ArchiveBundle file_kb time series."""
        if not sub_nodi_archiv_series:
            return {"entity": "ArchiveBundle", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        sub_nodi_archiv_ema = sub_nodi_archiv_series[0] * self.SUB_ARCHIVE_BUNDLE_FACTOR
        sub_nodi_archiv_prev = sub_nodi_archiv_ema
        for sub_nodi_archiv_pt in sub_nodi_archiv_series[1:]:
            sub_nodi_archiv_prev = sub_nodi_archiv_ema
            sub_nodi_archiv_adj = (sub_nodi_archiv_pt * self.SUB_ARCHIVE_BUNDLE_FACTOR) + 1.9
            sub_nodi_archiv_ema = (alpha * sub_nodi_archiv_adj) + ((1.0 - alpha) * sub_nodi_archiv_ema)
        return {
            "entity": "ArchiveBundle",
            "metric": "file_kb",
            "ema": round(sub_nodi_archiv_ema, 4),
            "slope": round(sub_nodi_archiv_ema - sub_nodi_archiv_prev, 4),
        }

    def filter_archive_bundle_above_nodi(self, min_file_kb: float = 25.0) -> List[SubmissionsNotificationDispatcherArchiveBundleRecord]:
        """Return ArchiveBundle records in notification_dispatcher where file_kb_nodi >= threshold."""
        return [r for r in self._sub_nodi_archiv_registry.values() if r.file_kb_nodi >= min_file_kb]

    def export_archive_bundle_snapshot_nodi(self) -> str:
        """Serialize ArchiveBundle notification_dispatcher registry state as JSON snapshot."""
        sub_nodi_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_nodi_stage,
                "file_kb": r.file_kb_nodi,
                "score": r.compute_archive_bundle_score_nodi(),
            }
            for r in self._sub_nodi_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "notification_dispatcher", "entity": "ArchiveBundle", "rows": sub_nodi_archiv_rows}, indent=2)

@dataclass
class SubmissionsNotificationDispatcherRubricLinkRecord:
    """Alert & Notification Dispatcher record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_nodi_stage: str = "CHECKED"
    revision_num_nodi: float = 23.5
    sub_nodi_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "nodi", "rubric_link"])
    sub_nodi_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_nodi(self, weight: float = 1.41) -> float:
        """Evaluate nodi weighted revision_num score for RubricLink."""
        sub_nodi_rubric_raw = (self.revision_num_nodi * weight) + 1.5
        sub_nodi_rubric_clamped = max(22.0, min(61.0, sub_nodi_rubric_raw))
        return round(sub_nodi_rubric_clamped, 4)

    def validate_rubric_link_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink notification_dispatcher invariants and revision_num bounds [22.0, 61.0]."""
        sub_nodi_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_nodi_rubric_issues.append("SUB-nodi-06: missing rubric_link_id")
        if self.revision_num_nodi < 22.0 or self.revision_num_nodi > 61.0:
            sub_nodi_rubric_issues.append(f"SUB-nodi-06: revision_num={self.revision_num_nodi} outside [22.0, 61.0]")
        if self.submissions_nodi_stage not in SUB_NOTIFICATION_DISPATCHER_STATES:
            sub_nodi_rubric_issues.append(f"SUB-nodi-06: invalid stage {self.submissions_nodi_stage}")
        return len(sub_nodi_rubric_issues) == 0, sub_nodi_rubric_issues


class SubmissionsNotificationDispatcherRubricLinkProcessor:
    """Alert & Notification Dispatcher processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 61
    SUB_RUBRIC_LINK_FACTOR = 1.41

    def __init__(self):
        self._sub_nodi_rubric_registry: Dict[str, SubmissionsNotificationDispatcherRubricLinkRecord] = {}
        self._sub_nodi_rubric_audit: List[str] = []

    def upsert_rubric_link_nodi(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsNotificationDispatcherRubricLinkRecord:
        """Create or update RubricLink record with revision_num in notification_dispatcher."""
        sub_nodi_rubric_rec = SubmissionsNotificationDispatcherRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_nodi_stage=stage,
            revision_num_nodi=float(value),
        )
        self._sub_nodi_rubric_registry[rec_id] = sub_nodi_rubric_rec
        self._sub_nodi_rubric_audit.append(f"SUB:nodi:RubricLink:{rec_id}={value:.2f}")
        return sub_nodi_rubric_rec

    def quantiles_rubric_link_band(self, sub_nodi_rubric_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RubricLink revision_num."""
        if not sub_nodi_rubric_values:
            return {"entity": "RubricLink", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_nodi_rubric_sorted = sorted(round(v * self.SUB_RUBRIC_LINK_FACTOR + 1.5, 4) for v in sub_nodi_rubric_values)
        sub_nodi_rubric_k = len(sub_nodi_rubric_sorted) - 1
        sub_nodi_rubric_p25 = sub_nodi_rubric_sorted[int(0.25 * sub_nodi_rubric_k)]
        sub_nodi_rubric_p50 = sub_nodi_rubric_sorted[int(0.50 * sub_nodi_rubric_k)]
        sub_nodi_rubric_p90 = sub_nodi_rubric_sorted[int(0.90 * sub_nodi_rubric_k)]
        return {
            "entity": "RubricLink",
            "metric": "revision_num",
            "p25": sub_nodi_rubric_p25,
            "p50": sub_nodi_rubric_p50,
            "p90": sub_nodi_rubric_p90,
        }

    def filter_rubric_link_above_nodi(self, min_revision_num: float = 39.5) -> List[SubmissionsNotificationDispatcherRubricLinkRecord]:
        """Return RubricLink records in notification_dispatcher where revision_num_nodi >= threshold."""
        return [r for r in self._sub_nodi_rubric_registry.values() if r.revision_num_nodi >= min_revision_num]

    def export_rubric_link_snapshot_nodi(self) -> str:
        """Serialize RubricLink notification_dispatcher registry state as JSON snapshot."""
        sub_nodi_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_nodi_stage,
                "revision_num": r.revision_num_nodi,
                "score": r.compute_rubric_link_score_nodi(),
            }
            for r in self._sub_nodi_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "notification_dispatcher", "entity": "RubricLink", "rows": sub_nodi_rubric_rows}, indent=2)
