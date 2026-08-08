"""Enterprise LMS Submissions: Analytical Report Aggregator.

Domain Code: SUB | Module: submissions.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_REPORT_AGGREGATOR_VERSION = "2.6.9"
SUB_REPORT_AGGREGATOR_SEED = 389
SUB_REPORT_AGGREGATOR_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_REPORT_AGGREGATOR_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsReportAggregatorDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.64
    revision_num: float = 2.45
    turnaround_hr: float = 39.0
    late_hours: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_report_aggregator_389"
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

class SubmissionsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 489):
        self.capacity = capacity
        self._submissions_report_aggregator_items: Dict[str, SubmissionsReportAggregatorDescriptor] = {}
        self._submissions_report_aggregator_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsReportAggregatorDescriptor) -> SubmissionsReportAggregatorDescriptor:
        """Register UploadRevision descriptor inside Submissions report_aggregator."""
        uid = item.submissions_uid
        self._submissions_report_aggregator_items[uid] = item
        self._submissions_report_aggregator_events.append(f"SUB:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_report_aggregator_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "report_aggregator", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "report_aggregator",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsReportAggregatorUploadRevisionRecord:
    """Analytical Report Aggregator record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_reag_stage: str = "UPLOADED"
    file_kb_reag: float = 18.9
    sub_reag_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "reag", "upload_revision"])
    sub_reag_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_reag(self, weight: float = 1.49) -> float:
        """Evaluate reag weighted file_kb score for UploadRevision."""
        sub_reag_upload_raw = (self.file_kb_reag * weight) + 3.9
        sub_reag_upload_clamped = max(15.0, min(139.0, sub_reag_upload_raw))
        return round(sub_reag_upload_clamped, 4)

    def validate_upload_revision_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision report_aggregator invariants and file_kb bounds [15.0, 139.0]."""
        sub_reag_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_reag_upload_issues.append("SUB-reag-01: missing upload_revision_id")
        if self.file_kb_reag < 15.0 or self.file_kb_reag > 139.0:
            sub_reag_upload_issues.append(f"SUB-reag-01: file_kb={self.file_kb_reag} outside [15.0, 139.0]")
        if self.submissions_reag_stage not in SUB_REPORT_AGGREGATOR_STATES:
            sub_reag_upload_issues.append(f"SUB-reag-01: invalid stage {self.submissions_reag_stage}")
        return len(sub_reag_upload_issues) == 0, sub_reag_upload_issues


class SubmissionsReportAggregatorUploadRevisionProcessor:
    """Analytical Report Aggregator processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 139
    SUB_UPLOAD_REVISION_FACTOR = 1.49

    def __init__(self):
        self._sub_reag_upload_registry: Dict[str, SubmissionsReportAggregatorUploadRevisionRecord] = {}
        self._sub_reag_upload_audit: List[str] = []

    def upsert_upload_revision_reag(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsReportAggregatorUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in report_aggregator."""
        sub_reag_upload_rec = SubmissionsReportAggregatorUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_reag_stage=stage,
            file_kb_reag=float(value),
        )
        self._sub_reag_upload_registry[rec_id] = sub_reag_upload_rec
        self._sub_reag_upload_audit.append(f"SUB:reag:UploadRevision:{rec_id}={value:.2f}")
        return sub_reag_upload_rec

    def smooth_upload_revision_series(self, sub_reag_upload_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over UploadRevision file_kb time series."""
        if not sub_reag_upload_series:
            return {"entity": "UploadRevision", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        sub_reag_upload_ema = sub_reag_upload_series[0] * self.SUB_UPLOAD_REVISION_FACTOR
        sub_reag_upload_prev = sub_reag_upload_ema
        for sub_reag_upload_pt in sub_reag_upload_series[1:]:
            sub_reag_upload_prev = sub_reag_upload_ema
            sub_reag_upload_adj = (sub_reag_upload_pt * self.SUB_UPLOAD_REVISION_FACTOR) + 3.9
            sub_reag_upload_ema = (alpha * sub_reag_upload_adj) + ((1.0 - alpha) * sub_reag_upload_ema)
        return {
            "entity": "UploadRevision",
            "metric": "file_kb",
            "ema": round(sub_reag_upload_ema, 4),
            "slope": round(sub_reag_upload_ema - sub_reag_upload_prev, 4),
        }

    def filter_upload_revision_above_reag(self, min_file_kb: float = 15.0) -> List[SubmissionsReportAggregatorUploadRevisionRecord]:
        """Return UploadRevision records in report_aggregator where file_kb_reag >= threshold."""
        return [r for r in self._sub_reag_upload_registry.values() if r.file_kb_reag >= min_file_kb]

    def export_upload_revision_snapshot_reag(self) -> str:
        """Serialize UploadRevision report_aggregator registry state as JSON snapshot."""
        sub_reag_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_reag_stage,
                "file_kb": r.file_kb_reag,
                "score": r.compute_upload_revision_score_reag(),
            }
            for r in self._sub_reag_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "report_aggregator", "entity": "UploadRevision", "rows": sub_reag_upload_rows}, indent=2)

@dataclass
class SubmissionsReportAggregatorChecksumReceiptRecord:
    """Analytical Report Aggregator record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_reag_stage: str = "CHECKED"
    revision_num_reag: float = 1.5
    sub_reag_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "reag", "checksum_receipt"])
    sub_reag_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_reag(self, weight: float = 1.66) -> float:
        """Evaluate reag weighted revision_num score for ChecksumReceipt."""
        sub_reag_checks_raw = (self.revision_num_reag * weight) + 0.5
        sub_reag_checks_clamped = max(1.0, min(168.0, sub_reag_checks_raw))
        return round(sub_reag_checks_clamped, 4)

    def validate_checksum_receipt_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt report_aggregator invariants and revision_num bounds [1.0, 168.0]."""
        sub_reag_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_reag_checks_issues.append("SUB-reag-02: missing checksum_receipt_id")
        if self.revision_num_reag < 1.0 or self.revision_num_reag > 168.0:
            sub_reag_checks_issues.append(f"SUB-reag-02: revision_num={self.revision_num_reag} outside [1.0, 168.0]")
        if self.submissions_reag_stage not in SUB_REPORT_AGGREGATOR_STATES:
            sub_reag_checks_issues.append(f"SUB-reag-02: invalid stage {self.submissions_reag_stage}")
        return len(sub_reag_checks_issues) == 0, sub_reag_checks_issues


class SubmissionsReportAggregatorChecksumReceiptProcessor:
    """Analytical Report Aggregator processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 168
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.66

    def __init__(self):
        self._sub_reag_checks_registry: Dict[str, SubmissionsReportAggregatorChecksumReceiptRecord] = {}
        self._sub_reag_checks_audit: List[str] = []

    def upsert_checksum_receipt_reag(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsReportAggregatorChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in report_aggregator."""
        sub_reag_checks_rec = SubmissionsReportAggregatorChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_reag_stage=stage,
            revision_num_reag=float(value),
        )
        self._sub_reag_checks_registry[rec_id] = sub_reag_checks_rec
        self._sub_reag_checks_audit.append(f"SUB:reag:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_reag_checks_rec

    def quantiles_checksum_receipt_band(self, sub_reag_checks_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ChecksumReceipt revision_num."""
        if not sub_reag_checks_values:
            return {"entity": "ChecksumReceipt", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_reag_checks_sorted = sorted(round(v * self.SUB_CHECKSUM_RECEIPT_FACTOR + 0.5, 4) for v in sub_reag_checks_values)
        sub_reag_checks_k = len(sub_reag_checks_sorted) - 1
        sub_reag_checks_p25 = sub_reag_checks_sorted[int(0.25 * sub_reag_checks_k)]
        sub_reag_checks_p50 = sub_reag_checks_sorted[int(0.50 * sub_reag_checks_k)]
        sub_reag_checks_p90 = sub_reag_checks_sorted[int(0.90 * sub_reag_checks_k)]
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "p25": sub_reag_checks_p25,
            "p50": sub_reag_checks_p50,
            "p90": sub_reag_checks_p90,
        }

    def filter_checksum_receipt_above_reag(self, min_revision_num: float = 4.5) -> List[SubmissionsReportAggregatorChecksumReceiptRecord]:
        """Return ChecksumReceipt records in report_aggregator where revision_num_reag >= threshold."""
        return [r for r in self._sub_reag_checks_registry.values() if r.revision_num_reag >= min_revision_num]

    def export_checksum_receipt_snapshot_reag(self) -> str:
        """Serialize ChecksumReceipt report_aggregator registry state as JSON snapshot."""
        sub_reag_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_reag_stage,
                "revision_num": r.revision_num_reag,
                "score": r.compute_checksum_receipt_score_reag(),
            }
            for r in self._sub_reag_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "report_aggregator", "entity": "ChecksumReceipt", "rows": sub_reag_checks_rows}, indent=2)

@dataclass
class SubmissionsReportAggregatorInlineNoteRecord:
    """Analytical Report Aggregator record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_reag_stage: str = "GRADED"
    turnaround_hr_reag: float = 13.8
    sub_reag_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "reag", "inline_note"])
    sub_reag_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_reag(self, weight: float = 1.83) -> float:
        """Evaluate reag weighted turnaround_hr score for InlineNote."""
        sub_reag_inline_raw = (self.turnaround_hr_reag * weight) + 1.8
        sub_reag_inline_clamped = max(12.0, min(197.0, sub_reag_inline_raw))
        return round(sub_reag_inline_clamped, 4)

    def validate_inline_note_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote report_aggregator invariants and turnaround_hr bounds [12.0, 197.0]."""
        sub_reag_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_reag_inline_issues.append("SUB-reag-03: missing inline_note_id")
        if self.turnaround_hr_reag < 12.0 or self.turnaround_hr_reag > 197.0:
            sub_reag_inline_issues.append(f"SUB-reag-03: turnaround_hr={self.turnaround_hr_reag} outside [12.0, 197.0]")
        if self.submissions_reag_stage not in SUB_REPORT_AGGREGATOR_STATES:
            sub_reag_inline_issues.append(f"SUB-reag-03: invalid stage {self.submissions_reag_stage}")
        return len(sub_reag_inline_issues) == 0, sub_reag_inline_issues


class SubmissionsReportAggregatorInlineNoteProcessor:
    """Analytical Report Aggregator processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 197
    SUB_INLINE_NOTE_FACTOR = 1.83

    def __init__(self):
        self._sub_reag_inline_registry: Dict[str, SubmissionsReportAggregatorInlineNoteRecord] = {}
        self._sub_reag_inline_audit: List[str] = []

    def upsert_inline_note_reag(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsReportAggregatorInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in report_aggregator."""
        sub_reag_inline_rec = SubmissionsReportAggregatorInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_reag_stage=stage,
            turnaround_hr_reag=float(value),
        )
        self._sub_reag_inline_registry[rec_id] = sub_reag_inline_rec
        self._sub_reag_inline_audit.append(f"SUB:reag:InlineNote:{rec_id}={value:.2f}")
        return sub_reag_inline_rec

    def audit_inline_note_drift(self, sub_reag_inline_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InlineNote threshold drift and integrity digest."""
        sub_reag_inline_breaches = [x for x in sub_reag_inline_obs if x < 12.0 or x > 197.0]
        sub_reag_inline_digest_src = f"SUB:reag:InlineNote:{len(sub_reag_inline_obs)}:{len(sub_reag_inline_breaches)}"
        sub_reag_inline_digest = hashlib.sha256(sub_reag_inline_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_reag_inline_ratio = round(len(sub_reag_inline_breaches) / float(len(sub_reag_inline_obs)), 4) if sub_reag_inline_obs else 0.0
        return {
            "entity": "InlineNote",
            "total": len(sub_reag_inline_obs),
            "breaches": len(sub_reag_inline_breaches),
            "breach_ratio": sub_reag_inline_ratio,
            "digest": sub_reag_inline_digest,
        }

    def filter_inline_note_above_reag(self, min_turnaround_hr: float = 19.0) -> List[SubmissionsReportAggregatorInlineNoteRecord]:
        """Return InlineNote records in report_aggregator where turnaround_hr_reag >= threshold."""
        return [r for r in self._sub_reag_inline_registry.values() if r.turnaround_hr_reag >= min_turnaround_hr]

    def export_inline_note_snapshot_reag(self) -> str:
        """Serialize InlineNote report_aggregator registry state as JSON snapshot."""
        sub_reag_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_reag_stage,
                "turnaround_hr": r.turnaround_hr_reag,
                "score": r.compute_inline_note_score_reag(),
            }
            for r in self._sub_reag_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "report_aggregator", "entity": "InlineNote", "rows": sub_reag_inline_rows}, indent=2)

@dataclass
class SubmissionsReportAggregatorLateMarkerRecord:
    """Analytical Report Aggregator record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_reag_stage: str = "RETURNED"
    late_hours_reag: float = 26.1
    sub_reag_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "reag", "late_marker"])
    sub_reag_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_reag(self, weight: float = 1.15) -> float:
        """Evaluate reag weighted late_hours score for LateMarker."""
        sub_reag_late_m_raw = (self.late_hours_reag * weight) + 3.1
        sub_reag_late_m_clamped = max(23.0, min(76.0, sub_reag_late_m_raw))
        return round(sub_reag_late_m_clamped, 4)

    def validate_late_marker_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker report_aggregator invariants and late_hours bounds [23.0, 76.0]."""
        sub_reag_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_reag_late_m_issues.append("SUB-reag-04: missing late_marker_id")
        if self.late_hours_reag < 23.0 or self.late_hours_reag > 76.0:
            sub_reag_late_m_issues.append(f"SUB-reag-04: late_hours={self.late_hours_reag} outside [23.0, 76.0]")
        if self.submissions_reag_stage not in SUB_REPORT_AGGREGATOR_STATES:
            sub_reag_late_m_issues.append(f"SUB-reag-04: invalid stage {self.submissions_reag_stage}")
        return len(sub_reag_late_m_issues) == 0, sub_reag_late_m_issues


class SubmissionsReportAggregatorLateMarkerProcessor:
    """Analytical Report Aggregator processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 76
    SUB_LATE_MARKER_FACTOR = 1.15

    def __init__(self):
        self._sub_reag_late_m_registry: Dict[str, SubmissionsReportAggregatorLateMarkerRecord] = {}
        self._sub_reag_late_m_audit: List[str] = []

    def upsert_late_marker_reag(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsReportAggregatorLateMarkerRecord:
        """Create or update LateMarker record with late_hours in report_aggregator."""
        sub_reag_late_m_rec = SubmissionsReportAggregatorLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_reag_stage=stage,
            late_hours_reag=float(value),
        )
        self._sub_reag_late_m_registry[rec_id] = sub_reag_late_m_rec
        self._sub_reag_late_m_audit.append(f"SUB:reag:LateMarker:{rec_id}={value:.2f}")
        return sub_reag_late_m_rec

    def entropy_late_marker_buckets(self, sub_reag_late_m_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for LateMarker."""
        if not sub_reag_late_m_points:
            return {"entity": "LateMarker", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        sub_reag_late_m_lo, sub_reag_late_m_hi = min(sub_reag_late_m_points), max(sub_reag_late_m_points)
        sub_reag_late_m_span = (sub_reag_late_m_hi - sub_reag_late_m_lo) or 1.0
        sub_reag_late_m_hist = [0] * bins
        for sub_reag_late_m_p in sub_reag_late_m_points:
            sub_reag_late_m_bi = min(bins - 1, int(((sub_reag_late_m_p - sub_reag_late_m_lo) / sub_reag_late_m_span) * bins))
            sub_reag_late_m_hist[sub_reag_late_m_bi] += 1
        sub_reag_late_m_tot = float(len(sub_reag_late_m_points))
        sub_reag_late_m_ent = -sum((c / sub_reag_late_m_tot) * math.log2(c / sub_reag_late_m_tot) for c in sub_reag_late_m_hist if c > 0)
        return {
            "entity": "LateMarker",
            "bins": sub_reag_late_m_hist,
            "entropy": round(sub_reag_late_m_ent, 4),
        }

    def filter_late_marker_above_reag(self, min_late_hours: float = 33.5) -> List[SubmissionsReportAggregatorLateMarkerRecord]:
        """Return LateMarker records in report_aggregator where late_hours_reag >= threshold."""
        return [r for r in self._sub_reag_late_m_registry.values() if r.late_hours_reag >= min_late_hours]

    def export_late_marker_snapshot_reag(self) -> str:
        """Serialize LateMarker report_aggregator registry state as JSON snapshot."""
        sub_reag_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_reag_stage,
                "late_hours": r.late_hours_reag,
                "score": r.compute_late_marker_score_reag(),
            }
            for r in self._sub_reag_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "report_aggregator", "entity": "LateMarker", "rows": sub_reag_late_m_rows}, indent=2)

@dataclass
class SubmissionsReportAggregatorArchiveBundleRecord:
    """Analytical Report Aggregator record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_reag_stage: str = "UPLOADED"
    file_kb_reag: float = 13.4
    sub_reag_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "reag", "archive_bundle"])
    sub_reag_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_reag(self, weight: float = 1.32) -> float:
        """Evaluate reag weighted file_kb score for ArchiveBundle."""
        sub_reag_archiv_raw = (self.file_kb_reag * weight) + 4.4
        sub_reag_archiv_clamped = max(9.0, min(105.0, sub_reag_archiv_raw))
        return round(sub_reag_archiv_clamped, 4)

    def validate_archive_bundle_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle report_aggregator invariants and file_kb bounds [9.0, 105.0]."""
        sub_reag_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_reag_archiv_issues.append("SUB-reag-05: missing archive_bundle_id")
        if self.file_kb_reag < 9.0 or self.file_kb_reag > 105.0:
            sub_reag_archiv_issues.append(f"SUB-reag-05: file_kb={self.file_kb_reag} outside [9.0, 105.0]")
        if self.submissions_reag_stage not in SUB_REPORT_AGGREGATOR_STATES:
            sub_reag_archiv_issues.append(f"SUB-reag-05: invalid stage {self.submissions_reag_stage}")
        return len(sub_reag_archiv_issues) == 0, sub_reag_archiv_issues


class SubmissionsReportAggregatorArchiveBundleProcessor:
    """Analytical Report Aggregator processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 105
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.32

    def __init__(self):
        self._sub_reag_archiv_registry: Dict[str, SubmissionsReportAggregatorArchiveBundleRecord] = {}
        self._sub_reag_archiv_audit: List[str] = []

    def upsert_archive_bundle_reag(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsReportAggregatorArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in report_aggregator."""
        sub_reag_archiv_rec = SubmissionsReportAggregatorArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_reag_stage=stage,
            file_kb_reag=float(value),
        )
        self._sub_reag_archiv_registry[rec_id] = sub_reag_archiv_rec
        self._sub_reag_archiv_audit.append(f"SUB:reag:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_reag_archiv_rec

    def evaluate_archive_bundle_cohort(self, sub_reag_archiv_samples: List[float]) -> Dict[str, Any]:
        """Compute ArchiveBundle cohort dispersion and z-score outlier count."""
        if not sub_reag_archiv_samples:
            return {"entity": "ArchiveBundle", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        sub_reag_archiv_scaled = [round((v * self.SUB_ARCHIVE_BUNDLE_FACTOR) + 4.4, 4) for v in sub_reag_archiv_samples]
        sub_reag_archiv_n = len(sub_reag_archiv_scaled)
        sub_reag_archiv_mean = sum(sub_reag_archiv_scaled) / float(sub_reag_archiv_n)
        sub_reag_archiv_var = sum((x - sub_reag_archiv_mean) ** 2 for x in sub_reag_archiv_scaled) / float(sub_reag_archiv_n)
        sub_reag_archiv_std = math.sqrt(sub_reag_archiv_var) or 1e-6
        sub_reag_archiv_outliers = sum(1 for x in sub_reag_archiv_scaled if abs(x - sub_reag_archiv_mean) > 2.0 * sub_reag_archiv_std)
        return {
            "entity": "ArchiveBundle",
            "metric": "file_kb",
            "count": sub_reag_archiv_n,
            "mean": round(sub_reag_archiv_mean, 4),
            "std_dev": round(sub_reag_archiv_std, 4),
            "outliers": sub_reag_archiv_outliers,
        }

    def filter_archive_bundle_above_reag(self, min_file_kb: float = 23.0) -> List[SubmissionsReportAggregatorArchiveBundleRecord]:
        """Return ArchiveBundle records in report_aggregator where file_kb_reag >= threshold."""
        return [r for r in self._sub_reag_archiv_registry.values() if r.file_kb_reag >= min_file_kb]

    def export_archive_bundle_snapshot_reag(self) -> str:
        """Serialize ArchiveBundle report_aggregator registry state as JSON snapshot."""
        sub_reag_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_reag_stage,
                "file_kb": r.file_kb_reag,
                "score": r.compute_archive_bundle_score_reag(),
            }
            for r in self._sub_reag_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "report_aggregator", "entity": "ArchiveBundle", "rows": sub_reag_archiv_rows}, indent=2)

@dataclass
class SubmissionsReportAggregatorRubricLinkRecord:
    """Analytical Report Aggregator record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_reag_stage: str = "CHECKED"
    revision_num_reag: float = 21.0
    sub_reag_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "reag", "rubric_link"])
    sub_reag_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_reag(self, weight: float = 1.49) -> float:
        """Evaluate reag weighted revision_num score for RubricLink."""
        sub_reag_rubric_raw = (self.revision_num_reag * weight) + 1.0
        sub_reag_rubric_clamped = max(20.0, min(134.0, sub_reag_rubric_raw))
        return round(sub_reag_rubric_clamped, 4)

    def validate_rubric_link_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink report_aggregator invariants and revision_num bounds [20.0, 134.0]."""
        sub_reag_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_reag_rubric_issues.append("SUB-reag-06: missing rubric_link_id")
        if self.revision_num_reag < 20.0 or self.revision_num_reag > 134.0:
            sub_reag_rubric_issues.append(f"SUB-reag-06: revision_num={self.revision_num_reag} outside [20.0, 134.0]")
        if self.submissions_reag_stage not in SUB_REPORT_AGGREGATOR_STATES:
            sub_reag_rubric_issues.append(f"SUB-reag-06: invalid stage {self.submissions_reag_stage}")
        return len(sub_reag_rubric_issues) == 0, sub_reag_rubric_issues


class SubmissionsReportAggregatorRubricLinkProcessor:
    """Analytical Report Aggregator processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 134
    SUB_RUBRIC_LINK_FACTOR = 1.49

    def __init__(self):
        self._sub_reag_rubric_registry: Dict[str, SubmissionsReportAggregatorRubricLinkRecord] = {}
        self._sub_reag_rubric_audit: List[str] = []

    def upsert_rubric_link_reag(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsReportAggregatorRubricLinkRecord:
        """Create or update RubricLink record with revision_num in report_aggregator."""
        sub_reag_rubric_rec = SubmissionsReportAggregatorRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_reag_stage=stage,
            revision_num_reag=float(value),
        )
        self._sub_reag_rubric_registry[rec_id] = sub_reag_rubric_rec
        self._sub_reag_rubric_audit.append(f"SUB:reag:RubricLink:{rec_id}={value:.2f}")
        return sub_reag_rubric_rec

    def smooth_rubric_link_series(self, sub_reag_rubric_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over RubricLink revision_num time series."""
        if not sub_reag_rubric_series:
            return {"entity": "RubricLink", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        sub_reag_rubric_ema = sub_reag_rubric_series[0] * self.SUB_RUBRIC_LINK_FACTOR
        sub_reag_rubric_prev = sub_reag_rubric_ema
        for sub_reag_rubric_pt in sub_reag_rubric_series[1:]:
            sub_reag_rubric_prev = sub_reag_rubric_ema
            sub_reag_rubric_adj = (sub_reag_rubric_pt * self.SUB_RUBRIC_LINK_FACTOR) + 1.0
            sub_reag_rubric_ema = (alpha * sub_reag_rubric_adj) + ((1.0 - alpha) * sub_reag_rubric_ema)
        return {
            "entity": "RubricLink",
            "metric": "revision_num",
            "ema": round(sub_reag_rubric_ema, 4),
            "slope": round(sub_reag_rubric_ema - sub_reag_rubric_prev, 4),
        }

    def filter_rubric_link_above_reag(self, min_revision_num: float = 37.5) -> List[SubmissionsReportAggregatorRubricLinkRecord]:
        """Return RubricLink records in report_aggregator where revision_num_reag >= threshold."""
        return [r for r in self._sub_reag_rubric_registry.values() if r.revision_num_reag >= min_revision_num]

    def export_rubric_link_snapshot_reag(self) -> str:
        """Serialize RubricLink report_aggregator registry state as JSON snapshot."""
        sub_reag_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_reag_stage,
                "revision_num": r.revision_num_reag,
                "score": r.compute_rubric_link_score_reag(),
            }
            for r in self._sub_reag_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "report_aggregator", "entity": "RubricLink", "rows": sub_reag_rubric_rows}, indent=2)
