"""Enterprise LMS Submissions: ETL Data Transformer.

Domain Code: SUB | Module: submissions.data_transformer
Implements field normalization, enrichment mapping, and schema projection for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_DATA_TRANSFORMER_VERSION = "2.6.2"
SUB_DATA_TRANSFORMER_SEED = 382
SUB_DATA_TRANSFORMER_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_DATA_TRANSFORMER_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsDataTransformerDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.57
    revision_num: float = 2.1
    turnaround_hr: float = 32.0
    late_hours: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_data_transformer_382"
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

class SubmissionsDataTransformerService:
    """Specialized ETL Data Transformer controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 482):
        self.capacity = capacity
        self._submissions_data_transformer_items: Dict[str, SubmissionsDataTransformerDescriptor] = {}
        self._submissions_data_transformer_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsDataTransformerDescriptor) -> SubmissionsDataTransformerDescriptor:
        """Register UploadRevision descriptor inside Submissions data_transformer."""
        uid = item.submissions_uid
        self._submissions_data_transformer_items[uid] = item
        self._submissions_data_transformer_events.append(f"SUB:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_data_transformer_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "data_transformer", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "data_transformer",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsDataTransformerUploadRevisionRecord:
    """ETL Data Transformer record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_datr_stage: str = "UPLOADED"
    file_kb_datr: float = 9.8
    sub_datr_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "datr", "upload_revision"])
    sub_datr_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_datr(self, weight: float = 1.42) -> float:
        """Evaluate datr weighted file_kb score for UploadRevision."""
        sub_datr_upload_raw = (self.file_kb_datr * weight) + 1.8
        sub_datr_upload_clamped = max(8.0, min(132.0, sub_datr_upload_raw))
        return round(sub_datr_upload_clamped, 4)

    def validate_upload_revision_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision data_transformer invariants and file_kb bounds [8.0, 132.0]."""
        sub_datr_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_datr_upload_issues.append("SUB-datr-01: missing upload_revision_id")
        if self.file_kb_datr < 8.0 or self.file_kb_datr > 132.0:
            sub_datr_upload_issues.append(f"SUB-datr-01: file_kb={self.file_kb_datr} outside [8.0, 132.0]")
        if self.submissions_datr_stage not in SUB_DATA_TRANSFORMER_STATES:
            sub_datr_upload_issues.append(f"SUB-datr-01: invalid stage {self.submissions_datr_stage}")
        return len(sub_datr_upload_issues) == 0, sub_datr_upload_issues


class SubmissionsDataTransformerUploadRevisionProcessor:
    """ETL Data Transformer processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 132
    SUB_UPLOAD_REVISION_FACTOR = 1.42

    def __init__(self):
        self._sub_datr_upload_registry: Dict[str, SubmissionsDataTransformerUploadRevisionRecord] = {}
        self._sub_datr_upload_audit: List[str] = []

    def upsert_upload_revision_datr(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsDataTransformerUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in data_transformer."""
        sub_datr_upload_rec = SubmissionsDataTransformerUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_datr_stage=stage,
            file_kb_datr=float(value),
        )
        self._sub_datr_upload_registry[rec_id] = sub_datr_upload_rec
        self._sub_datr_upload_audit.append(f"SUB:datr:UploadRevision:{rec_id}={value:.2f}")
        return sub_datr_upload_rec

    def evaluate_upload_revision_cohort(self, sub_datr_upload_samples: List[float]) -> Dict[str, Any]:
        """Compute UploadRevision cohort dispersion and z-score outlier count."""
        if not sub_datr_upload_samples:
            return {"entity": "UploadRevision", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        sub_datr_upload_scaled = [round((v * self.SUB_UPLOAD_REVISION_FACTOR) + 1.8, 4) for v in sub_datr_upload_samples]
        sub_datr_upload_n = len(sub_datr_upload_scaled)
        sub_datr_upload_mean = sum(sub_datr_upload_scaled) / float(sub_datr_upload_n)
        sub_datr_upload_var = sum((x - sub_datr_upload_mean) ** 2 for x in sub_datr_upload_scaled) / float(sub_datr_upload_n)
        sub_datr_upload_std = math.sqrt(sub_datr_upload_var) or 1e-6
        sub_datr_upload_outliers = sum(1 for x in sub_datr_upload_scaled if abs(x - sub_datr_upload_mean) > 2.0 * sub_datr_upload_std)
        return {
            "entity": "UploadRevision",
            "metric": "file_kb",
            "count": sub_datr_upload_n,
            "mean": round(sub_datr_upload_mean, 4),
            "std_dev": round(sub_datr_upload_std, 4),
            "outliers": sub_datr_upload_outliers,
        }

    def filter_upload_revision_above_datr(self, min_file_kb: float = 8.0) -> List[SubmissionsDataTransformerUploadRevisionRecord]:
        """Return UploadRevision records in data_transformer where file_kb_datr >= threshold."""
        return [r for r in self._sub_datr_upload_registry.values() if r.file_kb_datr >= min_file_kb]

    def export_upload_revision_snapshot_datr(self) -> str:
        """Serialize UploadRevision data_transformer registry state as JSON snapshot."""
        sub_datr_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_datr_stage,
                "file_kb": r.file_kb_datr,
                "score": r.compute_upload_revision_score_datr(),
            }
            for r in self._sub_datr_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "data_transformer", "entity": "UploadRevision", "rows": sub_datr_upload_rows}, indent=2)

@dataclass
class SubmissionsDataTransformerChecksumReceiptRecord:
    """ETL Data Transformer record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_datr_stage: str = "CHECKED"
    revision_num_datr: float = 21.4
    sub_datr_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "datr", "checksum_receipt"])
    sub_datr_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_datr(self, weight: float = 1.59) -> float:
        """Evaluate datr weighted revision_num score for ChecksumReceipt."""
        sub_datr_checks_raw = (self.revision_num_datr * weight) + 2.4
        sub_datr_checks_clamped = max(19.0, min(161.0, sub_datr_checks_raw))
        return round(sub_datr_checks_clamped, 4)

    def validate_checksum_receipt_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt data_transformer invariants and revision_num bounds [19.0, 161.0]."""
        sub_datr_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_datr_checks_issues.append("SUB-datr-02: missing checksum_receipt_id")
        if self.revision_num_datr < 19.0 or self.revision_num_datr > 161.0:
            sub_datr_checks_issues.append(f"SUB-datr-02: revision_num={self.revision_num_datr} outside [19.0, 161.0]")
        if self.submissions_datr_stage not in SUB_DATA_TRANSFORMER_STATES:
            sub_datr_checks_issues.append(f"SUB-datr-02: invalid stage {self.submissions_datr_stage}")
        return len(sub_datr_checks_issues) == 0, sub_datr_checks_issues


class SubmissionsDataTransformerChecksumReceiptProcessor:
    """ETL Data Transformer processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 161
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.59

    def __init__(self):
        self._sub_datr_checks_registry: Dict[str, SubmissionsDataTransformerChecksumReceiptRecord] = {}
        self._sub_datr_checks_audit: List[str] = []

    def upsert_checksum_receipt_datr(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsDataTransformerChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in data_transformer."""
        sub_datr_checks_rec = SubmissionsDataTransformerChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_datr_stage=stage,
            revision_num_datr=float(value),
        )
        self._sub_datr_checks_registry[rec_id] = sub_datr_checks_rec
        self._sub_datr_checks_audit.append(f"SUB:datr:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_datr_checks_rec

    def smooth_checksum_receipt_series(self, sub_datr_checks_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over ChecksumReceipt revision_num time series."""
        if not sub_datr_checks_series:
            return {"entity": "ChecksumReceipt", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        sub_datr_checks_ema = sub_datr_checks_series[0] * self.SUB_CHECKSUM_RECEIPT_FACTOR
        sub_datr_checks_prev = sub_datr_checks_ema
        for sub_datr_checks_pt in sub_datr_checks_series[1:]:
            sub_datr_checks_prev = sub_datr_checks_ema
            sub_datr_checks_adj = (sub_datr_checks_pt * self.SUB_CHECKSUM_RECEIPT_FACTOR) + 2.4
            sub_datr_checks_ema = (alpha * sub_datr_checks_adj) + ((1.0 - alpha) * sub_datr_checks_ema)
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "ema": round(sub_datr_checks_ema, 4),
            "slope": round(sub_datr_checks_ema - sub_datr_checks_prev, 4),
        }

    def filter_checksum_receipt_above_datr(self, min_revision_num: float = 22.5) -> List[SubmissionsDataTransformerChecksumReceiptRecord]:
        """Return ChecksumReceipt records in data_transformer where revision_num_datr >= threshold."""
        return [r for r in self._sub_datr_checks_registry.values() if r.revision_num_datr >= min_revision_num]

    def export_checksum_receipt_snapshot_datr(self) -> str:
        """Serialize ChecksumReceipt data_transformer registry state as JSON snapshot."""
        sub_datr_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_datr_stage,
                "revision_num": r.revision_num_datr,
                "score": r.compute_checksum_receipt_score_datr(),
            }
            for r in self._sub_datr_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "data_transformer", "entity": "ChecksumReceipt", "rows": sub_datr_checks_rows}, indent=2)

@dataclass
class SubmissionsDataTransformerInlineNoteRecord:
    """ETL Data Transformer record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_datr_stage: str = "GRADED"
    turnaround_hr_datr: float = 8.0
    sub_datr_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "datr", "inline_note"])
    sub_datr_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_datr(self, weight: float = 1.76) -> float:
        """Evaluate datr weighted turnaround_hr score for InlineNote."""
        sub_datr_inline_raw = (self.turnaround_hr_datr * weight) + 3.0
        sub_datr_inline_clamped = max(5.0, min(190.0, sub_datr_inline_raw))
        return round(sub_datr_inline_clamped, 4)

    def validate_inline_note_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote data_transformer invariants and turnaround_hr bounds [5.0, 190.0]."""
        sub_datr_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_datr_inline_issues.append("SUB-datr-03: missing inline_note_id")
        if self.turnaround_hr_datr < 5.0 or self.turnaround_hr_datr > 190.0:
            sub_datr_inline_issues.append(f"SUB-datr-03: turnaround_hr={self.turnaround_hr_datr} outside [5.0, 190.0]")
        if self.submissions_datr_stage not in SUB_DATA_TRANSFORMER_STATES:
            sub_datr_inline_issues.append(f"SUB-datr-03: invalid stage {self.submissions_datr_stage}")
        return len(sub_datr_inline_issues) == 0, sub_datr_inline_issues


class SubmissionsDataTransformerInlineNoteProcessor:
    """ETL Data Transformer processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 190
    SUB_INLINE_NOTE_FACTOR = 1.76

    def __init__(self):
        self._sub_datr_inline_registry: Dict[str, SubmissionsDataTransformerInlineNoteRecord] = {}
        self._sub_datr_inline_audit: List[str] = []

    def upsert_inline_note_datr(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsDataTransformerInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in data_transformer."""
        sub_datr_inline_rec = SubmissionsDataTransformerInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_datr_stage=stage,
            turnaround_hr_datr=float(value),
        )
        self._sub_datr_inline_registry[rec_id] = sub_datr_inline_rec
        self._sub_datr_inline_audit.append(f"SUB:datr:InlineNote:{rec_id}={value:.2f}")
        return sub_datr_inline_rec

    def quantiles_inline_note_band(self, sub_datr_inline_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InlineNote turnaround_hr."""
        if not sub_datr_inline_values:
            return {"entity": "InlineNote", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_datr_inline_sorted = sorted(round(v * self.SUB_INLINE_NOTE_FACTOR + 3.0, 4) for v in sub_datr_inline_values)
        sub_datr_inline_k = len(sub_datr_inline_sorted) - 1
        sub_datr_inline_p25 = sub_datr_inline_sorted[int(0.25 * sub_datr_inline_k)]
        sub_datr_inline_p50 = sub_datr_inline_sorted[int(0.50 * sub_datr_inline_k)]
        sub_datr_inline_p90 = sub_datr_inline_sorted[int(0.90 * sub_datr_inline_k)]
        return {
            "entity": "InlineNote",
            "metric": "turnaround_hr",
            "p25": sub_datr_inline_p25,
            "p50": sub_datr_inline_p50,
            "p90": sub_datr_inline_p90,
        }

    def filter_inline_note_above_datr(self, min_turnaround_hr: float = 12.0) -> List[SubmissionsDataTransformerInlineNoteRecord]:
        """Return InlineNote records in data_transformer where turnaround_hr_datr >= threshold."""
        return [r for r in self._sub_datr_inline_registry.values() if r.turnaround_hr_datr >= min_turnaround_hr]

    def export_inline_note_snapshot_datr(self) -> str:
        """Serialize InlineNote data_transformer registry state as JSON snapshot."""
        sub_datr_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_datr_stage,
                "turnaround_hr": r.turnaround_hr_datr,
                "score": r.compute_inline_note_score_datr(),
            }
            for r in self._sub_datr_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "data_transformer", "entity": "InlineNote", "rows": sub_datr_inline_rows}, indent=2)

@dataclass
class SubmissionsDataTransformerLateMarkerRecord:
    """ETL Data Transformer record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_datr_stage: str = "RETURNED"
    late_hours_datr: float = 19.6
    sub_datr_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "datr", "late_marker"])
    sub_datr_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_datr(self, weight: float = 1.08) -> float:
        """Evaluate datr weighted late_hours score for LateMarker."""
        sub_datr_late_m_raw = (self.late_hours_datr * weight) + 3.6
        sub_datr_late_m_clamped = max(16.0, min(69.0, sub_datr_late_m_raw))
        return round(sub_datr_late_m_clamped, 4)

    def validate_late_marker_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker data_transformer invariants and late_hours bounds [16.0, 69.0]."""
        sub_datr_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_datr_late_m_issues.append("SUB-datr-04: missing late_marker_id")
        if self.late_hours_datr < 16.0 or self.late_hours_datr > 69.0:
            sub_datr_late_m_issues.append(f"SUB-datr-04: late_hours={self.late_hours_datr} outside [16.0, 69.0]")
        if self.submissions_datr_stage not in SUB_DATA_TRANSFORMER_STATES:
            sub_datr_late_m_issues.append(f"SUB-datr-04: invalid stage {self.submissions_datr_stage}")
        return len(sub_datr_late_m_issues) == 0, sub_datr_late_m_issues


class SubmissionsDataTransformerLateMarkerProcessor:
    """ETL Data Transformer processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 69
    SUB_LATE_MARKER_FACTOR = 1.08

    def __init__(self):
        self._sub_datr_late_m_registry: Dict[str, SubmissionsDataTransformerLateMarkerRecord] = {}
        self._sub_datr_late_m_audit: List[str] = []

    def upsert_late_marker_datr(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsDataTransformerLateMarkerRecord:
        """Create or update LateMarker record with late_hours in data_transformer."""
        sub_datr_late_m_rec = SubmissionsDataTransformerLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_datr_stage=stage,
            late_hours_datr=float(value),
        )
        self._sub_datr_late_m_registry[rec_id] = sub_datr_late_m_rec
        self._sub_datr_late_m_audit.append(f"SUB:datr:LateMarker:{rec_id}={value:.2f}")
        return sub_datr_late_m_rec

    def audit_late_marker_drift(self, sub_datr_late_m_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LateMarker threshold drift and integrity digest."""
        sub_datr_late_m_breaches = [x for x in sub_datr_late_m_obs if x < 16.0 or x > 69.0]
        sub_datr_late_m_digest_src = f"SUB:datr:LateMarker:{len(sub_datr_late_m_obs)}:{len(sub_datr_late_m_breaches)}"
        sub_datr_late_m_digest = hashlib.sha256(sub_datr_late_m_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_datr_late_m_ratio = round(len(sub_datr_late_m_breaches) / float(len(sub_datr_late_m_obs)), 4) if sub_datr_late_m_obs else 0.0
        return {
            "entity": "LateMarker",
            "total": len(sub_datr_late_m_obs),
            "breaches": len(sub_datr_late_m_breaches),
            "breach_ratio": sub_datr_late_m_ratio,
            "digest": sub_datr_late_m_digest,
        }

    def filter_late_marker_above_datr(self, min_late_hours: float = 26.5) -> List[SubmissionsDataTransformerLateMarkerRecord]:
        """Return LateMarker records in data_transformer where late_hours_datr >= threshold."""
        return [r for r in self._sub_datr_late_m_registry.values() if r.late_hours_datr >= min_late_hours]

    def export_late_marker_snapshot_datr(self) -> str:
        """Serialize LateMarker data_transformer registry state as JSON snapshot."""
        sub_datr_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_datr_stage,
                "late_hours": r.late_hours_datr,
                "score": r.compute_late_marker_score_datr(),
            }
            for r in self._sub_datr_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "data_transformer", "entity": "LateMarker", "rows": sub_datr_late_m_rows}, indent=2)

@dataclass
class SubmissionsDataTransformerArchiveBundleRecord:
    """ETL Data Transformer record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_datr_stage: str = "UPLOADED"
    file_kb_datr: float = 6.2
    sub_datr_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "datr", "archive_bundle"])
    sub_datr_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_datr(self, weight: float = 1.25) -> float:
        """Evaluate datr weighted file_kb score for ArchiveBundle."""
        sub_datr_archiv_raw = (self.file_kb_datr * weight) + 4.2
        sub_datr_archiv_clamped = max(2.0, min(98.0, sub_datr_archiv_raw))
        return round(sub_datr_archiv_clamped, 4)

    def validate_archive_bundle_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle data_transformer invariants and file_kb bounds [2.0, 98.0]."""
        sub_datr_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_datr_archiv_issues.append("SUB-datr-05: missing archive_bundle_id")
        if self.file_kb_datr < 2.0 or self.file_kb_datr > 98.0:
            sub_datr_archiv_issues.append(f"SUB-datr-05: file_kb={self.file_kb_datr} outside [2.0, 98.0]")
        if self.submissions_datr_stage not in SUB_DATA_TRANSFORMER_STATES:
            sub_datr_archiv_issues.append(f"SUB-datr-05: invalid stage {self.submissions_datr_stage}")
        return len(sub_datr_archiv_issues) == 0, sub_datr_archiv_issues


class SubmissionsDataTransformerArchiveBundleProcessor:
    """ETL Data Transformer processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 98
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.25

    def __init__(self):
        self._sub_datr_archiv_registry: Dict[str, SubmissionsDataTransformerArchiveBundleRecord] = {}
        self._sub_datr_archiv_audit: List[str] = []

    def upsert_archive_bundle_datr(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsDataTransformerArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in data_transformer."""
        sub_datr_archiv_rec = SubmissionsDataTransformerArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_datr_stage=stage,
            file_kb_datr=float(value),
        )
        self._sub_datr_archiv_registry[rec_id] = sub_datr_archiv_rec
        self._sub_datr_archiv_audit.append(f"SUB:datr:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_datr_archiv_rec

    def entropy_archive_bundle_buckets(self, sub_datr_archiv_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ArchiveBundle."""
        if not sub_datr_archiv_points:
            return {"entity": "ArchiveBundle", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        sub_datr_archiv_lo, sub_datr_archiv_hi = min(sub_datr_archiv_points), max(sub_datr_archiv_points)
        sub_datr_archiv_span = (sub_datr_archiv_hi - sub_datr_archiv_lo) or 1.0
        sub_datr_archiv_hist = [0] * bins
        for sub_datr_archiv_p in sub_datr_archiv_points:
            sub_datr_archiv_bi = min(bins - 1, int(((sub_datr_archiv_p - sub_datr_archiv_lo) / sub_datr_archiv_span) * bins))
            sub_datr_archiv_hist[sub_datr_archiv_bi] += 1
        sub_datr_archiv_tot = float(len(sub_datr_archiv_points))
        sub_datr_archiv_ent = -sum((c / sub_datr_archiv_tot) * math.log2(c / sub_datr_archiv_tot) for c in sub_datr_archiv_hist if c > 0)
        return {
            "entity": "ArchiveBundle",
            "bins": sub_datr_archiv_hist,
            "entropy": round(sub_datr_archiv_ent, 4),
        }

    def filter_archive_bundle_above_datr(self, min_file_kb: float = 16.0) -> List[SubmissionsDataTransformerArchiveBundleRecord]:
        """Return ArchiveBundle records in data_transformer where file_kb_datr >= threshold."""
        return [r for r in self._sub_datr_archiv_registry.values() if r.file_kb_datr >= min_file_kb]

    def export_archive_bundle_snapshot_datr(self) -> str:
        """Serialize ArchiveBundle data_transformer registry state as JSON snapshot."""
        sub_datr_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_datr_stage,
                "file_kb": r.file_kb_datr,
                "score": r.compute_archive_bundle_score_datr(),
            }
            for r in self._sub_datr_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "data_transformer", "entity": "ArchiveBundle", "rows": sub_datr_archiv_rows}, indent=2)

@dataclass
class SubmissionsDataTransformerRubricLinkRecord:
    """ETL Data Transformer record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_datr_stage: str = "CHECKED"
    revision_num_datr: float = 13.1
    sub_datr_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "datr", "rubric_link"])
    sub_datr_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_datr(self, weight: float = 1.42) -> float:
        """Evaluate datr weighted revision_num score for RubricLink."""
        sub_datr_rubric_raw = (self.revision_num_datr * weight) + 0.1
        sub_datr_rubric_clamped = max(13.0, min(127.0, sub_datr_rubric_raw))
        return round(sub_datr_rubric_clamped, 4)

    def validate_rubric_link_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink data_transformer invariants and revision_num bounds [13.0, 127.0]."""
        sub_datr_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_datr_rubric_issues.append("SUB-datr-06: missing rubric_link_id")
        if self.revision_num_datr < 13.0 or self.revision_num_datr > 127.0:
            sub_datr_rubric_issues.append(f"SUB-datr-06: revision_num={self.revision_num_datr} outside [13.0, 127.0]")
        if self.submissions_datr_stage not in SUB_DATA_TRANSFORMER_STATES:
            sub_datr_rubric_issues.append(f"SUB-datr-06: invalid stage {self.submissions_datr_stage}")
        return len(sub_datr_rubric_issues) == 0, sub_datr_rubric_issues


class SubmissionsDataTransformerRubricLinkProcessor:
    """ETL Data Transformer processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 127
    SUB_RUBRIC_LINK_FACTOR = 1.42

    def __init__(self):
        self._sub_datr_rubric_registry: Dict[str, SubmissionsDataTransformerRubricLinkRecord] = {}
        self._sub_datr_rubric_audit: List[str] = []

    def upsert_rubric_link_datr(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsDataTransformerRubricLinkRecord:
        """Create or update RubricLink record with revision_num in data_transformer."""
        sub_datr_rubric_rec = SubmissionsDataTransformerRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_datr_stage=stage,
            revision_num_datr=float(value),
        )
        self._sub_datr_rubric_registry[rec_id] = sub_datr_rubric_rec
        self._sub_datr_rubric_audit.append(f"SUB:datr:RubricLink:{rec_id}={value:.2f}")
        return sub_datr_rubric_rec

    def evaluate_rubric_link_cohort(self, sub_datr_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricLink cohort dispersion and z-score outlier count."""
        if not sub_datr_rubric_samples:
            return {"entity": "RubricLink", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        sub_datr_rubric_scaled = [round((v * self.SUB_RUBRIC_LINK_FACTOR) + 0.1, 4) for v in sub_datr_rubric_samples]
        sub_datr_rubric_n = len(sub_datr_rubric_scaled)
        sub_datr_rubric_mean = sum(sub_datr_rubric_scaled) / float(sub_datr_rubric_n)
        sub_datr_rubric_var = sum((x - sub_datr_rubric_mean) ** 2 for x in sub_datr_rubric_scaled) / float(sub_datr_rubric_n)
        sub_datr_rubric_std = math.sqrt(sub_datr_rubric_var) or 1e-6
        sub_datr_rubric_outliers = sum(1 for x in sub_datr_rubric_scaled if abs(x - sub_datr_rubric_mean) > 2.0 * sub_datr_rubric_std)
        return {
            "entity": "RubricLink",
            "metric": "revision_num",
            "count": sub_datr_rubric_n,
            "mean": round(sub_datr_rubric_mean, 4),
            "std_dev": round(sub_datr_rubric_std, 4),
            "outliers": sub_datr_rubric_outliers,
        }

    def filter_rubric_link_above_datr(self, min_revision_num: float = 30.5) -> List[SubmissionsDataTransformerRubricLinkRecord]:
        """Return RubricLink records in data_transformer where revision_num_datr >= threshold."""
        return [r for r in self._sub_datr_rubric_registry.values() if r.revision_num_datr >= min_revision_num]

    def export_rubric_link_snapshot_datr(self) -> str:
        """Serialize RubricLink data_transformer registry state as JSON snapshot."""
        sub_datr_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_datr_stage,
                "revision_num": r.revision_num_datr,
                "score": r.compute_rubric_link_score_datr(),
            }
            for r in self._sub_datr_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "data_transformer", "entity": "RubricLink", "rows": sub_datr_rubric_rows}, indent=2)
