"""Enterprise LMS Submissions: Business Invariant Validator.

Domain Code: SUB | Module: submissions.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_VALIDATION_PIPELINE_VERSION = "2.6.5"
SUB_VALIDATION_PIPELINE_SEED = 375
SUB_VALIDATION_PIPELINE_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_VALIDATION_PIPELINE_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsValidationPipelineDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.5
    revision_num: float = 1.75
    turnaround_hr: float = 25.0
    late_hours: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_validation_pipeline_375"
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

class SubmissionsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 475):
        self.capacity = capacity
        self._submissions_validation_pipeline_items: Dict[str, SubmissionsValidationPipelineDescriptor] = {}
        self._submissions_validation_pipeline_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsValidationPipelineDescriptor) -> SubmissionsValidationPipelineDescriptor:
        """Register UploadRevision descriptor inside Submissions validation_pipeline."""
        uid = item.submissions_uid
        self._submissions_validation_pipeline_items[uid] = item
        self._submissions_validation_pipeline_events.append(f"SUB:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_validation_pipeline_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "validation_pipeline", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "validation_pipeline",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsValidationPipelineUploadRevisionRecord:
    """Business Invariant Validator record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_vapi_stage: str = "UPLOADED"
    file_kb_vapi: float = 5.4
    sub_vapi_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "vapi", "upload_revision"])
    sub_vapi_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_vapi(self, weight: float = 1.35) -> float:
        """Evaluate vapi weighted file_kb score for UploadRevision."""
        sub_vapi_upload_raw = (self.file_kb_vapi * weight) + 4.4
        sub_vapi_upload_clamped = max(1.0, min(125.0, sub_vapi_upload_raw))
        return round(sub_vapi_upload_clamped, 4)

    def validate_upload_revision_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision validation_pipeline invariants and file_kb bounds [1.0, 125.0]."""
        sub_vapi_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_vapi_upload_issues.append("SUB-vapi-01: missing upload_revision_id")
        if self.file_kb_vapi < 1.0 or self.file_kb_vapi > 125.0:
            sub_vapi_upload_issues.append(f"SUB-vapi-01: file_kb={self.file_kb_vapi} outside [1.0, 125.0]")
        if self.submissions_vapi_stage not in SUB_VALIDATION_PIPELINE_STATES:
            sub_vapi_upload_issues.append(f"SUB-vapi-01: invalid stage {self.submissions_vapi_stage}")
        return len(sub_vapi_upload_issues) == 0, sub_vapi_upload_issues


class SubmissionsValidationPipelineUploadRevisionProcessor:
    """Business Invariant Validator processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 125
    SUB_UPLOAD_REVISION_FACTOR = 1.35

    def __init__(self):
        self._sub_vapi_upload_registry: Dict[str, SubmissionsValidationPipelineUploadRevisionRecord] = {}
        self._sub_vapi_upload_audit: List[str] = []

    def upsert_upload_revision_vapi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsValidationPipelineUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in validation_pipeline."""
        sub_vapi_upload_rec = SubmissionsValidationPipelineUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_vapi_stage=stage,
            file_kb_vapi=float(value),
        )
        self._sub_vapi_upload_registry[rec_id] = sub_vapi_upload_rec
        self._sub_vapi_upload_audit.append(f"SUB:vapi:UploadRevision:{rec_id}={value:.2f}")
        return sub_vapi_upload_rec

    def entropy_upload_revision_buckets(self, sub_vapi_upload_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for UploadRevision."""
        if not sub_vapi_upload_points:
            return {"entity": "UploadRevision", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        sub_vapi_upload_lo, sub_vapi_upload_hi = min(sub_vapi_upload_points), max(sub_vapi_upload_points)
        sub_vapi_upload_span = (sub_vapi_upload_hi - sub_vapi_upload_lo) or 1.0
        sub_vapi_upload_hist = [0] * bins
        for sub_vapi_upload_p in sub_vapi_upload_points:
            sub_vapi_upload_bi = min(bins - 1, int(((sub_vapi_upload_p - sub_vapi_upload_lo) / sub_vapi_upload_span) * bins))
            sub_vapi_upload_hist[sub_vapi_upload_bi] += 1
        sub_vapi_upload_tot = float(len(sub_vapi_upload_points))
        sub_vapi_upload_ent = -sum((c / sub_vapi_upload_tot) * math.log2(c / sub_vapi_upload_tot) for c in sub_vapi_upload_hist if c > 0)
        return {
            "entity": "UploadRevision",
            "bins": sub_vapi_upload_hist,
            "entropy": round(sub_vapi_upload_ent, 4),
        }

    def filter_upload_revision_above_vapi(self, min_file_kb: float = 1.0) -> List[SubmissionsValidationPipelineUploadRevisionRecord]:
        """Return UploadRevision records in validation_pipeline where file_kb_vapi >= threshold."""
        return [r for r in self._sub_vapi_upload_registry.values() if r.file_kb_vapi >= min_file_kb]

    def export_upload_revision_snapshot_vapi(self) -> str:
        """Serialize UploadRevision validation_pipeline registry state as JSON snapshot."""
        sub_vapi_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_vapi_stage,
                "file_kb": r.file_kb_vapi,
                "score": r.compute_upload_revision_score_vapi(),
            }
            for r in self._sub_vapi_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "validation_pipeline", "entity": "UploadRevision", "rows": sub_vapi_upload_rows}, indent=2)

@dataclass
class SubmissionsValidationPipelineChecksumReceiptRecord:
    """Business Invariant Validator record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_vapi_stage: str = "CHECKED"
    revision_num_vapi: float = 16.3
    sub_vapi_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "vapi", "checksum_receipt"])
    sub_vapi_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_vapi(self, weight: float = 1.52) -> float:
        """Evaluate vapi weighted revision_num score for ChecksumReceipt."""
        sub_vapi_checks_raw = (self.revision_num_vapi * weight) + 4.3
        sub_vapi_checks_clamped = max(12.0, min(154.0, sub_vapi_checks_raw))
        return round(sub_vapi_checks_clamped, 4)

    def validate_checksum_receipt_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt validation_pipeline invariants and revision_num bounds [12.0, 154.0]."""
        sub_vapi_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_vapi_checks_issues.append("SUB-vapi-02: missing checksum_receipt_id")
        if self.revision_num_vapi < 12.0 or self.revision_num_vapi > 154.0:
            sub_vapi_checks_issues.append(f"SUB-vapi-02: revision_num={self.revision_num_vapi} outside [12.0, 154.0]")
        if self.submissions_vapi_stage not in SUB_VALIDATION_PIPELINE_STATES:
            sub_vapi_checks_issues.append(f"SUB-vapi-02: invalid stage {self.submissions_vapi_stage}")
        return len(sub_vapi_checks_issues) == 0, sub_vapi_checks_issues


class SubmissionsValidationPipelineChecksumReceiptProcessor:
    """Business Invariant Validator processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 154
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.52

    def __init__(self):
        self._sub_vapi_checks_registry: Dict[str, SubmissionsValidationPipelineChecksumReceiptRecord] = {}
        self._sub_vapi_checks_audit: List[str] = []

    def upsert_checksum_receipt_vapi(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsValidationPipelineChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in validation_pipeline."""
        sub_vapi_checks_rec = SubmissionsValidationPipelineChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_vapi_stage=stage,
            revision_num_vapi=float(value),
        )
        self._sub_vapi_checks_registry[rec_id] = sub_vapi_checks_rec
        self._sub_vapi_checks_audit.append(f"SUB:vapi:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_vapi_checks_rec

    def evaluate_checksum_receipt_cohort(self, sub_vapi_checks_samples: List[float]) -> Dict[str, Any]:
        """Compute ChecksumReceipt cohort dispersion and z-score outlier count."""
        if not sub_vapi_checks_samples:
            return {"entity": "ChecksumReceipt", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        sub_vapi_checks_scaled = [round((v * self.SUB_CHECKSUM_RECEIPT_FACTOR) + 4.3, 4) for v in sub_vapi_checks_samples]
        sub_vapi_checks_n = len(sub_vapi_checks_scaled)
        sub_vapi_checks_mean = sum(sub_vapi_checks_scaled) / float(sub_vapi_checks_n)
        sub_vapi_checks_var = sum((x - sub_vapi_checks_mean) ** 2 for x in sub_vapi_checks_scaled) / float(sub_vapi_checks_n)
        sub_vapi_checks_std = math.sqrt(sub_vapi_checks_var) or 1e-6
        sub_vapi_checks_outliers = sum(1 for x in sub_vapi_checks_scaled if abs(x - sub_vapi_checks_mean) > 2.0 * sub_vapi_checks_std)
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "count": sub_vapi_checks_n,
            "mean": round(sub_vapi_checks_mean, 4),
            "std_dev": round(sub_vapi_checks_std, 4),
            "outliers": sub_vapi_checks_outliers,
        }

    def filter_checksum_receipt_above_vapi(self, min_revision_num: float = 15.5) -> List[SubmissionsValidationPipelineChecksumReceiptRecord]:
        """Return ChecksumReceipt records in validation_pipeline where revision_num_vapi >= threshold."""
        return [r for r in self._sub_vapi_checks_registry.values() if r.revision_num_vapi >= min_revision_num]

    def export_checksum_receipt_snapshot_vapi(self) -> str:
        """Serialize ChecksumReceipt validation_pipeline registry state as JSON snapshot."""
        sub_vapi_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_vapi_stage,
                "revision_num": r.revision_num_vapi,
                "score": r.compute_checksum_receipt_score_vapi(),
            }
            for r in self._sub_vapi_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "validation_pipeline", "entity": "ChecksumReceipt", "rows": sub_vapi_checks_rows}, indent=2)

@dataclass
class SubmissionsValidationPipelineInlineNoteRecord:
    """Business Invariant Validator record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_vapi_stage: str = "GRADED"
    turnaround_hr_vapi: float = 27.2
    sub_vapi_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "vapi", "inline_note"])
    sub_vapi_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_vapi(self, weight: float = 1.69) -> float:
        """Evaluate vapi weighted turnaround_hr score for InlineNote."""
        sub_vapi_inline_raw = (self.turnaround_hr_vapi * weight) + 4.2
        sub_vapi_inline_clamped = max(23.0, min(183.0, sub_vapi_inline_raw))
        return round(sub_vapi_inline_clamped, 4)

    def validate_inline_note_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote validation_pipeline invariants and turnaround_hr bounds [23.0, 183.0]."""
        sub_vapi_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_vapi_inline_issues.append("SUB-vapi-03: missing inline_note_id")
        if self.turnaround_hr_vapi < 23.0 or self.turnaround_hr_vapi > 183.0:
            sub_vapi_inline_issues.append(f"SUB-vapi-03: turnaround_hr={self.turnaround_hr_vapi} outside [23.0, 183.0]")
        if self.submissions_vapi_stage not in SUB_VALIDATION_PIPELINE_STATES:
            sub_vapi_inline_issues.append(f"SUB-vapi-03: invalid stage {self.submissions_vapi_stage}")
        return len(sub_vapi_inline_issues) == 0, sub_vapi_inline_issues


class SubmissionsValidationPipelineInlineNoteProcessor:
    """Business Invariant Validator processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 183
    SUB_INLINE_NOTE_FACTOR = 1.69

    def __init__(self):
        self._sub_vapi_inline_registry: Dict[str, SubmissionsValidationPipelineInlineNoteRecord] = {}
        self._sub_vapi_inline_audit: List[str] = []

    def upsert_inline_note_vapi(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsValidationPipelineInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in validation_pipeline."""
        sub_vapi_inline_rec = SubmissionsValidationPipelineInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_vapi_stage=stage,
            turnaround_hr_vapi=float(value),
        )
        self._sub_vapi_inline_registry[rec_id] = sub_vapi_inline_rec
        self._sub_vapi_inline_audit.append(f"SUB:vapi:InlineNote:{rec_id}={value:.2f}")
        return sub_vapi_inline_rec

    def smooth_inline_note_series(self, sub_vapi_inline_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over InlineNote turnaround_hr time series."""
        if not sub_vapi_inline_series:
            return {"entity": "InlineNote", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        sub_vapi_inline_ema = sub_vapi_inline_series[0] * self.SUB_INLINE_NOTE_FACTOR
        sub_vapi_inline_prev = sub_vapi_inline_ema
        for sub_vapi_inline_pt in sub_vapi_inline_series[1:]:
            sub_vapi_inline_prev = sub_vapi_inline_ema
            sub_vapi_inline_adj = (sub_vapi_inline_pt * self.SUB_INLINE_NOTE_FACTOR) + 4.2
            sub_vapi_inline_ema = (alpha * sub_vapi_inline_adj) + ((1.0 - alpha) * sub_vapi_inline_ema)
        return {
            "entity": "InlineNote",
            "metric": "turnaround_hr",
            "ema": round(sub_vapi_inline_ema, 4),
            "slope": round(sub_vapi_inline_ema - sub_vapi_inline_prev, 4),
        }

    def filter_inline_note_above_vapi(self, min_turnaround_hr: float = 30.0) -> List[SubmissionsValidationPipelineInlineNoteRecord]:
        """Return InlineNote records in validation_pipeline where turnaround_hr_vapi >= threshold."""
        return [r for r in self._sub_vapi_inline_registry.values() if r.turnaround_hr_vapi >= min_turnaround_hr]

    def export_inline_note_snapshot_vapi(self) -> str:
        """Serialize InlineNote validation_pipeline registry state as JSON snapshot."""
        sub_vapi_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_vapi_stage,
                "turnaround_hr": r.turnaround_hr_vapi,
                "score": r.compute_inline_note_score_vapi(),
            }
            for r in self._sub_vapi_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "validation_pipeline", "entity": "InlineNote", "rows": sub_vapi_inline_rows}, indent=2)

@dataclass
class SubmissionsValidationPipelineLateMarkerRecord:
    """Business Invariant Validator record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_vapi_stage: str = "RETURNED"
    late_hours_vapi: float = 13.1
    sub_vapi_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "vapi", "late_marker"])
    sub_vapi_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_vapi(self, weight: float = 1.01) -> float:
        """Evaluate vapi weighted late_hours score for LateMarker."""
        sub_vapi_late_m_raw = (self.late_hours_vapi * weight) + 4.1
        sub_vapi_late_m_clamped = max(9.0, min(62.0, sub_vapi_late_m_raw))
        return round(sub_vapi_late_m_clamped, 4)

    def validate_late_marker_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker validation_pipeline invariants and late_hours bounds [9.0, 62.0]."""
        sub_vapi_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_vapi_late_m_issues.append("SUB-vapi-04: missing late_marker_id")
        if self.late_hours_vapi < 9.0 or self.late_hours_vapi > 62.0:
            sub_vapi_late_m_issues.append(f"SUB-vapi-04: late_hours={self.late_hours_vapi} outside [9.0, 62.0]")
        if self.submissions_vapi_stage not in SUB_VALIDATION_PIPELINE_STATES:
            sub_vapi_late_m_issues.append(f"SUB-vapi-04: invalid stage {self.submissions_vapi_stage}")
        return len(sub_vapi_late_m_issues) == 0, sub_vapi_late_m_issues


class SubmissionsValidationPipelineLateMarkerProcessor:
    """Business Invariant Validator processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 62
    SUB_LATE_MARKER_FACTOR = 1.01

    def __init__(self):
        self._sub_vapi_late_m_registry: Dict[str, SubmissionsValidationPipelineLateMarkerRecord] = {}
        self._sub_vapi_late_m_audit: List[str] = []

    def upsert_late_marker_vapi(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsValidationPipelineLateMarkerRecord:
        """Create or update LateMarker record with late_hours in validation_pipeline."""
        sub_vapi_late_m_rec = SubmissionsValidationPipelineLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_vapi_stage=stage,
            late_hours_vapi=float(value),
        )
        self._sub_vapi_late_m_registry[rec_id] = sub_vapi_late_m_rec
        self._sub_vapi_late_m_audit.append(f"SUB:vapi:LateMarker:{rec_id}={value:.2f}")
        return sub_vapi_late_m_rec

    def quantiles_late_marker_band(self, sub_vapi_late_m_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LateMarker late_hours."""
        if not sub_vapi_late_m_values:
            return {"entity": "LateMarker", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_vapi_late_m_sorted = sorted(round(v * self.SUB_LATE_MARKER_FACTOR + 4.1, 4) for v in sub_vapi_late_m_values)
        sub_vapi_late_m_k = len(sub_vapi_late_m_sorted) - 1
        sub_vapi_late_m_p25 = sub_vapi_late_m_sorted[int(0.25 * sub_vapi_late_m_k)]
        sub_vapi_late_m_p50 = sub_vapi_late_m_sorted[int(0.50 * sub_vapi_late_m_k)]
        sub_vapi_late_m_p90 = sub_vapi_late_m_sorted[int(0.90 * sub_vapi_late_m_k)]
        return {
            "entity": "LateMarker",
            "metric": "late_hours",
            "p25": sub_vapi_late_m_p25,
            "p50": sub_vapi_late_m_p50,
            "p90": sub_vapi_late_m_p90,
        }

    def filter_late_marker_above_vapi(self, min_late_hours: float = 19.5) -> List[SubmissionsValidationPipelineLateMarkerRecord]:
        """Return LateMarker records in validation_pipeline where late_hours_vapi >= threshold."""
        return [r for r in self._sub_vapi_late_m_registry.values() if r.late_hours_vapi >= min_late_hours]

    def export_late_marker_snapshot_vapi(self) -> str:
        """Serialize LateMarker validation_pipeline registry state as JSON snapshot."""
        sub_vapi_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_vapi_stage,
                "late_hours": r.late_hours_vapi,
                "score": r.compute_late_marker_score_vapi(),
            }
            for r in self._sub_vapi_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "validation_pipeline", "entity": "LateMarker", "rows": sub_vapi_late_m_rows}, indent=2)

@dataclass
class SubmissionsValidationPipelineArchiveBundleRecord:
    """Business Invariant Validator record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_vapi_stage: str = "UPLOADED"
    file_kb_vapi: float = 24.0
    sub_vapi_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "vapi", "archive_bundle"])
    sub_vapi_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_vapi(self, weight: float = 1.18) -> float:
        """Evaluate vapi weighted file_kb score for ArchiveBundle."""
        sub_vapi_archiv_raw = (self.file_kb_vapi * weight) + 4.0
        sub_vapi_archiv_clamped = max(20.0, min(91.0, sub_vapi_archiv_raw))
        return round(sub_vapi_archiv_clamped, 4)

    def validate_archive_bundle_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle validation_pipeline invariants and file_kb bounds [20.0, 91.0]."""
        sub_vapi_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_vapi_archiv_issues.append("SUB-vapi-05: missing archive_bundle_id")
        if self.file_kb_vapi < 20.0 or self.file_kb_vapi > 91.0:
            sub_vapi_archiv_issues.append(f"SUB-vapi-05: file_kb={self.file_kb_vapi} outside [20.0, 91.0]")
        if self.submissions_vapi_stage not in SUB_VALIDATION_PIPELINE_STATES:
            sub_vapi_archiv_issues.append(f"SUB-vapi-05: invalid stage {self.submissions_vapi_stage}")
        return len(sub_vapi_archiv_issues) == 0, sub_vapi_archiv_issues


class SubmissionsValidationPipelineArchiveBundleProcessor:
    """Business Invariant Validator processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 91
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.18

    def __init__(self):
        self._sub_vapi_archiv_registry: Dict[str, SubmissionsValidationPipelineArchiveBundleRecord] = {}
        self._sub_vapi_archiv_audit: List[str] = []

    def upsert_archive_bundle_vapi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsValidationPipelineArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in validation_pipeline."""
        sub_vapi_archiv_rec = SubmissionsValidationPipelineArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_vapi_stage=stage,
            file_kb_vapi=float(value),
        )
        self._sub_vapi_archiv_registry[rec_id] = sub_vapi_archiv_rec
        self._sub_vapi_archiv_audit.append(f"SUB:vapi:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_vapi_archiv_rec

    def audit_archive_bundle_drift(self, sub_vapi_archiv_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ArchiveBundle threshold drift and integrity digest."""
        sub_vapi_archiv_breaches = [x for x in sub_vapi_archiv_obs if x < 20.0 or x > 91.0]
        sub_vapi_archiv_digest_src = f"SUB:vapi:ArchiveBundle:{len(sub_vapi_archiv_obs)}:{len(sub_vapi_archiv_breaches)}"
        sub_vapi_archiv_digest = hashlib.sha256(sub_vapi_archiv_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_vapi_archiv_ratio = round(len(sub_vapi_archiv_breaches) / float(len(sub_vapi_archiv_obs)), 4) if sub_vapi_archiv_obs else 0.0
        return {
            "entity": "ArchiveBundle",
            "total": len(sub_vapi_archiv_obs),
            "breaches": len(sub_vapi_archiv_breaches),
            "breach_ratio": sub_vapi_archiv_ratio,
            "digest": sub_vapi_archiv_digest,
        }

    def filter_archive_bundle_above_vapi(self, min_file_kb: float = 34.0) -> List[SubmissionsValidationPipelineArchiveBundleRecord]:
        """Return ArchiveBundle records in validation_pipeline where file_kb_vapi >= threshold."""
        return [r for r in self._sub_vapi_archiv_registry.values() if r.file_kb_vapi >= min_file_kb]

    def export_archive_bundle_snapshot_vapi(self) -> str:
        """Serialize ArchiveBundle validation_pipeline registry state as JSON snapshot."""
        sub_vapi_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_vapi_stage,
                "file_kb": r.file_kb_vapi,
                "score": r.compute_archive_bundle_score_vapi(),
            }
            for r in self._sub_vapi_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "validation_pipeline", "entity": "ArchiveBundle", "rows": sub_vapi_archiv_rows}, indent=2)

@dataclass
class SubmissionsValidationPipelineRubricLinkRecord:
    """Business Invariant Validator record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_vapi_stage: str = "CHECKED"
    revision_num_vapi: float = 9.9
    sub_vapi_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "vapi", "rubric_link"])
    sub_vapi_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_vapi(self, weight: float = 1.35) -> float:
        """Evaluate vapi weighted revision_num score for RubricLink."""
        sub_vapi_rubric_raw = (self.revision_num_vapi * weight) + 3.9
        sub_vapi_rubric_clamped = max(6.0, min(120.0, sub_vapi_rubric_raw))
        return round(sub_vapi_rubric_clamped, 4)

    def validate_rubric_link_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink validation_pipeline invariants and revision_num bounds [6.0, 120.0]."""
        sub_vapi_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_vapi_rubric_issues.append("SUB-vapi-06: missing rubric_link_id")
        if self.revision_num_vapi < 6.0 or self.revision_num_vapi > 120.0:
            sub_vapi_rubric_issues.append(f"SUB-vapi-06: revision_num={self.revision_num_vapi} outside [6.0, 120.0]")
        if self.submissions_vapi_stage not in SUB_VALIDATION_PIPELINE_STATES:
            sub_vapi_rubric_issues.append(f"SUB-vapi-06: invalid stage {self.submissions_vapi_stage}")
        return len(sub_vapi_rubric_issues) == 0, sub_vapi_rubric_issues


class SubmissionsValidationPipelineRubricLinkProcessor:
    """Business Invariant Validator processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 120
    SUB_RUBRIC_LINK_FACTOR = 1.35

    def __init__(self):
        self._sub_vapi_rubric_registry: Dict[str, SubmissionsValidationPipelineRubricLinkRecord] = {}
        self._sub_vapi_rubric_audit: List[str] = []

    def upsert_rubric_link_vapi(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsValidationPipelineRubricLinkRecord:
        """Create or update RubricLink record with revision_num in validation_pipeline."""
        sub_vapi_rubric_rec = SubmissionsValidationPipelineRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_vapi_stage=stage,
            revision_num_vapi=float(value),
        )
        self._sub_vapi_rubric_registry[rec_id] = sub_vapi_rubric_rec
        self._sub_vapi_rubric_audit.append(f"SUB:vapi:RubricLink:{rec_id}={value:.2f}")
        return sub_vapi_rubric_rec

    def entropy_rubric_link_buckets(self, sub_vapi_rubric_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RubricLink."""
        if not sub_vapi_rubric_points:
            return {"entity": "RubricLink", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        sub_vapi_rubric_lo, sub_vapi_rubric_hi = min(sub_vapi_rubric_points), max(sub_vapi_rubric_points)
        sub_vapi_rubric_span = (sub_vapi_rubric_hi - sub_vapi_rubric_lo) or 1.0
        sub_vapi_rubric_hist = [0] * bins
        for sub_vapi_rubric_p in sub_vapi_rubric_points:
            sub_vapi_rubric_bi = min(bins - 1, int(((sub_vapi_rubric_p - sub_vapi_rubric_lo) / sub_vapi_rubric_span) * bins))
            sub_vapi_rubric_hist[sub_vapi_rubric_bi] += 1
        sub_vapi_rubric_tot = float(len(sub_vapi_rubric_points))
        sub_vapi_rubric_ent = -sum((c / sub_vapi_rubric_tot) * math.log2(c / sub_vapi_rubric_tot) for c in sub_vapi_rubric_hist if c > 0)
        return {
            "entity": "RubricLink",
            "bins": sub_vapi_rubric_hist,
            "entropy": round(sub_vapi_rubric_ent, 4),
        }

    def filter_rubric_link_above_vapi(self, min_revision_num: float = 23.5) -> List[SubmissionsValidationPipelineRubricLinkRecord]:
        """Return RubricLink records in validation_pipeline where revision_num_vapi >= threshold."""
        return [r for r in self._sub_vapi_rubric_registry.values() if r.revision_num_vapi >= min_revision_num]

    def export_rubric_link_snapshot_vapi(self) -> str:
        """Serialize RubricLink validation_pipeline registry state as JSON snapshot."""
        sub_vapi_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_vapi_stage,
                "revision_num": r.revision_num_vapi,
                "score": r.compute_rubric_link_score_vapi(),
            }
            for r in self._sub_vapi_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "validation_pipeline", "entity": "RubricLink", "rows": sub_vapi_rubric_rows}, indent=2)
