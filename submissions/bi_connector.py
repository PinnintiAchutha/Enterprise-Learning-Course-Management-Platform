"""Enterprise LMS Submissions: Business Intelligence Data Connector.

Domain Code: SUB | Module: submissions.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_BI_CONNECTOR_VERSION = "2.6.3"
SUB_BI_CONNECTOR_SEED = 473
SUB_BI_CONNECTOR_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_BI_CONNECTOR_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsBiConnectorDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.48
    revision_num: float = 2.15
    turnaround_hr: float = 33.0
    late_hours: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_bi_connector_473"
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

class SubmissionsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 173):
        self.capacity = capacity
        self._submissions_bi_connector_items: Dict[str, SubmissionsBiConnectorDescriptor] = {}
        self._submissions_bi_connector_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsBiConnectorDescriptor) -> SubmissionsBiConnectorDescriptor:
        """Register UploadRevision descriptor inside Submissions bi_connector."""
        uid = item.submissions_uid
        self._submissions_bi_connector_items[uid] = item
        self._submissions_bi_connector_events.append(f"SUB:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_bi_connector_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "bi_connector", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "bi_connector",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsBiConnectorUploadRevisionRecord:
    """Business Intelligence Data Connector record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_bico_stage: str = "UPLOADED"
    file_kb_bico: float = 24.9
    sub_bico_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "bico", "upload_revision"])
    sub_bico_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_bico(self, weight: float = 1.48) -> float:
        """Evaluate bico weighted file_kb score for UploadRevision."""
        sub_bico_upload_raw = (self.file_kb_bico * weight) + 0.9
        sub_bico_upload_clamped = max(24.0, min(73.0, sub_bico_upload_raw))
        return round(sub_bico_upload_clamped, 4)

    def validate_upload_revision_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision bi_connector invariants and file_kb bounds [24.0, 73.0]."""
        sub_bico_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_bico_upload_issues.append("SUB-bico-01: missing upload_revision_id")
        if self.file_kb_bico < 24.0 or self.file_kb_bico > 73.0:
            sub_bico_upload_issues.append(f"SUB-bico-01: file_kb={self.file_kb_bico} outside [24.0, 73.0]")
        if self.submissions_bico_stage not in SUB_BI_CONNECTOR_STATES:
            sub_bico_upload_issues.append(f"SUB-bico-01: invalid stage {self.submissions_bico_stage}")
        return len(sub_bico_upload_issues) == 0, sub_bico_upload_issues


class SubmissionsBiConnectorUploadRevisionProcessor:
    """Business Intelligence Data Connector processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 73
    SUB_UPLOAD_REVISION_FACTOR = 1.48

    def __init__(self):
        self._sub_bico_upload_registry: Dict[str, SubmissionsBiConnectorUploadRevisionRecord] = {}
        self._sub_bico_upload_audit: List[str] = []

    def upsert_upload_revision_bico(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsBiConnectorUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in bi_connector."""
        sub_bico_upload_rec = SubmissionsBiConnectorUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_bico_stage=stage,
            file_kb_bico=float(value),
        )
        self._sub_bico_upload_registry[rec_id] = sub_bico_upload_rec
        self._sub_bico_upload_audit.append(f"SUB:bico:UploadRevision:{rec_id}={value:.2f}")
        return sub_bico_upload_rec

    def audit_upload_revision_drift(self, sub_bico_upload_obs: List[float]) -> Dict[str, Any]:
        """Evaluate UploadRevision threshold drift and integrity digest."""
        sub_bico_upload_breaches = [x for x in sub_bico_upload_obs if x < 24.0 or x > 73.0]
        sub_bico_upload_digest_src = f"SUB:bico:UploadRevision:{len(sub_bico_upload_obs)}:{len(sub_bico_upload_breaches)}"
        sub_bico_upload_digest = hashlib.sha256(sub_bico_upload_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_bico_upload_ratio = round(len(sub_bico_upload_breaches) / float(len(sub_bico_upload_obs)), 4) if sub_bico_upload_obs else 0.0
        return {
            "entity": "UploadRevision",
            "total": len(sub_bico_upload_obs),
            "breaches": len(sub_bico_upload_breaches),
            "breach_ratio": sub_bico_upload_ratio,
            "digest": sub_bico_upload_digest,
        }

    def filter_upload_revision_above_bico(self, min_file_kb: float = 24.0) -> List[SubmissionsBiConnectorUploadRevisionRecord]:
        """Return UploadRevision records in bi_connector where file_kb_bico >= threshold."""
        return [r for r in self._sub_bico_upload_registry.values() if r.file_kb_bico >= min_file_kb]

    def export_upload_revision_snapshot_bico(self) -> str:
        """Serialize UploadRevision bi_connector registry state as JSON snapshot."""
        sub_bico_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_bico_stage,
                "file_kb": r.file_kb_bico,
                "score": r.compute_upload_revision_score_bico(),
            }
            for r in self._sub_bico_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "bi_connector", "entity": "UploadRevision", "rows": sub_bico_upload_rows}, indent=2)

@dataclass
class SubmissionsBiConnectorChecksumReceiptRecord:
    """Business Intelligence Data Connector record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_bico_stage: str = "CHECKED"
    revision_num_bico: float = 11.2
    sub_bico_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "bico", "checksum_receipt"])
    sub_bico_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_bico(self, weight: float = 1.65) -> float:
        """Evaluate bico weighted revision_num score for ChecksumReceipt."""
        sub_bico_checks_raw = (self.revision_num_bico * weight) + 1.2
        sub_bico_checks_clamped = max(10.0, min(102.0, sub_bico_checks_raw))
        return round(sub_bico_checks_clamped, 4)

    def validate_checksum_receipt_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt bi_connector invariants and revision_num bounds [10.0, 102.0]."""
        sub_bico_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_bico_checks_issues.append("SUB-bico-02: missing checksum_receipt_id")
        if self.revision_num_bico < 10.0 or self.revision_num_bico > 102.0:
            sub_bico_checks_issues.append(f"SUB-bico-02: revision_num={self.revision_num_bico} outside [10.0, 102.0]")
        if self.submissions_bico_stage not in SUB_BI_CONNECTOR_STATES:
            sub_bico_checks_issues.append(f"SUB-bico-02: invalid stage {self.submissions_bico_stage}")
        return len(sub_bico_checks_issues) == 0, sub_bico_checks_issues


class SubmissionsBiConnectorChecksumReceiptProcessor:
    """Business Intelligence Data Connector processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 102
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.65

    def __init__(self):
        self._sub_bico_checks_registry: Dict[str, SubmissionsBiConnectorChecksumReceiptRecord] = {}
        self._sub_bico_checks_audit: List[str] = []

    def upsert_checksum_receipt_bico(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsBiConnectorChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in bi_connector."""
        sub_bico_checks_rec = SubmissionsBiConnectorChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_bico_stage=stage,
            revision_num_bico=float(value),
        )
        self._sub_bico_checks_registry[rec_id] = sub_bico_checks_rec
        self._sub_bico_checks_audit.append(f"SUB:bico:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_bico_checks_rec

    def entropy_checksum_receipt_buckets(self, sub_bico_checks_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ChecksumReceipt."""
        if not sub_bico_checks_points:
            return {"entity": "ChecksumReceipt", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        sub_bico_checks_lo, sub_bico_checks_hi = min(sub_bico_checks_points), max(sub_bico_checks_points)
        sub_bico_checks_span = (sub_bico_checks_hi - sub_bico_checks_lo) or 1.0
        sub_bico_checks_hist = [0] * bins
        for sub_bico_checks_p in sub_bico_checks_points:
            sub_bico_checks_bi = min(bins - 1, int(((sub_bico_checks_p - sub_bico_checks_lo) / sub_bico_checks_span) * bins))
            sub_bico_checks_hist[sub_bico_checks_bi] += 1
        sub_bico_checks_tot = float(len(sub_bico_checks_points))
        sub_bico_checks_ent = -sum((c / sub_bico_checks_tot) * math.log2(c / sub_bico_checks_tot) for c in sub_bico_checks_hist if c > 0)
        return {
            "entity": "ChecksumReceipt",
            "bins": sub_bico_checks_hist,
            "entropy": round(sub_bico_checks_ent, 4),
        }

    def filter_checksum_receipt_above_bico(self, min_revision_num: float = 13.5) -> List[SubmissionsBiConnectorChecksumReceiptRecord]:
        """Return ChecksumReceipt records in bi_connector where revision_num_bico >= threshold."""
        return [r for r in self._sub_bico_checks_registry.values() if r.revision_num_bico >= min_revision_num]

    def export_checksum_receipt_snapshot_bico(self) -> str:
        """Serialize ChecksumReceipt bi_connector registry state as JSON snapshot."""
        sub_bico_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_bico_stage,
                "revision_num": r.revision_num_bico,
                "score": r.compute_checksum_receipt_score_bico(),
            }
            for r in self._sub_bico_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "bi_connector", "entity": "ChecksumReceipt", "rows": sub_bico_checks_rows}, indent=2)

@dataclass
class SubmissionsBiConnectorInlineNoteRecord:
    """Business Intelligence Data Connector record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_bico_stage: str = "GRADED"
    turnaround_hr_bico: float = 22.5
    sub_bico_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "bico", "inline_note"])
    sub_bico_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_bico(self, weight: float = 1.82) -> float:
        """Evaluate bico weighted turnaround_hr score for InlineNote."""
        sub_bico_inline_raw = (self.turnaround_hr_bico * weight) + 1.5
        sub_bico_inline_clamped = max(21.0, min(131.0, sub_bico_inline_raw))
        return round(sub_bico_inline_clamped, 4)

    def validate_inline_note_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote bi_connector invariants and turnaround_hr bounds [21.0, 131.0]."""
        sub_bico_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_bico_inline_issues.append("SUB-bico-03: missing inline_note_id")
        if self.turnaround_hr_bico < 21.0 or self.turnaround_hr_bico > 131.0:
            sub_bico_inline_issues.append(f"SUB-bico-03: turnaround_hr={self.turnaround_hr_bico} outside [21.0, 131.0]")
        if self.submissions_bico_stage not in SUB_BI_CONNECTOR_STATES:
            sub_bico_inline_issues.append(f"SUB-bico-03: invalid stage {self.submissions_bico_stage}")
        return len(sub_bico_inline_issues) == 0, sub_bico_inline_issues


class SubmissionsBiConnectorInlineNoteProcessor:
    """Business Intelligence Data Connector processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 131
    SUB_INLINE_NOTE_FACTOR = 1.82

    def __init__(self):
        self._sub_bico_inline_registry: Dict[str, SubmissionsBiConnectorInlineNoteRecord] = {}
        self._sub_bico_inline_audit: List[str] = []

    def upsert_inline_note_bico(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsBiConnectorInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in bi_connector."""
        sub_bico_inline_rec = SubmissionsBiConnectorInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_bico_stage=stage,
            turnaround_hr_bico=float(value),
        )
        self._sub_bico_inline_registry[rec_id] = sub_bico_inline_rec
        self._sub_bico_inline_audit.append(f"SUB:bico:InlineNote:{rec_id}={value:.2f}")
        return sub_bico_inline_rec

    def evaluate_inline_note_cohort(self, sub_bico_inline_samples: List[float]) -> Dict[str, Any]:
        """Compute InlineNote cohort dispersion and z-score outlier count."""
        if not sub_bico_inline_samples:
            return {"entity": "InlineNote", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        sub_bico_inline_scaled = [round((v * self.SUB_INLINE_NOTE_FACTOR) + 1.5, 4) for v in sub_bico_inline_samples]
        sub_bico_inline_n = len(sub_bico_inline_scaled)
        sub_bico_inline_mean = sum(sub_bico_inline_scaled) / float(sub_bico_inline_n)
        sub_bico_inline_var = sum((x - sub_bico_inline_mean) ** 2 for x in sub_bico_inline_scaled) / float(sub_bico_inline_n)
        sub_bico_inline_std = math.sqrt(sub_bico_inline_var) or 1e-6
        sub_bico_inline_outliers = sum(1 for x in sub_bico_inline_scaled if abs(x - sub_bico_inline_mean) > 2.0 * sub_bico_inline_std)
        return {
            "entity": "InlineNote",
            "metric": "turnaround_hr",
            "count": sub_bico_inline_n,
            "mean": round(sub_bico_inline_mean, 4),
            "std_dev": round(sub_bico_inline_std, 4),
            "outliers": sub_bico_inline_outliers,
        }

    def filter_inline_note_above_bico(self, min_turnaround_hr: float = 28.0) -> List[SubmissionsBiConnectorInlineNoteRecord]:
        """Return InlineNote records in bi_connector where turnaround_hr_bico >= threshold."""
        return [r for r in self._sub_bico_inline_registry.values() if r.turnaround_hr_bico >= min_turnaround_hr]

    def export_inline_note_snapshot_bico(self) -> str:
        """Serialize InlineNote bi_connector registry state as JSON snapshot."""
        sub_bico_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_bico_stage,
                "turnaround_hr": r.turnaround_hr_bico,
                "score": r.compute_inline_note_score_bico(),
            }
            for r in self._sub_bico_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "bi_connector", "entity": "InlineNote", "rows": sub_bico_inline_rows}, indent=2)

@dataclass
class SubmissionsBiConnectorLateMarkerRecord:
    """Business Intelligence Data Connector record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_bico_stage: str = "RETURNED"
    late_hours_bico: float = 8.8
    sub_bico_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "bico", "late_marker"])
    sub_bico_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_bico(self, weight: float = 1.14) -> float:
        """Evaluate bico weighted late_hours score for LateMarker."""
        sub_bico_late_m_raw = (self.late_hours_bico * weight) + 1.8
        sub_bico_late_m_clamped = max(7.0, min(160.0, sub_bico_late_m_raw))
        return round(sub_bico_late_m_clamped, 4)

    def validate_late_marker_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker bi_connector invariants and late_hours bounds [7.0, 160.0]."""
        sub_bico_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_bico_late_m_issues.append("SUB-bico-04: missing late_marker_id")
        if self.late_hours_bico < 7.0 or self.late_hours_bico > 160.0:
            sub_bico_late_m_issues.append(f"SUB-bico-04: late_hours={self.late_hours_bico} outside [7.0, 160.0]")
        if self.submissions_bico_stage not in SUB_BI_CONNECTOR_STATES:
            sub_bico_late_m_issues.append(f"SUB-bico-04: invalid stage {self.submissions_bico_stage}")
        return len(sub_bico_late_m_issues) == 0, sub_bico_late_m_issues


class SubmissionsBiConnectorLateMarkerProcessor:
    """Business Intelligence Data Connector processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 160
    SUB_LATE_MARKER_FACTOR = 1.14

    def __init__(self):
        self._sub_bico_late_m_registry: Dict[str, SubmissionsBiConnectorLateMarkerRecord] = {}
        self._sub_bico_late_m_audit: List[str] = []

    def upsert_late_marker_bico(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsBiConnectorLateMarkerRecord:
        """Create or update LateMarker record with late_hours in bi_connector."""
        sub_bico_late_m_rec = SubmissionsBiConnectorLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_bico_stage=stage,
            late_hours_bico=float(value),
        )
        self._sub_bico_late_m_registry[rec_id] = sub_bico_late_m_rec
        self._sub_bico_late_m_audit.append(f"SUB:bico:LateMarker:{rec_id}={value:.2f}")
        return sub_bico_late_m_rec

    def smooth_late_marker_series(self, sub_bico_late_m_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over LateMarker late_hours time series."""
        if not sub_bico_late_m_series:
            return {"entity": "LateMarker", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        sub_bico_late_m_ema = sub_bico_late_m_series[0] * self.SUB_LATE_MARKER_FACTOR
        sub_bico_late_m_prev = sub_bico_late_m_ema
        for sub_bico_late_m_pt in sub_bico_late_m_series[1:]:
            sub_bico_late_m_prev = sub_bico_late_m_ema
            sub_bico_late_m_adj = (sub_bico_late_m_pt * self.SUB_LATE_MARKER_FACTOR) + 1.8
            sub_bico_late_m_ema = (alpha * sub_bico_late_m_adj) + ((1.0 - alpha) * sub_bico_late_m_ema)
        return {
            "entity": "LateMarker",
            "metric": "late_hours",
            "ema": round(sub_bico_late_m_ema, 4),
            "slope": round(sub_bico_late_m_ema - sub_bico_late_m_prev, 4),
        }

    def filter_late_marker_above_bico(self, min_late_hours: float = 17.5) -> List[SubmissionsBiConnectorLateMarkerRecord]:
        """Return LateMarker records in bi_connector where late_hours_bico >= threshold."""
        return [r for r in self._sub_bico_late_m_registry.values() if r.late_hours_bico >= min_late_hours]

    def export_late_marker_snapshot_bico(self) -> str:
        """Serialize LateMarker bi_connector registry state as JSON snapshot."""
        sub_bico_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_bico_stage,
                "late_hours": r.late_hours_bico,
                "score": r.compute_late_marker_score_bico(),
            }
            for r in self._sub_bico_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "bi_connector", "entity": "LateMarker", "rows": sub_bico_late_m_rows}, indent=2)

@dataclass
class SubmissionsBiConnectorArchiveBundleRecord:
    """Business Intelligence Data Connector record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_bico_stage: str = "UPLOADED"
    file_kb_bico: float = 20.1
    sub_bico_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "bico", "archive_bundle"])
    sub_bico_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_bico(self, weight: float = 1.31) -> float:
        """Evaluate bico weighted file_kb score for ArchiveBundle."""
        sub_bico_archiv_raw = (self.file_kb_bico * weight) + 2.1
        sub_bico_archiv_clamped = max(18.0, min(189.0, sub_bico_archiv_raw))
        return round(sub_bico_archiv_clamped, 4)

    def validate_archive_bundle_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle bi_connector invariants and file_kb bounds [18.0, 189.0]."""
        sub_bico_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_bico_archiv_issues.append("SUB-bico-05: missing archive_bundle_id")
        if self.file_kb_bico < 18.0 or self.file_kb_bico > 189.0:
            sub_bico_archiv_issues.append(f"SUB-bico-05: file_kb={self.file_kb_bico} outside [18.0, 189.0]")
        if self.submissions_bico_stage not in SUB_BI_CONNECTOR_STATES:
            sub_bico_archiv_issues.append(f"SUB-bico-05: invalid stage {self.submissions_bico_stage}")
        return len(sub_bico_archiv_issues) == 0, sub_bico_archiv_issues


class SubmissionsBiConnectorArchiveBundleProcessor:
    """Business Intelligence Data Connector processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 189
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.31

    def __init__(self):
        self._sub_bico_archiv_registry: Dict[str, SubmissionsBiConnectorArchiveBundleRecord] = {}
        self._sub_bico_archiv_audit: List[str] = []

    def upsert_archive_bundle_bico(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsBiConnectorArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in bi_connector."""
        sub_bico_archiv_rec = SubmissionsBiConnectorArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_bico_stage=stage,
            file_kb_bico=float(value),
        )
        self._sub_bico_archiv_registry[rec_id] = sub_bico_archiv_rec
        self._sub_bico_archiv_audit.append(f"SUB:bico:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_bico_archiv_rec

    def quantiles_archive_bundle_band(self, sub_bico_archiv_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ArchiveBundle file_kb."""
        if not sub_bico_archiv_values:
            return {"entity": "ArchiveBundle", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_bico_archiv_sorted = sorted(round(v * self.SUB_ARCHIVE_BUNDLE_FACTOR + 2.1, 4) for v in sub_bico_archiv_values)
        sub_bico_archiv_k = len(sub_bico_archiv_sorted) - 1
        sub_bico_archiv_p25 = sub_bico_archiv_sorted[int(0.25 * sub_bico_archiv_k)]
        sub_bico_archiv_p50 = sub_bico_archiv_sorted[int(0.50 * sub_bico_archiv_k)]
        sub_bico_archiv_p90 = sub_bico_archiv_sorted[int(0.90 * sub_bico_archiv_k)]
        return {
            "entity": "ArchiveBundle",
            "metric": "file_kb",
            "p25": sub_bico_archiv_p25,
            "p50": sub_bico_archiv_p50,
            "p90": sub_bico_archiv_p90,
        }

    def filter_archive_bundle_above_bico(self, min_file_kb: float = 32.0) -> List[SubmissionsBiConnectorArchiveBundleRecord]:
        """Return ArchiveBundle records in bi_connector where file_kb_bico >= threshold."""
        return [r for r in self._sub_bico_archiv_registry.values() if r.file_kb_bico >= min_file_kb]

    def export_archive_bundle_snapshot_bico(self) -> str:
        """Serialize ArchiveBundle bi_connector registry state as JSON snapshot."""
        sub_bico_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_bico_stage,
                "file_kb": r.file_kb_bico,
                "score": r.compute_archive_bundle_score_bico(),
            }
            for r in self._sub_bico_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "bi_connector", "entity": "ArchiveBundle", "rows": sub_bico_archiv_rows}, indent=2)

@dataclass
class SubmissionsBiConnectorRubricLinkRecord:
    """Business Intelligence Data Connector record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_bico_stage: str = "CHECKED"
    revision_num_bico: float = 6.4
    sub_bico_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "bico", "rubric_link"])
    sub_bico_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_bico(self, weight: float = 1.48) -> float:
        """Evaluate bico weighted revision_num score for RubricLink."""
        sub_bico_rubric_raw = (self.revision_num_bico * weight) + 2.4
        sub_bico_rubric_clamped = max(4.0, min(68.0, sub_bico_rubric_raw))
        return round(sub_bico_rubric_clamped, 4)

    def validate_rubric_link_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink bi_connector invariants and revision_num bounds [4.0, 68.0]."""
        sub_bico_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_bico_rubric_issues.append("SUB-bico-06: missing rubric_link_id")
        if self.revision_num_bico < 4.0 or self.revision_num_bico > 68.0:
            sub_bico_rubric_issues.append(f"SUB-bico-06: revision_num={self.revision_num_bico} outside [4.0, 68.0]")
        if self.submissions_bico_stage not in SUB_BI_CONNECTOR_STATES:
            sub_bico_rubric_issues.append(f"SUB-bico-06: invalid stage {self.submissions_bico_stage}")
        return len(sub_bico_rubric_issues) == 0, sub_bico_rubric_issues


class SubmissionsBiConnectorRubricLinkProcessor:
    """Business Intelligence Data Connector processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 68
    SUB_RUBRIC_LINK_FACTOR = 1.48

    def __init__(self):
        self._sub_bico_rubric_registry: Dict[str, SubmissionsBiConnectorRubricLinkRecord] = {}
        self._sub_bico_rubric_audit: List[str] = []

    def upsert_rubric_link_bico(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsBiConnectorRubricLinkRecord:
        """Create or update RubricLink record with revision_num in bi_connector."""
        sub_bico_rubric_rec = SubmissionsBiConnectorRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_bico_stage=stage,
            revision_num_bico=float(value),
        )
        self._sub_bico_rubric_registry[rec_id] = sub_bico_rubric_rec
        self._sub_bico_rubric_audit.append(f"SUB:bico:RubricLink:{rec_id}={value:.2f}")
        return sub_bico_rubric_rec

    def audit_rubric_link_drift(self, sub_bico_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricLink threshold drift and integrity digest."""
        sub_bico_rubric_breaches = [x for x in sub_bico_rubric_obs if x < 4.0 or x > 68.0]
        sub_bico_rubric_digest_src = f"SUB:bico:RubricLink:{len(sub_bico_rubric_obs)}:{len(sub_bico_rubric_breaches)}"
        sub_bico_rubric_digest = hashlib.sha256(sub_bico_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_bico_rubric_ratio = round(len(sub_bico_rubric_breaches) / float(len(sub_bico_rubric_obs)), 4) if sub_bico_rubric_obs else 0.0
        return {
            "entity": "RubricLink",
            "total": len(sub_bico_rubric_obs),
            "breaches": len(sub_bico_rubric_breaches),
            "breach_ratio": sub_bico_rubric_ratio,
            "digest": sub_bico_rubric_digest,
        }

    def filter_rubric_link_above_bico(self, min_revision_num: float = 21.5) -> List[SubmissionsBiConnectorRubricLinkRecord]:
        """Return RubricLink records in bi_connector where revision_num_bico >= threshold."""
        return [r for r in self._sub_bico_rubric_registry.values() if r.revision_num_bico >= min_revision_num]

    def export_rubric_link_snapshot_bico(self) -> str:
        """Serialize RubricLink bi_connector registry state as JSON snapshot."""
        sub_bico_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_bico_stage,
                "revision_num": r.revision_num_bico,
                "score": r.compute_rubric_link_score_bico(),
            }
            for r in self._sub_bico_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "bi_connector", "entity": "RubricLink", "rows": sub_bico_rubric_rows}, indent=2)
