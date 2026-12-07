"""Enterprise LMS Submissions: Performance Telemetry Collector.

Domain Code: SUB | Module: submissions.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
SUB_TELEMETRY_COLLECTOR_SEED = 431
SUB_TELEMETRY_COLLECTOR_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_TELEMETRY_COLLECTOR_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsTelemetryCollectorDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.56
    revision_num: float = 1.55
    turnaround_hr: float = 81.0
    late_hours: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_telemetry_collector_431"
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

class SubmissionsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Submissions (SUB)."""

    def __init__(self, window_limit: int = 331):
        self.window_limit = window_limit
        self._submissions_samples: Dict[str, List[float]] = defaultdict(list)
        self._submissions_counters: Dict[str, int] = defaultdict(int)

    def record_upload_revision_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._submissions_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._submissions_counters[operation] += 1

    def percentiles_checksum_receipt(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for ChecksumReceipt."""
        vals = sorted(self._submissions_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class SubmissionsTelemetryCollectorUploadRevisionRecord:
    """Performance Telemetry Collector record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_teco_stage: str = "UPLOADED"
    file_kb_teco: float = 9.4
    sub_teco_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "teco", "upload_revision"])
    sub_teco_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_teco(self, weight: float = 1.06) -> float:
        """Evaluate teco weighted file_kb score for UploadRevision."""
        sub_teco_upload_raw = (self.file_kb_teco * weight) + 2.4
        sub_teco_upload_clamped = max(7.0, min(181.0, sub_teco_upload_raw))
        return round(sub_teco_upload_clamped, 4)

    def validate_upload_revision_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision telemetry_collector invariants and file_kb bounds [7.0, 181.0]."""
        sub_teco_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_teco_upload_issues.append("SUB-teco-01: missing upload_revision_id")
        if self.file_kb_teco < 7.0 or self.file_kb_teco > 181.0:
            sub_teco_upload_issues.append(f"SUB-teco-01: file_kb={self.file_kb_teco} outside [7.0, 181.0]")
        if self.submissions_teco_stage not in SUB_TELEMETRY_COLLECTOR_STATES:
            sub_teco_upload_issues.append(f"SUB-teco-01: invalid stage {self.submissions_teco_stage}")
        return len(sub_teco_upload_issues) == 0, sub_teco_upload_issues


class SubmissionsTelemetryCollectorUploadRevisionProcessor:
    """Performance Telemetry Collector processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 181
    SUB_UPLOAD_REVISION_FACTOR = 1.06

    def __init__(self):
        self._sub_teco_upload_registry: Dict[str, SubmissionsTelemetryCollectorUploadRevisionRecord] = {}
        self._sub_teco_upload_audit: List[str] = []

    def upsert_upload_revision_teco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsTelemetryCollectorUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in telemetry_collector."""
        sub_teco_upload_rec = SubmissionsTelemetryCollectorUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_teco_stage=stage,
            file_kb_teco=float(value),
        )
        self._sub_teco_upload_registry[rec_id] = sub_teco_upload_rec
        self._sub_teco_upload_audit.append(f"SUB:teco:UploadRevision:{rec_id}={value:.2f}")
        return sub_teco_upload_rec

    def quantiles_upload_revision_band(self, sub_teco_upload_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for UploadRevision file_kb."""
        if not sub_teco_upload_values:
            return {"entity": "UploadRevision", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_teco_upload_sorted = sorted(round(v * self.SUB_UPLOAD_REVISION_FACTOR + 2.4, 4) for v in sub_teco_upload_values)
        sub_teco_upload_k = len(sub_teco_upload_sorted) - 1
        sub_teco_upload_p25 = sub_teco_upload_sorted[int(0.25 * sub_teco_upload_k)]
        sub_teco_upload_p50 = sub_teco_upload_sorted[int(0.50 * sub_teco_upload_k)]
        sub_teco_upload_p90 = sub_teco_upload_sorted[int(0.90 * sub_teco_upload_k)]
        return {
            "entity": "UploadRevision",
            "metric": "file_kb",
            "p25": sub_teco_upload_p25,
            "p50": sub_teco_upload_p50,
            "p90": sub_teco_upload_p90,
        }

    def filter_upload_revision_above_teco(self, min_file_kb: float = 7.0) -> List[SubmissionsTelemetryCollectorUploadRevisionRecord]:
        """Return UploadRevision records in telemetry_collector where file_kb_teco >= threshold."""
        return [r for r in self._sub_teco_upload_registry.values() if r.file_kb_teco >= min_file_kb]

    def export_upload_revision_snapshot_teco(self) -> str:
        """Serialize UploadRevision telemetry_collector registry state as JSON snapshot."""
        sub_teco_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_teco_stage,
                "file_kb": r.file_kb_teco,
                "score": r.compute_upload_revision_score_teco(),
            }
            for r in self._sub_teco_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "telemetry_collector", "entity": "UploadRevision", "rows": sub_teco_upload_rows}, indent=2)

@dataclass
class SubmissionsTelemetryCollectorChecksumReceiptRecord:
    """Performance Telemetry Collector record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_teco_stage: str = "CHECKED"
    revision_num_teco: float = 21.2
    sub_teco_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "teco", "checksum_receipt"])
    sub_teco_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_teco(self, weight: float = 1.23) -> float:
        """Evaluate teco weighted revision_num score for ChecksumReceipt."""
        sub_teco_checks_raw = (self.revision_num_teco * weight) + 3.2
        sub_teco_checks_clamped = max(18.0, min(60.0, sub_teco_checks_raw))
        return round(sub_teco_checks_clamped, 4)

    def validate_checksum_receipt_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt telemetry_collector invariants and revision_num bounds [18.0, 60.0]."""
        sub_teco_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_teco_checks_issues.append("SUB-teco-02: missing checksum_receipt_id")
        if self.revision_num_teco < 18.0 or self.revision_num_teco > 60.0:
            sub_teco_checks_issues.append(f"SUB-teco-02: revision_num={self.revision_num_teco} outside [18.0, 60.0]")
        if self.submissions_teco_stage not in SUB_TELEMETRY_COLLECTOR_STATES:
            sub_teco_checks_issues.append(f"SUB-teco-02: invalid stage {self.submissions_teco_stage}")
        return len(sub_teco_checks_issues) == 0, sub_teco_checks_issues


class SubmissionsTelemetryCollectorChecksumReceiptProcessor:
    """Performance Telemetry Collector processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 60
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.23

    def __init__(self):
        self._sub_teco_checks_registry: Dict[str, SubmissionsTelemetryCollectorChecksumReceiptRecord] = {}
        self._sub_teco_checks_audit: List[str] = []

    def upsert_checksum_receipt_teco(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsTelemetryCollectorChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in telemetry_collector."""
        sub_teco_checks_rec = SubmissionsTelemetryCollectorChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_teco_stage=stage,
            revision_num_teco=float(value),
        )
        self._sub_teco_checks_registry[rec_id] = sub_teco_checks_rec
        self._sub_teco_checks_audit.append(f"SUB:teco:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_teco_checks_rec

    def audit_checksum_receipt_drift(self, sub_teco_checks_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ChecksumReceipt threshold drift and integrity digest."""
        sub_teco_checks_breaches = [x for x in sub_teco_checks_obs if x < 18.0 or x > 60.0]
        sub_teco_checks_digest_src = f"SUB:teco:ChecksumReceipt:{len(sub_teco_checks_obs)}:{len(sub_teco_checks_breaches)}"
        sub_teco_checks_digest = hashlib.sha256(sub_teco_checks_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_teco_checks_ratio = round(len(sub_teco_checks_breaches) / float(len(sub_teco_checks_obs)), 4) if sub_teco_checks_obs else 0.0
        return {
            "entity": "ChecksumReceipt",
            "total": len(sub_teco_checks_obs),
            "breaches": len(sub_teco_checks_breaches),
            "breach_ratio": sub_teco_checks_ratio,
            "digest": sub_teco_checks_digest,
        }

    def filter_checksum_receipt_above_teco(self, min_revision_num: float = 21.5) -> List[SubmissionsTelemetryCollectorChecksumReceiptRecord]:
        """Return ChecksumReceipt records in telemetry_collector where revision_num_teco >= threshold."""
        return [r for r in self._sub_teco_checks_registry.values() if r.revision_num_teco >= min_revision_num]

    def export_checksum_receipt_snapshot_teco(self) -> str:
        """Serialize ChecksumReceipt telemetry_collector registry state as JSON snapshot."""
        sub_teco_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_teco_stage,
                "revision_num": r.revision_num_teco,
                "score": r.compute_checksum_receipt_score_teco(),
            }
            for r in self._sub_teco_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "telemetry_collector", "entity": "ChecksumReceipt", "rows": sub_teco_checks_rows}, indent=2)

@dataclass
class SubmissionsTelemetryCollectorInlineNoteRecord:
    """Performance Telemetry Collector record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_teco_stage: str = "GRADED"
    turnaround_hr_teco: float = 8.0
    sub_teco_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "teco", "inline_note"])
    sub_teco_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_teco(self, weight: float = 1.4) -> float:
        """Evaluate teco weighted turnaround_hr score for InlineNote."""
        sub_teco_inline_raw = (self.turnaround_hr_teco * weight) + 4.0
        sub_teco_inline_clamped = max(4.0, min(89.0, sub_teco_inline_raw))
        return round(sub_teco_inline_clamped, 4)

    def validate_inline_note_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote telemetry_collector invariants and turnaround_hr bounds [4.0, 89.0]."""
        sub_teco_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_teco_inline_issues.append("SUB-teco-03: missing inline_note_id")
        if self.turnaround_hr_teco < 4.0 or self.turnaround_hr_teco > 89.0:
            sub_teco_inline_issues.append(f"SUB-teco-03: turnaround_hr={self.turnaround_hr_teco} outside [4.0, 89.0]")
        if self.submissions_teco_stage not in SUB_TELEMETRY_COLLECTOR_STATES:
            sub_teco_inline_issues.append(f"SUB-teco-03: invalid stage {self.submissions_teco_stage}")
        return len(sub_teco_inline_issues) == 0, sub_teco_inline_issues


class SubmissionsTelemetryCollectorInlineNoteProcessor:
    """Performance Telemetry Collector processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 89
    SUB_INLINE_NOTE_FACTOR = 1.4

    def __init__(self):
        self._sub_teco_inline_registry: Dict[str, SubmissionsTelemetryCollectorInlineNoteRecord] = {}
        self._sub_teco_inline_audit: List[str] = []

    def upsert_inline_note_teco(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsTelemetryCollectorInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in telemetry_collector."""
        sub_teco_inline_rec = SubmissionsTelemetryCollectorInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_teco_stage=stage,
            turnaround_hr_teco=float(value),
        )
        self._sub_teco_inline_registry[rec_id] = sub_teco_inline_rec
        self._sub_teco_inline_audit.append(f"SUB:teco:InlineNote:{rec_id}={value:.2f}")
        return sub_teco_inline_rec

    def entropy_inline_note_buckets(self, sub_teco_inline_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for InlineNote."""
        if not sub_teco_inline_points:
            return {"entity": "InlineNote", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        sub_teco_inline_lo, sub_teco_inline_hi = min(sub_teco_inline_points), max(sub_teco_inline_points)
        sub_teco_inline_span = (sub_teco_inline_hi - sub_teco_inline_lo) or 1.0
        sub_teco_inline_hist = [0] * bins
        for sub_teco_inline_p in sub_teco_inline_points:
            sub_teco_inline_bi = min(bins - 1, int(((sub_teco_inline_p - sub_teco_inline_lo) / sub_teco_inline_span) * bins))
            sub_teco_inline_hist[sub_teco_inline_bi] += 1
        sub_teco_inline_tot = float(len(sub_teco_inline_points))
        sub_teco_inline_ent = -sum((c / sub_teco_inline_tot) * math.log2(c / sub_teco_inline_tot) for c in sub_teco_inline_hist if c > 0)
        return {
            "entity": "InlineNote",
            "bins": sub_teco_inline_hist,
            "entropy": round(sub_teco_inline_ent, 4),
        }

    def filter_inline_note_above_teco(self, min_turnaround_hr: float = 11.0) -> List[SubmissionsTelemetryCollectorInlineNoteRecord]:
        """Return InlineNote records in telemetry_collector where turnaround_hr_teco >= threshold."""
        return [r for r in self._sub_teco_inline_registry.values() if r.turnaround_hr_teco >= min_turnaround_hr]

    def export_inline_note_snapshot_teco(self) -> str:
        """Serialize InlineNote telemetry_collector registry state as JSON snapshot."""
        sub_teco_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_teco_stage,
                "turnaround_hr": r.turnaround_hr_teco,
                "score": r.compute_inline_note_score_teco(),
            }
            for r in self._sub_teco_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "telemetry_collector", "entity": "InlineNote", "rows": sub_teco_inline_rows}, indent=2)

@dataclass
class SubmissionsTelemetryCollectorLateMarkerRecord:
    """Performance Telemetry Collector record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_teco_stage: str = "RETURNED"
    late_hours_teco: float = 15.1
    sub_teco_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "teco", "late_marker"])
    sub_teco_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_teco(self, weight: float = 1.57) -> float:
        """Evaluate teco weighted late_hours score for LateMarker."""
        sub_teco_late_m_raw = (self.late_hours_teco * weight) + 0.1
        sub_teco_late_m_clamped = max(15.0, min(118.0, sub_teco_late_m_raw))
        return round(sub_teco_late_m_clamped, 4)

    def validate_late_marker_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker telemetry_collector invariants and late_hours bounds [15.0, 118.0]."""
        sub_teco_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_teco_late_m_issues.append("SUB-teco-04: missing late_marker_id")
        if self.late_hours_teco < 15.0 or self.late_hours_teco > 118.0:
            sub_teco_late_m_issues.append(f"SUB-teco-04: late_hours={self.late_hours_teco} outside [15.0, 118.0]")
        if self.submissions_teco_stage not in SUB_TELEMETRY_COLLECTOR_STATES:
            sub_teco_late_m_issues.append(f"SUB-teco-04: invalid stage {self.submissions_teco_stage}")
        return len(sub_teco_late_m_issues) == 0, sub_teco_late_m_issues


class SubmissionsTelemetryCollectorLateMarkerProcessor:
    """Performance Telemetry Collector processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 118
    SUB_LATE_MARKER_FACTOR = 1.57

    def __init__(self):
        self._sub_teco_late_m_registry: Dict[str, SubmissionsTelemetryCollectorLateMarkerRecord] = {}
        self._sub_teco_late_m_audit: List[str] = []

    def upsert_late_marker_teco(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsTelemetryCollectorLateMarkerRecord:
        """Create or update LateMarker record with late_hours in telemetry_collector."""
        sub_teco_late_m_rec = SubmissionsTelemetryCollectorLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_teco_stage=stage,
            late_hours_teco=float(value),
        )
        self._sub_teco_late_m_registry[rec_id] = sub_teco_late_m_rec
        self._sub_teco_late_m_audit.append(f"SUB:teco:LateMarker:{rec_id}={value:.2f}")
        return sub_teco_late_m_rec

    def evaluate_late_marker_cohort(self, sub_teco_late_m_samples: List[float]) -> Dict[str, Any]:
        """Compute LateMarker cohort dispersion and z-score outlier count."""
        if not sub_teco_late_m_samples:
            return {"entity": "LateMarker", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        sub_teco_late_m_scaled = [round((v * self.SUB_LATE_MARKER_FACTOR) + 0.1, 4) for v in sub_teco_late_m_samples]
        sub_teco_late_m_n = len(sub_teco_late_m_scaled)
        sub_teco_late_m_mean = sum(sub_teco_late_m_scaled) / float(sub_teco_late_m_n)
        sub_teco_late_m_var = sum((x - sub_teco_late_m_mean) ** 2 for x in sub_teco_late_m_scaled) / float(sub_teco_late_m_n)
        sub_teco_late_m_std = math.sqrt(sub_teco_late_m_var) or 1e-6
        sub_teco_late_m_outliers = sum(1 for x in sub_teco_late_m_scaled if abs(x - sub_teco_late_m_mean) > 2.0 * sub_teco_late_m_std)
        return {
            "entity": "LateMarker",
            "metric": "late_hours",
            "count": sub_teco_late_m_n,
            "mean": round(sub_teco_late_m_mean, 4),
            "std_dev": round(sub_teco_late_m_std, 4),
            "outliers": sub_teco_late_m_outliers,
        }

    def filter_late_marker_above_teco(self, min_late_hours: float = 25.5) -> List[SubmissionsTelemetryCollectorLateMarkerRecord]:
        """Return LateMarker records in telemetry_collector where late_hours_teco >= threshold."""
        return [r for r in self._sub_teco_late_m_registry.values() if r.late_hours_teco >= min_late_hours]

    def export_late_marker_snapshot_teco(self) -> str:
        """Serialize LateMarker telemetry_collector registry state as JSON snapshot."""
        sub_teco_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_teco_stage,
                "late_hours": r.late_hours_teco,
                "score": r.compute_late_marker_score_teco(),
            }
            for r in self._sub_teco_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "telemetry_collector", "entity": "LateMarker", "rows": sub_teco_late_m_rows}, indent=2)

@dataclass
class SubmissionsTelemetryCollectorArchiveBundleRecord:
    """Performance Telemetry Collector record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_teco_stage: str = "UPLOADED"
    file_kb_teco: float = 1.9
    sub_teco_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "teco", "archive_bundle"])
    sub_teco_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_teco(self, weight: float = 1.74) -> float:
        """Evaluate teco weighted file_kb score for ArchiveBundle."""
        sub_teco_archiv_raw = (self.file_kb_teco * weight) + 0.9
        sub_teco_archiv_clamped = max(1.0, min(147.0, sub_teco_archiv_raw))
        return round(sub_teco_archiv_clamped, 4)

    def validate_archive_bundle_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle telemetry_collector invariants and file_kb bounds [1.0, 147.0]."""
        sub_teco_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_teco_archiv_issues.append("SUB-teco-05: missing archive_bundle_id")
        if self.file_kb_teco < 1.0 or self.file_kb_teco > 147.0:
            sub_teco_archiv_issues.append(f"SUB-teco-05: file_kb={self.file_kb_teco} outside [1.0, 147.0]")
        if self.submissions_teco_stage not in SUB_TELEMETRY_COLLECTOR_STATES:
            sub_teco_archiv_issues.append(f"SUB-teco-05: invalid stage {self.submissions_teco_stage}")
        return len(sub_teco_archiv_issues) == 0, sub_teco_archiv_issues


class SubmissionsTelemetryCollectorArchiveBundleProcessor:
    """Performance Telemetry Collector processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 147
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.74

    def __init__(self):
        self._sub_teco_archiv_registry: Dict[str, SubmissionsTelemetryCollectorArchiveBundleRecord] = {}
        self._sub_teco_archiv_audit: List[str] = []

    def upsert_archive_bundle_teco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsTelemetryCollectorArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in telemetry_collector."""
        sub_teco_archiv_rec = SubmissionsTelemetryCollectorArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_teco_stage=stage,
            file_kb_teco=float(value),
        )
        self._sub_teco_archiv_registry[rec_id] = sub_teco_archiv_rec
        self._sub_teco_archiv_audit.append(f"SUB:teco:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_teco_archiv_rec

    def smooth_archive_bundle_series(self, sub_teco_archiv_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over ArchiveBundle file_kb time series."""
        if not sub_teco_archiv_series:
            return {"entity": "ArchiveBundle", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        sub_teco_archiv_ema = sub_teco_archiv_series[0] * self.SUB_ARCHIVE_BUNDLE_FACTOR
        sub_teco_archiv_prev = sub_teco_archiv_ema
        for sub_teco_archiv_pt in sub_teco_archiv_series[1:]:
            sub_teco_archiv_prev = sub_teco_archiv_ema
            sub_teco_archiv_adj = (sub_teco_archiv_pt * self.SUB_ARCHIVE_BUNDLE_FACTOR) + 0.9
            sub_teco_archiv_ema = (alpha * sub_teco_archiv_adj) + ((1.0 - alpha) * sub_teco_archiv_ema)
        return {
            "entity": "ArchiveBundle",
            "metric": "file_kb",
            "ema": round(sub_teco_archiv_ema, 4),
            "slope": round(sub_teco_archiv_ema - sub_teco_archiv_prev, 4),
        }

    def filter_archive_bundle_above_teco(self, min_file_kb: float = 15.0) -> List[SubmissionsTelemetryCollectorArchiveBundleRecord]:
        """Return ArchiveBundle records in telemetry_collector where file_kb_teco >= threshold."""
        return [r for r in self._sub_teco_archiv_registry.values() if r.file_kb_teco >= min_file_kb]

    def export_archive_bundle_snapshot_teco(self) -> str:
        """Serialize ArchiveBundle telemetry_collector registry state as JSON snapshot."""
        sub_teco_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_teco_stage,
                "file_kb": r.file_kb_teco,
                "score": r.compute_archive_bundle_score_teco(),
            }
            for r in self._sub_teco_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "telemetry_collector", "entity": "ArchiveBundle", "rows": sub_teco_archiv_rows}, indent=2)

@dataclass
class SubmissionsTelemetryCollectorRubricLinkRecord:
    """Performance Telemetry Collector record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_teco_stage: str = "CHECKED"
    revision_num_teco: float = 13.7
    sub_teco_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "teco", "rubric_link"])
    sub_teco_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_teco(self, weight: float = 1.06) -> float:
        """Evaluate teco weighted revision_num score for RubricLink."""
        sub_teco_rubric_raw = (self.revision_num_teco * weight) + 1.7
        sub_teco_rubric_clamped = max(12.0, min(176.0, sub_teco_rubric_raw))
        return round(sub_teco_rubric_clamped, 4)

    def validate_rubric_link_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink telemetry_collector invariants and revision_num bounds [12.0, 176.0]."""
        sub_teco_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_teco_rubric_issues.append("SUB-teco-06: missing rubric_link_id")
        if self.revision_num_teco < 12.0 or self.revision_num_teco > 176.0:
            sub_teco_rubric_issues.append(f"SUB-teco-06: revision_num={self.revision_num_teco} outside [12.0, 176.0]")
        if self.submissions_teco_stage not in SUB_TELEMETRY_COLLECTOR_STATES:
            sub_teco_rubric_issues.append(f"SUB-teco-06: invalid stage {self.submissions_teco_stage}")
        return len(sub_teco_rubric_issues) == 0, sub_teco_rubric_issues


class SubmissionsTelemetryCollectorRubricLinkProcessor:
    """Performance Telemetry Collector processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 176
    SUB_RUBRIC_LINK_FACTOR = 1.06

    def __init__(self):
        self._sub_teco_rubric_registry: Dict[str, SubmissionsTelemetryCollectorRubricLinkRecord] = {}
        self._sub_teco_rubric_audit: List[str] = []

    def upsert_rubric_link_teco(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsTelemetryCollectorRubricLinkRecord:
        """Create or update RubricLink record with revision_num in telemetry_collector."""
        sub_teco_rubric_rec = SubmissionsTelemetryCollectorRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_teco_stage=stage,
            revision_num_teco=float(value),
        )
        self._sub_teco_rubric_registry[rec_id] = sub_teco_rubric_rec
        self._sub_teco_rubric_audit.append(f"SUB:teco:RubricLink:{rec_id}={value:.2f}")
        return sub_teco_rubric_rec

    def quantiles_rubric_link_band(self, sub_teco_rubric_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RubricLink revision_num."""
        if not sub_teco_rubric_values:
            return {"entity": "RubricLink", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_teco_rubric_sorted = sorted(round(v * self.SUB_RUBRIC_LINK_FACTOR + 1.7, 4) for v in sub_teco_rubric_values)
        sub_teco_rubric_k = len(sub_teco_rubric_sorted) - 1
        sub_teco_rubric_p25 = sub_teco_rubric_sorted[int(0.25 * sub_teco_rubric_k)]
        sub_teco_rubric_p50 = sub_teco_rubric_sorted[int(0.50 * sub_teco_rubric_k)]
        sub_teco_rubric_p90 = sub_teco_rubric_sorted[int(0.90 * sub_teco_rubric_k)]
        return {
            "entity": "RubricLink",
            "metric": "revision_num",
            "p25": sub_teco_rubric_p25,
            "p50": sub_teco_rubric_p50,
            "p90": sub_teco_rubric_p90,
        }

    def filter_rubric_link_above_teco(self, min_revision_num: float = 29.5) -> List[SubmissionsTelemetryCollectorRubricLinkRecord]:
        """Return RubricLink records in telemetry_collector where revision_num_teco >= threshold."""
        return [r for r in self._sub_teco_rubric_registry.values() if r.revision_num_teco >= min_revision_num]

    def export_rubric_link_snapshot_teco(self) -> str:
        """Serialize RubricLink telemetry_collector registry state as JSON snapshot."""
        sub_teco_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_teco_stage,
                "revision_num": r.revision_num_teco,
                "score": r.compute_rubric_link_score_teco(),
            }
            for r in self._sub_teco_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "telemetry_collector", "entity": "RubricLink", "rows": sub_teco_rubric_rows}, indent=2)
