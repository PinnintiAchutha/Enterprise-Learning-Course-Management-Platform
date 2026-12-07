"""Enterprise LMS Submissions: Security Boundary Interceptor.

Domain Code: SUB | Module: submissions.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
SUB_SECURITY_INTERCEPTOR_SEED = 445
SUB_SECURITY_INTERCEPTOR_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_SECURITY_INTERCEPTOR_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsSecurityInterceptorDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.7
    revision_num: float = 2.25
    turnaround_hr: float = 95.0
    late_hours: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_security_interceptor_445"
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

class SubmissionsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Submissions (SUB)."""

    def __init__(self, capacity: float = 25.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._submissions_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_upload_revision_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for UploadRevision actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._submissions_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._submissions_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._submissions_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_checksum_receipt_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from ChecksumReceipt input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class SubmissionsSecurityInterceptorUploadRevisionRecord:
    """Security Boundary Interceptor record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_sein_stage: str = "UPLOADED"
    file_kb_sein: float = 22.9
    sub_sein_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "upload_revision"])
    sub_sein_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_sein(self, weight: float = 1.2) -> float:
        """Evaluate sein weighted file_kb score for UploadRevision."""
        sub_sein_upload_raw = (self.file_kb_sein * weight) + 1.9
        sub_sein_upload_clamped = max(21.0, min(195.0, sub_sein_upload_raw))
        return round(sub_sein_upload_clamped, 4)

    def validate_upload_revision_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision security_interceptor invariants and file_kb bounds [21.0, 195.0]."""
        sub_sein_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_sein_upload_issues.append("SUB-sein-01: missing upload_revision_id")
        if self.file_kb_sein < 21.0 or self.file_kb_sein > 195.0:
            sub_sein_upload_issues.append(f"SUB-sein-01: file_kb={self.file_kb_sein} outside [21.0, 195.0]")
        if self.submissions_sein_stage not in SUB_SECURITY_INTERCEPTOR_STATES:
            sub_sein_upload_issues.append(f"SUB-sein-01: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_upload_issues) == 0, sub_sein_upload_issues


class SubmissionsSecurityInterceptorUploadRevisionProcessor:
    """Security Boundary Interceptor processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 195
    SUB_UPLOAD_REVISION_FACTOR = 1.2

    def __init__(self):
        self._sub_sein_upload_registry: Dict[str, SubmissionsSecurityInterceptorUploadRevisionRecord] = {}
        self._sub_sein_upload_audit: List[str] = []

    def upsert_upload_revision_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsSecurityInterceptorUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in security_interceptor."""
        sub_sein_upload_rec = SubmissionsSecurityInterceptorUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_sein_stage=stage,
            file_kb_sein=float(value),
        )
        self._sub_sein_upload_registry[rec_id] = sub_sein_upload_rec
        self._sub_sein_upload_audit.append(f"SUB:sein:UploadRevision:{rec_id}={value:.2f}")
        return sub_sein_upload_rec

    def entropy_upload_revision_buckets(self, sub_sein_upload_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for UploadRevision."""
        if not sub_sein_upload_points:
            return {"entity": "UploadRevision", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        sub_sein_upload_lo, sub_sein_upload_hi = min(sub_sein_upload_points), max(sub_sein_upload_points)
        sub_sein_upload_span = (sub_sein_upload_hi - sub_sein_upload_lo) or 1.0
        sub_sein_upload_hist = [0] * bins
        for sub_sein_upload_p in sub_sein_upload_points:
            sub_sein_upload_bi = min(bins - 1, int(((sub_sein_upload_p - sub_sein_upload_lo) / sub_sein_upload_span) * bins))
            sub_sein_upload_hist[sub_sein_upload_bi] += 1
        sub_sein_upload_tot = float(len(sub_sein_upload_points))
        sub_sein_upload_ent = -sum((c / sub_sein_upload_tot) * math.log2(c / sub_sein_upload_tot) for c in sub_sein_upload_hist if c > 0)
        return {
            "entity": "UploadRevision",
            "bins": sub_sein_upload_hist,
            "entropy": round(sub_sein_upload_ent, 4),
        }

    def filter_upload_revision_above_sein(self, min_file_kb: float = 21.0) -> List[SubmissionsSecurityInterceptorUploadRevisionRecord]:
        """Return UploadRevision records in security_interceptor where file_kb_sein >= threshold."""
        return [r for r in self._sub_sein_upload_registry.values() if r.file_kb_sein >= min_file_kb]

    def export_upload_revision_snapshot_sein(self) -> str:
        """Serialize UploadRevision security_interceptor registry state as JSON snapshot."""
        sub_sein_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_sein_stage,
                "file_kb": r.file_kb_sein,
                "score": r.compute_upload_revision_score_sein(),
            }
            for r in self._sub_sein_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "security_interceptor", "entity": "UploadRevision", "rows": sub_sein_upload_rows}, indent=2)

@dataclass
class SubmissionsSecurityInterceptorChecksumReceiptRecord:
    """Security Boundary Interceptor record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_sein_stage: str = "CHECKED"
    revision_num_sein: float = 11.1
    sub_sein_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "checksum_receipt"])
    sub_sein_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_sein(self, weight: float = 1.37) -> float:
        """Evaluate sein weighted revision_num score for ChecksumReceipt."""
        sub_sein_checks_raw = (self.revision_num_sein * weight) + 4.1
        sub_sein_checks_clamped = max(7.0, min(74.0, sub_sein_checks_raw))
        return round(sub_sein_checks_clamped, 4)

    def validate_checksum_receipt_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt security_interceptor invariants and revision_num bounds [7.0, 74.0]."""
        sub_sein_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_sein_checks_issues.append("SUB-sein-02: missing checksum_receipt_id")
        if self.revision_num_sein < 7.0 or self.revision_num_sein > 74.0:
            sub_sein_checks_issues.append(f"SUB-sein-02: revision_num={self.revision_num_sein} outside [7.0, 74.0]")
        if self.submissions_sein_stage not in SUB_SECURITY_INTERCEPTOR_STATES:
            sub_sein_checks_issues.append(f"SUB-sein-02: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_checks_issues) == 0, sub_sein_checks_issues


class SubmissionsSecurityInterceptorChecksumReceiptProcessor:
    """Security Boundary Interceptor processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 74
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.37

    def __init__(self):
        self._sub_sein_checks_registry: Dict[str, SubmissionsSecurityInterceptorChecksumReceiptRecord] = {}
        self._sub_sein_checks_audit: List[str] = []

    def upsert_checksum_receipt_sein(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsSecurityInterceptorChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in security_interceptor."""
        sub_sein_checks_rec = SubmissionsSecurityInterceptorChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_sein_stage=stage,
            revision_num_sein=float(value),
        )
        self._sub_sein_checks_registry[rec_id] = sub_sein_checks_rec
        self._sub_sein_checks_audit.append(f"SUB:sein:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_sein_checks_rec

    def evaluate_checksum_receipt_cohort(self, sub_sein_checks_samples: List[float]) -> Dict[str, Any]:
        """Compute ChecksumReceipt cohort dispersion and z-score outlier count."""
        if not sub_sein_checks_samples:
            return {"entity": "ChecksumReceipt", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        sub_sein_checks_scaled = [round((v * self.SUB_CHECKSUM_RECEIPT_FACTOR) + 4.1, 4) for v in sub_sein_checks_samples]
        sub_sein_checks_n = len(sub_sein_checks_scaled)
        sub_sein_checks_mean = sum(sub_sein_checks_scaled) / float(sub_sein_checks_n)
        sub_sein_checks_var = sum((x - sub_sein_checks_mean) ** 2 for x in sub_sein_checks_scaled) / float(sub_sein_checks_n)
        sub_sein_checks_std = math.sqrt(sub_sein_checks_var) or 1e-6
        sub_sein_checks_outliers = sum(1 for x in sub_sein_checks_scaled if abs(x - sub_sein_checks_mean) > 2.0 * sub_sein_checks_std)
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "count": sub_sein_checks_n,
            "mean": round(sub_sein_checks_mean, 4),
            "std_dev": round(sub_sein_checks_std, 4),
            "outliers": sub_sein_checks_outliers,
        }

    def filter_checksum_receipt_above_sein(self, min_revision_num: float = 10.5) -> List[SubmissionsSecurityInterceptorChecksumReceiptRecord]:
        """Return ChecksumReceipt records in security_interceptor where revision_num_sein >= threshold."""
        return [r for r in self._sub_sein_checks_registry.values() if r.revision_num_sein >= min_revision_num]

    def export_checksum_receipt_snapshot_sein(self) -> str:
        """Serialize ChecksumReceipt security_interceptor registry state as JSON snapshot."""
        sub_sein_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_sein_stage,
                "revision_num": r.revision_num_sein,
                "score": r.compute_checksum_receipt_score_sein(),
            }
            for r in self._sub_sein_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "security_interceptor", "entity": "ChecksumReceipt", "rows": sub_sein_checks_rows}, indent=2)

@dataclass
class SubmissionsSecurityInterceptorInlineNoteRecord:
    """Security Boundary Interceptor record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_sein_stage: str = "GRADED"
    turnaround_hr_sein: float = 19.6
    sub_sein_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "inline_note"])
    sub_sein_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_sein(self, weight: float = 1.54) -> float:
        """Evaluate sein weighted turnaround_hr score for InlineNote."""
        sub_sein_inline_raw = (self.turnaround_hr_sein * weight) + 1.6
        sub_sein_inline_clamped = max(18.0, min(103.0, sub_sein_inline_raw))
        return round(sub_sein_inline_clamped, 4)

    def validate_inline_note_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote security_interceptor invariants and turnaround_hr bounds [18.0, 103.0]."""
        sub_sein_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_sein_inline_issues.append("SUB-sein-03: missing inline_note_id")
        if self.turnaround_hr_sein < 18.0 or self.turnaround_hr_sein > 103.0:
            sub_sein_inline_issues.append(f"SUB-sein-03: turnaround_hr={self.turnaround_hr_sein} outside [18.0, 103.0]")
        if self.submissions_sein_stage not in SUB_SECURITY_INTERCEPTOR_STATES:
            sub_sein_inline_issues.append(f"SUB-sein-03: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_inline_issues) == 0, sub_sein_inline_issues


class SubmissionsSecurityInterceptorInlineNoteProcessor:
    """Security Boundary Interceptor processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 103
    SUB_INLINE_NOTE_FACTOR = 1.54

    def __init__(self):
        self._sub_sein_inline_registry: Dict[str, SubmissionsSecurityInterceptorInlineNoteRecord] = {}
        self._sub_sein_inline_audit: List[str] = []

    def upsert_inline_note_sein(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsSecurityInterceptorInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in security_interceptor."""
        sub_sein_inline_rec = SubmissionsSecurityInterceptorInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_sein_stage=stage,
            turnaround_hr_sein=float(value),
        )
        self._sub_sein_inline_registry[rec_id] = sub_sein_inline_rec
        self._sub_sein_inline_audit.append(f"SUB:sein:InlineNote:{rec_id}={value:.2f}")
        return sub_sein_inline_rec

    def smooth_inline_note_series(self, sub_sein_inline_series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over InlineNote turnaround_hr time series."""
        if not sub_sein_inline_series:
            return {"entity": "InlineNote", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        sub_sein_inline_ema = sub_sein_inline_series[0] * self.SUB_INLINE_NOTE_FACTOR
        sub_sein_inline_prev = sub_sein_inline_ema
        for sub_sein_inline_pt in sub_sein_inline_series[1:]:
            sub_sein_inline_prev = sub_sein_inline_ema
            sub_sein_inline_adj = (sub_sein_inline_pt * self.SUB_INLINE_NOTE_FACTOR) + 1.6
            sub_sein_inline_ema = (alpha * sub_sein_inline_adj) + ((1.0 - alpha) * sub_sein_inline_ema)
        return {
            "entity": "InlineNote",
            "metric": "turnaround_hr",
            "ema": round(sub_sein_inline_ema, 4),
            "slope": round(sub_sein_inline_ema - sub_sein_inline_prev, 4),
        }

    def filter_inline_note_above_sein(self, min_turnaround_hr: float = 25.0) -> List[SubmissionsSecurityInterceptorInlineNoteRecord]:
        """Return InlineNote records in security_interceptor where turnaround_hr_sein >= threshold."""
        return [r for r in self._sub_sein_inline_registry.values() if r.turnaround_hr_sein >= min_turnaround_hr]

    def export_inline_note_snapshot_sein(self) -> str:
        """Serialize InlineNote security_interceptor registry state as JSON snapshot."""
        sub_sein_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_sein_stage,
                "turnaround_hr": r.turnaround_hr_sein,
                "score": r.compute_inline_note_score_sein(),
            }
            for r in self._sub_sein_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "security_interceptor", "entity": "InlineNote", "rows": sub_sein_inline_rows}, indent=2)

@dataclass
class SubmissionsSecurityInterceptorLateMarkerRecord:
    """Security Boundary Interceptor record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_sein_stage: str = "RETURNED"
    late_hours_sein: float = 7.8
    sub_sein_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "late_marker"])
    sub_sein_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_sein(self, weight: float = 1.71) -> float:
        """Evaluate sein weighted late_hours score for LateMarker."""
        sub_sein_late_m_raw = (self.late_hours_sein * weight) + 3.8
        sub_sein_late_m_clamped = max(4.0, min(132.0, sub_sein_late_m_raw))
        return round(sub_sein_late_m_clamped, 4)

    def validate_late_marker_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker security_interceptor invariants and late_hours bounds [4.0, 132.0]."""
        sub_sein_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_sein_late_m_issues.append("SUB-sein-04: missing late_marker_id")
        if self.late_hours_sein < 4.0 or self.late_hours_sein > 132.0:
            sub_sein_late_m_issues.append(f"SUB-sein-04: late_hours={self.late_hours_sein} outside [4.0, 132.0]")
        if self.submissions_sein_stage not in SUB_SECURITY_INTERCEPTOR_STATES:
            sub_sein_late_m_issues.append(f"SUB-sein-04: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_late_m_issues) == 0, sub_sein_late_m_issues


class SubmissionsSecurityInterceptorLateMarkerProcessor:
    """Security Boundary Interceptor processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 132
    SUB_LATE_MARKER_FACTOR = 1.71

    def __init__(self):
        self._sub_sein_late_m_registry: Dict[str, SubmissionsSecurityInterceptorLateMarkerRecord] = {}
        self._sub_sein_late_m_audit: List[str] = []

    def upsert_late_marker_sein(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsSecurityInterceptorLateMarkerRecord:
        """Create or update LateMarker record with late_hours in security_interceptor."""
        sub_sein_late_m_rec = SubmissionsSecurityInterceptorLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_sein_stage=stage,
            late_hours_sein=float(value),
        )
        self._sub_sein_late_m_registry[rec_id] = sub_sein_late_m_rec
        self._sub_sein_late_m_audit.append(f"SUB:sein:LateMarker:{rec_id}={value:.2f}")
        return sub_sein_late_m_rec

    def quantiles_late_marker_band(self, sub_sein_late_m_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LateMarker late_hours."""
        if not sub_sein_late_m_values:
            return {"entity": "LateMarker", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_sein_late_m_sorted = sorted(round(v * self.SUB_LATE_MARKER_FACTOR + 3.8, 4) for v in sub_sein_late_m_values)
        sub_sein_late_m_k = len(sub_sein_late_m_sorted) - 1
        sub_sein_late_m_p25 = sub_sein_late_m_sorted[int(0.25 * sub_sein_late_m_k)]
        sub_sein_late_m_p50 = sub_sein_late_m_sorted[int(0.50 * sub_sein_late_m_k)]
        sub_sein_late_m_p90 = sub_sein_late_m_sorted[int(0.90 * sub_sein_late_m_k)]
        return {
            "entity": "LateMarker",
            "metric": "late_hours",
            "p25": sub_sein_late_m_p25,
            "p50": sub_sein_late_m_p50,
            "p90": sub_sein_late_m_p90,
        }

    def filter_late_marker_above_sein(self, min_late_hours: float = 14.5) -> List[SubmissionsSecurityInterceptorLateMarkerRecord]:
        """Return LateMarker records in security_interceptor where late_hours_sein >= threshold."""
        return [r for r in self._sub_sein_late_m_registry.values() if r.late_hours_sein >= min_late_hours]

    def export_late_marker_snapshot_sein(self) -> str:
        """Serialize LateMarker security_interceptor registry state as JSON snapshot."""
        sub_sein_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_sein_stage,
                "late_hours": r.late_hours_sein,
                "score": r.compute_late_marker_score_sein(),
            }
            for r in self._sub_sein_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "security_interceptor", "entity": "LateMarker", "rows": sub_sein_late_m_rows}, indent=2)

@dataclass
class SubmissionsSecurityInterceptorArchiveBundleRecord:
    """Security Boundary Interceptor record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_sein_stage: str = "UPLOADED"
    file_kb_sein: float = 16.3
    sub_sein_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "archive_bundle"])
    sub_sein_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_sein(self, weight: float = 1.03) -> float:
        """Evaluate sein weighted file_kb score for ArchiveBundle."""
        sub_sein_archiv_raw = (self.file_kb_sein * weight) + 1.3
        sub_sein_archiv_clamped = max(15.0, min(161.0, sub_sein_archiv_raw))
        return round(sub_sein_archiv_clamped, 4)

    def validate_archive_bundle_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle security_interceptor invariants and file_kb bounds [15.0, 161.0]."""
        sub_sein_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_sein_archiv_issues.append("SUB-sein-05: missing archive_bundle_id")
        if self.file_kb_sein < 15.0 or self.file_kb_sein > 161.0:
            sub_sein_archiv_issues.append(f"SUB-sein-05: file_kb={self.file_kb_sein} outside [15.0, 161.0]")
        if self.submissions_sein_stage not in SUB_SECURITY_INTERCEPTOR_STATES:
            sub_sein_archiv_issues.append(f"SUB-sein-05: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_archiv_issues) == 0, sub_sein_archiv_issues


class SubmissionsSecurityInterceptorArchiveBundleProcessor:
    """Security Boundary Interceptor processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 161
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.03

    def __init__(self):
        self._sub_sein_archiv_registry: Dict[str, SubmissionsSecurityInterceptorArchiveBundleRecord] = {}
        self._sub_sein_archiv_audit: List[str] = []

    def upsert_archive_bundle_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsSecurityInterceptorArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in security_interceptor."""
        sub_sein_archiv_rec = SubmissionsSecurityInterceptorArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_sein_stage=stage,
            file_kb_sein=float(value),
        )
        self._sub_sein_archiv_registry[rec_id] = sub_sein_archiv_rec
        self._sub_sein_archiv_audit.append(f"SUB:sein:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_sein_archiv_rec

    def audit_archive_bundle_drift(self, sub_sein_archiv_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ArchiveBundle threshold drift and integrity digest."""
        sub_sein_archiv_breaches = [x for x in sub_sein_archiv_obs if x < 15.0 or x > 161.0]
        sub_sein_archiv_digest_src = f"SUB:sein:ArchiveBundle:{len(sub_sein_archiv_obs)}:{len(sub_sein_archiv_breaches)}"
        sub_sein_archiv_digest = hashlib.sha256(sub_sein_archiv_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_sein_archiv_ratio = round(len(sub_sein_archiv_breaches) / float(len(sub_sein_archiv_obs)), 4) if sub_sein_archiv_obs else 0.0
        return {
            "entity": "ArchiveBundle",
            "total": len(sub_sein_archiv_obs),
            "breaches": len(sub_sein_archiv_breaches),
            "breach_ratio": sub_sein_archiv_ratio,
            "digest": sub_sein_archiv_digest,
        }

    def filter_archive_bundle_above_sein(self, min_file_kb: float = 29.0) -> List[SubmissionsSecurityInterceptorArchiveBundleRecord]:
        """Return ArchiveBundle records in security_interceptor where file_kb_sein >= threshold."""
        return [r for r in self._sub_sein_archiv_registry.values() if r.file_kb_sein >= min_file_kb]

    def export_archive_bundle_snapshot_sein(self) -> str:
        """Serialize ArchiveBundle security_interceptor registry state as JSON snapshot."""
        sub_sein_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_sein_stage,
                "file_kb": r.file_kb_sein,
                "score": r.compute_archive_bundle_score_sein(),
            }
            for r in self._sub_sein_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "security_interceptor", "entity": "ArchiveBundle", "rows": sub_sein_archiv_rows}, indent=2)

@dataclass
class SubmissionsSecurityInterceptorRubricLinkRecord:
    """Security Boundary Interceptor record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_sein_stage: str = "CHECKED"
    revision_num_sein: float = 4.5
    sub_sein_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "rubric_link"])
    sub_sein_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_sein(self, weight: float = 1.2) -> float:
        """Evaluate sein weighted revision_num score for RubricLink."""
        sub_sein_rubric_raw = (self.revision_num_sein * weight) + 3.5
        sub_sein_rubric_clamped = max(1.0, min(190.0, sub_sein_rubric_raw))
        return round(sub_sein_rubric_clamped, 4)

    def validate_rubric_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink security_interceptor invariants and revision_num bounds [1.0, 190.0]."""
        sub_sein_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_sein_rubric_issues.append("SUB-sein-06: missing rubric_link_id")
        if self.revision_num_sein < 1.0 or self.revision_num_sein > 190.0:
            sub_sein_rubric_issues.append(f"SUB-sein-06: revision_num={self.revision_num_sein} outside [1.0, 190.0]")
        if self.submissions_sein_stage not in SUB_SECURITY_INTERCEPTOR_STATES:
            sub_sein_rubric_issues.append(f"SUB-sein-06: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_rubric_issues) == 0, sub_sein_rubric_issues


class SubmissionsSecurityInterceptorRubricLinkProcessor:
    """Security Boundary Interceptor processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 190
    SUB_RUBRIC_LINK_FACTOR = 1.2

    def __init__(self):
        self._sub_sein_rubric_registry: Dict[str, SubmissionsSecurityInterceptorRubricLinkRecord] = {}
        self._sub_sein_rubric_audit: List[str] = []

    def upsert_rubric_link_sein(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsSecurityInterceptorRubricLinkRecord:
        """Create or update RubricLink record with revision_num in security_interceptor."""
        sub_sein_rubric_rec = SubmissionsSecurityInterceptorRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_sein_stage=stage,
            revision_num_sein=float(value),
        )
        self._sub_sein_rubric_registry[rec_id] = sub_sein_rubric_rec
        self._sub_sein_rubric_audit.append(f"SUB:sein:RubricLink:{rec_id}={value:.2f}")
        return sub_sein_rubric_rec

    def entropy_rubric_link_buckets(self, sub_sein_rubric_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RubricLink."""
        if not sub_sein_rubric_points:
            return {"entity": "RubricLink", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        sub_sein_rubric_lo, sub_sein_rubric_hi = min(sub_sein_rubric_points), max(sub_sein_rubric_points)
        sub_sein_rubric_span = (sub_sein_rubric_hi - sub_sein_rubric_lo) or 1.0
        sub_sein_rubric_hist = [0] * bins
        for sub_sein_rubric_p in sub_sein_rubric_points:
            sub_sein_rubric_bi = min(bins - 1, int(((sub_sein_rubric_p - sub_sein_rubric_lo) / sub_sein_rubric_span) * bins))
            sub_sein_rubric_hist[sub_sein_rubric_bi] += 1
        sub_sein_rubric_tot = float(len(sub_sein_rubric_points))
        sub_sein_rubric_ent = -sum((c / sub_sein_rubric_tot) * math.log2(c / sub_sein_rubric_tot) for c in sub_sein_rubric_hist if c > 0)
        return {
            "entity": "RubricLink",
            "bins": sub_sein_rubric_hist,
            "entropy": round(sub_sein_rubric_ent, 4),
        }

    def filter_rubric_link_above_sein(self, min_revision_num: float = 18.5) -> List[SubmissionsSecurityInterceptorRubricLinkRecord]:
        """Return RubricLink records in security_interceptor where revision_num_sein >= threshold."""
        return [r for r in self._sub_sein_rubric_registry.values() if r.revision_num_sein >= min_revision_num]

    def export_rubric_link_snapshot_sein(self) -> str:
        """Serialize RubricLink security_interceptor registry state as JSON snapshot."""
        sub_sein_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_sein_stage,
                "revision_num": r.revision_num_sein,
                "score": r.compute_rubric_link_score_sein(),
            }
            for r in self._sub_sein_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "security_interceptor", "entity": "RubricLink", "rows": sub_sein_rubric_rows}, indent=2)
