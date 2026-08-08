"""Enterprise LMS Submissions: Institutional Policy Evaluator.

Domain Code: SUB | Module: submissions.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_POLICY_EVALUATOR_VERSION = "2.6.4"
SUB_POLICY_EVALUATOR_SEED = 424
SUB_POLICY_EVALUATOR_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_POLICY_EVALUATOR_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsPolicyEvaluatorDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.49
    revision_num: float = 1.2
    turnaround_hr: float = 74.0
    late_hours: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_policy_evaluator_424"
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

class SubmissionsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 124):
        self.capacity = capacity
        self._submissions_policy_evaluator_items: Dict[str, SubmissionsPolicyEvaluatorDescriptor] = {}
        self._submissions_policy_evaluator_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsPolicyEvaluatorDescriptor) -> SubmissionsPolicyEvaluatorDescriptor:
        """Register UploadRevision descriptor inside Submissions policy_evaluator."""
        uid = item.submissions_uid
        self._submissions_policy_evaluator_items[uid] = item
        self._submissions_policy_evaluator_events.append(f"SUB:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_policy_evaluator_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "policy_evaluator", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "policy_evaluator",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsPolicyEvaluatorUploadRevisionRecord:
    """Institutional Policy Evaluator record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_poev_stage: str = "UPLOADED"
    file_kb_poev: float = 25.3
    sub_poev_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "poev", "upload_revision"])
    sub_poev_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_poev(self, weight: float = 1.84) -> float:
        """Evaluate poev weighted file_kb score for UploadRevision."""
        sub_poev_upload_raw = (self.file_kb_poev * weight) + 0.3
        sub_poev_upload_clamped = max(25.0, min(174.0, sub_poev_upload_raw))
        return round(sub_poev_upload_clamped, 4)

    def validate_upload_revision_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision policy_evaluator invariants and file_kb bounds [25.0, 174.0]."""
        sub_poev_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_poev_upload_issues.append("SUB-poev-01: missing upload_revision_id")
        if self.file_kb_poev < 25.0 or self.file_kb_poev > 174.0:
            sub_poev_upload_issues.append(f"SUB-poev-01: file_kb={self.file_kb_poev} outside [25.0, 174.0]")
        if self.submissions_poev_stage not in SUB_POLICY_EVALUATOR_STATES:
            sub_poev_upload_issues.append(f"SUB-poev-01: invalid stage {self.submissions_poev_stage}")
        return len(sub_poev_upload_issues) == 0, sub_poev_upload_issues


class SubmissionsPolicyEvaluatorUploadRevisionProcessor:
    """Institutional Policy Evaluator processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 174
    SUB_UPLOAD_REVISION_FACTOR = 1.84

    def __init__(self):
        self._sub_poev_upload_registry: Dict[str, SubmissionsPolicyEvaluatorUploadRevisionRecord] = {}
        self._sub_poev_upload_audit: List[str] = []

    def upsert_upload_revision_poev(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsPolicyEvaluatorUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in policy_evaluator."""
        sub_poev_upload_rec = SubmissionsPolicyEvaluatorUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_poev_stage=stage,
            file_kb_poev=float(value),
        )
        self._sub_poev_upload_registry[rec_id] = sub_poev_upload_rec
        self._sub_poev_upload_audit.append(f"SUB:poev:UploadRevision:{rec_id}={value:.2f}")
        return sub_poev_upload_rec

    def smooth_upload_revision_series(self, sub_poev_upload_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over UploadRevision file_kb time series."""
        if not sub_poev_upload_series:
            return {"entity": "UploadRevision", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        sub_poev_upload_ema = sub_poev_upload_series[0] * self.SUB_UPLOAD_REVISION_FACTOR
        sub_poev_upload_prev = sub_poev_upload_ema
        for sub_poev_upload_pt in sub_poev_upload_series[1:]:
            sub_poev_upload_prev = sub_poev_upload_ema
            sub_poev_upload_adj = (sub_poev_upload_pt * self.SUB_UPLOAD_REVISION_FACTOR) + 0.3
            sub_poev_upload_ema = (alpha * sub_poev_upload_adj) + ((1.0 - alpha) * sub_poev_upload_ema)
        return {
            "entity": "UploadRevision",
            "metric": "file_kb",
            "ema": round(sub_poev_upload_ema, 4),
            "slope": round(sub_poev_upload_ema - sub_poev_upload_prev, 4),
        }

    def filter_upload_revision_above_poev(self, min_file_kb: float = 25.0) -> List[SubmissionsPolicyEvaluatorUploadRevisionRecord]:
        """Return UploadRevision records in policy_evaluator where file_kb_poev >= threshold."""
        return [r for r in self._sub_poev_upload_registry.values() if r.file_kb_poev >= min_file_kb]

    def export_upload_revision_snapshot_poev(self) -> str:
        """Serialize UploadRevision policy_evaluator registry state as JSON snapshot."""
        sub_poev_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_poev_stage,
                "file_kb": r.file_kb_poev,
                "score": r.compute_upload_revision_score_poev(),
            }
            for r in self._sub_poev_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "policy_evaluator", "entity": "UploadRevision", "rows": sub_poev_upload_rows}, indent=2)

@dataclass
class SubmissionsPolicyEvaluatorChecksumReceiptRecord:
    """Institutional Policy Evaluator record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_poev_stage: str = "CHECKED"
    revision_num_poev: float = 11.4
    sub_poev_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "poev", "checksum_receipt"])
    sub_poev_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_poev(self, weight: float = 1.16) -> float:
        """Evaluate poev weighted revision_num score for ChecksumReceipt."""
        sub_poev_checks_raw = (self.revision_num_poev * weight) + 0.4
        sub_poev_checks_clamped = max(11.0, min(53.0, sub_poev_checks_raw))
        return round(sub_poev_checks_clamped, 4)

    def validate_checksum_receipt_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt policy_evaluator invariants and revision_num bounds [11.0, 53.0]."""
        sub_poev_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_poev_checks_issues.append("SUB-poev-02: missing checksum_receipt_id")
        if self.revision_num_poev < 11.0 or self.revision_num_poev > 53.0:
            sub_poev_checks_issues.append(f"SUB-poev-02: revision_num={self.revision_num_poev} outside [11.0, 53.0]")
        if self.submissions_poev_stage not in SUB_POLICY_EVALUATOR_STATES:
            sub_poev_checks_issues.append(f"SUB-poev-02: invalid stage {self.submissions_poev_stage}")
        return len(sub_poev_checks_issues) == 0, sub_poev_checks_issues


class SubmissionsPolicyEvaluatorChecksumReceiptProcessor:
    """Institutional Policy Evaluator processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 53
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.16

    def __init__(self):
        self._sub_poev_checks_registry: Dict[str, SubmissionsPolicyEvaluatorChecksumReceiptRecord] = {}
        self._sub_poev_checks_audit: List[str] = []

    def upsert_checksum_receipt_poev(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsPolicyEvaluatorChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in policy_evaluator."""
        sub_poev_checks_rec = SubmissionsPolicyEvaluatorChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_poev_stage=stage,
            revision_num_poev=float(value),
        )
        self._sub_poev_checks_registry[rec_id] = sub_poev_checks_rec
        self._sub_poev_checks_audit.append(f"SUB:poev:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_poev_checks_rec

    def quantiles_checksum_receipt_band(self, sub_poev_checks_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ChecksumReceipt revision_num."""
        if not sub_poev_checks_values:
            return {"entity": "ChecksumReceipt", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_poev_checks_sorted = sorted(round(v * self.SUB_CHECKSUM_RECEIPT_FACTOR + 0.4, 4) for v in sub_poev_checks_values)
        sub_poev_checks_k = len(sub_poev_checks_sorted) - 1
        sub_poev_checks_p25 = sub_poev_checks_sorted[int(0.25 * sub_poev_checks_k)]
        sub_poev_checks_p50 = sub_poev_checks_sorted[int(0.50 * sub_poev_checks_k)]
        sub_poev_checks_p90 = sub_poev_checks_sorted[int(0.90 * sub_poev_checks_k)]
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "p25": sub_poev_checks_p25,
            "p50": sub_poev_checks_p50,
            "p90": sub_poev_checks_p90,
        }

    def filter_checksum_receipt_above_poev(self, min_revision_num: float = 14.5) -> List[SubmissionsPolicyEvaluatorChecksumReceiptRecord]:
        """Return ChecksumReceipt records in policy_evaluator where revision_num_poev >= threshold."""
        return [r for r in self._sub_poev_checks_registry.values() if r.revision_num_poev >= min_revision_num]

    def export_checksum_receipt_snapshot_poev(self) -> str:
        """Serialize ChecksumReceipt policy_evaluator registry state as JSON snapshot."""
        sub_poev_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_poev_stage,
                "revision_num": r.revision_num_poev,
                "score": r.compute_checksum_receipt_score_poev(),
            }
            for r in self._sub_poev_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "policy_evaluator", "entity": "ChecksumReceipt", "rows": sub_poev_checks_rows}, indent=2)

@dataclass
class SubmissionsPolicyEvaluatorInlineNoteRecord:
    """Institutional Policy Evaluator record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_poev_stage: str = "GRADED"
    turnaround_hr_poev: float = 22.5
    sub_poev_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "poev", "inline_note"])
    sub_poev_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_poev(self, weight: float = 1.33) -> float:
        """Evaluate poev weighted turnaround_hr score for InlineNote."""
        sub_poev_inline_raw = (self.turnaround_hr_poev * weight) + 0.5
        sub_poev_inline_clamped = max(22.0, min(82.0, sub_poev_inline_raw))
        return round(sub_poev_inline_clamped, 4)

    def validate_inline_note_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote policy_evaluator invariants and turnaround_hr bounds [22.0, 82.0]."""
        sub_poev_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_poev_inline_issues.append("SUB-poev-03: missing inline_note_id")
        if self.turnaround_hr_poev < 22.0 or self.turnaround_hr_poev > 82.0:
            sub_poev_inline_issues.append(f"SUB-poev-03: turnaround_hr={self.turnaround_hr_poev} outside [22.0, 82.0]")
        if self.submissions_poev_stage not in SUB_POLICY_EVALUATOR_STATES:
            sub_poev_inline_issues.append(f"SUB-poev-03: invalid stage {self.submissions_poev_stage}")
        return len(sub_poev_inline_issues) == 0, sub_poev_inline_issues


class SubmissionsPolicyEvaluatorInlineNoteProcessor:
    """Institutional Policy Evaluator processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 82
    SUB_INLINE_NOTE_FACTOR = 1.33

    def __init__(self):
        self._sub_poev_inline_registry: Dict[str, SubmissionsPolicyEvaluatorInlineNoteRecord] = {}
        self._sub_poev_inline_audit: List[str] = []

    def upsert_inline_note_poev(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsPolicyEvaluatorInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in policy_evaluator."""
        sub_poev_inline_rec = SubmissionsPolicyEvaluatorInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_poev_stage=stage,
            turnaround_hr_poev=float(value),
        )
        self._sub_poev_inline_registry[rec_id] = sub_poev_inline_rec
        self._sub_poev_inline_audit.append(f"SUB:poev:InlineNote:{rec_id}={value:.2f}")
        return sub_poev_inline_rec

    def audit_inline_note_drift(self, sub_poev_inline_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InlineNote threshold drift and integrity digest."""
        sub_poev_inline_breaches = [x for x in sub_poev_inline_obs if x < 22.0 or x > 82.0]
        sub_poev_inline_digest_src = f"SUB:poev:InlineNote:{len(sub_poev_inline_obs)}:{len(sub_poev_inline_breaches)}"
        sub_poev_inline_digest = hashlib.sha256(sub_poev_inline_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_poev_inline_ratio = round(len(sub_poev_inline_breaches) / float(len(sub_poev_inline_obs)), 4) if sub_poev_inline_obs else 0.0
        return {
            "entity": "InlineNote",
            "total": len(sub_poev_inline_obs),
            "breaches": len(sub_poev_inline_breaches),
            "breach_ratio": sub_poev_inline_ratio,
            "digest": sub_poev_inline_digest,
        }

    def filter_inline_note_above_poev(self, min_turnaround_hr: float = 29.0) -> List[SubmissionsPolicyEvaluatorInlineNoteRecord]:
        """Return InlineNote records in policy_evaluator where turnaround_hr_poev >= threshold."""
        return [r for r in self._sub_poev_inline_registry.values() if r.turnaround_hr_poev >= min_turnaround_hr]

    def export_inline_note_snapshot_poev(self) -> str:
        """Serialize InlineNote policy_evaluator registry state as JSON snapshot."""
        sub_poev_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_poev_stage,
                "turnaround_hr": r.turnaround_hr_poev,
                "score": r.compute_inline_note_score_poev(),
            }
            for r in self._sub_poev_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "policy_evaluator", "entity": "InlineNote", "rows": sub_poev_inline_rows}, indent=2)

@dataclass
class SubmissionsPolicyEvaluatorLateMarkerRecord:
    """Institutional Policy Evaluator record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_poev_stage: str = "RETURNED"
    late_hours_poev: float = 8.6
    sub_poev_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "poev", "late_marker"])
    sub_poev_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_poev(self, weight: float = 1.5) -> float:
        """Evaluate poev weighted late_hours score for LateMarker."""
        sub_poev_late_m_raw = (self.late_hours_poev * weight) + 0.6
        sub_poev_late_m_clamped = max(8.0, min(111.0, sub_poev_late_m_raw))
        return round(sub_poev_late_m_clamped, 4)

    def validate_late_marker_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker policy_evaluator invariants and late_hours bounds [8.0, 111.0]."""
        sub_poev_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_poev_late_m_issues.append("SUB-poev-04: missing late_marker_id")
        if self.late_hours_poev < 8.0 or self.late_hours_poev > 111.0:
            sub_poev_late_m_issues.append(f"SUB-poev-04: late_hours={self.late_hours_poev} outside [8.0, 111.0]")
        if self.submissions_poev_stage not in SUB_POLICY_EVALUATOR_STATES:
            sub_poev_late_m_issues.append(f"SUB-poev-04: invalid stage {self.submissions_poev_stage}")
        return len(sub_poev_late_m_issues) == 0, sub_poev_late_m_issues


class SubmissionsPolicyEvaluatorLateMarkerProcessor:
    """Institutional Policy Evaluator processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 111
    SUB_LATE_MARKER_FACTOR = 1.5

    def __init__(self):
        self._sub_poev_late_m_registry: Dict[str, SubmissionsPolicyEvaluatorLateMarkerRecord] = {}
        self._sub_poev_late_m_audit: List[str] = []

    def upsert_late_marker_poev(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsPolicyEvaluatorLateMarkerRecord:
        """Create or update LateMarker record with late_hours in policy_evaluator."""
        sub_poev_late_m_rec = SubmissionsPolicyEvaluatorLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_poev_stage=stage,
            late_hours_poev=float(value),
        )
        self._sub_poev_late_m_registry[rec_id] = sub_poev_late_m_rec
        self._sub_poev_late_m_audit.append(f"SUB:poev:LateMarker:{rec_id}={value:.2f}")
        return sub_poev_late_m_rec

    def entropy_late_marker_buckets(self, sub_poev_late_m_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for LateMarker."""
        if not sub_poev_late_m_points:
            return {"entity": "LateMarker", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        sub_poev_late_m_lo, sub_poev_late_m_hi = min(sub_poev_late_m_points), max(sub_poev_late_m_points)
        sub_poev_late_m_span = (sub_poev_late_m_hi - sub_poev_late_m_lo) or 1.0
        sub_poev_late_m_hist = [0] * bins
        for sub_poev_late_m_p in sub_poev_late_m_points:
            sub_poev_late_m_bi = min(bins - 1, int(((sub_poev_late_m_p - sub_poev_late_m_lo) / sub_poev_late_m_span) * bins))
            sub_poev_late_m_hist[sub_poev_late_m_bi] += 1
        sub_poev_late_m_tot = float(len(sub_poev_late_m_points))
        sub_poev_late_m_ent = -sum((c / sub_poev_late_m_tot) * math.log2(c / sub_poev_late_m_tot) for c in sub_poev_late_m_hist if c > 0)
        return {
            "entity": "LateMarker",
            "bins": sub_poev_late_m_hist,
            "entropy": round(sub_poev_late_m_ent, 4),
        }

    def filter_late_marker_above_poev(self, min_late_hours: float = 18.5) -> List[SubmissionsPolicyEvaluatorLateMarkerRecord]:
        """Return LateMarker records in policy_evaluator where late_hours_poev >= threshold."""
        return [r for r in self._sub_poev_late_m_registry.values() if r.late_hours_poev >= min_late_hours]

    def export_late_marker_snapshot_poev(self) -> str:
        """Serialize LateMarker policy_evaluator registry state as JSON snapshot."""
        sub_poev_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_poev_stage,
                "late_hours": r.late_hours_poev,
                "score": r.compute_late_marker_score_poev(),
            }
            for r in self._sub_poev_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "policy_evaluator", "entity": "LateMarker", "rows": sub_poev_late_m_rows}, indent=2)

@dataclass
class SubmissionsPolicyEvaluatorArchiveBundleRecord:
    """Institutional Policy Evaluator record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_poev_stage: str = "UPLOADED"
    file_kb_poev: float = 19.7
    sub_poev_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "poev", "archive_bundle"])
    sub_poev_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_poev(self, weight: float = 1.67) -> float:
        """Evaluate poev weighted file_kb score for ArchiveBundle."""
        sub_poev_archiv_raw = (self.file_kb_poev * weight) + 0.7
        sub_poev_archiv_clamped = max(19.0, min(140.0, sub_poev_archiv_raw))
        return round(sub_poev_archiv_clamped, 4)

    def validate_archive_bundle_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle policy_evaluator invariants and file_kb bounds [19.0, 140.0]."""
        sub_poev_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_poev_archiv_issues.append("SUB-poev-05: missing archive_bundle_id")
        if self.file_kb_poev < 19.0 or self.file_kb_poev > 140.0:
            sub_poev_archiv_issues.append(f"SUB-poev-05: file_kb={self.file_kb_poev} outside [19.0, 140.0]")
        if self.submissions_poev_stage not in SUB_POLICY_EVALUATOR_STATES:
            sub_poev_archiv_issues.append(f"SUB-poev-05: invalid stage {self.submissions_poev_stage}")
        return len(sub_poev_archiv_issues) == 0, sub_poev_archiv_issues


class SubmissionsPolicyEvaluatorArchiveBundleProcessor:
    """Institutional Policy Evaluator processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 140
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.67

    def __init__(self):
        self._sub_poev_archiv_registry: Dict[str, SubmissionsPolicyEvaluatorArchiveBundleRecord] = {}
        self._sub_poev_archiv_audit: List[str] = []

    def upsert_archive_bundle_poev(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsPolicyEvaluatorArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in policy_evaluator."""
        sub_poev_archiv_rec = SubmissionsPolicyEvaluatorArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_poev_stage=stage,
            file_kb_poev=float(value),
        )
        self._sub_poev_archiv_registry[rec_id] = sub_poev_archiv_rec
        self._sub_poev_archiv_audit.append(f"SUB:poev:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_poev_archiv_rec

    def evaluate_archive_bundle_cohort(self, sub_poev_archiv_samples: List[float]) -> Dict[str, Any]:
        """Compute ArchiveBundle cohort dispersion and z-score outlier count."""
        if not sub_poev_archiv_samples:
            return {"entity": "ArchiveBundle", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        sub_poev_archiv_scaled = [round((v * self.SUB_ARCHIVE_BUNDLE_FACTOR) + 0.7, 4) for v in sub_poev_archiv_samples]
        sub_poev_archiv_n = len(sub_poev_archiv_scaled)
        sub_poev_archiv_mean = sum(sub_poev_archiv_scaled) / float(sub_poev_archiv_n)
        sub_poev_archiv_var = sum((x - sub_poev_archiv_mean) ** 2 for x in sub_poev_archiv_scaled) / float(sub_poev_archiv_n)
        sub_poev_archiv_std = math.sqrt(sub_poev_archiv_var) or 1e-6
        sub_poev_archiv_outliers = sum(1 for x in sub_poev_archiv_scaled if abs(x - sub_poev_archiv_mean) > 2.0 * sub_poev_archiv_std)
        return {
            "entity": "ArchiveBundle",
            "metric": "file_kb",
            "count": sub_poev_archiv_n,
            "mean": round(sub_poev_archiv_mean, 4),
            "std_dev": round(sub_poev_archiv_std, 4),
            "outliers": sub_poev_archiv_outliers,
        }

    def filter_archive_bundle_above_poev(self, min_file_kb: float = 33.0) -> List[SubmissionsPolicyEvaluatorArchiveBundleRecord]:
        """Return ArchiveBundle records in policy_evaluator where file_kb_poev >= threshold."""
        return [r for r in self._sub_poev_archiv_registry.values() if r.file_kb_poev >= min_file_kb]

    def export_archive_bundle_snapshot_poev(self) -> str:
        """Serialize ArchiveBundle policy_evaluator registry state as JSON snapshot."""
        sub_poev_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_poev_stage,
                "file_kb": r.file_kb_poev,
                "score": r.compute_archive_bundle_score_poev(),
            }
            for r in self._sub_poev_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "policy_evaluator", "entity": "ArchiveBundle", "rows": sub_poev_archiv_rows}, indent=2)

@dataclass
class SubmissionsPolicyEvaluatorRubricLinkRecord:
    """Institutional Policy Evaluator record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_poev_stage: str = "CHECKED"
    revision_num_poev: float = 5.8
    sub_poev_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "poev", "rubric_link"])
    sub_poev_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_poev(self, weight: float = 1.84) -> float:
        """Evaluate poev weighted revision_num score for RubricLink."""
        sub_poev_rubric_raw = (self.revision_num_poev * weight) + 0.8
        sub_poev_rubric_clamped = max(5.0, min(169.0, sub_poev_rubric_raw))
        return round(sub_poev_rubric_clamped, 4)

    def validate_rubric_link_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink policy_evaluator invariants and revision_num bounds [5.0, 169.0]."""
        sub_poev_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_poev_rubric_issues.append("SUB-poev-06: missing rubric_link_id")
        if self.revision_num_poev < 5.0 or self.revision_num_poev > 169.0:
            sub_poev_rubric_issues.append(f"SUB-poev-06: revision_num={self.revision_num_poev} outside [5.0, 169.0]")
        if self.submissions_poev_stage not in SUB_POLICY_EVALUATOR_STATES:
            sub_poev_rubric_issues.append(f"SUB-poev-06: invalid stage {self.submissions_poev_stage}")
        return len(sub_poev_rubric_issues) == 0, sub_poev_rubric_issues


class SubmissionsPolicyEvaluatorRubricLinkProcessor:
    """Institutional Policy Evaluator processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 169
    SUB_RUBRIC_LINK_FACTOR = 1.84

    def __init__(self):
        self._sub_poev_rubric_registry: Dict[str, SubmissionsPolicyEvaluatorRubricLinkRecord] = {}
        self._sub_poev_rubric_audit: List[str] = []

    def upsert_rubric_link_poev(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsPolicyEvaluatorRubricLinkRecord:
        """Create or update RubricLink record with revision_num in policy_evaluator."""
        sub_poev_rubric_rec = SubmissionsPolicyEvaluatorRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_poev_stage=stage,
            revision_num_poev=float(value),
        )
        self._sub_poev_rubric_registry[rec_id] = sub_poev_rubric_rec
        self._sub_poev_rubric_audit.append(f"SUB:poev:RubricLink:{rec_id}={value:.2f}")
        return sub_poev_rubric_rec

    def smooth_rubric_link_series(self, sub_poev_rubric_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over RubricLink revision_num time series."""
        if not sub_poev_rubric_series:
            return {"entity": "RubricLink", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        sub_poev_rubric_ema = sub_poev_rubric_series[0] * self.SUB_RUBRIC_LINK_FACTOR
        sub_poev_rubric_prev = sub_poev_rubric_ema
        for sub_poev_rubric_pt in sub_poev_rubric_series[1:]:
            sub_poev_rubric_prev = sub_poev_rubric_ema
            sub_poev_rubric_adj = (sub_poev_rubric_pt * self.SUB_RUBRIC_LINK_FACTOR) + 0.8
            sub_poev_rubric_ema = (alpha * sub_poev_rubric_adj) + ((1.0 - alpha) * sub_poev_rubric_ema)
        return {
            "entity": "RubricLink",
            "metric": "revision_num",
            "ema": round(sub_poev_rubric_ema, 4),
            "slope": round(sub_poev_rubric_ema - sub_poev_rubric_prev, 4),
        }

    def filter_rubric_link_above_poev(self, min_revision_num: float = 22.5) -> List[SubmissionsPolicyEvaluatorRubricLinkRecord]:
        """Return RubricLink records in policy_evaluator where revision_num_poev >= threshold."""
        return [r for r in self._sub_poev_rubric_registry.values() if r.revision_num_poev >= min_revision_num]

    def export_rubric_link_snapshot_poev(self) -> str:
        """Serialize RubricLink policy_evaluator registry state as JSON snapshot."""
        sub_poev_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_poev_stage,
                "revision_num": r.revision_num_poev,
                "score": r.compute_rubric_link_score_poev(),
            }
            for r in self._sub_poev_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "policy_evaluator", "entity": "RubricLink", "rows": sub_poev_rubric_rows}, indent=2)
