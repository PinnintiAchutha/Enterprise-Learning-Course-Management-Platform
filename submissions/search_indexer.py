"""Enterprise LMS Submissions: Full-Text Search Indexer.

Domain Code: SUB | Module: submissions.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_SEARCH_INDEXER_VERSION = "2.6.2"
SUB_SEARCH_INDEXER_SEED = 452
SUB_SEARCH_INDEXER_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_SEARCH_INDEXER_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsSearchIndexerDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.27
    revision_num: float = 1.1
    turnaround_hr: float = 12.0
    late_hours: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_search_indexer_452"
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

class SubmissionsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Submissions (SUB)."""

    def __init__(self):
        self._submissions_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_sub(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_upload_revision(self, doc_id: str, text: str) -> int:
        """Index UploadRevision document text into inverted postings."""
        tokens = self._tokenize_sub(text)
        self._submissions_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_checksum_receipt(self, query: str, limit: int = 12) -> List[Tuple[str, float]]:
        """Rank matching ChecksumReceipt documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_sub(query)
        n_docs = len(self._submissions_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class SubmissionsSearchIndexerUploadRevisionRecord:
    """Full-Text Search Indexer record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_sein_stage: str = "UPLOADED"
    file_kb_sein: float = 7.0
    sub_sein_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "upload_revision"])
    sub_sein_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_sein(self, weight: float = 1.27) -> float:
        """Evaluate sein weighted file_kb score for UploadRevision."""
        sub_sein_upload_raw = (self.file_kb_sein * weight) + 4.0
        sub_sein_upload_clamped = max(3.0, min(52.0, sub_sein_upload_raw))
        return round(sub_sein_upload_clamped, 4)

    def validate_upload_revision_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision search_indexer invariants and file_kb bounds [3.0, 52.0]."""
        sub_sein_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_sein_upload_issues.append("SUB-sein-01: missing upload_revision_id")
        if self.file_kb_sein < 3.0 or self.file_kb_sein > 52.0:
            sub_sein_upload_issues.append(f"SUB-sein-01: file_kb={self.file_kb_sein} outside [3.0, 52.0]")
        if self.submissions_sein_stage not in SUB_SEARCH_INDEXER_STATES:
            sub_sein_upload_issues.append(f"SUB-sein-01: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_upload_issues) == 0, sub_sein_upload_issues


class SubmissionsSearchIndexerUploadRevisionProcessor:
    """Full-Text Search Indexer processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 52
    SUB_UPLOAD_REVISION_FACTOR = 1.27

    def __init__(self):
        self._sub_sein_upload_registry: Dict[str, SubmissionsSearchIndexerUploadRevisionRecord] = {}
        self._sub_sein_upload_audit: List[str] = []

    def upsert_upload_revision_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsSearchIndexerUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in search_indexer."""
        sub_sein_upload_rec = SubmissionsSearchIndexerUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_sein_stage=stage,
            file_kb_sein=float(value),
        )
        self._sub_sein_upload_registry[rec_id] = sub_sein_upload_rec
        self._sub_sein_upload_audit.append(f"SUB:sein:UploadRevision:{rec_id}={value:.2f}")
        return sub_sein_upload_rec

    def evaluate_upload_revision_cohort(self, sub_sein_upload_samples: List[float]) -> Dict[str, Any]:
        """Compute UploadRevision cohort dispersion and z-score outlier count."""
        if not sub_sein_upload_samples:
            return {"entity": "UploadRevision", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        sub_sein_upload_scaled = [round((v * self.SUB_UPLOAD_REVISION_FACTOR) + 4.0, 4) for v in sub_sein_upload_samples]
        sub_sein_upload_n = len(sub_sein_upload_scaled)
        sub_sein_upload_mean = sum(sub_sein_upload_scaled) / float(sub_sein_upload_n)
        sub_sein_upload_var = sum((x - sub_sein_upload_mean) ** 2 for x in sub_sein_upload_scaled) / float(sub_sein_upload_n)
        sub_sein_upload_std = math.sqrt(sub_sein_upload_var) or 1e-6
        sub_sein_upload_outliers = sum(1 for x in sub_sein_upload_scaled if abs(x - sub_sein_upload_mean) > 2.0 * sub_sein_upload_std)
        return {
            "entity": "UploadRevision",
            "metric": "file_kb",
            "count": sub_sein_upload_n,
            "mean": round(sub_sein_upload_mean, 4),
            "std_dev": round(sub_sein_upload_std, 4),
            "outliers": sub_sein_upload_outliers,
        }

    def filter_upload_revision_above_sein(self, min_file_kb: float = 3.0) -> List[SubmissionsSearchIndexerUploadRevisionRecord]:
        """Return UploadRevision records in search_indexer where file_kb_sein >= threshold."""
        return [r for r in self._sub_sein_upload_registry.values() if r.file_kb_sein >= min_file_kb]

    def export_upload_revision_snapshot_sein(self) -> str:
        """Serialize UploadRevision search_indexer registry state as JSON snapshot."""
        sub_sein_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_sein_stage,
                "file_kb": r.file_kb_sein,
                "score": r.compute_upload_revision_score_sein(),
            }
            for r in self._sub_sein_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "search_indexer", "entity": "UploadRevision", "rows": sub_sein_upload_rows}, indent=2)

@dataclass
class SubmissionsSearchIndexerChecksumReceiptRecord:
    """Full-Text Search Indexer record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_sein_stage: str = "CHECKED"
    revision_num_sein: float = 16.2
    sub_sein_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "checksum_receipt"])
    sub_sein_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_sein(self, weight: float = 1.44) -> float:
        """Evaluate sein weighted revision_num score for ChecksumReceipt."""
        sub_sein_checks_raw = (self.revision_num_sein * weight) + 2.2
        sub_sein_checks_clamped = max(14.0, min(81.0, sub_sein_checks_raw))
        return round(sub_sein_checks_clamped, 4)

    def validate_checksum_receipt_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt search_indexer invariants and revision_num bounds [14.0, 81.0]."""
        sub_sein_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_sein_checks_issues.append("SUB-sein-02: missing checksum_receipt_id")
        if self.revision_num_sein < 14.0 or self.revision_num_sein > 81.0:
            sub_sein_checks_issues.append(f"SUB-sein-02: revision_num={self.revision_num_sein} outside [14.0, 81.0]")
        if self.submissions_sein_stage not in SUB_SEARCH_INDEXER_STATES:
            sub_sein_checks_issues.append(f"SUB-sein-02: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_checks_issues) == 0, sub_sein_checks_issues


class SubmissionsSearchIndexerChecksumReceiptProcessor:
    """Full-Text Search Indexer processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 81
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.44

    def __init__(self):
        self._sub_sein_checks_registry: Dict[str, SubmissionsSearchIndexerChecksumReceiptRecord] = {}
        self._sub_sein_checks_audit: List[str] = []

    def upsert_checksum_receipt_sein(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsSearchIndexerChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in search_indexer."""
        sub_sein_checks_rec = SubmissionsSearchIndexerChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_sein_stage=stage,
            revision_num_sein=float(value),
        )
        self._sub_sein_checks_registry[rec_id] = sub_sein_checks_rec
        self._sub_sein_checks_audit.append(f"SUB:sein:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_sein_checks_rec

    def smooth_checksum_receipt_series(self, sub_sein_checks_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over ChecksumReceipt revision_num time series."""
        if not sub_sein_checks_series:
            return {"entity": "ChecksumReceipt", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        sub_sein_checks_ema = sub_sein_checks_series[0] * self.SUB_CHECKSUM_RECEIPT_FACTOR
        sub_sein_checks_prev = sub_sein_checks_ema
        for sub_sein_checks_pt in sub_sein_checks_series[1:]:
            sub_sein_checks_prev = sub_sein_checks_ema
            sub_sein_checks_adj = (sub_sein_checks_pt * self.SUB_CHECKSUM_RECEIPT_FACTOR) + 2.2
            sub_sein_checks_ema = (alpha * sub_sein_checks_adj) + ((1.0 - alpha) * sub_sein_checks_ema)
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "ema": round(sub_sein_checks_ema, 4),
            "slope": round(sub_sein_checks_ema - sub_sein_checks_prev, 4),
        }

    def filter_checksum_receipt_above_sein(self, min_revision_num: float = 17.5) -> List[SubmissionsSearchIndexerChecksumReceiptRecord]:
        """Return ChecksumReceipt records in search_indexer where revision_num_sein >= threshold."""
        return [r for r in self._sub_sein_checks_registry.values() if r.revision_num_sein >= min_revision_num]

    def export_checksum_receipt_snapshot_sein(self) -> str:
        """Serialize ChecksumReceipt search_indexer registry state as JSON snapshot."""
        sub_sein_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_sein_stage,
                "revision_num": r.revision_num_sein,
                "score": r.compute_checksum_receipt_score_sein(),
            }
            for r in self._sub_sein_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "search_indexer", "entity": "ChecksumReceipt", "rows": sub_sein_checks_rows}, indent=2)

@dataclass
class SubmissionsSearchIndexerInlineNoteRecord:
    """Full-Text Search Indexer record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_sein_stage: str = "GRADED"
    turnaround_hr_sein: float = 25.4
    sub_sein_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "inline_note"])
    sub_sein_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_sein(self, weight: float = 1.61) -> float:
        """Evaluate sein weighted turnaround_hr score for InlineNote."""
        sub_sein_inline_raw = (self.turnaround_hr_sein * weight) + 0.4
        sub_sein_inline_clamped = max(25.0, min(110.0, sub_sein_inline_raw))
        return round(sub_sein_inline_clamped, 4)

    def validate_inline_note_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote search_indexer invariants and turnaround_hr bounds [25.0, 110.0]."""
        sub_sein_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_sein_inline_issues.append("SUB-sein-03: missing inline_note_id")
        if self.turnaround_hr_sein < 25.0 or self.turnaround_hr_sein > 110.0:
            sub_sein_inline_issues.append(f"SUB-sein-03: turnaround_hr={self.turnaround_hr_sein} outside [25.0, 110.0]")
        if self.submissions_sein_stage not in SUB_SEARCH_INDEXER_STATES:
            sub_sein_inline_issues.append(f"SUB-sein-03: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_inline_issues) == 0, sub_sein_inline_issues


class SubmissionsSearchIndexerInlineNoteProcessor:
    """Full-Text Search Indexer processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 110
    SUB_INLINE_NOTE_FACTOR = 1.61

    def __init__(self):
        self._sub_sein_inline_registry: Dict[str, SubmissionsSearchIndexerInlineNoteRecord] = {}
        self._sub_sein_inline_audit: List[str] = []

    def upsert_inline_note_sein(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsSearchIndexerInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in search_indexer."""
        sub_sein_inline_rec = SubmissionsSearchIndexerInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_sein_stage=stage,
            turnaround_hr_sein=float(value),
        )
        self._sub_sein_inline_registry[rec_id] = sub_sein_inline_rec
        self._sub_sein_inline_audit.append(f"SUB:sein:InlineNote:{rec_id}={value:.2f}")
        return sub_sein_inline_rec

    def quantiles_inline_note_band(self, sub_sein_inline_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InlineNote turnaround_hr."""
        if not sub_sein_inline_values:
            return {"entity": "InlineNote", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_sein_inline_sorted = sorted(round(v * self.SUB_INLINE_NOTE_FACTOR + 0.4, 4) for v in sub_sein_inline_values)
        sub_sein_inline_k = len(sub_sein_inline_sorted) - 1
        sub_sein_inline_p25 = sub_sein_inline_sorted[int(0.25 * sub_sein_inline_k)]
        sub_sein_inline_p50 = sub_sein_inline_sorted[int(0.50 * sub_sein_inline_k)]
        sub_sein_inline_p90 = sub_sein_inline_sorted[int(0.90 * sub_sein_inline_k)]
        return {
            "entity": "InlineNote",
            "metric": "turnaround_hr",
            "p25": sub_sein_inline_p25,
            "p50": sub_sein_inline_p50,
            "p90": sub_sein_inline_p90,
        }

    def filter_inline_note_above_sein(self, min_turnaround_hr: float = 32.0) -> List[SubmissionsSearchIndexerInlineNoteRecord]:
        """Return InlineNote records in search_indexer where turnaround_hr_sein >= threshold."""
        return [r for r in self._sub_sein_inline_registry.values() if r.turnaround_hr_sein >= min_turnaround_hr]

    def export_inline_note_snapshot_sein(self) -> str:
        """Serialize InlineNote search_indexer registry state as JSON snapshot."""
        sub_sein_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_sein_stage,
                "turnaround_hr": r.turnaround_hr_sein,
                "score": r.compute_inline_note_score_sein(),
            }
            for r in self._sub_sein_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "search_indexer", "entity": "InlineNote", "rows": sub_sein_inline_rows}, indent=2)

@dataclass
class SubmissionsSearchIndexerLateMarkerRecord:
    """Full-Text Search Indexer record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_sein_stage: str = "RETURNED"
    late_hours_sein: float = 14.3
    sub_sein_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "late_marker"])
    sub_sein_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_sein(self, weight: float = 1.78) -> float:
        """Evaluate sein weighted late_hours score for LateMarker."""
        sub_sein_late_m_raw = (self.late_hours_sein * weight) + 3.3
        sub_sein_late_m_clamped = max(11.0, min(139.0, sub_sein_late_m_raw))
        return round(sub_sein_late_m_clamped, 4)

    def validate_late_marker_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker search_indexer invariants and late_hours bounds [11.0, 139.0]."""
        sub_sein_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_sein_late_m_issues.append("SUB-sein-04: missing late_marker_id")
        if self.late_hours_sein < 11.0 or self.late_hours_sein > 139.0:
            sub_sein_late_m_issues.append(f"SUB-sein-04: late_hours={self.late_hours_sein} outside [11.0, 139.0]")
        if self.submissions_sein_stage not in SUB_SEARCH_INDEXER_STATES:
            sub_sein_late_m_issues.append(f"SUB-sein-04: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_late_m_issues) == 0, sub_sein_late_m_issues


class SubmissionsSearchIndexerLateMarkerProcessor:
    """Full-Text Search Indexer processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 139
    SUB_LATE_MARKER_FACTOR = 1.78

    def __init__(self):
        self._sub_sein_late_m_registry: Dict[str, SubmissionsSearchIndexerLateMarkerRecord] = {}
        self._sub_sein_late_m_audit: List[str] = []

    def upsert_late_marker_sein(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsSearchIndexerLateMarkerRecord:
        """Create or update LateMarker record with late_hours in search_indexer."""
        sub_sein_late_m_rec = SubmissionsSearchIndexerLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_sein_stage=stage,
            late_hours_sein=float(value),
        )
        self._sub_sein_late_m_registry[rec_id] = sub_sein_late_m_rec
        self._sub_sein_late_m_audit.append(f"SUB:sein:LateMarker:{rec_id}={value:.2f}")
        return sub_sein_late_m_rec

    def audit_late_marker_drift(self, sub_sein_late_m_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LateMarker threshold drift and integrity digest."""
        sub_sein_late_m_breaches = [x for x in sub_sein_late_m_obs if x < 11.0 or x > 139.0]
        sub_sein_late_m_digest_src = f"SUB:sein:LateMarker:{len(sub_sein_late_m_obs)}:{len(sub_sein_late_m_breaches)}"
        sub_sein_late_m_digest = hashlib.sha256(sub_sein_late_m_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_sein_late_m_ratio = round(len(sub_sein_late_m_breaches) / float(len(sub_sein_late_m_obs)), 4) if sub_sein_late_m_obs else 0.0
        return {
            "entity": "LateMarker",
            "total": len(sub_sein_late_m_obs),
            "breaches": len(sub_sein_late_m_breaches),
            "breach_ratio": sub_sein_late_m_ratio,
            "digest": sub_sein_late_m_digest,
        }

    def filter_late_marker_above_sein(self, min_late_hours: float = 21.5) -> List[SubmissionsSearchIndexerLateMarkerRecord]:
        """Return LateMarker records in search_indexer where late_hours_sein >= threshold."""
        return [r for r in self._sub_sein_late_m_registry.values() if r.late_hours_sein >= min_late_hours]

    def export_late_marker_snapshot_sein(self) -> str:
        """Serialize LateMarker search_indexer registry state as JSON snapshot."""
        sub_sein_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_sein_stage,
                "late_hours": r.late_hours_sein,
                "score": r.compute_late_marker_score_sein(),
            }
            for r in self._sub_sein_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "search_indexer", "entity": "LateMarker", "rows": sub_sein_late_m_rows}, indent=2)

@dataclass
class SubmissionsSearchIndexerArchiveBundleRecord:
    """Full-Text Search Indexer record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_sein_stage: str = "UPLOADED"
    file_kb_sein: float = 23.5
    sub_sein_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "archive_bundle"])
    sub_sein_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_sein(self, weight: float = 1.1) -> float:
        """Evaluate sein weighted file_kb score for ArchiveBundle."""
        sub_sein_archiv_raw = (self.file_kb_sein * weight) + 1.5
        sub_sein_archiv_clamped = max(22.0, min(168.0, sub_sein_archiv_raw))
        return round(sub_sein_archiv_clamped, 4)

    def validate_archive_bundle_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle search_indexer invariants and file_kb bounds [22.0, 168.0]."""
        sub_sein_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_sein_archiv_issues.append("SUB-sein-05: missing archive_bundle_id")
        if self.file_kb_sein < 22.0 or self.file_kb_sein > 168.0:
            sub_sein_archiv_issues.append(f"SUB-sein-05: file_kb={self.file_kb_sein} outside [22.0, 168.0]")
        if self.submissions_sein_stage not in SUB_SEARCH_INDEXER_STATES:
            sub_sein_archiv_issues.append(f"SUB-sein-05: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_archiv_issues) == 0, sub_sein_archiv_issues


class SubmissionsSearchIndexerArchiveBundleProcessor:
    """Full-Text Search Indexer processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 168
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.1

    def __init__(self):
        self._sub_sein_archiv_registry: Dict[str, SubmissionsSearchIndexerArchiveBundleRecord] = {}
        self._sub_sein_archiv_audit: List[str] = []

    def upsert_archive_bundle_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsSearchIndexerArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in search_indexer."""
        sub_sein_archiv_rec = SubmissionsSearchIndexerArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_sein_stage=stage,
            file_kb_sein=float(value),
        )
        self._sub_sein_archiv_registry[rec_id] = sub_sein_archiv_rec
        self._sub_sein_archiv_audit.append(f"SUB:sein:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_sein_archiv_rec

    def entropy_archive_bundle_buckets(self, sub_sein_archiv_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ArchiveBundle."""
        if not sub_sein_archiv_points:
            return {"entity": "ArchiveBundle", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        sub_sein_archiv_lo, sub_sein_archiv_hi = min(sub_sein_archiv_points), max(sub_sein_archiv_points)
        sub_sein_archiv_span = (sub_sein_archiv_hi - sub_sein_archiv_lo) or 1.0
        sub_sein_archiv_hist = [0] * bins
        for sub_sein_archiv_p in sub_sein_archiv_points:
            sub_sein_archiv_bi = min(bins - 1, int(((sub_sein_archiv_p - sub_sein_archiv_lo) / sub_sein_archiv_span) * bins))
            sub_sein_archiv_hist[sub_sein_archiv_bi] += 1
        sub_sein_archiv_tot = float(len(sub_sein_archiv_points))
        sub_sein_archiv_ent = -sum((c / sub_sein_archiv_tot) * math.log2(c / sub_sein_archiv_tot) for c in sub_sein_archiv_hist if c > 0)
        return {
            "entity": "ArchiveBundle",
            "bins": sub_sein_archiv_hist,
            "entropy": round(sub_sein_archiv_ent, 4),
        }

    def filter_archive_bundle_above_sein(self, min_file_kb: float = 36.0) -> List[SubmissionsSearchIndexerArchiveBundleRecord]:
        """Return ArchiveBundle records in search_indexer where file_kb_sein >= threshold."""
        return [r for r in self._sub_sein_archiv_registry.values() if r.file_kb_sein >= min_file_kb]

    def export_archive_bundle_snapshot_sein(self) -> str:
        """Serialize ArchiveBundle search_indexer registry state as JSON snapshot."""
        sub_sein_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_sein_stage,
                "file_kb": r.file_kb_sein,
                "score": r.compute_archive_bundle_score_sein(),
            }
            for r in self._sub_sein_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "search_indexer", "entity": "ArchiveBundle", "rows": sub_sein_archiv_rows}, indent=2)

@dataclass
class SubmissionsSearchIndexerRubricLinkRecord:
    """Full-Text Search Indexer record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_sein_stage: str = "CHECKED"
    revision_num_sein: float = 12.4
    sub_sein_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "sein", "rubric_link"])
    sub_sein_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_sein(self, weight: float = 1.27) -> float:
        """Evaluate sein weighted revision_num score for RubricLink."""
        sub_sein_rubric_raw = (self.revision_num_sein * weight) + 4.4
        sub_sein_rubric_clamped = max(8.0, min(197.0, sub_sein_rubric_raw))
        return round(sub_sein_rubric_clamped, 4)

    def validate_rubric_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink search_indexer invariants and revision_num bounds [8.0, 197.0]."""
        sub_sein_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_sein_rubric_issues.append("SUB-sein-06: missing rubric_link_id")
        if self.revision_num_sein < 8.0 or self.revision_num_sein > 197.0:
            sub_sein_rubric_issues.append(f"SUB-sein-06: revision_num={self.revision_num_sein} outside [8.0, 197.0]")
        if self.submissions_sein_stage not in SUB_SEARCH_INDEXER_STATES:
            sub_sein_rubric_issues.append(f"SUB-sein-06: invalid stage {self.submissions_sein_stage}")
        return len(sub_sein_rubric_issues) == 0, sub_sein_rubric_issues


class SubmissionsSearchIndexerRubricLinkProcessor:
    """Full-Text Search Indexer processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 197
    SUB_RUBRIC_LINK_FACTOR = 1.27

    def __init__(self):
        self._sub_sein_rubric_registry: Dict[str, SubmissionsSearchIndexerRubricLinkRecord] = {}
        self._sub_sein_rubric_audit: List[str] = []

    def upsert_rubric_link_sein(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsSearchIndexerRubricLinkRecord:
        """Create or update RubricLink record with revision_num in search_indexer."""
        sub_sein_rubric_rec = SubmissionsSearchIndexerRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_sein_stage=stage,
            revision_num_sein=float(value),
        )
        self._sub_sein_rubric_registry[rec_id] = sub_sein_rubric_rec
        self._sub_sein_rubric_audit.append(f"SUB:sein:RubricLink:{rec_id}={value:.2f}")
        return sub_sein_rubric_rec

    def evaluate_rubric_link_cohort(self, sub_sein_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricLink cohort dispersion and z-score outlier count."""
        if not sub_sein_rubric_samples:
            return {"entity": "RubricLink", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        sub_sein_rubric_scaled = [round((v * self.SUB_RUBRIC_LINK_FACTOR) + 4.4, 4) for v in sub_sein_rubric_samples]
        sub_sein_rubric_n = len(sub_sein_rubric_scaled)
        sub_sein_rubric_mean = sum(sub_sein_rubric_scaled) / float(sub_sein_rubric_n)
        sub_sein_rubric_var = sum((x - sub_sein_rubric_mean) ** 2 for x in sub_sein_rubric_scaled) / float(sub_sein_rubric_n)
        sub_sein_rubric_std = math.sqrt(sub_sein_rubric_var) or 1e-6
        sub_sein_rubric_outliers = sum(1 for x in sub_sein_rubric_scaled if abs(x - sub_sein_rubric_mean) > 2.0 * sub_sein_rubric_std)
        return {
            "entity": "RubricLink",
            "metric": "revision_num",
            "count": sub_sein_rubric_n,
            "mean": round(sub_sein_rubric_mean, 4),
            "std_dev": round(sub_sein_rubric_std, 4),
            "outliers": sub_sein_rubric_outliers,
        }

    def filter_rubric_link_above_sein(self, min_revision_num: float = 25.5) -> List[SubmissionsSearchIndexerRubricLinkRecord]:
        """Return RubricLink records in search_indexer where revision_num_sein >= threshold."""
        return [r for r in self._sub_sein_rubric_registry.values() if r.revision_num_sein >= min_revision_num]

    def export_rubric_link_snapshot_sein(self) -> str:
        """Serialize RubricLink search_indexer registry state as JSON snapshot."""
        sub_sein_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_sein_stage,
                "revision_num": r.revision_num_sein,
                "score": r.compute_rubric_link_score_sein(),
            }
            for r in self._sub_sein_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "search_indexer", "entity": "RubricLink", "rows": sub_sein_rubric_rows}, indent=2)
