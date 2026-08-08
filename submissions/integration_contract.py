"""Enterprise LMS Submissions: API Integration Contract.

Domain Code: SUB | Module: submissions.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_INTEGRATION_CONTRACT_VERSION = "2.6.0"
SUB_INTEGRATION_CONTRACT_SEED = 480
SUB_INTEGRATION_CONTRACT_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_INTEGRATION_CONTRACT_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsIntegrationContractDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.55
    revision_num: float = 1.0
    turnaround_hr: float = 40.0
    late_hours: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_integration_contract_480"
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

class SubmissionsIntegrationContractService:
    """Specialized API Integration Contract controller for Submissions (SUB)."""

    def __init__(self, capacity: int = 180):
        self.capacity = capacity
        self._submissions_integration_contract_items: Dict[str, SubmissionsIntegrationContractDescriptor] = {}
        self._submissions_integration_contract_events: List[str] = []

    def register_upload_revision_sub(self, item: SubmissionsIntegrationContractDescriptor) -> SubmissionsIntegrationContractDescriptor:
        """Register UploadRevision descriptor inside Submissions integration_contract."""
        uid = item.submissions_uid
        self._submissions_integration_contract_items[uid] = item
        self._submissions_integration_contract_events.append(f"SUB:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_checksum_receipt_sub(self) -> Dict[str, Any]:
        """Summarize file_kb and revision_num across registered ChecksumReceipt records."""
        items = list(self._submissions_integration_contract_items.values())
        if not items:
            return {"domain": "submissions", "archetype": "integration_contract", "count": 0, "file_kb_avg": 0.0}
        avg_m0 = sum(getattr(it, "file_kb", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "revision_num", 0.0) for it in items) / len(items)
        return {
            "domain": "submissions",
            "archetype": "integration_contract",
            "count": len(items),
            "file_kb_avg": round(avg_m0, 4),
            "revision_num_avg": round(avg_m1, 4),
        }

@dataclass
class SubmissionsIntegrationContractUploadRevisionRecord:
    """API Integration Contract record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_inco_stage: str = "UPLOADED"
    file_kb_inco: float = 9.0
    sub_inco_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "inco", "upload_revision"])
    sub_inco_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_inco(self, weight: float = 1.55) -> float:
        """Evaluate inco weighted file_kb score for UploadRevision."""
        sub_inco_upload_raw = (self.file_kb_inco * weight) + 3.0
        sub_inco_upload_clamped = max(6.0, min(80.0, sub_inco_upload_raw))
        return round(sub_inco_upload_clamped, 4)

    def validate_upload_revision_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision integration_contract invariants and file_kb bounds [6.0, 80.0]."""
        sub_inco_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_inco_upload_issues.append("SUB-inco-01: missing upload_revision_id")
        if self.file_kb_inco < 6.0 or self.file_kb_inco > 80.0:
            sub_inco_upload_issues.append(f"SUB-inco-01: file_kb={self.file_kb_inco} outside [6.0, 80.0]")
        if self.submissions_inco_stage not in SUB_INTEGRATION_CONTRACT_STATES:
            sub_inco_upload_issues.append(f"SUB-inco-01: invalid stage {self.submissions_inco_stage}")
        return len(sub_inco_upload_issues) == 0, sub_inco_upload_issues


class SubmissionsIntegrationContractUploadRevisionProcessor:
    """API Integration Contract processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 80
    SUB_UPLOAD_REVISION_FACTOR = 1.55

    def __init__(self):
        self._sub_inco_upload_registry: Dict[str, SubmissionsIntegrationContractUploadRevisionRecord] = {}
        self._sub_inco_upload_audit: List[str] = []

    def upsert_upload_revision_inco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsIntegrationContractUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in integration_contract."""
        sub_inco_upload_rec = SubmissionsIntegrationContractUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_inco_stage=stage,
            file_kb_inco=float(value),
        )
        self._sub_inco_upload_registry[rec_id] = sub_inco_upload_rec
        self._sub_inco_upload_audit.append(f"SUB:inco:UploadRevision:{rec_id}={value:.2f}")
        return sub_inco_upload_rec

    def entropy_upload_revision_buckets(self, sub_inco_upload_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for UploadRevision."""
        if not sub_inco_upload_points:
            return {"entity": "UploadRevision", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        sub_inco_upload_lo, sub_inco_upload_hi = min(sub_inco_upload_points), max(sub_inco_upload_points)
        sub_inco_upload_span = (sub_inco_upload_hi - sub_inco_upload_lo) or 1.0
        sub_inco_upload_hist = [0] * bins
        for sub_inco_upload_p in sub_inco_upload_points:
            sub_inco_upload_bi = min(bins - 1, int(((sub_inco_upload_p - sub_inco_upload_lo) / sub_inco_upload_span) * bins))
            sub_inco_upload_hist[sub_inco_upload_bi] += 1
        sub_inco_upload_tot = float(len(sub_inco_upload_points))
        sub_inco_upload_ent = -sum((c / sub_inco_upload_tot) * math.log2(c / sub_inco_upload_tot) for c in sub_inco_upload_hist if c > 0)
        return {
            "entity": "UploadRevision",
            "bins": sub_inco_upload_hist,
            "entropy": round(sub_inco_upload_ent, 4),
        }

    def filter_upload_revision_above_inco(self, min_file_kb: float = 6.0) -> List[SubmissionsIntegrationContractUploadRevisionRecord]:
        """Return UploadRevision records in integration_contract where file_kb_inco >= threshold."""
        return [r for r in self._sub_inco_upload_registry.values() if r.file_kb_inco >= min_file_kb]

    def export_upload_revision_snapshot_inco(self) -> str:
        """Serialize UploadRevision integration_contract registry state as JSON snapshot."""
        sub_inco_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_inco_stage,
                "file_kb": r.file_kb_inco,
                "score": r.compute_upload_revision_score_inco(),
            }
            for r in self._sub_inco_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "integration_contract", "entity": "UploadRevision", "rows": sub_inco_upload_rows}, indent=2)

@dataclass
class SubmissionsIntegrationContractChecksumReceiptRecord:
    """API Integration Contract record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_inco_stage: str = "CHECKED"
    revision_num_inco: float = 21.0
    sub_inco_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "inco", "checksum_receipt"])
    sub_inco_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_inco(self, weight: float = 1.72) -> float:
        """Evaluate inco weighted revision_num score for ChecksumReceipt."""
        sub_inco_checks_raw = (self.revision_num_inco * weight) + 4.0
        sub_inco_checks_clamped = max(17.0, min(109.0, sub_inco_checks_raw))
        return round(sub_inco_checks_clamped, 4)

    def validate_checksum_receipt_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt integration_contract invariants and revision_num bounds [17.0, 109.0]."""
        sub_inco_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_inco_checks_issues.append("SUB-inco-02: missing checksum_receipt_id")
        if self.revision_num_inco < 17.0 or self.revision_num_inco > 109.0:
            sub_inco_checks_issues.append(f"SUB-inco-02: revision_num={self.revision_num_inco} outside [17.0, 109.0]")
        if self.submissions_inco_stage not in SUB_INTEGRATION_CONTRACT_STATES:
            sub_inco_checks_issues.append(f"SUB-inco-02: invalid stage {self.submissions_inco_stage}")
        return len(sub_inco_checks_issues) == 0, sub_inco_checks_issues


class SubmissionsIntegrationContractChecksumReceiptProcessor:
    """API Integration Contract processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 109
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.72

    def __init__(self):
        self._sub_inco_checks_registry: Dict[str, SubmissionsIntegrationContractChecksumReceiptRecord] = {}
        self._sub_inco_checks_audit: List[str] = []

    def upsert_checksum_receipt_inco(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsIntegrationContractChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in integration_contract."""
        sub_inco_checks_rec = SubmissionsIntegrationContractChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_inco_stage=stage,
            revision_num_inco=float(value),
        )
        self._sub_inco_checks_registry[rec_id] = sub_inco_checks_rec
        self._sub_inco_checks_audit.append(f"SUB:inco:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_inco_checks_rec

    def evaluate_checksum_receipt_cohort(self, sub_inco_checks_samples: List[float]) -> Dict[str, Any]:
        """Compute ChecksumReceipt cohort dispersion and z-score outlier count."""
        if not sub_inco_checks_samples:
            return {"entity": "ChecksumReceipt", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        sub_inco_checks_scaled = [round((v * self.SUB_CHECKSUM_RECEIPT_FACTOR) + 4.0, 4) for v in sub_inco_checks_samples]
        sub_inco_checks_n = len(sub_inco_checks_scaled)
        sub_inco_checks_mean = sum(sub_inco_checks_scaled) / float(sub_inco_checks_n)
        sub_inco_checks_var = sum((x - sub_inco_checks_mean) ** 2 for x in sub_inco_checks_scaled) / float(sub_inco_checks_n)
        sub_inco_checks_std = math.sqrt(sub_inco_checks_var) or 1e-6
        sub_inco_checks_outliers = sum(1 for x in sub_inco_checks_scaled if abs(x - sub_inco_checks_mean) > 2.0 * sub_inco_checks_std)
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "count": sub_inco_checks_n,
            "mean": round(sub_inco_checks_mean, 4),
            "std_dev": round(sub_inco_checks_std, 4),
            "outliers": sub_inco_checks_outliers,
        }

    def filter_checksum_receipt_above_inco(self, min_revision_num: float = 20.5) -> List[SubmissionsIntegrationContractChecksumReceiptRecord]:
        """Return ChecksumReceipt records in integration_contract where revision_num_inco >= threshold."""
        return [r for r in self._sub_inco_checks_registry.values() if r.revision_num_inco >= min_revision_num]

    def export_checksum_receipt_snapshot_inco(self) -> str:
        """Serialize ChecksumReceipt integration_contract registry state as JSON snapshot."""
        sub_inco_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_inco_stage,
                "revision_num": r.revision_num_inco,
                "score": r.compute_checksum_receipt_score_inco(),
            }
            for r in self._sub_inco_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "integration_contract", "entity": "ChecksumReceipt", "rows": sub_inco_checks_rows}, indent=2)

@dataclass
class SubmissionsIntegrationContractInlineNoteRecord:
    """API Integration Contract record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_inco_stage: str = "GRADED"
    turnaround_hr_inco: float = 3.3
    sub_inco_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "inco", "inline_note"])
    sub_inco_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_inco(self, weight: float = 1.04) -> float:
        """Evaluate inco weighted turnaround_hr score for InlineNote."""
        sub_inco_inline_raw = (self.turnaround_hr_inco * weight) + 0.3
        sub_inco_inline_clamped = max(3.0, min(138.0, sub_inco_inline_raw))
        return round(sub_inco_inline_clamped, 4)

    def validate_inline_note_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote integration_contract invariants and turnaround_hr bounds [3.0, 138.0]."""
        sub_inco_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_inco_inline_issues.append("SUB-inco-03: missing inline_note_id")
        if self.turnaround_hr_inco < 3.0 or self.turnaround_hr_inco > 138.0:
            sub_inco_inline_issues.append(f"SUB-inco-03: turnaround_hr={self.turnaround_hr_inco} outside [3.0, 138.0]")
        if self.submissions_inco_stage not in SUB_INTEGRATION_CONTRACT_STATES:
            sub_inco_inline_issues.append(f"SUB-inco-03: invalid stage {self.submissions_inco_stage}")
        return len(sub_inco_inline_issues) == 0, sub_inco_inline_issues


class SubmissionsIntegrationContractInlineNoteProcessor:
    """API Integration Contract processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 138
    SUB_INLINE_NOTE_FACTOR = 1.04

    def __init__(self):
        self._sub_inco_inline_registry: Dict[str, SubmissionsIntegrationContractInlineNoteRecord] = {}
        self._sub_inco_inline_audit: List[str] = []

    def upsert_inline_note_inco(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsIntegrationContractInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in integration_contract."""
        sub_inco_inline_rec = SubmissionsIntegrationContractInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_inco_stage=stage,
            turnaround_hr_inco=float(value),
        )
        self._sub_inco_inline_registry[rec_id] = sub_inco_inline_rec
        self._sub_inco_inline_audit.append(f"SUB:inco:InlineNote:{rec_id}={value:.2f}")
        return sub_inco_inline_rec

    def smooth_inline_note_series(self, sub_inco_inline_series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over InlineNote turnaround_hr time series."""
        if not sub_inco_inline_series:
            return {"entity": "InlineNote", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        sub_inco_inline_ema = sub_inco_inline_series[0] * self.SUB_INLINE_NOTE_FACTOR
        sub_inco_inline_prev = sub_inco_inline_ema
        for sub_inco_inline_pt in sub_inco_inline_series[1:]:
            sub_inco_inline_prev = sub_inco_inline_ema
            sub_inco_inline_adj = (sub_inco_inline_pt * self.SUB_INLINE_NOTE_FACTOR) + 0.3
            sub_inco_inline_ema = (alpha * sub_inco_inline_adj) + ((1.0 - alpha) * sub_inco_inline_ema)
        return {
            "entity": "InlineNote",
            "metric": "turnaround_hr",
            "ema": round(sub_inco_inline_ema, 4),
            "slope": round(sub_inco_inline_ema - sub_inco_inline_prev, 4),
        }

    def filter_inline_note_above_inco(self, min_turnaround_hr: float = 10.0) -> List[SubmissionsIntegrationContractInlineNoteRecord]:
        """Return InlineNote records in integration_contract where turnaround_hr_inco >= threshold."""
        return [r for r in self._sub_inco_inline_registry.values() if r.turnaround_hr_inco >= min_turnaround_hr]

    def export_inline_note_snapshot_inco(self) -> str:
        """Serialize InlineNote integration_contract registry state as JSON snapshot."""
        sub_inco_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_inco_stage,
                "turnaround_hr": r.turnaround_hr_inco,
                "score": r.compute_inline_note_score_inco(),
            }
            for r in self._sub_inco_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "integration_contract", "entity": "InlineNote", "rows": sub_inco_inline_rows}, indent=2)

@dataclass
class SubmissionsIntegrationContractLateMarkerRecord:
    """API Integration Contract record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_inco_stage: str = "RETURNED"
    late_hours_inco: float = 15.3
    sub_inco_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "inco", "late_marker"])
    sub_inco_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_inco(self, weight: float = 1.21) -> float:
        """Evaluate inco weighted late_hours score for LateMarker."""
        sub_inco_late_m_raw = (self.late_hours_inco * weight) + 1.3
        sub_inco_late_m_clamped = max(14.0, min(167.0, sub_inco_late_m_raw))
        return round(sub_inco_late_m_clamped, 4)

    def validate_late_marker_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker integration_contract invariants and late_hours bounds [14.0, 167.0]."""
        sub_inco_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_inco_late_m_issues.append("SUB-inco-04: missing late_marker_id")
        if self.late_hours_inco < 14.0 or self.late_hours_inco > 167.0:
            sub_inco_late_m_issues.append(f"SUB-inco-04: late_hours={self.late_hours_inco} outside [14.0, 167.0]")
        if self.submissions_inco_stage not in SUB_INTEGRATION_CONTRACT_STATES:
            sub_inco_late_m_issues.append(f"SUB-inco-04: invalid stage {self.submissions_inco_stage}")
        return len(sub_inco_late_m_issues) == 0, sub_inco_late_m_issues


class SubmissionsIntegrationContractLateMarkerProcessor:
    """API Integration Contract processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 167
    SUB_LATE_MARKER_FACTOR = 1.21

    def __init__(self):
        self._sub_inco_late_m_registry: Dict[str, SubmissionsIntegrationContractLateMarkerRecord] = {}
        self._sub_inco_late_m_audit: List[str] = []

    def upsert_late_marker_inco(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsIntegrationContractLateMarkerRecord:
        """Create or update LateMarker record with late_hours in integration_contract."""
        sub_inco_late_m_rec = SubmissionsIntegrationContractLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_inco_stage=stage,
            late_hours_inco=float(value),
        )
        self._sub_inco_late_m_registry[rec_id] = sub_inco_late_m_rec
        self._sub_inco_late_m_audit.append(f"SUB:inco:LateMarker:{rec_id}={value:.2f}")
        return sub_inco_late_m_rec

    def quantiles_late_marker_band(self, sub_inco_late_m_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LateMarker late_hours."""
        if not sub_inco_late_m_values:
            return {"entity": "LateMarker", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_inco_late_m_sorted = sorted(round(v * self.SUB_LATE_MARKER_FACTOR + 1.3, 4) for v in sub_inco_late_m_values)
        sub_inco_late_m_k = len(sub_inco_late_m_sorted) - 1
        sub_inco_late_m_p25 = sub_inco_late_m_sorted[int(0.25 * sub_inco_late_m_k)]
        sub_inco_late_m_p50 = sub_inco_late_m_sorted[int(0.50 * sub_inco_late_m_k)]
        sub_inco_late_m_p90 = sub_inco_late_m_sorted[int(0.90 * sub_inco_late_m_k)]
        return {
            "entity": "LateMarker",
            "metric": "late_hours",
            "p25": sub_inco_late_m_p25,
            "p50": sub_inco_late_m_p50,
            "p90": sub_inco_late_m_p90,
        }

    def filter_late_marker_above_inco(self, min_late_hours: float = 24.5) -> List[SubmissionsIntegrationContractLateMarkerRecord]:
        """Return LateMarker records in integration_contract where late_hours_inco >= threshold."""
        return [r for r in self._sub_inco_late_m_registry.values() if r.late_hours_inco >= min_late_hours]

    def export_late_marker_snapshot_inco(self) -> str:
        """Serialize LateMarker integration_contract registry state as JSON snapshot."""
        sub_inco_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_inco_stage,
                "late_hours": r.late_hours_inco,
                "score": r.compute_late_marker_score_inco(),
            }
            for r in self._sub_inco_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "integration_contract", "entity": "LateMarker", "rows": sub_inco_late_m_rows}, indent=2)

@dataclass
class SubmissionsIntegrationContractArchiveBundleRecord:
    """API Integration Contract record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_inco_stage: str = "UPLOADED"
    file_kb_inco: float = 27.3
    sub_inco_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "inco", "archive_bundle"])
    sub_inco_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_inco(self, weight: float = 1.38) -> float:
        """Evaluate inco weighted file_kb score for ArchiveBundle."""
        sub_inco_archiv_raw = (self.file_kb_inco * weight) + 2.3
        sub_inco_archiv_clamped = max(25.0, min(196.0, sub_inco_archiv_raw))
        return round(sub_inco_archiv_clamped, 4)

    def validate_archive_bundle_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle integration_contract invariants and file_kb bounds [25.0, 196.0]."""
        sub_inco_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_inco_archiv_issues.append("SUB-inco-05: missing archive_bundle_id")
        if self.file_kb_inco < 25.0 or self.file_kb_inco > 196.0:
            sub_inco_archiv_issues.append(f"SUB-inco-05: file_kb={self.file_kb_inco} outside [25.0, 196.0]")
        if self.submissions_inco_stage not in SUB_INTEGRATION_CONTRACT_STATES:
            sub_inco_archiv_issues.append(f"SUB-inco-05: invalid stage {self.submissions_inco_stage}")
        return len(sub_inco_archiv_issues) == 0, sub_inco_archiv_issues


class SubmissionsIntegrationContractArchiveBundleProcessor:
    """API Integration Contract processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 196
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.38

    def __init__(self):
        self._sub_inco_archiv_registry: Dict[str, SubmissionsIntegrationContractArchiveBundleRecord] = {}
        self._sub_inco_archiv_audit: List[str] = []

    def upsert_archive_bundle_inco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsIntegrationContractArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in integration_contract."""
        sub_inco_archiv_rec = SubmissionsIntegrationContractArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_inco_stage=stage,
            file_kb_inco=float(value),
        )
        self._sub_inco_archiv_registry[rec_id] = sub_inco_archiv_rec
        self._sub_inco_archiv_audit.append(f"SUB:inco:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_inco_archiv_rec

    def audit_archive_bundle_drift(self, sub_inco_archiv_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ArchiveBundle threshold drift and integrity digest."""
        sub_inco_archiv_breaches = [x for x in sub_inco_archiv_obs if x < 25.0 or x > 196.0]
        sub_inco_archiv_digest_src = f"SUB:inco:ArchiveBundle:{len(sub_inco_archiv_obs)}:{len(sub_inco_archiv_breaches)}"
        sub_inco_archiv_digest = hashlib.sha256(sub_inco_archiv_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_inco_archiv_ratio = round(len(sub_inco_archiv_breaches) / float(len(sub_inco_archiv_obs)), 4) if sub_inco_archiv_obs else 0.0
        return {
            "entity": "ArchiveBundle",
            "total": len(sub_inco_archiv_obs),
            "breaches": len(sub_inco_archiv_breaches),
            "breach_ratio": sub_inco_archiv_ratio,
            "digest": sub_inco_archiv_digest,
        }

    def filter_archive_bundle_above_inco(self, min_file_kb: float = 39.0) -> List[SubmissionsIntegrationContractArchiveBundleRecord]:
        """Return ArchiveBundle records in integration_contract where file_kb_inco >= threshold."""
        return [r for r in self._sub_inco_archiv_registry.values() if r.file_kb_inco >= min_file_kb]

    def export_archive_bundle_snapshot_inco(self) -> str:
        """Serialize ArchiveBundle integration_contract registry state as JSON snapshot."""
        sub_inco_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_inco_stage,
                "file_kb": r.file_kb_inco,
                "score": r.compute_archive_bundle_score_inco(),
            }
            for r in self._sub_inco_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "integration_contract", "entity": "ArchiveBundle", "rows": sub_inco_archiv_rows}, indent=2)

@dataclass
class SubmissionsIntegrationContractRubricLinkRecord:
    """API Integration Contract record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_inco_stage: str = "CHECKED"
    revision_num_inco: float = 14.3
    sub_inco_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "inco", "rubric_link"])
    sub_inco_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_inco(self, weight: float = 1.55) -> float:
        """Evaluate inco weighted revision_num score for RubricLink."""
        sub_inco_rubric_raw = (self.revision_num_inco * weight) + 3.3
        sub_inco_rubric_clamped = max(11.0, min(75.0, sub_inco_rubric_raw))
        return round(sub_inco_rubric_clamped, 4)

    def validate_rubric_link_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink integration_contract invariants and revision_num bounds [11.0, 75.0]."""
        sub_inco_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_inco_rubric_issues.append("SUB-inco-06: missing rubric_link_id")
        if self.revision_num_inco < 11.0 or self.revision_num_inco > 75.0:
            sub_inco_rubric_issues.append(f"SUB-inco-06: revision_num={self.revision_num_inco} outside [11.0, 75.0]")
        if self.submissions_inco_stage not in SUB_INTEGRATION_CONTRACT_STATES:
            sub_inco_rubric_issues.append(f"SUB-inco-06: invalid stage {self.submissions_inco_stage}")
        return len(sub_inco_rubric_issues) == 0, sub_inco_rubric_issues


class SubmissionsIntegrationContractRubricLinkProcessor:
    """API Integration Contract processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 75
    SUB_RUBRIC_LINK_FACTOR = 1.55

    def __init__(self):
        self._sub_inco_rubric_registry: Dict[str, SubmissionsIntegrationContractRubricLinkRecord] = {}
        self._sub_inco_rubric_audit: List[str] = []

    def upsert_rubric_link_inco(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsIntegrationContractRubricLinkRecord:
        """Create or update RubricLink record with revision_num in integration_contract."""
        sub_inco_rubric_rec = SubmissionsIntegrationContractRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_inco_stage=stage,
            revision_num_inco=float(value),
        )
        self._sub_inco_rubric_registry[rec_id] = sub_inco_rubric_rec
        self._sub_inco_rubric_audit.append(f"SUB:inco:RubricLink:{rec_id}={value:.2f}")
        return sub_inco_rubric_rec

    def entropy_rubric_link_buckets(self, sub_inco_rubric_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RubricLink."""
        if not sub_inco_rubric_points:
            return {"entity": "RubricLink", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        sub_inco_rubric_lo, sub_inco_rubric_hi = min(sub_inco_rubric_points), max(sub_inco_rubric_points)
        sub_inco_rubric_span = (sub_inco_rubric_hi - sub_inco_rubric_lo) or 1.0
        sub_inco_rubric_hist = [0] * bins
        for sub_inco_rubric_p in sub_inco_rubric_points:
            sub_inco_rubric_bi = min(bins - 1, int(((sub_inco_rubric_p - sub_inco_rubric_lo) / sub_inco_rubric_span) * bins))
            sub_inco_rubric_hist[sub_inco_rubric_bi] += 1
        sub_inco_rubric_tot = float(len(sub_inco_rubric_points))
        sub_inco_rubric_ent = -sum((c / sub_inco_rubric_tot) * math.log2(c / sub_inco_rubric_tot) for c in sub_inco_rubric_hist if c > 0)
        return {
            "entity": "RubricLink",
            "bins": sub_inco_rubric_hist,
            "entropy": round(sub_inco_rubric_ent, 4),
        }

    def filter_rubric_link_above_inco(self, min_revision_num: float = 28.5) -> List[SubmissionsIntegrationContractRubricLinkRecord]:
        """Return RubricLink records in integration_contract where revision_num_inco >= threshold."""
        return [r for r in self._sub_inco_rubric_registry.values() if r.revision_num_inco >= min_revision_num]

    def export_rubric_link_snapshot_inco(self) -> str:
        """Serialize RubricLink integration_contract registry state as JSON snapshot."""
        sub_inco_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_inco_stage,
                "revision_num": r.revision_num_inco,
                "score": r.compute_rubric_link_score_inco(),
            }
            for r in self._sub_inco_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "integration_contract", "entity": "RubricLink", "rows": sub_inco_rubric_rows}, indent=2)
