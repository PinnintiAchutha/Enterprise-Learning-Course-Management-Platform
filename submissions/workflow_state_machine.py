"""Enterprise LMS Submissions: Finite State Machine Engine.

Domain Code: SUB | Module: submissions.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for UploadRevision, ChecksumReceipt, and InlineNote.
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

SUB_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
SUB_WORKFLOW_STATE_MACHINE_SEED = 459
SUB_WORKFLOW_STATE_MACHINE_STATES = ('UPLOADED', 'CHECKED', 'GRADED', 'RETURNED')
SUB_WORKFLOW_STATE_MACHINE_METRICS = ('file_kb', 'revision_num', 'turnaround_hr', 'late_hours')


@dataclass
class SubmissionsWorkflowStateMachineDescriptor:
    """Typed descriptor for Submissions UploadRevision (SUB)."""
    submissions_uid: str = field(default_factory=lambda: f"SUB-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UploadRevision"
    lifecycle_state: str = "UPLOADED"
    file_kb: float = 0.34
    revision_num: float = 1.45
    turnaround_hr: float = 19.0
    late_hours: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["submissions", "sub", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_sub(self) -> str:
        """Generate deterministic SHA-256 signature for UploadRevision."""
        raw_str = f"{self.submissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.file_kb:.4f}|sub_workflow_state_machine_459"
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

class SubmissionsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Submissions (SUB)."""

    TRANSITIONS_SUB: Dict[str, Set[str]] = {
        "UPLOADED": {"CHECKED", "RETURNED"},
        "CHECKED": {"GRADED", "RETURNED"},
        "GRADED": {"RETURNED", "CHECKED"},
        "RETURNED": set(),
    }

    def __init__(self):
        self._submissions_states: Dict[str, str] = {}
        self._submissions_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_upload_revision_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_checksum_receipt(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for ChecksumReceipt to target_state."""
        current = self._submissions_states.get(entity_id, "UPLOADED")
        allowed = self.TRANSITIONS_SUB.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed submissions transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked submissions transition {current} -> {target_state}"
        self._submissions_states[entity_id] = target_state
        self._submissions_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class SubmissionsWorkflowStateMachineUploadRevisionRecord:
    """Finite State Machine Engine record for UploadRevision in Submissions (SUB)."""
    upload_revision_id: str
    submissions_wostma_stage: str = "UPLOADED"
    file_kb_wostma: float = 11.4
    sub_wostma_upload_tags: List[str] = field(default_factory=lambda: ["SUB", "wostma", "upload_revision"])
    sub_wostma_upload_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_upload_revision_score_wostma(self, weight: float = 1.34) -> float:
        """Evaluate wostma weighted file_kb score for UploadRevision."""
        sub_wostma_upload_raw = (self.file_kb_wostma * weight) + 1.4
        sub_wostma_upload_clamped = max(10.0, min(59.0, sub_wostma_upload_raw))
        return round(sub_wostma_upload_clamped, 4)

    def validate_upload_revision_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify UploadRevision workflow_state_machine invariants and file_kb bounds [10.0, 59.0]."""
        sub_wostma_upload_issues: List[str] = []
        if not self.upload_revision_id:
            sub_wostma_upload_issues.append("SUB-wostma-01: missing upload_revision_id")
        if self.file_kb_wostma < 10.0 or self.file_kb_wostma > 59.0:
            sub_wostma_upload_issues.append(f"SUB-wostma-01: file_kb={self.file_kb_wostma} outside [10.0, 59.0]")
        if self.submissions_wostma_stage not in SUB_WORKFLOW_STATE_MACHINE_STATES:
            sub_wostma_upload_issues.append(f"SUB-wostma-01: invalid stage {self.submissions_wostma_stage}")
        return len(sub_wostma_upload_issues) == 0, sub_wostma_upload_issues


class SubmissionsWorkflowStateMachineUploadRevisionProcessor:
    """Finite State Machine Engine processor for UploadRevision within Submissions (SUB)."""

    SUB_UPLOAD_REVISION_LIMIT = 59
    SUB_UPLOAD_REVISION_FACTOR = 1.34

    def __init__(self):
        self._sub_wostma_upload_registry: Dict[str, SubmissionsWorkflowStateMachineUploadRevisionRecord] = {}
        self._sub_wostma_upload_audit: List[str] = []

    def upsert_upload_revision_wostma(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsWorkflowStateMachineUploadRevisionRecord:
        """Create or update UploadRevision record with file_kb in workflow_state_machine."""
        sub_wostma_upload_rec = SubmissionsWorkflowStateMachineUploadRevisionRecord(
            upload_revision_id=rec_id,
            submissions_wostma_stage=stage,
            file_kb_wostma=float(value),
        )
        self._sub_wostma_upload_registry[rec_id] = sub_wostma_upload_rec
        self._sub_wostma_upload_audit.append(f"SUB:wostma:UploadRevision:{rec_id}={value:.2f}")
        return sub_wostma_upload_rec

    def smooth_upload_revision_series(self, sub_wostma_upload_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over UploadRevision file_kb time series."""
        if not sub_wostma_upload_series:
            return {"entity": "UploadRevision", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        sub_wostma_upload_ema = sub_wostma_upload_series[0] * self.SUB_UPLOAD_REVISION_FACTOR
        sub_wostma_upload_prev = sub_wostma_upload_ema
        for sub_wostma_upload_pt in sub_wostma_upload_series[1:]:
            sub_wostma_upload_prev = sub_wostma_upload_ema
            sub_wostma_upload_adj = (sub_wostma_upload_pt * self.SUB_UPLOAD_REVISION_FACTOR) + 1.4
            sub_wostma_upload_ema = (alpha * sub_wostma_upload_adj) + ((1.0 - alpha) * sub_wostma_upload_ema)
        return {
            "entity": "UploadRevision",
            "metric": "file_kb",
            "ema": round(sub_wostma_upload_ema, 4),
            "slope": round(sub_wostma_upload_ema - sub_wostma_upload_prev, 4),
        }

    def filter_upload_revision_above_wostma(self, min_file_kb: float = 10.0) -> List[SubmissionsWorkflowStateMachineUploadRevisionRecord]:
        """Return UploadRevision records in workflow_state_machine where file_kb_wostma >= threshold."""
        return [r for r in self._sub_wostma_upload_registry.values() if r.file_kb_wostma >= min_file_kb]

    def export_upload_revision_snapshot_wostma(self) -> str:
        """Serialize UploadRevision workflow_state_machine registry state as JSON snapshot."""
        sub_wostma_upload_rows = [
            {
                "id": r.upload_revision_id,
                "stage": r.submissions_wostma_stage,
                "file_kb": r.file_kb_wostma,
                "score": r.compute_upload_revision_score_wostma(),
            }
            for r in self._sub_wostma_upload_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "workflow_state_machine", "entity": "UploadRevision", "rows": sub_wostma_upload_rows}, indent=2)

@dataclass
class SubmissionsWorkflowStateMachineChecksumReceiptRecord:
    """Finite State Machine Engine record for ChecksumReceipt in Submissions (SUB)."""
    checksum_receipt_id: str
    submissions_wostma_stage: str = "CHECKED"
    revision_num_wostma: float = 21.3
    sub_wostma_checks_tags: List[str] = field(default_factory=lambda: ["SUB", "wostma", "checksum_receipt"])
    sub_wostma_checks_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_checksum_receipt_score_wostma(self, weight: float = 1.51) -> float:
        """Evaluate wostma weighted revision_num score for ChecksumReceipt."""
        sub_wostma_checks_raw = (self.revision_num_wostma * weight) + 0.3
        sub_wostma_checks_clamped = max(21.0, min(88.0, sub_wostma_checks_raw))
        return round(sub_wostma_checks_clamped, 4)

    def validate_checksum_receipt_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ChecksumReceipt workflow_state_machine invariants and revision_num bounds [21.0, 88.0]."""
        sub_wostma_checks_issues: List[str] = []
        if not self.checksum_receipt_id:
            sub_wostma_checks_issues.append("SUB-wostma-02: missing checksum_receipt_id")
        if self.revision_num_wostma < 21.0 or self.revision_num_wostma > 88.0:
            sub_wostma_checks_issues.append(f"SUB-wostma-02: revision_num={self.revision_num_wostma} outside [21.0, 88.0]")
        if self.submissions_wostma_stage not in SUB_WORKFLOW_STATE_MACHINE_STATES:
            sub_wostma_checks_issues.append(f"SUB-wostma-02: invalid stage {self.submissions_wostma_stage}")
        return len(sub_wostma_checks_issues) == 0, sub_wostma_checks_issues


class SubmissionsWorkflowStateMachineChecksumReceiptProcessor:
    """Finite State Machine Engine processor for ChecksumReceipt within Submissions (SUB)."""

    SUB_CHECKSUM_RECEIPT_LIMIT = 88
    SUB_CHECKSUM_RECEIPT_FACTOR = 1.51

    def __init__(self):
        self._sub_wostma_checks_registry: Dict[str, SubmissionsWorkflowStateMachineChecksumReceiptRecord] = {}
        self._sub_wostma_checks_audit: List[str] = []

    def upsert_checksum_receipt_wostma(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsWorkflowStateMachineChecksumReceiptRecord:
        """Create or update ChecksumReceipt record with revision_num in workflow_state_machine."""
        sub_wostma_checks_rec = SubmissionsWorkflowStateMachineChecksumReceiptRecord(
            checksum_receipt_id=rec_id,
            submissions_wostma_stage=stage,
            revision_num_wostma=float(value),
        )
        self._sub_wostma_checks_registry[rec_id] = sub_wostma_checks_rec
        self._sub_wostma_checks_audit.append(f"SUB:wostma:ChecksumReceipt:{rec_id}={value:.2f}")
        return sub_wostma_checks_rec

    def quantiles_checksum_receipt_band(self, sub_wostma_checks_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ChecksumReceipt revision_num."""
        if not sub_wostma_checks_values:
            return {"entity": "ChecksumReceipt", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        sub_wostma_checks_sorted = sorted(round(v * self.SUB_CHECKSUM_RECEIPT_FACTOR + 0.3, 4) for v in sub_wostma_checks_values)
        sub_wostma_checks_k = len(sub_wostma_checks_sorted) - 1
        sub_wostma_checks_p25 = sub_wostma_checks_sorted[int(0.25 * sub_wostma_checks_k)]
        sub_wostma_checks_p50 = sub_wostma_checks_sorted[int(0.50 * sub_wostma_checks_k)]
        sub_wostma_checks_p90 = sub_wostma_checks_sorted[int(0.90 * sub_wostma_checks_k)]
        return {
            "entity": "ChecksumReceipt",
            "metric": "revision_num",
            "p25": sub_wostma_checks_p25,
            "p50": sub_wostma_checks_p50,
            "p90": sub_wostma_checks_p90,
        }

    def filter_checksum_receipt_above_wostma(self, min_revision_num: float = 24.5) -> List[SubmissionsWorkflowStateMachineChecksumReceiptRecord]:
        """Return ChecksumReceipt records in workflow_state_machine where revision_num_wostma >= threshold."""
        return [r for r in self._sub_wostma_checks_registry.values() if r.revision_num_wostma >= min_revision_num]

    def export_checksum_receipt_snapshot_wostma(self) -> str:
        """Serialize ChecksumReceipt workflow_state_machine registry state as JSON snapshot."""
        sub_wostma_checks_rows = [
            {
                "id": r.checksum_receipt_id,
                "stage": r.submissions_wostma_stage,
                "revision_num": r.revision_num_wostma,
                "score": r.compute_checksum_receipt_score_wostma(),
            }
            for r in self._sub_wostma_checks_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "workflow_state_machine", "entity": "ChecksumReceipt", "rows": sub_wostma_checks_rows}, indent=2)

@dataclass
class SubmissionsWorkflowStateMachineInlineNoteRecord:
    """Finite State Machine Engine record for InlineNote in Submissions (SUB)."""
    inline_note_id: str
    submissions_wostma_stage: str = "GRADED"
    turnaround_hr_wostma: float = 10.9
    sub_wostma_inline_tags: List[str] = field(default_factory=lambda: ["SUB", "wostma", "inline_note"])
    sub_wostma_inline_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inline_note_score_wostma(self, weight: float = 1.68) -> float:
        """Evaluate wostma weighted turnaround_hr score for InlineNote."""
        sub_wostma_inline_raw = (self.turnaround_hr_wostma * weight) + 3.9
        sub_wostma_inline_clamped = max(7.0, min(117.0, sub_wostma_inline_raw))
        return round(sub_wostma_inline_clamped, 4)

    def validate_inline_note_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify InlineNote workflow_state_machine invariants and turnaround_hr bounds [7.0, 117.0]."""
        sub_wostma_inline_issues: List[str] = []
        if not self.inline_note_id:
            sub_wostma_inline_issues.append("SUB-wostma-03: missing inline_note_id")
        if self.turnaround_hr_wostma < 7.0 or self.turnaround_hr_wostma > 117.0:
            sub_wostma_inline_issues.append(f"SUB-wostma-03: turnaround_hr={self.turnaround_hr_wostma} outside [7.0, 117.0]")
        if self.submissions_wostma_stage not in SUB_WORKFLOW_STATE_MACHINE_STATES:
            sub_wostma_inline_issues.append(f"SUB-wostma-03: invalid stage {self.submissions_wostma_stage}")
        return len(sub_wostma_inline_issues) == 0, sub_wostma_inline_issues


class SubmissionsWorkflowStateMachineInlineNoteProcessor:
    """Finite State Machine Engine processor for InlineNote within Submissions (SUB)."""

    SUB_INLINE_NOTE_LIMIT = 117
    SUB_INLINE_NOTE_FACTOR = 1.68

    def __init__(self):
        self._sub_wostma_inline_registry: Dict[str, SubmissionsWorkflowStateMachineInlineNoteRecord] = {}
        self._sub_wostma_inline_audit: List[str] = []

    def upsert_inline_note_wostma(self, rec_id: str, value: float, stage: str = "GRADED") -> SubmissionsWorkflowStateMachineInlineNoteRecord:
        """Create or update InlineNote record with turnaround_hr in workflow_state_machine."""
        sub_wostma_inline_rec = SubmissionsWorkflowStateMachineInlineNoteRecord(
            inline_note_id=rec_id,
            submissions_wostma_stage=stage,
            turnaround_hr_wostma=float(value),
        )
        self._sub_wostma_inline_registry[rec_id] = sub_wostma_inline_rec
        self._sub_wostma_inline_audit.append(f"SUB:wostma:InlineNote:{rec_id}={value:.2f}")
        return sub_wostma_inline_rec

    def audit_inline_note_drift(self, sub_wostma_inline_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InlineNote threshold drift and integrity digest."""
        sub_wostma_inline_breaches = [x for x in sub_wostma_inline_obs if x < 7.0 or x > 117.0]
        sub_wostma_inline_digest_src = f"SUB:wostma:InlineNote:{len(sub_wostma_inline_obs)}:{len(sub_wostma_inline_breaches)}"
        sub_wostma_inline_digest = hashlib.sha256(sub_wostma_inline_digest_src.encode("utf-8")).hexdigest()[:16]
        sub_wostma_inline_ratio = round(len(sub_wostma_inline_breaches) / float(len(sub_wostma_inline_obs)), 4) if sub_wostma_inline_obs else 0.0
        return {
            "entity": "InlineNote",
            "total": len(sub_wostma_inline_obs),
            "breaches": len(sub_wostma_inline_breaches),
            "breach_ratio": sub_wostma_inline_ratio,
            "digest": sub_wostma_inline_digest,
        }

    def filter_inline_note_above_wostma(self, min_turnaround_hr: float = 14.0) -> List[SubmissionsWorkflowStateMachineInlineNoteRecord]:
        """Return InlineNote records in workflow_state_machine where turnaround_hr_wostma >= threshold."""
        return [r for r in self._sub_wostma_inline_registry.values() if r.turnaround_hr_wostma >= min_turnaround_hr]

    def export_inline_note_snapshot_wostma(self) -> str:
        """Serialize InlineNote workflow_state_machine registry state as JSON snapshot."""
        sub_wostma_inline_rows = [
            {
                "id": r.inline_note_id,
                "stage": r.submissions_wostma_stage,
                "turnaround_hr": r.turnaround_hr_wostma,
                "score": r.compute_inline_note_score_wostma(),
            }
            for r in self._sub_wostma_inline_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "workflow_state_machine", "entity": "InlineNote", "rows": sub_wostma_inline_rows}, indent=2)

@dataclass
class SubmissionsWorkflowStateMachineLateMarkerRecord:
    """Finite State Machine Engine record for LateMarker in Submissions (SUB)."""
    late_marker_id: str
    submissions_wostma_stage: str = "RETURNED"
    late_hours_wostma: float = 20.8
    sub_wostma_late_m_tags: List[str] = field(default_factory=lambda: ["SUB", "wostma", "late_marker"])
    sub_wostma_late_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_late_marker_score_wostma(self, weight: float = 1.0) -> float:
        """Evaluate wostma weighted late_hours score for LateMarker."""
        sub_wostma_late_m_raw = (self.late_hours_wostma * weight) + 2.8
        sub_wostma_late_m_clamped = max(18.0, min(146.0, sub_wostma_late_m_raw))
        return round(sub_wostma_late_m_clamped, 4)

    def validate_late_marker_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LateMarker workflow_state_machine invariants and late_hours bounds [18.0, 146.0]."""
        sub_wostma_late_m_issues: List[str] = []
        if not self.late_marker_id:
            sub_wostma_late_m_issues.append("SUB-wostma-04: missing late_marker_id")
        if self.late_hours_wostma < 18.0 or self.late_hours_wostma > 146.0:
            sub_wostma_late_m_issues.append(f"SUB-wostma-04: late_hours={self.late_hours_wostma} outside [18.0, 146.0]")
        if self.submissions_wostma_stage not in SUB_WORKFLOW_STATE_MACHINE_STATES:
            sub_wostma_late_m_issues.append(f"SUB-wostma-04: invalid stage {self.submissions_wostma_stage}")
        return len(sub_wostma_late_m_issues) == 0, sub_wostma_late_m_issues


class SubmissionsWorkflowStateMachineLateMarkerProcessor:
    """Finite State Machine Engine processor for LateMarker within Submissions (SUB)."""

    SUB_LATE_MARKER_LIMIT = 146
    SUB_LATE_MARKER_FACTOR = 1.0

    def __init__(self):
        self._sub_wostma_late_m_registry: Dict[str, SubmissionsWorkflowStateMachineLateMarkerRecord] = {}
        self._sub_wostma_late_m_audit: List[str] = []

    def upsert_late_marker_wostma(self, rec_id: str, value: float, stage: str = "RETURNED") -> SubmissionsWorkflowStateMachineLateMarkerRecord:
        """Create or update LateMarker record with late_hours in workflow_state_machine."""
        sub_wostma_late_m_rec = SubmissionsWorkflowStateMachineLateMarkerRecord(
            late_marker_id=rec_id,
            submissions_wostma_stage=stage,
            late_hours_wostma=float(value),
        )
        self._sub_wostma_late_m_registry[rec_id] = sub_wostma_late_m_rec
        self._sub_wostma_late_m_audit.append(f"SUB:wostma:LateMarker:{rec_id}={value:.2f}")
        return sub_wostma_late_m_rec

    def entropy_late_marker_buckets(self, sub_wostma_late_m_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for LateMarker."""
        if not sub_wostma_late_m_points:
            return {"entity": "LateMarker", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        sub_wostma_late_m_lo, sub_wostma_late_m_hi = min(sub_wostma_late_m_points), max(sub_wostma_late_m_points)
        sub_wostma_late_m_span = (sub_wostma_late_m_hi - sub_wostma_late_m_lo) or 1.0
        sub_wostma_late_m_hist = [0] * bins
        for sub_wostma_late_m_p in sub_wostma_late_m_points:
            sub_wostma_late_m_bi = min(bins - 1, int(((sub_wostma_late_m_p - sub_wostma_late_m_lo) / sub_wostma_late_m_span) * bins))
            sub_wostma_late_m_hist[sub_wostma_late_m_bi] += 1
        sub_wostma_late_m_tot = float(len(sub_wostma_late_m_points))
        sub_wostma_late_m_ent = -sum((c / sub_wostma_late_m_tot) * math.log2(c / sub_wostma_late_m_tot) for c in sub_wostma_late_m_hist if c > 0)
        return {
            "entity": "LateMarker",
            "bins": sub_wostma_late_m_hist,
            "entropy": round(sub_wostma_late_m_ent, 4),
        }

    def filter_late_marker_above_wostma(self, min_late_hours: float = 28.5) -> List[SubmissionsWorkflowStateMachineLateMarkerRecord]:
        """Return LateMarker records in workflow_state_machine where late_hours_wostma >= threshold."""
        return [r for r in self._sub_wostma_late_m_registry.values() if r.late_hours_wostma >= min_late_hours]

    def export_late_marker_snapshot_wostma(self) -> str:
        """Serialize LateMarker workflow_state_machine registry state as JSON snapshot."""
        sub_wostma_late_m_rows = [
            {
                "id": r.late_marker_id,
                "stage": r.submissions_wostma_stage,
                "late_hours": r.late_hours_wostma,
                "score": r.compute_late_marker_score_wostma(),
            }
            for r in self._sub_wostma_late_m_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "workflow_state_machine", "entity": "LateMarker", "rows": sub_wostma_late_m_rows}, indent=2)

@dataclass
class SubmissionsWorkflowStateMachineArchiveBundleRecord:
    """Finite State Machine Engine record for ArchiveBundle in Submissions (SUB)."""
    archive_bundle_id: str
    submissions_wostma_stage: str = "UPLOADED"
    file_kb_wostma: float = 5.7
    sub_wostma_archiv_tags: List[str] = field(default_factory=lambda: ["SUB", "wostma", "archive_bundle"])
    sub_wostma_archiv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_archive_bundle_score_wostma(self, weight: float = 1.17) -> float:
        """Evaluate wostma weighted file_kb score for ArchiveBundle."""
        sub_wostma_archiv_raw = (self.file_kb_wostma * weight) + 1.7
        sub_wostma_archiv_clamped = max(4.0, min(175.0, sub_wostma_archiv_raw))
        return round(sub_wostma_archiv_clamped, 4)

    def validate_archive_bundle_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ArchiveBundle workflow_state_machine invariants and file_kb bounds [4.0, 175.0]."""
        sub_wostma_archiv_issues: List[str] = []
        if not self.archive_bundle_id:
            sub_wostma_archiv_issues.append("SUB-wostma-05: missing archive_bundle_id")
        if self.file_kb_wostma < 4.0 or self.file_kb_wostma > 175.0:
            sub_wostma_archiv_issues.append(f"SUB-wostma-05: file_kb={self.file_kb_wostma} outside [4.0, 175.0]")
        if self.submissions_wostma_stage not in SUB_WORKFLOW_STATE_MACHINE_STATES:
            sub_wostma_archiv_issues.append(f"SUB-wostma-05: invalid stage {self.submissions_wostma_stage}")
        return len(sub_wostma_archiv_issues) == 0, sub_wostma_archiv_issues


class SubmissionsWorkflowStateMachineArchiveBundleProcessor:
    """Finite State Machine Engine processor for ArchiveBundle within Submissions (SUB)."""

    SUB_ARCHIVE_BUNDLE_LIMIT = 175
    SUB_ARCHIVE_BUNDLE_FACTOR = 1.17

    def __init__(self):
        self._sub_wostma_archiv_registry: Dict[str, SubmissionsWorkflowStateMachineArchiveBundleRecord] = {}
        self._sub_wostma_archiv_audit: List[str] = []

    def upsert_archive_bundle_wostma(self, rec_id: str, value: float, stage: str = "UPLOADED") -> SubmissionsWorkflowStateMachineArchiveBundleRecord:
        """Create or update ArchiveBundle record with file_kb in workflow_state_machine."""
        sub_wostma_archiv_rec = SubmissionsWorkflowStateMachineArchiveBundleRecord(
            archive_bundle_id=rec_id,
            submissions_wostma_stage=stage,
            file_kb_wostma=float(value),
        )
        self._sub_wostma_archiv_registry[rec_id] = sub_wostma_archiv_rec
        self._sub_wostma_archiv_audit.append(f"SUB:wostma:ArchiveBundle:{rec_id}={value:.2f}")
        return sub_wostma_archiv_rec

    def evaluate_archive_bundle_cohort(self, sub_wostma_archiv_samples: List[float]) -> Dict[str, Any]:
        """Compute ArchiveBundle cohort dispersion and z-score outlier count."""
        if not sub_wostma_archiv_samples:
            return {"entity": "ArchiveBundle", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        sub_wostma_archiv_scaled = [round((v * self.SUB_ARCHIVE_BUNDLE_FACTOR) + 1.7, 4) for v in sub_wostma_archiv_samples]
        sub_wostma_archiv_n = len(sub_wostma_archiv_scaled)
        sub_wostma_archiv_mean = sum(sub_wostma_archiv_scaled) / float(sub_wostma_archiv_n)
        sub_wostma_archiv_var = sum((x - sub_wostma_archiv_mean) ** 2 for x in sub_wostma_archiv_scaled) / float(sub_wostma_archiv_n)
        sub_wostma_archiv_std = math.sqrt(sub_wostma_archiv_var) or 1e-6
        sub_wostma_archiv_outliers = sum(1 for x in sub_wostma_archiv_scaled if abs(x - sub_wostma_archiv_mean) > 2.0 * sub_wostma_archiv_std)
        return {
            "entity": "ArchiveBundle",
            "metric": "file_kb",
            "count": sub_wostma_archiv_n,
            "mean": round(sub_wostma_archiv_mean, 4),
            "std_dev": round(sub_wostma_archiv_std, 4),
            "outliers": sub_wostma_archiv_outliers,
        }

    def filter_archive_bundle_above_wostma(self, min_file_kb: float = 18.0) -> List[SubmissionsWorkflowStateMachineArchiveBundleRecord]:
        """Return ArchiveBundle records in workflow_state_machine where file_kb_wostma >= threshold."""
        return [r for r in self._sub_wostma_archiv_registry.values() if r.file_kb_wostma >= min_file_kb]

    def export_archive_bundle_snapshot_wostma(self) -> str:
        """Serialize ArchiveBundle workflow_state_machine registry state as JSON snapshot."""
        sub_wostma_archiv_rows = [
            {
                "id": r.archive_bundle_id,
                "stage": r.submissions_wostma_stage,
                "file_kb": r.file_kb_wostma,
                "score": r.compute_archive_bundle_score_wostma(),
            }
            for r in self._sub_wostma_archiv_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "workflow_state_machine", "entity": "ArchiveBundle", "rows": sub_wostma_archiv_rows}, indent=2)

@dataclass
class SubmissionsWorkflowStateMachineRubricLinkRecord:
    """Finite State Machine Engine record for RubricLink in Submissions (SUB)."""
    rubric_link_id: str
    submissions_wostma_stage: str = "CHECKED"
    revision_num_wostma: float = 15.6
    sub_wostma_rubric_tags: List[str] = field(default_factory=lambda: ["SUB", "wostma", "rubric_link"])
    sub_wostma_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_wostma(self, weight: float = 1.34) -> float:
        """Evaluate wostma weighted revision_num score for RubricLink."""
        sub_wostma_rubric_raw = (self.revision_num_wostma * weight) + 0.6
        sub_wostma_rubric_clamped = max(15.0, min(54.0, sub_wostma_rubric_raw))
        return round(sub_wostma_rubric_clamped, 4)

    def validate_rubric_link_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink workflow_state_machine invariants and revision_num bounds [15.0, 54.0]."""
        sub_wostma_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            sub_wostma_rubric_issues.append("SUB-wostma-06: missing rubric_link_id")
        if self.revision_num_wostma < 15.0 or self.revision_num_wostma > 54.0:
            sub_wostma_rubric_issues.append(f"SUB-wostma-06: revision_num={self.revision_num_wostma} outside [15.0, 54.0]")
        if self.submissions_wostma_stage not in SUB_WORKFLOW_STATE_MACHINE_STATES:
            sub_wostma_rubric_issues.append(f"SUB-wostma-06: invalid stage {self.submissions_wostma_stage}")
        return len(sub_wostma_rubric_issues) == 0, sub_wostma_rubric_issues


class SubmissionsWorkflowStateMachineRubricLinkProcessor:
    """Finite State Machine Engine processor for RubricLink within Submissions (SUB)."""

    SUB_RUBRIC_LINK_LIMIT = 54
    SUB_RUBRIC_LINK_FACTOR = 1.34

    def __init__(self):
        self._sub_wostma_rubric_registry: Dict[str, SubmissionsWorkflowStateMachineRubricLinkRecord] = {}
        self._sub_wostma_rubric_audit: List[str] = []

    def upsert_rubric_link_wostma(self, rec_id: str, value: float, stage: str = "CHECKED") -> SubmissionsWorkflowStateMachineRubricLinkRecord:
        """Create or update RubricLink record with revision_num in workflow_state_machine."""
        sub_wostma_rubric_rec = SubmissionsWorkflowStateMachineRubricLinkRecord(
            rubric_link_id=rec_id,
            submissions_wostma_stage=stage,
            revision_num_wostma=float(value),
        )
        self._sub_wostma_rubric_registry[rec_id] = sub_wostma_rubric_rec
        self._sub_wostma_rubric_audit.append(f"SUB:wostma:RubricLink:{rec_id}={value:.2f}")
        return sub_wostma_rubric_rec

    def smooth_rubric_link_series(self, sub_wostma_rubric_series: List[float], alpha: float = 0.59) -> Dict[str, Any]:
        """Apply exponential smoothing over RubricLink revision_num time series."""
        if not sub_wostma_rubric_series:
            return {"entity": "RubricLink", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        sub_wostma_rubric_ema = sub_wostma_rubric_series[0] * self.SUB_RUBRIC_LINK_FACTOR
        sub_wostma_rubric_prev = sub_wostma_rubric_ema
        for sub_wostma_rubric_pt in sub_wostma_rubric_series[1:]:
            sub_wostma_rubric_prev = sub_wostma_rubric_ema
            sub_wostma_rubric_adj = (sub_wostma_rubric_pt * self.SUB_RUBRIC_LINK_FACTOR) + 0.6
            sub_wostma_rubric_ema = (alpha * sub_wostma_rubric_adj) + ((1.0 - alpha) * sub_wostma_rubric_ema)
        return {
            "entity": "RubricLink",
            "metric": "revision_num",
            "ema": round(sub_wostma_rubric_ema, 4),
            "slope": round(sub_wostma_rubric_ema - sub_wostma_rubric_prev, 4),
        }

    def filter_rubric_link_above_wostma(self, min_revision_num: float = 32.5) -> List[SubmissionsWorkflowStateMachineRubricLinkRecord]:
        """Return RubricLink records in workflow_state_machine where revision_num_wostma >= threshold."""
        return [r for r in self._sub_wostma_rubric_registry.values() if r.revision_num_wostma >= min_revision_num]

    def export_rubric_link_snapshot_wostma(self) -> str:
        """Serialize RubricLink workflow_state_machine registry state as JSON snapshot."""
        sub_wostma_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.submissions_wostma_stage,
                "revision_num": r.revision_num_wostma,
                "score": r.compute_rubric_link_score_wostma(),
            }
            for r in self._sub_wostma_rubric_registry.values()
        ]
        return json.dumps({"domain": "submissions", "module": "workflow_state_machine", "entity": "RubricLink", "rows": sub_wostma_rubric_rows}, indent=2)
