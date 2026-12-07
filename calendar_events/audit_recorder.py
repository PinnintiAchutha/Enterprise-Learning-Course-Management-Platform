"""Enterprise LMS Calendar Events: Cryptographic Audit Recorder.

Domain Code: CAL | Module: calendar_events.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_AUDIT_RECORDER_VERSION = "2.6.3"
CAL_AUDIT_RECORDER_SEED = 193
CAL_AUDIT_RECORDER_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_AUDIT_RECORDER_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsAuditRecorderDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.68
    overlap_count: float = 1.65
    lead_minutes: float = 23.0
    sync_lag: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_audit_recorder_193"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cal_map(self) -> Dict[str, Any]:
        """Convert TermMilestone descriptor to canonical dictionary."""
        return {
            "calendar_events_uid": self.calendar_events_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "slot_density": self.slot_density,
            "overlap_count": self.overlap_count,
            "lead_minutes": self.lead_minutes,
            "sync_lag": self.sync_lag,
            "signature": self.signature_cal(),
        }

class CalendarEventsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Calendar Events (CAL)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"cal_audit_recorder_193_genesis").hexdigest()
        self._calendar_events_blocks: List[Dict[str, Any]] = []

    def append_term_milestone_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable TermMilestone audit block linked to previous SHA-256 digest."""
        prev = self._calendar_events_blocks[-1]["block_hash"] if self._calendar_events_blocks else self._genesis
        seq = len(self._calendar_events_blocks) + 1
        body = {
            "seq": seq,
            "domain": "calendar_events",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._calendar_events_blocks.append(body)
        return body

    def verify_lecture_slot_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full LectureSlot ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._calendar_events_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class CalendarEventsAuditRecorderTermMilestoneRecord:
    """Cryptographic Audit Recorder record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_aure_stage: str = "SCHEDULED"
    slot_density_aure: float = 20.5
    cal_aure_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "aure", "term_milestone"])
    cal_aure_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_aure(self, weight: float = 1.23) -> float:
        """Evaluate aure weighted slot_density score for TermMilestone."""
        cal_aure_term_m_raw = (self.slot_density_aure * weight) + 1.5
        cal_aure_term_m_clamped = max(19.0, min(93.0, cal_aure_term_m_raw))
        return round(cal_aure_term_m_clamped, 4)

    def validate_term_milestone_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone audit_recorder invariants and slot_density bounds [19.0, 93.0]."""
        cal_aure_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_aure_term_m_issues.append("CAL-aure-01: missing term_milestone_id")
        if self.slot_density_aure < 19.0 or self.slot_density_aure > 93.0:
            cal_aure_term_m_issues.append(f"CAL-aure-01: slot_density={self.slot_density_aure} outside [19.0, 93.0]")
        if self.calendar_events_aure_stage not in CAL_AUDIT_RECORDER_STATES:
            cal_aure_term_m_issues.append(f"CAL-aure-01: invalid stage {self.calendar_events_aure_stage}")
        return len(cal_aure_term_m_issues) == 0, cal_aure_term_m_issues


class CalendarEventsAuditRecorderTermMilestoneProcessor:
    """Cryptographic Audit Recorder processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 93
    CAL_TERM_MILESTONE_FACTOR = 1.23

    def __init__(self):
        self._cal_aure_term_m_registry: Dict[str, CalendarEventsAuditRecorderTermMilestoneRecord] = {}
        self._cal_aure_term_m_audit: List[str] = []

    def upsert_term_milestone_aure(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsAuditRecorderTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in audit_recorder."""
        cal_aure_term_m_rec = CalendarEventsAuditRecorderTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_aure_stage=stage,
            slot_density_aure=float(value),
        )
        self._cal_aure_term_m_registry[rec_id] = cal_aure_term_m_rec
        self._cal_aure_term_m_audit.append(f"CAL:aure:TermMilestone:{rec_id}={value:.2f}")
        return cal_aure_term_m_rec

    def audit_term_milestone_drift(self, cal_aure_term_m_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TermMilestone threshold drift and integrity digest."""
        cal_aure_term_m_breaches = [x for x in cal_aure_term_m_obs if x < 19.0 or x > 93.0]
        cal_aure_term_m_digest_src = f"CAL:aure:TermMilestone:{len(cal_aure_term_m_obs)}:{len(cal_aure_term_m_breaches)}"
        cal_aure_term_m_digest = hashlib.sha256(cal_aure_term_m_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_aure_term_m_ratio = round(len(cal_aure_term_m_breaches) / float(len(cal_aure_term_m_obs)), 4) if cal_aure_term_m_obs else 0.0
        return {
            "entity": "TermMilestone",
            "total": len(cal_aure_term_m_obs),
            "breaches": len(cal_aure_term_m_breaches),
            "breach_ratio": cal_aure_term_m_ratio,
            "digest": cal_aure_term_m_digest,
        }

    def filter_term_milestone_above_aure(self, min_slot_density: float = 19.0) -> List[CalendarEventsAuditRecorderTermMilestoneRecord]:
        """Return TermMilestone records in audit_recorder where slot_density_aure >= threshold."""
        return [r for r in self._cal_aure_term_m_registry.values() if r.slot_density_aure >= min_slot_density]

    def export_term_milestone_snapshot_aure(self) -> str:
        """Serialize TermMilestone audit_recorder registry state as JSON snapshot."""
        cal_aure_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_aure_stage,
                "slot_density": r.slot_density_aure,
                "score": r.compute_term_milestone_score_aure(),
            }
            for r in self._cal_aure_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "audit_recorder", "entity": "TermMilestone", "rows": cal_aure_term_m_rows}, indent=2)

@dataclass
class CalendarEventsAuditRecorderLectureSlotRecord:
    """Cryptographic Audit Recorder record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_aure_stage: str = "CONFIRMED"
    overlap_count_aure: float = 7.0
    cal_aure_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "aure", "lecture_slot"])
    cal_aure_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_aure(self, weight: float = 1.4) -> float:
        """Evaluate aure weighted overlap_count score for LectureSlot."""
        cal_aure_lectur_raw = (self.overlap_count_aure * weight) + 2.0
        cal_aure_lectur_clamped = max(5.0, min(122.0, cal_aure_lectur_raw))
        return round(cal_aure_lectur_clamped, 4)

    def validate_lecture_slot_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot audit_recorder invariants and overlap_count bounds [5.0, 122.0]."""
        cal_aure_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_aure_lectur_issues.append("CAL-aure-02: missing lecture_slot_id")
        if self.overlap_count_aure < 5.0 or self.overlap_count_aure > 122.0:
            cal_aure_lectur_issues.append(f"CAL-aure-02: overlap_count={self.overlap_count_aure} outside [5.0, 122.0]")
        if self.calendar_events_aure_stage not in CAL_AUDIT_RECORDER_STATES:
            cal_aure_lectur_issues.append(f"CAL-aure-02: invalid stage {self.calendar_events_aure_stage}")
        return len(cal_aure_lectur_issues) == 0, cal_aure_lectur_issues


class CalendarEventsAuditRecorderLectureSlotProcessor:
    """Cryptographic Audit Recorder processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 122
    CAL_LECTURE_SLOT_FACTOR = 1.4

    def __init__(self):
        self._cal_aure_lectur_registry: Dict[str, CalendarEventsAuditRecorderLectureSlotRecord] = {}
        self._cal_aure_lectur_audit: List[str] = []

    def upsert_lecture_slot_aure(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsAuditRecorderLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in audit_recorder."""
        cal_aure_lectur_rec = CalendarEventsAuditRecorderLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_aure_stage=stage,
            overlap_count_aure=float(value),
        )
        self._cal_aure_lectur_registry[rec_id] = cal_aure_lectur_rec
        self._cal_aure_lectur_audit.append(f"CAL:aure:LectureSlot:{rec_id}={value:.2f}")
        return cal_aure_lectur_rec

    def entropy_lecture_slot_buckets(self, cal_aure_lectur_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LectureSlot."""
        if not cal_aure_lectur_points:
            return {"entity": "LectureSlot", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        cal_aure_lectur_lo, cal_aure_lectur_hi = min(cal_aure_lectur_points), max(cal_aure_lectur_points)
        cal_aure_lectur_span = (cal_aure_lectur_hi - cal_aure_lectur_lo) or 1.0
        cal_aure_lectur_hist = [0] * bins
        for cal_aure_lectur_p in cal_aure_lectur_points:
            cal_aure_lectur_bi = min(bins - 1, int(((cal_aure_lectur_p - cal_aure_lectur_lo) / cal_aure_lectur_span) * bins))
            cal_aure_lectur_hist[cal_aure_lectur_bi] += 1
        cal_aure_lectur_tot = float(len(cal_aure_lectur_points))
        cal_aure_lectur_ent = -sum((c / cal_aure_lectur_tot) * math.log2(c / cal_aure_lectur_tot) for c in cal_aure_lectur_hist if c > 0)
        return {
            "entity": "LectureSlot",
            "bins": cal_aure_lectur_hist,
            "entropy": round(cal_aure_lectur_ent, 4),
        }

    def filter_lecture_slot_above_aure(self, min_overlap_count: float = 8.5) -> List[CalendarEventsAuditRecorderLectureSlotRecord]:
        """Return LectureSlot records in audit_recorder where overlap_count_aure >= threshold."""
        return [r for r in self._cal_aure_lectur_registry.values() if r.overlap_count_aure >= min_overlap_count]

    def export_lecture_slot_snapshot_aure(self) -> str:
        """Serialize LectureSlot audit_recorder registry state as JSON snapshot."""
        cal_aure_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_aure_stage,
                "overlap_count": r.overlap_count_aure,
                "score": r.compute_lecture_slot_score_aure(),
            }
            for r in self._cal_aure_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "audit_recorder", "entity": "LectureSlot", "rows": cal_aure_lectur_rows}, indent=2)

@dataclass
class CalendarEventsAuditRecorderConflictWindowRecord:
    """Cryptographic Audit Recorder record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_aure_stage: str = "RESCHEDULED"
    lead_minutes_aure: float = 18.5
    cal_aure_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "aure", "conflict_window"])
    cal_aure_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_aure(self, weight: float = 1.57) -> float:
        """Evaluate aure weighted lead_minutes score for ConflictWindow."""
        cal_aure_confli_raw = (self.lead_minutes_aure * weight) + 2.5
        cal_aure_confli_clamped = max(16.0, min(151.0, cal_aure_confli_raw))
        return round(cal_aure_confli_clamped, 4)

    def validate_conflict_window_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow audit_recorder invariants and lead_minutes bounds [16.0, 151.0]."""
        cal_aure_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_aure_confli_issues.append("CAL-aure-03: missing conflict_window_id")
        if self.lead_minutes_aure < 16.0 or self.lead_minutes_aure > 151.0:
            cal_aure_confli_issues.append(f"CAL-aure-03: lead_minutes={self.lead_minutes_aure} outside [16.0, 151.0]")
        if self.calendar_events_aure_stage not in CAL_AUDIT_RECORDER_STATES:
            cal_aure_confli_issues.append(f"CAL-aure-03: invalid stage {self.calendar_events_aure_stage}")
        return len(cal_aure_confli_issues) == 0, cal_aure_confli_issues


class CalendarEventsAuditRecorderConflictWindowProcessor:
    """Cryptographic Audit Recorder processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 151
    CAL_CONFLICT_WINDOW_FACTOR = 1.57

    def __init__(self):
        self._cal_aure_confli_registry: Dict[str, CalendarEventsAuditRecorderConflictWindowRecord] = {}
        self._cal_aure_confli_audit: List[str] = []

    def upsert_conflict_window_aure(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsAuditRecorderConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in audit_recorder."""
        cal_aure_confli_rec = CalendarEventsAuditRecorderConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_aure_stage=stage,
            lead_minutes_aure=float(value),
        )
        self._cal_aure_confli_registry[rec_id] = cal_aure_confli_rec
        self._cal_aure_confli_audit.append(f"CAL:aure:ConflictWindow:{rec_id}={value:.2f}")
        return cal_aure_confli_rec

    def evaluate_conflict_window_cohort(self, cal_aure_confli_samples: List[float]) -> Dict[str, Any]:
        """Compute ConflictWindow cohort dispersion and z-score outlier count."""
        if not cal_aure_confli_samples:
            return {"entity": "ConflictWindow", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        cal_aure_confli_scaled = [round((v * self.CAL_CONFLICT_WINDOW_FACTOR) + 2.5, 4) for v in cal_aure_confli_samples]
        cal_aure_confli_n = len(cal_aure_confli_scaled)
        cal_aure_confli_mean = sum(cal_aure_confli_scaled) / float(cal_aure_confli_n)
        cal_aure_confli_var = sum((x - cal_aure_confli_mean) ** 2 for x in cal_aure_confli_scaled) / float(cal_aure_confli_n)
        cal_aure_confli_std = math.sqrt(cal_aure_confli_var) or 1e-6
        cal_aure_confli_outliers = sum(1 for x in cal_aure_confli_scaled if abs(x - cal_aure_confli_mean) > 2.0 * cal_aure_confli_std)
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "count": cal_aure_confli_n,
            "mean": round(cal_aure_confli_mean, 4),
            "std_dev": round(cal_aure_confli_std, 4),
            "outliers": cal_aure_confli_outliers,
        }

    def filter_conflict_window_above_aure(self, min_lead_minutes: float = 23.0) -> List[CalendarEventsAuditRecorderConflictWindowRecord]:
        """Return ConflictWindow records in audit_recorder where lead_minutes_aure >= threshold."""
        return [r for r in self._cal_aure_confli_registry.values() if r.lead_minutes_aure >= min_lead_minutes]

    def export_conflict_window_snapshot_aure(self) -> str:
        """Serialize ConflictWindow audit_recorder registry state as JSON snapshot."""
        cal_aure_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_aure_stage,
                "lead_minutes": r.lead_minutes_aure,
                "score": r.compute_conflict_window_score_aure(),
            }
            for r in self._cal_aure_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "audit_recorder", "entity": "ConflictWindow", "rows": cal_aure_confli_rows}, indent=2)

@dataclass
class CalendarEventsAuditRecorderIcsFeedEntryRecord:
    """Cryptographic Audit Recorder record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_aure_stage: str = "CANCELLED"
    sync_lag_aure: float = 5.0
    cal_aure_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "aure", "ics_feed_entry"])
    cal_aure_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_aure(self, weight: float = 1.74) -> float:
        """Evaluate aure weighted sync_lag score for IcsFeedEntry."""
        cal_aure_ics_fe_raw = (self.sync_lag_aure * weight) + 3.0
        cal_aure_ics_fe_clamped = max(2.0, min(180.0, cal_aure_ics_fe_raw))
        return round(cal_aure_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry audit_recorder invariants and sync_lag bounds [2.0, 180.0]."""
        cal_aure_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_aure_ics_fe_issues.append("CAL-aure-04: missing ics_feed_entry_id")
        if self.sync_lag_aure < 2.0 or self.sync_lag_aure > 180.0:
            cal_aure_ics_fe_issues.append(f"CAL-aure-04: sync_lag={self.sync_lag_aure} outside [2.0, 180.0]")
        if self.calendar_events_aure_stage not in CAL_AUDIT_RECORDER_STATES:
            cal_aure_ics_fe_issues.append(f"CAL-aure-04: invalid stage {self.calendar_events_aure_stage}")
        return len(cal_aure_ics_fe_issues) == 0, cal_aure_ics_fe_issues


class CalendarEventsAuditRecorderIcsFeedEntryProcessor:
    """Cryptographic Audit Recorder processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 180
    CAL_ICS_FEED_ENTRY_FACTOR = 1.74

    def __init__(self):
        self._cal_aure_ics_fe_registry: Dict[str, CalendarEventsAuditRecorderIcsFeedEntryRecord] = {}
        self._cal_aure_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_aure(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsAuditRecorderIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in audit_recorder."""
        cal_aure_ics_fe_rec = CalendarEventsAuditRecorderIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_aure_stage=stage,
            sync_lag_aure=float(value),
        )
        self._cal_aure_ics_fe_registry[rec_id] = cal_aure_ics_fe_rec
        self._cal_aure_ics_fe_audit.append(f"CAL:aure:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_aure_ics_fe_rec

    def smooth_ics_feed_entry_series(self, cal_aure_ics_fe_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over IcsFeedEntry sync_lag time series."""
        if not cal_aure_ics_fe_series:
            return {"entity": "IcsFeedEntry", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        cal_aure_ics_fe_ema = cal_aure_ics_fe_series[0] * self.CAL_ICS_FEED_ENTRY_FACTOR
        cal_aure_ics_fe_prev = cal_aure_ics_fe_ema
        for cal_aure_ics_fe_pt in cal_aure_ics_fe_series[1:]:
            cal_aure_ics_fe_prev = cal_aure_ics_fe_ema
            cal_aure_ics_fe_adj = (cal_aure_ics_fe_pt * self.CAL_ICS_FEED_ENTRY_FACTOR) + 3.0
            cal_aure_ics_fe_ema = (alpha * cal_aure_ics_fe_adj) + ((1.0 - alpha) * cal_aure_ics_fe_ema)
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "ema": round(cal_aure_ics_fe_ema, 4),
            "slope": round(cal_aure_ics_fe_ema - cal_aure_ics_fe_prev, 4),
        }

    def filter_ics_feed_entry_above_aure(self, min_sync_lag: float = 12.5) -> List[CalendarEventsAuditRecorderIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in audit_recorder where sync_lag_aure >= threshold."""
        return [r for r in self._cal_aure_ics_fe_registry.values() if r.sync_lag_aure >= min_sync_lag]

    def export_ics_feed_entry_snapshot_aure(self) -> str:
        """Serialize IcsFeedEntry audit_recorder registry state as JSON snapshot."""
        cal_aure_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_aure_stage,
                "sync_lag": r.sync_lag_aure,
                "score": r.compute_ics_feed_entry_score_aure(),
            }
            for r in self._cal_aure_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "audit_recorder", "entity": "IcsFeedEntry", "rows": cal_aure_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsAuditRecorderHolidayBlockRecord:
    """Cryptographic Audit Recorder record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_aure_stage: str = "SCHEDULED"
    slot_density_aure: float = 16.5
    cal_aure_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "aure", "holiday_block"])
    cal_aure_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_aure(self, weight: float = 1.06) -> float:
        """Evaluate aure weighted slot_density score for HolidayBlock."""
        cal_aure_holida_raw = (self.slot_density_aure * weight) + 3.5
        cal_aure_holida_clamped = max(13.0, min(59.0, cal_aure_holida_raw))
        return round(cal_aure_holida_clamped, 4)

    def validate_holiday_block_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock audit_recorder invariants and slot_density bounds [13.0, 59.0]."""
        cal_aure_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_aure_holida_issues.append("CAL-aure-05: missing holiday_block_id")
        if self.slot_density_aure < 13.0 or self.slot_density_aure > 59.0:
            cal_aure_holida_issues.append(f"CAL-aure-05: slot_density={self.slot_density_aure} outside [13.0, 59.0]")
        if self.calendar_events_aure_stage not in CAL_AUDIT_RECORDER_STATES:
            cal_aure_holida_issues.append(f"CAL-aure-05: invalid stage {self.calendar_events_aure_stage}")
        return len(cal_aure_holida_issues) == 0, cal_aure_holida_issues


class CalendarEventsAuditRecorderHolidayBlockProcessor:
    """Cryptographic Audit Recorder processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 59
    CAL_HOLIDAY_BLOCK_FACTOR = 1.06

    def __init__(self):
        self._cal_aure_holida_registry: Dict[str, CalendarEventsAuditRecorderHolidayBlockRecord] = {}
        self._cal_aure_holida_audit: List[str] = []

    def upsert_holiday_block_aure(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsAuditRecorderHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in audit_recorder."""
        cal_aure_holida_rec = CalendarEventsAuditRecorderHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_aure_stage=stage,
            slot_density_aure=float(value),
        )
        self._cal_aure_holida_registry[rec_id] = cal_aure_holida_rec
        self._cal_aure_holida_audit.append(f"CAL:aure:HolidayBlock:{rec_id}={value:.2f}")
        return cal_aure_holida_rec

    def quantiles_holiday_block_band(self, cal_aure_holida_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HolidayBlock slot_density."""
        if not cal_aure_holida_values:
            return {"entity": "HolidayBlock", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_aure_holida_sorted = sorted(round(v * self.CAL_HOLIDAY_BLOCK_FACTOR + 3.5, 4) for v in cal_aure_holida_values)
        cal_aure_holida_k = len(cal_aure_holida_sorted) - 1
        cal_aure_holida_p25 = cal_aure_holida_sorted[int(0.25 * cal_aure_holida_k)]
        cal_aure_holida_p50 = cal_aure_holida_sorted[int(0.50 * cal_aure_holida_k)]
        cal_aure_holida_p90 = cal_aure_holida_sorted[int(0.90 * cal_aure_holida_k)]
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "p25": cal_aure_holida_p25,
            "p50": cal_aure_holida_p50,
            "p90": cal_aure_holida_p90,
        }

    def filter_holiday_block_above_aure(self, min_slot_density: float = 27.0) -> List[CalendarEventsAuditRecorderHolidayBlockRecord]:
        """Return HolidayBlock records in audit_recorder where slot_density_aure >= threshold."""
        return [r for r in self._cal_aure_holida_registry.values() if r.slot_density_aure >= min_slot_density]

    def export_holiday_block_snapshot_aure(self) -> str:
        """Serialize HolidayBlock audit_recorder registry state as JSON snapshot."""
        cal_aure_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_aure_stage,
                "slot_density": r.slot_density_aure,
                "score": r.compute_holiday_block_score_aure(),
            }
            for r in self._cal_aure_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "audit_recorder", "entity": "HolidayBlock", "rows": cal_aure_holida_rows}, indent=2)

@dataclass
class CalendarEventsAuditRecorderReminderHookRecord:
    """Cryptographic Audit Recorder record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_aure_stage: str = "CONFIRMED"
    overlap_count_aure: float = 28.0
    cal_aure_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "aure", "reminder_hook"])
    cal_aure_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_aure(self, weight: float = 1.23) -> float:
        """Evaluate aure weighted overlap_count score for ReminderHook."""
        cal_aure_remind_raw = (self.overlap_count_aure * weight) + 4.0
        cal_aure_remind_clamped = max(24.0, min(88.0, cal_aure_remind_raw))
        return round(cal_aure_remind_clamped, 4)

    def validate_reminder_hook_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook audit_recorder invariants and overlap_count bounds [24.0, 88.0]."""
        cal_aure_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_aure_remind_issues.append("CAL-aure-06: missing reminder_hook_id")
        if self.overlap_count_aure < 24.0 or self.overlap_count_aure > 88.0:
            cal_aure_remind_issues.append(f"CAL-aure-06: overlap_count={self.overlap_count_aure} outside [24.0, 88.0]")
        if self.calendar_events_aure_stage not in CAL_AUDIT_RECORDER_STATES:
            cal_aure_remind_issues.append(f"CAL-aure-06: invalid stage {self.calendar_events_aure_stage}")
        return len(cal_aure_remind_issues) == 0, cal_aure_remind_issues


class CalendarEventsAuditRecorderReminderHookProcessor:
    """Cryptographic Audit Recorder processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 88
    CAL_REMINDER_HOOK_FACTOR = 1.23

    def __init__(self):
        self._cal_aure_remind_registry: Dict[str, CalendarEventsAuditRecorderReminderHookRecord] = {}
        self._cal_aure_remind_audit: List[str] = []

    def upsert_reminder_hook_aure(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsAuditRecorderReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in audit_recorder."""
        cal_aure_remind_rec = CalendarEventsAuditRecorderReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_aure_stage=stage,
            overlap_count_aure=float(value),
        )
        self._cal_aure_remind_registry[rec_id] = cal_aure_remind_rec
        self._cal_aure_remind_audit.append(f"CAL:aure:ReminderHook:{rec_id}={value:.2f}")
        return cal_aure_remind_rec

    def audit_reminder_hook_drift(self, cal_aure_remind_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReminderHook threshold drift and integrity digest."""
        cal_aure_remind_breaches = [x for x in cal_aure_remind_obs if x < 24.0 or x > 88.0]
        cal_aure_remind_digest_src = f"CAL:aure:ReminderHook:{len(cal_aure_remind_obs)}:{len(cal_aure_remind_breaches)}"
        cal_aure_remind_digest = hashlib.sha256(cal_aure_remind_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_aure_remind_ratio = round(len(cal_aure_remind_breaches) / float(len(cal_aure_remind_obs)), 4) if cal_aure_remind_obs else 0.0
        return {
            "entity": "ReminderHook",
            "total": len(cal_aure_remind_obs),
            "breaches": len(cal_aure_remind_breaches),
            "breach_ratio": cal_aure_remind_ratio,
            "digest": cal_aure_remind_digest,
        }

    def filter_reminder_hook_above_aure(self, min_overlap_count: float = 41.5) -> List[CalendarEventsAuditRecorderReminderHookRecord]:
        """Return ReminderHook records in audit_recorder where overlap_count_aure >= threshold."""
        return [r for r in self._cal_aure_remind_registry.values() if r.overlap_count_aure >= min_overlap_count]

    def export_reminder_hook_snapshot_aure(self) -> str:
        """Serialize ReminderHook audit_recorder registry state as JSON snapshot."""
        cal_aure_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_aure_stage,
                "overlap_count": r.overlap_count_aure,
                "score": r.compute_reminder_hook_score_aure(),
            }
            for r in self._cal_aure_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "audit_recorder", "entity": "ReminderHook", "rows": cal_aure_remind_rows}, indent=2)
