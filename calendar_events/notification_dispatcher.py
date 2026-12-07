"""Enterprise LMS Calendar Events: Alert & Notification Dispatcher.

Domain Code: CAL | Module: calendar_events.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
CAL_NOTIFICATION_DISPATCHER_SEED = 256
CAL_NOTIFICATION_DISPATCHER_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_NOTIFICATION_DISPATCHER_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsNotificationDispatcherDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.31
    overlap_count: float = 1.8
    lead_minutes: float = 86.0
    sync_lag: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_notification_dispatcher_256"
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

class CalendarEventsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 356):
        self.capacity = capacity
        self._calendar_events_notification_dispatcher_items: Dict[str, CalendarEventsNotificationDispatcherDescriptor] = {}
        self._calendar_events_notification_dispatcher_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsNotificationDispatcherDescriptor) -> CalendarEventsNotificationDispatcherDescriptor:
        """Register TermMilestone descriptor inside Calendar Events notification_dispatcher."""
        uid = item.calendar_events_uid
        self._calendar_events_notification_dispatcher_items[uid] = item
        self._calendar_events_notification_dispatcher_events.append(f"CAL:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_notification_dispatcher_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "notification_dispatcher", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsNotificationDispatcherTermMilestoneRecord:
    """Alert & Notification Dispatcher record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_nodi_stage: str = "SCHEDULED"
    slot_density_nodi: float = 8.6
    cal_nodi_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "nodi", "term_milestone"])
    cal_nodi_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_nodi(self, weight: float = 1.01) -> float:
        """Evaluate nodi weighted slot_density score for TermMilestone."""
        cal_nodi_term_m_raw = (self.slot_density_nodi * weight) + 1.6
        cal_nodi_term_m_clamped = max(7.0, min(156.0, cal_nodi_term_m_raw))
        return round(cal_nodi_term_m_clamped, 4)

    def validate_term_milestone_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone notification_dispatcher invariants and slot_density bounds [7.0, 156.0]."""
        cal_nodi_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_nodi_term_m_issues.append("CAL-nodi-01: missing term_milestone_id")
        if self.slot_density_nodi < 7.0 or self.slot_density_nodi > 156.0:
            cal_nodi_term_m_issues.append(f"CAL-nodi-01: slot_density={self.slot_density_nodi} outside [7.0, 156.0]")
        if self.calendar_events_nodi_stage not in CAL_NOTIFICATION_DISPATCHER_STATES:
            cal_nodi_term_m_issues.append(f"CAL-nodi-01: invalid stage {self.calendar_events_nodi_stage}")
        return len(cal_nodi_term_m_issues) == 0, cal_nodi_term_m_issues


class CalendarEventsNotificationDispatcherTermMilestoneProcessor:
    """Alert & Notification Dispatcher processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 156
    CAL_TERM_MILESTONE_FACTOR = 1.01

    def __init__(self):
        self._cal_nodi_term_m_registry: Dict[str, CalendarEventsNotificationDispatcherTermMilestoneRecord] = {}
        self._cal_nodi_term_m_audit: List[str] = []

    def upsert_term_milestone_nodi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsNotificationDispatcherTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in notification_dispatcher."""
        cal_nodi_term_m_rec = CalendarEventsNotificationDispatcherTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_nodi_stage=stage,
            slot_density_nodi=float(value),
        )
        self._cal_nodi_term_m_registry[rec_id] = cal_nodi_term_m_rec
        self._cal_nodi_term_m_audit.append(f"CAL:nodi:TermMilestone:{rec_id}={value:.2f}")
        return cal_nodi_term_m_rec

    def quantiles_term_milestone_band(self, cal_nodi_term_m_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TermMilestone slot_density."""
        if not cal_nodi_term_m_values:
            return {"entity": "TermMilestone", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_nodi_term_m_sorted = sorted(round(v * self.CAL_TERM_MILESTONE_FACTOR + 1.6, 4) for v in cal_nodi_term_m_values)
        cal_nodi_term_m_k = len(cal_nodi_term_m_sorted) - 1
        cal_nodi_term_m_p25 = cal_nodi_term_m_sorted[int(0.25 * cal_nodi_term_m_k)]
        cal_nodi_term_m_p50 = cal_nodi_term_m_sorted[int(0.50 * cal_nodi_term_m_k)]
        cal_nodi_term_m_p90 = cal_nodi_term_m_sorted[int(0.90 * cal_nodi_term_m_k)]
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "p25": cal_nodi_term_m_p25,
            "p50": cal_nodi_term_m_p50,
            "p90": cal_nodi_term_m_p90,
        }

    def filter_term_milestone_above_nodi(self, min_slot_density: float = 7.0) -> List[CalendarEventsNotificationDispatcherTermMilestoneRecord]:
        """Return TermMilestone records in notification_dispatcher where slot_density_nodi >= threshold."""
        return [r for r in self._cal_nodi_term_m_registry.values() if r.slot_density_nodi >= min_slot_density]

    def export_term_milestone_snapshot_nodi(self) -> str:
        """Serialize TermMilestone notification_dispatcher registry state as JSON snapshot."""
        cal_nodi_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_nodi_stage,
                "slot_density": r.slot_density_nodi,
                "score": r.compute_term_milestone_score_nodi(),
            }
            for r in self._cal_nodi_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "notification_dispatcher", "entity": "TermMilestone", "rows": cal_nodi_term_m_rows}, indent=2)

@dataclass
class CalendarEventsNotificationDispatcherLectureSlotRecord:
    """Alert & Notification Dispatcher record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_nodi_stage: str = "CONFIRMED"
    overlap_count_nodi: float = 21.7
    cal_nodi_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "nodi", "lecture_slot"])
    cal_nodi_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_nodi(self, weight: float = 1.18) -> float:
        """Evaluate nodi weighted overlap_count score for LectureSlot."""
        cal_nodi_lectur_raw = (self.overlap_count_nodi * weight) + 3.7
        cal_nodi_lectur_clamped = max(18.0, min(185.0, cal_nodi_lectur_raw))
        return round(cal_nodi_lectur_clamped, 4)

    def validate_lecture_slot_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot notification_dispatcher invariants and overlap_count bounds [18.0, 185.0]."""
        cal_nodi_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_nodi_lectur_issues.append("CAL-nodi-02: missing lecture_slot_id")
        if self.overlap_count_nodi < 18.0 or self.overlap_count_nodi > 185.0:
            cal_nodi_lectur_issues.append(f"CAL-nodi-02: overlap_count={self.overlap_count_nodi} outside [18.0, 185.0]")
        if self.calendar_events_nodi_stage not in CAL_NOTIFICATION_DISPATCHER_STATES:
            cal_nodi_lectur_issues.append(f"CAL-nodi-02: invalid stage {self.calendar_events_nodi_stage}")
        return len(cal_nodi_lectur_issues) == 0, cal_nodi_lectur_issues


class CalendarEventsNotificationDispatcherLectureSlotProcessor:
    """Alert & Notification Dispatcher processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 185
    CAL_LECTURE_SLOT_FACTOR = 1.18

    def __init__(self):
        self._cal_nodi_lectur_registry: Dict[str, CalendarEventsNotificationDispatcherLectureSlotRecord] = {}
        self._cal_nodi_lectur_audit: List[str] = []

    def upsert_lecture_slot_nodi(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsNotificationDispatcherLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in notification_dispatcher."""
        cal_nodi_lectur_rec = CalendarEventsNotificationDispatcherLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_nodi_stage=stage,
            overlap_count_nodi=float(value),
        )
        self._cal_nodi_lectur_registry[rec_id] = cal_nodi_lectur_rec
        self._cal_nodi_lectur_audit.append(f"CAL:nodi:LectureSlot:{rec_id}={value:.2f}")
        return cal_nodi_lectur_rec

    def audit_lecture_slot_drift(self, cal_nodi_lectur_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LectureSlot threshold drift and integrity digest."""
        cal_nodi_lectur_breaches = [x for x in cal_nodi_lectur_obs if x < 18.0 or x > 185.0]
        cal_nodi_lectur_digest_src = f"CAL:nodi:LectureSlot:{len(cal_nodi_lectur_obs)}:{len(cal_nodi_lectur_breaches)}"
        cal_nodi_lectur_digest = hashlib.sha256(cal_nodi_lectur_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_nodi_lectur_ratio = round(len(cal_nodi_lectur_breaches) / float(len(cal_nodi_lectur_obs)), 4) if cal_nodi_lectur_obs else 0.0
        return {
            "entity": "LectureSlot",
            "total": len(cal_nodi_lectur_obs),
            "breaches": len(cal_nodi_lectur_breaches),
            "breach_ratio": cal_nodi_lectur_ratio,
            "digest": cal_nodi_lectur_digest,
        }

    def filter_lecture_slot_above_nodi(self, min_overlap_count: float = 21.5) -> List[CalendarEventsNotificationDispatcherLectureSlotRecord]:
        """Return LectureSlot records in notification_dispatcher where overlap_count_nodi >= threshold."""
        return [r for r in self._cal_nodi_lectur_registry.values() if r.overlap_count_nodi >= min_overlap_count]

    def export_lecture_slot_snapshot_nodi(self) -> str:
        """Serialize LectureSlot notification_dispatcher registry state as JSON snapshot."""
        cal_nodi_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_nodi_stage,
                "overlap_count": r.overlap_count_nodi,
                "score": r.compute_lecture_slot_score_nodi(),
            }
            for r in self._cal_nodi_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "notification_dispatcher", "entity": "LectureSlot", "rows": cal_nodi_lectur_rows}, indent=2)

@dataclass
class CalendarEventsNotificationDispatcherConflictWindowRecord:
    """Alert & Notification Dispatcher record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_nodi_stage: str = "RESCHEDULED"
    lead_minutes_nodi: float = 5.1
    cal_nodi_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "nodi", "conflict_window"])
    cal_nodi_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_nodi(self, weight: float = 1.35) -> float:
        """Evaluate nodi weighted lead_minutes score for ConflictWindow."""
        cal_nodi_confli_raw = (self.lead_minutes_nodi * weight) + 1.1
        cal_nodi_confli_clamped = max(4.0, min(64.0, cal_nodi_confli_raw))
        return round(cal_nodi_confli_clamped, 4)

    def validate_conflict_window_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow notification_dispatcher invariants and lead_minutes bounds [4.0, 64.0]."""
        cal_nodi_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_nodi_confli_issues.append("CAL-nodi-03: missing conflict_window_id")
        if self.lead_minutes_nodi < 4.0 or self.lead_minutes_nodi > 64.0:
            cal_nodi_confli_issues.append(f"CAL-nodi-03: lead_minutes={self.lead_minutes_nodi} outside [4.0, 64.0]")
        if self.calendar_events_nodi_stage not in CAL_NOTIFICATION_DISPATCHER_STATES:
            cal_nodi_confli_issues.append(f"CAL-nodi-03: invalid stage {self.calendar_events_nodi_stage}")
        return len(cal_nodi_confli_issues) == 0, cal_nodi_confli_issues


class CalendarEventsNotificationDispatcherConflictWindowProcessor:
    """Alert & Notification Dispatcher processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 64
    CAL_CONFLICT_WINDOW_FACTOR = 1.35

    def __init__(self):
        self._cal_nodi_confli_registry: Dict[str, CalendarEventsNotificationDispatcherConflictWindowRecord] = {}
        self._cal_nodi_confli_audit: List[str] = []

    def upsert_conflict_window_nodi(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsNotificationDispatcherConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in notification_dispatcher."""
        cal_nodi_confli_rec = CalendarEventsNotificationDispatcherConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_nodi_stage=stage,
            lead_minutes_nodi=float(value),
        )
        self._cal_nodi_confli_registry[rec_id] = cal_nodi_confli_rec
        self._cal_nodi_confli_audit.append(f"CAL:nodi:ConflictWindow:{rec_id}={value:.2f}")
        return cal_nodi_confli_rec

    def entropy_conflict_window_buckets(self, cal_nodi_confli_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ConflictWindow."""
        if not cal_nodi_confli_points:
            return {"entity": "ConflictWindow", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        cal_nodi_confli_lo, cal_nodi_confli_hi = min(cal_nodi_confli_points), max(cal_nodi_confli_points)
        cal_nodi_confli_span = (cal_nodi_confli_hi - cal_nodi_confli_lo) or 1.0
        cal_nodi_confli_hist = [0] * bins
        for cal_nodi_confli_p in cal_nodi_confli_points:
            cal_nodi_confli_bi = min(bins - 1, int(((cal_nodi_confli_p - cal_nodi_confli_lo) / cal_nodi_confli_span) * bins))
            cal_nodi_confli_hist[cal_nodi_confli_bi] += 1
        cal_nodi_confli_tot = float(len(cal_nodi_confli_points))
        cal_nodi_confli_ent = -sum((c / cal_nodi_confli_tot) * math.log2(c / cal_nodi_confli_tot) for c in cal_nodi_confli_hist if c > 0)
        return {
            "entity": "ConflictWindow",
            "bins": cal_nodi_confli_hist,
            "entropy": round(cal_nodi_confli_ent, 4),
        }

    def filter_conflict_window_above_nodi(self, min_lead_minutes: float = 11.0) -> List[CalendarEventsNotificationDispatcherConflictWindowRecord]:
        """Return ConflictWindow records in notification_dispatcher where lead_minutes_nodi >= threshold."""
        return [r for r in self._cal_nodi_confli_registry.values() if r.lead_minutes_nodi >= min_lead_minutes]

    def export_conflict_window_snapshot_nodi(self) -> str:
        """Serialize ConflictWindow notification_dispatcher registry state as JSON snapshot."""
        cal_nodi_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_nodi_stage,
                "lead_minutes": r.lead_minutes_nodi,
                "score": r.compute_conflict_window_score_nodi(),
            }
            for r in self._cal_nodi_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "notification_dispatcher", "entity": "ConflictWindow", "rows": cal_nodi_confli_rows}, indent=2)

@dataclass
class CalendarEventsNotificationDispatcherIcsFeedEntryRecord:
    """Alert & Notification Dispatcher record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_nodi_stage: str = "CANCELLED"
    sync_lag_nodi: float = 18.2
    cal_nodi_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "nodi", "ics_feed_entry"])
    cal_nodi_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_nodi(self, weight: float = 1.52) -> float:
        """Evaluate nodi weighted sync_lag score for IcsFeedEntry."""
        cal_nodi_ics_fe_raw = (self.sync_lag_nodi * weight) + 3.2
        cal_nodi_ics_fe_clamped = max(15.0, min(93.0, cal_nodi_ics_fe_raw))
        return round(cal_nodi_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry notification_dispatcher invariants and sync_lag bounds [15.0, 93.0]."""
        cal_nodi_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_nodi_ics_fe_issues.append("CAL-nodi-04: missing ics_feed_entry_id")
        if self.sync_lag_nodi < 15.0 or self.sync_lag_nodi > 93.0:
            cal_nodi_ics_fe_issues.append(f"CAL-nodi-04: sync_lag={self.sync_lag_nodi} outside [15.0, 93.0]")
        if self.calendar_events_nodi_stage not in CAL_NOTIFICATION_DISPATCHER_STATES:
            cal_nodi_ics_fe_issues.append(f"CAL-nodi-04: invalid stage {self.calendar_events_nodi_stage}")
        return len(cal_nodi_ics_fe_issues) == 0, cal_nodi_ics_fe_issues


class CalendarEventsNotificationDispatcherIcsFeedEntryProcessor:
    """Alert & Notification Dispatcher processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 93
    CAL_ICS_FEED_ENTRY_FACTOR = 1.52

    def __init__(self):
        self._cal_nodi_ics_fe_registry: Dict[str, CalendarEventsNotificationDispatcherIcsFeedEntryRecord] = {}
        self._cal_nodi_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_nodi(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsNotificationDispatcherIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in notification_dispatcher."""
        cal_nodi_ics_fe_rec = CalendarEventsNotificationDispatcherIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_nodi_stage=stage,
            sync_lag_nodi=float(value),
        )
        self._cal_nodi_ics_fe_registry[rec_id] = cal_nodi_ics_fe_rec
        self._cal_nodi_ics_fe_audit.append(f"CAL:nodi:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_nodi_ics_fe_rec

    def evaluate_ics_feed_entry_cohort(self, cal_nodi_ics_fe_samples: List[float]) -> Dict[str, Any]:
        """Compute IcsFeedEntry cohort dispersion and z-score outlier count."""
        if not cal_nodi_ics_fe_samples:
            return {"entity": "IcsFeedEntry", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        cal_nodi_ics_fe_scaled = [round((v * self.CAL_ICS_FEED_ENTRY_FACTOR) + 3.2, 4) for v in cal_nodi_ics_fe_samples]
        cal_nodi_ics_fe_n = len(cal_nodi_ics_fe_scaled)
        cal_nodi_ics_fe_mean = sum(cal_nodi_ics_fe_scaled) / float(cal_nodi_ics_fe_n)
        cal_nodi_ics_fe_var = sum((x - cal_nodi_ics_fe_mean) ** 2 for x in cal_nodi_ics_fe_scaled) / float(cal_nodi_ics_fe_n)
        cal_nodi_ics_fe_std = math.sqrt(cal_nodi_ics_fe_var) or 1e-6
        cal_nodi_ics_fe_outliers = sum(1 for x in cal_nodi_ics_fe_scaled if abs(x - cal_nodi_ics_fe_mean) > 2.0 * cal_nodi_ics_fe_std)
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "count": cal_nodi_ics_fe_n,
            "mean": round(cal_nodi_ics_fe_mean, 4),
            "std_dev": round(cal_nodi_ics_fe_std, 4),
            "outliers": cal_nodi_ics_fe_outliers,
        }

    def filter_ics_feed_entry_above_nodi(self, min_sync_lag: float = 25.5) -> List[CalendarEventsNotificationDispatcherIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in notification_dispatcher where sync_lag_nodi >= threshold."""
        return [r for r in self._cal_nodi_ics_fe_registry.values() if r.sync_lag_nodi >= min_sync_lag]

    def export_ics_feed_entry_snapshot_nodi(self) -> str:
        """Serialize IcsFeedEntry notification_dispatcher registry state as JSON snapshot."""
        cal_nodi_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_nodi_stage,
                "sync_lag": r.sync_lag_nodi,
                "score": r.compute_ics_feed_entry_score_nodi(),
            }
            for r in self._cal_nodi_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "notification_dispatcher", "entity": "IcsFeedEntry", "rows": cal_nodi_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsNotificationDispatcherHolidayBlockRecord:
    """Alert & Notification Dispatcher record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_nodi_stage: str = "SCHEDULED"
    slot_density_nodi: float = 1.6
    cal_nodi_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "nodi", "holiday_block"])
    cal_nodi_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_nodi(self, weight: float = 1.69) -> float:
        """Evaluate nodi weighted slot_density score for HolidayBlock."""
        cal_nodi_holida_raw = (self.slot_density_nodi * weight) + 0.6
        cal_nodi_holida_clamped = max(1.0, min(122.0, cal_nodi_holida_raw))
        return round(cal_nodi_holida_clamped, 4)

    def validate_holiday_block_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock notification_dispatcher invariants and slot_density bounds [1.0, 122.0]."""
        cal_nodi_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_nodi_holida_issues.append("CAL-nodi-05: missing holiday_block_id")
        if self.slot_density_nodi < 1.0 or self.slot_density_nodi > 122.0:
            cal_nodi_holida_issues.append(f"CAL-nodi-05: slot_density={self.slot_density_nodi} outside [1.0, 122.0]")
        if self.calendar_events_nodi_stage not in CAL_NOTIFICATION_DISPATCHER_STATES:
            cal_nodi_holida_issues.append(f"CAL-nodi-05: invalid stage {self.calendar_events_nodi_stage}")
        return len(cal_nodi_holida_issues) == 0, cal_nodi_holida_issues


class CalendarEventsNotificationDispatcherHolidayBlockProcessor:
    """Alert & Notification Dispatcher processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 122
    CAL_HOLIDAY_BLOCK_FACTOR = 1.69

    def __init__(self):
        self._cal_nodi_holida_registry: Dict[str, CalendarEventsNotificationDispatcherHolidayBlockRecord] = {}
        self._cal_nodi_holida_audit: List[str] = []

    def upsert_holiday_block_nodi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsNotificationDispatcherHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in notification_dispatcher."""
        cal_nodi_holida_rec = CalendarEventsNotificationDispatcherHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_nodi_stage=stage,
            slot_density_nodi=float(value),
        )
        self._cal_nodi_holida_registry[rec_id] = cal_nodi_holida_rec
        self._cal_nodi_holida_audit.append(f"CAL:nodi:HolidayBlock:{rec_id}={value:.2f}")
        return cal_nodi_holida_rec

    def smooth_holiday_block_series(self, cal_nodi_holida_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over HolidayBlock slot_density time series."""
        if not cal_nodi_holida_series:
            return {"entity": "HolidayBlock", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        cal_nodi_holida_ema = cal_nodi_holida_series[0] * self.CAL_HOLIDAY_BLOCK_FACTOR
        cal_nodi_holida_prev = cal_nodi_holida_ema
        for cal_nodi_holida_pt in cal_nodi_holida_series[1:]:
            cal_nodi_holida_prev = cal_nodi_holida_ema
            cal_nodi_holida_adj = (cal_nodi_holida_pt * self.CAL_HOLIDAY_BLOCK_FACTOR) + 0.6
            cal_nodi_holida_ema = (alpha * cal_nodi_holida_adj) + ((1.0 - alpha) * cal_nodi_holida_ema)
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "ema": round(cal_nodi_holida_ema, 4),
            "slope": round(cal_nodi_holida_ema - cal_nodi_holida_prev, 4),
        }

    def filter_holiday_block_above_nodi(self, min_slot_density: float = 15.0) -> List[CalendarEventsNotificationDispatcherHolidayBlockRecord]:
        """Return HolidayBlock records in notification_dispatcher where slot_density_nodi >= threshold."""
        return [r for r in self._cal_nodi_holida_registry.values() if r.slot_density_nodi >= min_slot_density]

    def export_holiday_block_snapshot_nodi(self) -> str:
        """Serialize HolidayBlock notification_dispatcher registry state as JSON snapshot."""
        cal_nodi_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_nodi_stage,
                "slot_density": r.slot_density_nodi,
                "score": r.compute_holiday_block_score_nodi(),
            }
            for r in self._cal_nodi_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "notification_dispatcher", "entity": "HolidayBlock", "rows": cal_nodi_holida_rows}, indent=2)

@dataclass
class CalendarEventsNotificationDispatcherReminderHookRecord:
    """Alert & Notification Dispatcher record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_nodi_stage: str = "CONFIRMED"
    overlap_count_nodi: float = 14.7
    cal_nodi_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "nodi", "reminder_hook"])
    cal_nodi_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_nodi(self, weight: float = 1.01) -> float:
        """Evaluate nodi weighted overlap_count score for ReminderHook."""
        cal_nodi_remind_raw = (self.overlap_count_nodi * weight) + 2.7
        cal_nodi_remind_clamped = max(12.0, min(151.0, cal_nodi_remind_raw))
        return round(cal_nodi_remind_clamped, 4)

    def validate_reminder_hook_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook notification_dispatcher invariants and overlap_count bounds [12.0, 151.0]."""
        cal_nodi_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_nodi_remind_issues.append("CAL-nodi-06: missing reminder_hook_id")
        if self.overlap_count_nodi < 12.0 or self.overlap_count_nodi > 151.0:
            cal_nodi_remind_issues.append(f"CAL-nodi-06: overlap_count={self.overlap_count_nodi} outside [12.0, 151.0]")
        if self.calendar_events_nodi_stage not in CAL_NOTIFICATION_DISPATCHER_STATES:
            cal_nodi_remind_issues.append(f"CAL-nodi-06: invalid stage {self.calendar_events_nodi_stage}")
        return len(cal_nodi_remind_issues) == 0, cal_nodi_remind_issues


class CalendarEventsNotificationDispatcherReminderHookProcessor:
    """Alert & Notification Dispatcher processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 151
    CAL_REMINDER_HOOK_FACTOR = 1.01

    def __init__(self):
        self._cal_nodi_remind_registry: Dict[str, CalendarEventsNotificationDispatcherReminderHookRecord] = {}
        self._cal_nodi_remind_audit: List[str] = []

    def upsert_reminder_hook_nodi(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsNotificationDispatcherReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in notification_dispatcher."""
        cal_nodi_remind_rec = CalendarEventsNotificationDispatcherReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_nodi_stage=stage,
            overlap_count_nodi=float(value),
        )
        self._cal_nodi_remind_registry[rec_id] = cal_nodi_remind_rec
        self._cal_nodi_remind_audit.append(f"CAL:nodi:ReminderHook:{rec_id}={value:.2f}")
        return cal_nodi_remind_rec

    def quantiles_reminder_hook_band(self, cal_nodi_remind_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReminderHook overlap_count."""
        if not cal_nodi_remind_values:
            return {"entity": "ReminderHook", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_nodi_remind_sorted = sorted(round(v * self.CAL_REMINDER_HOOK_FACTOR + 2.7, 4) for v in cal_nodi_remind_values)
        cal_nodi_remind_k = len(cal_nodi_remind_sorted) - 1
        cal_nodi_remind_p25 = cal_nodi_remind_sorted[int(0.25 * cal_nodi_remind_k)]
        cal_nodi_remind_p50 = cal_nodi_remind_sorted[int(0.50 * cal_nodi_remind_k)]
        cal_nodi_remind_p90 = cal_nodi_remind_sorted[int(0.90 * cal_nodi_remind_k)]
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "p25": cal_nodi_remind_p25,
            "p50": cal_nodi_remind_p50,
            "p90": cal_nodi_remind_p90,
        }

    def filter_reminder_hook_above_nodi(self, min_overlap_count: float = 29.5) -> List[CalendarEventsNotificationDispatcherReminderHookRecord]:
        """Return ReminderHook records in notification_dispatcher where overlap_count_nodi >= threshold."""
        return [r for r in self._cal_nodi_remind_registry.values() if r.overlap_count_nodi >= min_overlap_count]

    def export_reminder_hook_snapshot_nodi(self) -> str:
        """Serialize ReminderHook notification_dispatcher registry state as JSON snapshot."""
        cal_nodi_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_nodi_stage,
                "overlap_count": r.overlap_count_nodi,
                "score": r.compute_reminder_hook_score_nodi(),
            }
            for r in self._cal_nodi_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "notification_dispatcher", "entity": "ReminderHook", "rows": cal_nodi_remind_rows}, indent=2)
