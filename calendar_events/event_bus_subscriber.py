"""Enterprise LMS Calendar Events: Domain Event Bus Subscriber.

Domain Code: CAL | Module: calendar_events.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
CAL_EVENT_BUS_SUBSCRIBER_SEED = 158
CAL_EVENT_BUS_SUBSCRIBER_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_EVENT_BUS_SUBSCRIBER_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsEventBusSubscriberDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.33
    overlap_count: float = 1.4
    lead_minutes: float = 78.0
    sync_lag: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_event_bus_subscriber_158"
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

class CalendarEventsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 258):
        self.capacity = capacity
        self._calendar_events_event_bus_subscriber_items: Dict[str, CalendarEventsEventBusSubscriberDescriptor] = {}
        self._calendar_events_event_bus_subscriber_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsEventBusSubscriberDescriptor) -> CalendarEventsEventBusSubscriberDescriptor:
        """Register TermMilestone descriptor inside Calendar Events event_bus_subscriber."""
        uid = item.calendar_events_uid
        self._calendar_events_event_bus_subscriber_items[uid] = item
        self._calendar_events_event_bus_subscriber_events.append(f"CAL:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "event_bus_subscriber", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsEventBusSubscriberTermMilestoneRecord:
    """Domain Event Bus Subscriber record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_evbusu_stage: str = "SCHEDULED"
    slot_density_evbusu: float = 9.4
    cal_evbusu_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "evbusu", "term_milestone"])
    cal_evbusu_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_evbusu(self, weight: float = 1.73) -> float:
        """Evaluate evbusu weighted slot_density score for TermMilestone."""
        cal_evbusu_term_m_raw = (self.slot_density_evbusu * weight) + 0.4
        cal_evbusu_term_m_clamped = max(9.0, min(58.0, cal_evbusu_term_m_raw))
        return round(cal_evbusu_term_m_clamped, 4)

    def validate_term_milestone_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone event_bus_subscriber invariants and slot_density bounds [9.0, 58.0]."""
        cal_evbusu_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_evbusu_term_m_issues.append("CAL-evbusu-01: missing term_milestone_id")
        if self.slot_density_evbusu < 9.0 or self.slot_density_evbusu > 58.0:
            cal_evbusu_term_m_issues.append(f"CAL-evbusu-01: slot_density={self.slot_density_evbusu} outside [9.0, 58.0]")
        if self.calendar_events_evbusu_stage not in CAL_EVENT_BUS_SUBSCRIBER_STATES:
            cal_evbusu_term_m_issues.append(f"CAL-evbusu-01: invalid stage {self.calendar_events_evbusu_stage}")
        return len(cal_evbusu_term_m_issues) == 0, cal_evbusu_term_m_issues


class CalendarEventsEventBusSubscriberTermMilestoneProcessor:
    """Domain Event Bus Subscriber processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 58
    CAL_TERM_MILESTONE_FACTOR = 1.73

    def __init__(self):
        self._cal_evbusu_term_m_registry: Dict[str, CalendarEventsEventBusSubscriberTermMilestoneRecord] = {}
        self._cal_evbusu_term_m_audit: List[str] = []

    def upsert_term_milestone_evbusu(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsEventBusSubscriberTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in event_bus_subscriber."""
        cal_evbusu_term_m_rec = CalendarEventsEventBusSubscriberTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_evbusu_stage=stage,
            slot_density_evbusu=float(value),
        )
        self._cal_evbusu_term_m_registry[rec_id] = cal_evbusu_term_m_rec
        self._cal_evbusu_term_m_audit.append(f"CAL:evbusu:TermMilestone:{rec_id}={value:.2f}")
        return cal_evbusu_term_m_rec

    def audit_term_milestone_drift(self, cal_evbusu_term_m_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TermMilestone threshold drift and integrity digest."""
        cal_evbusu_term_m_breaches = [x for x in cal_evbusu_term_m_obs if x < 9.0 or x > 58.0]
        cal_evbusu_term_m_digest_src = f"CAL:evbusu:TermMilestone:{len(cal_evbusu_term_m_obs)}:{len(cal_evbusu_term_m_breaches)}"
        cal_evbusu_term_m_digest = hashlib.sha256(cal_evbusu_term_m_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_evbusu_term_m_ratio = round(len(cal_evbusu_term_m_breaches) / float(len(cal_evbusu_term_m_obs)), 4) if cal_evbusu_term_m_obs else 0.0
        return {
            "entity": "TermMilestone",
            "total": len(cal_evbusu_term_m_obs),
            "breaches": len(cal_evbusu_term_m_breaches),
            "breach_ratio": cal_evbusu_term_m_ratio,
            "digest": cal_evbusu_term_m_digest,
        }

    def filter_term_milestone_above_evbusu(self, min_slot_density: float = 9.0) -> List[CalendarEventsEventBusSubscriberTermMilestoneRecord]:
        """Return TermMilestone records in event_bus_subscriber where slot_density_evbusu >= threshold."""
        return [r for r in self._cal_evbusu_term_m_registry.values() if r.slot_density_evbusu >= min_slot_density]

    def export_term_milestone_snapshot_evbusu(self) -> str:
        """Serialize TermMilestone event_bus_subscriber registry state as JSON snapshot."""
        cal_evbusu_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_evbusu_stage,
                "slot_density": r.slot_density_evbusu,
                "score": r.compute_term_milestone_score_evbusu(),
            }
            for r in self._cal_evbusu_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "event_bus_subscriber", "entity": "TermMilestone", "rows": cal_evbusu_term_m_rows}, indent=2)

@dataclass
class CalendarEventsEventBusSubscriberLectureSlotRecord:
    """Domain Event Bus Subscriber record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_evbusu_stage: str = "CONFIRMED"
    overlap_count_evbusu: float = 22.1
    cal_evbusu_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "evbusu", "lecture_slot"])
    cal_evbusu_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_evbusu(self, weight: float = 1.05) -> float:
        """Evaluate evbusu weighted overlap_count score for LectureSlot."""
        cal_evbusu_lectur_raw = (self.overlap_count_evbusu * weight) + 2.1
        cal_evbusu_lectur_clamped = max(20.0, min(87.0, cal_evbusu_lectur_raw))
        return round(cal_evbusu_lectur_clamped, 4)

    def validate_lecture_slot_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot event_bus_subscriber invariants and overlap_count bounds [20.0, 87.0]."""
        cal_evbusu_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_evbusu_lectur_issues.append("CAL-evbusu-02: missing lecture_slot_id")
        if self.overlap_count_evbusu < 20.0 or self.overlap_count_evbusu > 87.0:
            cal_evbusu_lectur_issues.append(f"CAL-evbusu-02: overlap_count={self.overlap_count_evbusu} outside [20.0, 87.0]")
        if self.calendar_events_evbusu_stage not in CAL_EVENT_BUS_SUBSCRIBER_STATES:
            cal_evbusu_lectur_issues.append(f"CAL-evbusu-02: invalid stage {self.calendar_events_evbusu_stage}")
        return len(cal_evbusu_lectur_issues) == 0, cal_evbusu_lectur_issues


class CalendarEventsEventBusSubscriberLectureSlotProcessor:
    """Domain Event Bus Subscriber processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 87
    CAL_LECTURE_SLOT_FACTOR = 1.05

    def __init__(self):
        self._cal_evbusu_lectur_registry: Dict[str, CalendarEventsEventBusSubscriberLectureSlotRecord] = {}
        self._cal_evbusu_lectur_audit: List[str] = []

    def upsert_lecture_slot_evbusu(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsEventBusSubscriberLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in event_bus_subscriber."""
        cal_evbusu_lectur_rec = CalendarEventsEventBusSubscriberLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_evbusu_stage=stage,
            overlap_count_evbusu=float(value),
        )
        self._cal_evbusu_lectur_registry[rec_id] = cal_evbusu_lectur_rec
        self._cal_evbusu_lectur_audit.append(f"CAL:evbusu:LectureSlot:{rec_id}={value:.2f}")
        return cal_evbusu_lectur_rec

    def entropy_lecture_slot_buckets(self, cal_evbusu_lectur_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LectureSlot."""
        if not cal_evbusu_lectur_points:
            return {"entity": "LectureSlot", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        cal_evbusu_lectur_lo, cal_evbusu_lectur_hi = min(cal_evbusu_lectur_points), max(cal_evbusu_lectur_points)
        cal_evbusu_lectur_span = (cal_evbusu_lectur_hi - cal_evbusu_lectur_lo) or 1.0
        cal_evbusu_lectur_hist = [0] * bins
        for cal_evbusu_lectur_p in cal_evbusu_lectur_points:
            cal_evbusu_lectur_bi = min(bins - 1, int(((cal_evbusu_lectur_p - cal_evbusu_lectur_lo) / cal_evbusu_lectur_span) * bins))
            cal_evbusu_lectur_hist[cal_evbusu_lectur_bi] += 1
        cal_evbusu_lectur_tot = float(len(cal_evbusu_lectur_points))
        cal_evbusu_lectur_ent = -sum((c / cal_evbusu_lectur_tot) * math.log2(c / cal_evbusu_lectur_tot) for c in cal_evbusu_lectur_hist if c > 0)
        return {
            "entity": "LectureSlot",
            "bins": cal_evbusu_lectur_hist,
            "entropy": round(cal_evbusu_lectur_ent, 4),
        }

    def filter_lecture_slot_above_evbusu(self, min_overlap_count: float = 23.5) -> List[CalendarEventsEventBusSubscriberLectureSlotRecord]:
        """Return LectureSlot records in event_bus_subscriber where overlap_count_evbusu >= threshold."""
        return [r for r in self._cal_evbusu_lectur_registry.values() if r.overlap_count_evbusu >= min_overlap_count]

    def export_lecture_slot_snapshot_evbusu(self) -> str:
        """Serialize LectureSlot event_bus_subscriber registry state as JSON snapshot."""
        cal_evbusu_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_evbusu_stage,
                "overlap_count": r.overlap_count_evbusu,
                "score": r.compute_lecture_slot_score_evbusu(),
            }
            for r in self._cal_evbusu_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "event_bus_subscriber", "entity": "LectureSlot", "rows": cal_evbusu_lectur_rows}, indent=2)

@dataclass
class CalendarEventsEventBusSubscriberConflictWindowRecord:
    """Domain Event Bus Subscriber record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_evbusu_stage: str = "RESCHEDULED"
    lead_minutes_evbusu: float = 9.8
    cal_evbusu_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "evbusu", "conflict_window"])
    cal_evbusu_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_evbusu(self, weight: float = 1.22) -> float:
        """Evaluate evbusu weighted lead_minutes score for ConflictWindow."""
        cal_evbusu_confli_raw = (self.lead_minutes_evbusu * weight) + 3.8
        cal_evbusu_confli_clamped = max(6.0, min(116.0, cal_evbusu_confli_raw))
        return round(cal_evbusu_confli_clamped, 4)

    def validate_conflict_window_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow event_bus_subscriber invariants and lead_minutes bounds [6.0, 116.0]."""
        cal_evbusu_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_evbusu_confli_issues.append("CAL-evbusu-03: missing conflict_window_id")
        if self.lead_minutes_evbusu < 6.0 or self.lead_minutes_evbusu > 116.0:
            cal_evbusu_confli_issues.append(f"CAL-evbusu-03: lead_minutes={self.lead_minutes_evbusu} outside [6.0, 116.0]")
        if self.calendar_events_evbusu_stage not in CAL_EVENT_BUS_SUBSCRIBER_STATES:
            cal_evbusu_confli_issues.append(f"CAL-evbusu-03: invalid stage {self.calendar_events_evbusu_stage}")
        return len(cal_evbusu_confli_issues) == 0, cal_evbusu_confli_issues


class CalendarEventsEventBusSubscriberConflictWindowProcessor:
    """Domain Event Bus Subscriber processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 116
    CAL_CONFLICT_WINDOW_FACTOR = 1.22

    def __init__(self):
        self._cal_evbusu_confli_registry: Dict[str, CalendarEventsEventBusSubscriberConflictWindowRecord] = {}
        self._cal_evbusu_confli_audit: List[str] = []

    def upsert_conflict_window_evbusu(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsEventBusSubscriberConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in event_bus_subscriber."""
        cal_evbusu_confli_rec = CalendarEventsEventBusSubscriberConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_evbusu_stage=stage,
            lead_minutes_evbusu=float(value),
        )
        self._cal_evbusu_confli_registry[rec_id] = cal_evbusu_confli_rec
        self._cal_evbusu_confli_audit.append(f"CAL:evbusu:ConflictWindow:{rec_id}={value:.2f}")
        return cal_evbusu_confli_rec

    def evaluate_conflict_window_cohort(self, cal_evbusu_confli_samples: List[float]) -> Dict[str, Any]:
        """Compute ConflictWindow cohort dispersion and z-score outlier count."""
        if not cal_evbusu_confli_samples:
            return {"entity": "ConflictWindow", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        cal_evbusu_confli_scaled = [round((v * self.CAL_CONFLICT_WINDOW_FACTOR) + 3.8, 4) for v in cal_evbusu_confli_samples]
        cal_evbusu_confli_n = len(cal_evbusu_confli_scaled)
        cal_evbusu_confli_mean = sum(cal_evbusu_confli_scaled) / float(cal_evbusu_confli_n)
        cal_evbusu_confli_var = sum((x - cal_evbusu_confli_mean) ** 2 for x in cal_evbusu_confli_scaled) / float(cal_evbusu_confli_n)
        cal_evbusu_confli_std = math.sqrt(cal_evbusu_confli_var) or 1e-6
        cal_evbusu_confli_outliers = sum(1 for x in cal_evbusu_confli_scaled if abs(x - cal_evbusu_confli_mean) > 2.0 * cal_evbusu_confli_std)
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "count": cal_evbusu_confli_n,
            "mean": round(cal_evbusu_confli_mean, 4),
            "std_dev": round(cal_evbusu_confli_std, 4),
            "outliers": cal_evbusu_confli_outliers,
        }

    def filter_conflict_window_above_evbusu(self, min_lead_minutes: float = 13.0) -> List[CalendarEventsEventBusSubscriberConflictWindowRecord]:
        """Return ConflictWindow records in event_bus_subscriber where lead_minutes_evbusu >= threshold."""
        return [r for r in self._cal_evbusu_confli_registry.values() if r.lead_minutes_evbusu >= min_lead_minutes]

    def export_conflict_window_snapshot_evbusu(self) -> str:
        """Serialize ConflictWindow event_bus_subscriber registry state as JSON snapshot."""
        cal_evbusu_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_evbusu_stage,
                "lead_minutes": r.lead_minutes_evbusu,
                "score": r.compute_conflict_window_score_evbusu(),
            }
            for r in self._cal_evbusu_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "event_bus_subscriber", "entity": "ConflictWindow", "rows": cal_evbusu_confli_rows}, indent=2)

@dataclass
class CalendarEventsEventBusSubscriberIcsFeedEntryRecord:
    """Domain Event Bus Subscriber record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_evbusu_stage: str = "CANCELLED"
    sync_lag_evbusu: float = 17.8
    cal_evbusu_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "evbusu", "ics_feed_entry"])
    cal_evbusu_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_evbusu(self, weight: float = 1.39) -> float:
        """Evaluate evbusu weighted sync_lag score for IcsFeedEntry."""
        cal_evbusu_ics_fe_raw = (self.sync_lag_evbusu * weight) + 0.8
        cal_evbusu_ics_fe_clamped = max(17.0, min(145.0, cal_evbusu_ics_fe_raw))
        return round(cal_evbusu_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry event_bus_subscriber invariants and sync_lag bounds [17.0, 145.0]."""
        cal_evbusu_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_evbusu_ics_fe_issues.append("CAL-evbusu-04: missing ics_feed_entry_id")
        if self.sync_lag_evbusu < 17.0 or self.sync_lag_evbusu > 145.0:
            cal_evbusu_ics_fe_issues.append(f"CAL-evbusu-04: sync_lag={self.sync_lag_evbusu} outside [17.0, 145.0]")
        if self.calendar_events_evbusu_stage not in CAL_EVENT_BUS_SUBSCRIBER_STATES:
            cal_evbusu_ics_fe_issues.append(f"CAL-evbusu-04: invalid stage {self.calendar_events_evbusu_stage}")
        return len(cal_evbusu_ics_fe_issues) == 0, cal_evbusu_ics_fe_issues


class CalendarEventsEventBusSubscriberIcsFeedEntryProcessor:
    """Domain Event Bus Subscriber processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 145
    CAL_ICS_FEED_ENTRY_FACTOR = 1.39

    def __init__(self):
        self._cal_evbusu_ics_fe_registry: Dict[str, CalendarEventsEventBusSubscriberIcsFeedEntryRecord] = {}
        self._cal_evbusu_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_evbusu(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsEventBusSubscriberIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in event_bus_subscriber."""
        cal_evbusu_ics_fe_rec = CalendarEventsEventBusSubscriberIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_evbusu_stage=stage,
            sync_lag_evbusu=float(value),
        )
        self._cal_evbusu_ics_fe_registry[rec_id] = cal_evbusu_ics_fe_rec
        self._cal_evbusu_ics_fe_audit.append(f"CAL:evbusu:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_evbusu_ics_fe_rec

    def smooth_ics_feed_entry_series(self, cal_evbusu_ics_fe_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over IcsFeedEntry sync_lag time series."""
        if not cal_evbusu_ics_fe_series:
            return {"entity": "IcsFeedEntry", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        cal_evbusu_ics_fe_ema = cal_evbusu_ics_fe_series[0] * self.CAL_ICS_FEED_ENTRY_FACTOR
        cal_evbusu_ics_fe_prev = cal_evbusu_ics_fe_ema
        for cal_evbusu_ics_fe_pt in cal_evbusu_ics_fe_series[1:]:
            cal_evbusu_ics_fe_prev = cal_evbusu_ics_fe_ema
            cal_evbusu_ics_fe_adj = (cal_evbusu_ics_fe_pt * self.CAL_ICS_FEED_ENTRY_FACTOR) + 0.8
            cal_evbusu_ics_fe_ema = (alpha * cal_evbusu_ics_fe_adj) + ((1.0 - alpha) * cal_evbusu_ics_fe_ema)
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "ema": round(cal_evbusu_ics_fe_ema, 4),
            "slope": round(cal_evbusu_ics_fe_ema - cal_evbusu_ics_fe_prev, 4),
        }

    def filter_ics_feed_entry_above_evbusu(self, min_sync_lag: float = 27.5) -> List[CalendarEventsEventBusSubscriberIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in event_bus_subscriber where sync_lag_evbusu >= threshold."""
        return [r for r in self._cal_evbusu_ics_fe_registry.values() if r.sync_lag_evbusu >= min_sync_lag]

    def export_ics_feed_entry_snapshot_evbusu(self) -> str:
        """Serialize IcsFeedEntry event_bus_subscriber registry state as JSON snapshot."""
        cal_evbusu_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_evbusu_stage,
                "sync_lag": r.sync_lag_evbusu,
                "score": r.compute_ics_feed_entry_score_evbusu(),
            }
            for r in self._cal_evbusu_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "event_bus_subscriber", "entity": "IcsFeedEntry", "rows": cal_evbusu_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsEventBusSubscriberHolidayBlockRecord:
    """Domain Event Bus Subscriber record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_evbusu_stage: str = "SCHEDULED"
    slot_density_evbusu: float = 5.5
    cal_evbusu_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "evbusu", "holiday_block"])
    cal_evbusu_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_evbusu(self, weight: float = 1.56) -> float:
        """Evaluate evbusu weighted slot_density score for HolidayBlock."""
        cal_evbusu_holida_raw = (self.slot_density_evbusu * weight) + 2.5
        cal_evbusu_holida_clamped = max(3.0, min(174.0, cal_evbusu_holida_raw))
        return round(cal_evbusu_holida_clamped, 4)

    def validate_holiday_block_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock event_bus_subscriber invariants and slot_density bounds [3.0, 174.0]."""
        cal_evbusu_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_evbusu_holida_issues.append("CAL-evbusu-05: missing holiday_block_id")
        if self.slot_density_evbusu < 3.0 or self.slot_density_evbusu > 174.0:
            cal_evbusu_holida_issues.append(f"CAL-evbusu-05: slot_density={self.slot_density_evbusu} outside [3.0, 174.0]")
        if self.calendar_events_evbusu_stage not in CAL_EVENT_BUS_SUBSCRIBER_STATES:
            cal_evbusu_holida_issues.append(f"CAL-evbusu-05: invalid stage {self.calendar_events_evbusu_stage}")
        return len(cal_evbusu_holida_issues) == 0, cal_evbusu_holida_issues


class CalendarEventsEventBusSubscriberHolidayBlockProcessor:
    """Domain Event Bus Subscriber processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 174
    CAL_HOLIDAY_BLOCK_FACTOR = 1.56

    def __init__(self):
        self._cal_evbusu_holida_registry: Dict[str, CalendarEventsEventBusSubscriberHolidayBlockRecord] = {}
        self._cal_evbusu_holida_audit: List[str] = []

    def upsert_holiday_block_evbusu(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsEventBusSubscriberHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in event_bus_subscriber."""
        cal_evbusu_holida_rec = CalendarEventsEventBusSubscriberHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_evbusu_stage=stage,
            slot_density_evbusu=float(value),
        )
        self._cal_evbusu_holida_registry[rec_id] = cal_evbusu_holida_rec
        self._cal_evbusu_holida_audit.append(f"CAL:evbusu:HolidayBlock:{rec_id}={value:.2f}")
        return cal_evbusu_holida_rec

    def quantiles_holiday_block_band(self, cal_evbusu_holida_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HolidayBlock slot_density."""
        if not cal_evbusu_holida_values:
            return {"entity": "HolidayBlock", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_evbusu_holida_sorted = sorted(round(v * self.CAL_HOLIDAY_BLOCK_FACTOR + 2.5, 4) for v in cal_evbusu_holida_values)
        cal_evbusu_holida_k = len(cal_evbusu_holida_sorted) - 1
        cal_evbusu_holida_p25 = cal_evbusu_holida_sorted[int(0.25 * cal_evbusu_holida_k)]
        cal_evbusu_holida_p50 = cal_evbusu_holida_sorted[int(0.50 * cal_evbusu_holida_k)]
        cal_evbusu_holida_p90 = cal_evbusu_holida_sorted[int(0.90 * cal_evbusu_holida_k)]
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "p25": cal_evbusu_holida_p25,
            "p50": cal_evbusu_holida_p50,
            "p90": cal_evbusu_holida_p90,
        }

    def filter_holiday_block_above_evbusu(self, min_slot_density: float = 17.0) -> List[CalendarEventsEventBusSubscriberHolidayBlockRecord]:
        """Return HolidayBlock records in event_bus_subscriber where slot_density_evbusu >= threshold."""
        return [r for r in self._cal_evbusu_holida_registry.values() if r.slot_density_evbusu >= min_slot_density]

    def export_holiday_block_snapshot_evbusu(self) -> str:
        """Serialize HolidayBlock event_bus_subscriber registry state as JSON snapshot."""
        cal_evbusu_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_evbusu_stage,
                "slot_density": r.slot_density_evbusu,
                "score": r.compute_holiday_block_score_evbusu(),
            }
            for r in self._cal_evbusu_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "event_bus_subscriber", "entity": "HolidayBlock", "rows": cal_evbusu_holida_rows}, indent=2)

@dataclass
class CalendarEventsEventBusSubscriberReminderHookRecord:
    """Domain Event Bus Subscriber record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_evbusu_stage: str = "CONFIRMED"
    overlap_count_evbusu: float = 18.2
    cal_evbusu_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "evbusu", "reminder_hook"])
    cal_evbusu_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_evbusu(self, weight: float = 1.73) -> float:
        """Evaluate evbusu weighted overlap_count score for ReminderHook."""
        cal_evbusu_remind_raw = (self.overlap_count_evbusu * weight) + 4.2
        cal_evbusu_remind_clamped = max(14.0, min(53.0, cal_evbusu_remind_raw))
        return round(cal_evbusu_remind_clamped, 4)

    def validate_reminder_hook_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook event_bus_subscriber invariants and overlap_count bounds [14.0, 53.0]."""
        cal_evbusu_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_evbusu_remind_issues.append("CAL-evbusu-06: missing reminder_hook_id")
        if self.overlap_count_evbusu < 14.0 or self.overlap_count_evbusu > 53.0:
            cal_evbusu_remind_issues.append(f"CAL-evbusu-06: overlap_count={self.overlap_count_evbusu} outside [14.0, 53.0]")
        if self.calendar_events_evbusu_stage not in CAL_EVENT_BUS_SUBSCRIBER_STATES:
            cal_evbusu_remind_issues.append(f"CAL-evbusu-06: invalid stage {self.calendar_events_evbusu_stage}")
        return len(cal_evbusu_remind_issues) == 0, cal_evbusu_remind_issues


class CalendarEventsEventBusSubscriberReminderHookProcessor:
    """Domain Event Bus Subscriber processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 53
    CAL_REMINDER_HOOK_FACTOR = 1.73

    def __init__(self):
        self._cal_evbusu_remind_registry: Dict[str, CalendarEventsEventBusSubscriberReminderHookRecord] = {}
        self._cal_evbusu_remind_audit: List[str] = []

    def upsert_reminder_hook_evbusu(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsEventBusSubscriberReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in event_bus_subscriber."""
        cal_evbusu_remind_rec = CalendarEventsEventBusSubscriberReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_evbusu_stage=stage,
            overlap_count_evbusu=float(value),
        )
        self._cal_evbusu_remind_registry[rec_id] = cal_evbusu_remind_rec
        self._cal_evbusu_remind_audit.append(f"CAL:evbusu:ReminderHook:{rec_id}={value:.2f}")
        return cal_evbusu_remind_rec

    def audit_reminder_hook_drift(self, cal_evbusu_remind_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReminderHook threshold drift and integrity digest."""
        cal_evbusu_remind_breaches = [x for x in cal_evbusu_remind_obs if x < 14.0 or x > 53.0]
        cal_evbusu_remind_digest_src = f"CAL:evbusu:ReminderHook:{len(cal_evbusu_remind_obs)}:{len(cal_evbusu_remind_breaches)}"
        cal_evbusu_remind_digest = hashlib.sha256(cal_evbusu_remind_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_evbusu_remind_ratio = round(len(cal_evbusu_remind_breaches) / float(len(cal_evbusu_remind_obs)), 4) if cal_evbusu_remind_obs else 0.0
        return {
            "entity": "ReminderHook",
            "total": len(cal_evbusu_remind_obs),
            "breaches": len(cal_evbusu_remind_breaches),
            "breach_ratio": cal_evbusu_remind_ratio,
            "digest": cal_evbusu_remind_digest,
        }

    def filter_reminder_hook_above_evbusu(self, min_overlap_count: float = 31.5) -> List[CalendarEventsEventBusSubscriberReminderHookRecord]:
        """Return ReminderHook records in event_bus_subscriber where overlap_count_evbusu >= threshold."""
        return [r for r in self._cal_evbusu_remind_registry.values() if r.overlap_count_evbusu >= min_overlap_count]

    def export_reminder_hook_snapshot_evbusu(self) -> str:
        """Serialize ReminderHook event_bus_subscriber registry state as JSON snapshot."""
        cal_evbusu_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_evbusu_stage,
                "overlap_count": r.overlap_count_evbusu,
                "score": r.compute_reminder_hook_score_evbusu(),
            }
            for r in self._cal_evbusu_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "event_bus_subscriber", "entity": "ReminderHook", "rows": cal_evbusu_remind_rows}, indent=2)
