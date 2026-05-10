"""Enterprise LMS Calendar Events: Analytical Report Aggregator.

Domain Code: CAL | Module: calendar_events.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_REPORT_AGGREGATOR_VERSION = "2.6.9"
CAL_REPORT_AGGREGATOR_SEED = 179
CAL_REPORT_AGGREGATOR_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_REPORT_AGGREGATOR_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsReportAggregatorDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.54
    overlap_count: float = 2.45
    lead_minutes: float = 99.0
    sync_lag: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_report_aggregator_179"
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

class CalendarEventsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 279):
        self.capacity = capacity
        self._calendar_events_report_aggregator_items: Dict[str, CalendarEventsReportAggregatorDescriptor] = {}
        self._calendar_events_report_aggregator_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsReportAggregatorDescriptor) -> CalendarEventsReportAggregatorDescriptor:
        """Register TermMilestone descriptor inside Calendar Events report_aggregator."""
        uid = item.calendar_events_uid
        self._calendar_events_report_aggregator_items[uid] = item
        self._calendar_events_report_aggregator_events.append(f"CAL:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_report_aggregator_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "report_aggregator", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "report_aggregator",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsReportAggregatorTermMilestoneRecord:
    """Analytical Report Aggregator record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_reag_stage: str = "SCHEDULED"
    slot_density_reag: float = 7.0
    cal_reag_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "reag", "term_milestone"])
    cal_reag_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_reag(self, weight: float = 1.09) -> float:
        """Evaluate reag weighted slot_density score for TermMilestone."""
        cal_reag_term_m_raw = (self.slot_density_reag * weight) + 2.0
        cal_reag_term_m_clamped = max(5.0, min(79.0, cal_reag_term_m_raw))
        return round(cal_reag_term_m_clamped, 4)

    def validate_term_milestone_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone report_aggregator invariants and slot_density bounds [5.0, 79.0]."""
        cal_reag_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_reag_term_m_issues.append("CAL-reag-01: missing term_milestone_id")
        if self.slot_density_reag < 5.0 or self.slot_density_reag > 79.0:
            cal_reag_term_m_issues.append(f"CAL-reag-01: slot_density={self.slot_density_reag} outside [5.0, 79.0]")
        if self.calendar_events_reag_stage not in CAL_REPORT_AGGREGATOR_STATES:
            cal_reag_term_m_issues.append(f"CAL-reag-01: invalid stage {self.calendar_events_reag_stage}")
        return len(cal_reag_term_m_issues) == 0, cal_reag_term_m_issues


class CalendarEventsReportAggregatorTermMilestoneProcessor:
    """Analytical Report Aggregator processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 79
    CAL_TERM_MILESTONE_FACTOR = 1.09

    def __init__(self):
        self._cal_reag_term_m_registry: Dict[str, CalendarEventsReportAggregatorTermMilestoneRecord] = {}
        self._cal_reag_term_m_audit: List[str] = []

    def upsert_term_milestone_reag(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsReportAggregatorTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in report_aggregator."""
        cal_reag_term_m_rec = CalendarEventsReportAggregatorTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_reag_stage=stage,
            slot_density_reag=float(value),
        )
        self._cal_reag_term_m_registry[rec_id] = cal_reag_term_m_rec
        self._cal_reag_term_m_audit.append(f"CAL:reag:TermMilestone:{rec_id}={value:.2f}")
        return cal_reag_term_m_rec

    def smooth_term_milestone_series(self, cal_reag_term_m_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over TermMilestone slot_density time series."""
        if not cal_reag_term_m_series:
            return {"entity": "TermMilestone", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cal_reag_term_m_ema = cal_reag_term_m_series[0] * self.CAL_TERM_MILESTONE_FACTOR
        cal_reag_term_m_prev = cal_reag_term_m_ema
        for cal_reag_term_m_pt in cal_reag_term_m_series[1:]:
            cal_reag_term_m_prev = cal_reag_term_m_ema
            cal_reag_term_m_adj = (cal_reag_term_m_pt * self.CAL_TERM_MILESTONE_FACTOR) + 2.0
            cal_reag_term_m_ema = (alpha * cal_reag_term_m_adj) + ((1.0 - alpha) * cal_reag_term_m_ema)
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "ema": round(cal_reag_term_m_ema, 4),
            "slope": round(cal_reag_term_m_ema - cal_reag_term_m_prev, 4),
        }

    def filter_term_milestone_above_reag(self, min_slot_density: float = 5.0) -> List[CalendarEventsReportAggregatorTermMilestoneRecord]:
        """Return TermMilestone records in report_aggregator where slot_density_reag >= threshold."""
        return [r for r in self._cal_reag_term_m_registry.values() if r.slot_density_reag >= min_slot_density]

    def export_term_milestone_snapshot_reag(self) -> str:
        """Serialize TermMilestone report_aggregator registry state as JSON snapshot."""
        cal_reag_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_reag_stage,
                "slot_density": r.slot_density_reag,
                "score": r.compute_term_milestone_score_reag(),
            }
            for r in self._cal_reag_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "report_aggregator", "entity": "TermMilestone", "rows": cal_reag_term_m_rows}, indent=2)

@dataclass
class CalendarEventsReportAggregatorLectureSlotRecord:
    """Analytical Report Aggregator record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_reag_stage: str = "CONFIRMED"
    overlap_count_reag: float = 17.1
    cal_reag_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "reag", "lecture_slot"])
    cal_reag_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_reag(self, weight: float = 1.26) -> float:
        """Evaluate reag weighted overlap_count score for LectureSlot."""
        cal_reag_lectur_raw = (self.overlap_count_reag * weight) + 1.1
        cal_reag_lectur_clamped = max(16.0, min(108.0, cal_reag_lectur_raw))
        return round(cal_reag_lectur_clamped, 4)

    def validate_lecture_slot_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot report_aggregator invariants and overlap_count bounds [16.0, 108.0]."""
        cal_reag_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_reag_lectur_issues.append("CAL-reag-02: missing lecture_slot_id")
        if self.overlap_count_reag < 16.0 or self.overlap_count_reag > 108.0:
            cal_reag_lectur_issues.append(f"CAL-reag-02: overlap_count={self.overlap_count_reag} outside [16.0, 108.0]")
        if self.calendar_events_reag_stage not in CAL_REPORT_AGGREGATOR_STATES:
            cal_reag_lectur_issues.append(f"CAL-reag-02: invalid stage {self.calendar_events_reag_stage}")
        return len(cal_reag_lectur_issues) == 0, cal_reag_lectur_issues


class CalendarEventsReportAggregatorLectureSlotProcessor:
    """Analytical Report Aggregator processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 108
    CAL_LECTURE_SLOT_FACTOR = 1.26

    def __init__(self):
        self._cal_reag_lectur_registry: Dict[str, CalendarEventsReportAggregatorLectureSlotRecord] = {}
        self._cal_reag_lectur_audit: List[str] = []

    def upsert_lecture_slot_reag(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsReportAggregatorLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in report_aggregator."""
        cal_reag_lectur_rec = CalendarEventsReportAggregatorLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_reag_stage=stage,
            overlap_count_reag=float(value),
        )
        self._cal_reag_lectur_registry[rec_id] = cal_reag_lectur_rec
        self._cal_reag_lectur_audit.append(f"CAL:reag:LectureSlot:{rec_id}={value:.2f}")
        return cal_reag_lectur_rec

    def quantiles_lecture_slot_band(self, cal_reag_lectur_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LectureSlot overlap_count."""
        if not cal_reag_lectur_values:
            return {"entity": "LectureSlot", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_reag_lectur_sorted = sorted(round(v * self.CAL_LECTURE_SLOT_FACTOR + 1.1, 4) for v in cal_reag_lectur_values)
        cal_reag_lectur_k = len(cal_reag_lectur_sorted) - 1
        cal_reag_lectur_p25 = cal_reag_lectur_sorted[int(0.25 * cal_reag_lectur_k)]
        cal_reag_lectur_p50 = cal_reag_lectur_sorted[int(0.50 * cal_reag_lectur_k)]
        cal_reag_lectur_p90 = cal_reag_lectur_sorted[int(0.90 * cal_reag_lectur_k)]
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "p25": cal_reag_lectur_p25,
            "p50": cal_reag_lectur_p50,
            "p90": cal_reag_lectur_p90,
        }

    def filter_lecture_slot_above_reag(self, min_overlap_count: float = 19.5) -> List[CalendarEventsReportAggregatorLectureSlotRecord]:
        """Return LectureSlot records in report_aggregator where overlap_count_reag >= threshold."""
        return [r for r in self._cal_reag_lectur_registry.values() if r.overlap_count_reag >= min_overlap_count]

    def export_lecture_slot_snapshot_reag(self) -> str:
        """Serialize LectureSlot report_aggregator registry state as JSON snapshot."""
        cal_reag_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_reag_stage,
                "overlap_count": r.overlap_count_reag,
                "score": r.compute_lecture_slot_score_reag(),
            }
            for r in self._cal_reag_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "report_aggregator", "entity": "LectureSlot", "rows": cal_reag_lectur_rows}, indent=2)

@dataclass
class CalendarEventsReportAggregatorConflictWindowRecord:
    """Analytical Report Aggregator record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_reag_stage: str = "RESCHEDULED"
    lead_minutes_reag: float = 2.2
    cal_reag_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "reag", "conflict_window"])
    cal_reag_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_reag(self, weight: float = 1.43) -> float:
        """Evaluate reag weighted lead_minutes score for ConflictWindow."""
        cal_reag_confli_raw = (self.lead_minutes_reag * weight) + 0.2
        cal_reag_confli_clamped = max(2.0, min(137.0, cal_reag_confli_raw))
        return round(cal_reag_confli_clamped, 4)

    def validate_conflict_window_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow report_aggregator invariants and lead_minutes bounds [2.0, 137.0]."""
        cal_reag_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_reag_confli_issues.append("CAL-reag-03: missing conflict_window_id")
        if self.lead_minutes_reag < 2.0 or self.lead_minutes_reag > 137.0:
            cal_reag_confli_issues.append(f"CAL-reag-03: lead_minutes={self.lead_minutes_reag} outside [2.0, 137.0]")
        if self.calendar_events_reag_stage not in CAL_REPORT_AGGREGATOR_STATES:
            cal_reag_confli_issues.append(f"CAL-reag-03: invalid stage {self.calendar_events_reag_stage}")
        return len(cal_reag_confli_issues) == 0, cal_reag_confli_issues


class CalendarEventsReportAggregatorConflictWindowProcessor:
    """Analytical Report Aggregator processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 137
    CAL_CONFLICT_WINDOW_FACTOR = 1.43

    def __init__(self):
        self._cal_reag_confli_registry: Dict[str, CalendarEventsReportAggregatorConflictWindowRecord] = {}
        self._cal_reag_confli_audit: List[str] = []

    def upsert_conflict_window_reag(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsReportAggregatorConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in report_aggregator."""
        cal_reag_confli_rec = CalendarEventsReportAggregatorConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_reag_stage=stage,
            lead_minutes_reag=float(value),
        )
        self._cal_reag_confli_registry[rec_id] = cal_reag_confli_rec
        self._cal_reag_confli_audit.append(f"CAL:reag:ConflictWindow:{rec_id}={value:.2f}")
        return cal_reag_confli_rec

    def audit_conflict_window_drift(self, cal_reag_confli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ConflictWindow threshold drift and integrity digest."""
        cal_reag_confli_breaches = [x for x in cal_reag_confli_obs if x < 2.0 or x > 137.0]
        cal_reag_confli_digest_src = f"CAL:reag:ConflictWindow:{len(cal_reag_confli_obs)}:{len(cal_reag_confli_breaches)}"
        cal_reag_confli_digest = hashlib.sha256(cal_reag_confli_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_reag_confli_ratio = round(len(cal_reag_confli_breaches) / float(len(cal_reag_confli_obs)), 4) if cal_reag_confli_obs else 0.0
        return {
            "entity": "ConflictWindow",
            "total": len(cal_reag_confli_obs),
            "breaches": len(cal_reag_confli_breaches),
            "breach_ratio": cal_reag_confli_ratio,
            "digest": cal_reag_confli_digest,
        }

    def filter_conflict_window_above_reag(self, min_lead_minutes: float = 9.0) -> List[CalendarEventsReportAggregatorConflictWindowRecord]:
        """Return ConflictWindow records in report_aggregator where lead_minutes_reag >= threshold."""
        return [r for r in self._cal_reag_confli_registry.values() if r.lead_minutes_reag >= min_lead_minutes]

    def export_conflict_window_snapshot_reag(self) -> str:
        """Serialize ConflictWindow report_aggregator registry state as JSON snapshot."""
        cal_reag_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_reag_stage,
                "lead_minutes": r.lead_minutes_reag,
                "score": r.compute_conflict_window_score_reag(),
            }
            for r in self._cal_reag_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "report_aggregator", "entity": "ConflictWindow", "rows": cal_reag_confli_rows}, indent=2)

@dataclass
class CalendarEventsReportAggregatorIcsFeedEntryRecord:
    """Analytical Report Aggregator record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_reag_stage: str = "CANCELLED"
    sync_lag_reag: float = 17.0
    cal_reag_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "reag", "ics_feed_entry"])
    cal_reag_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_reag(self, weight: float = 1.6) -> float:
        """Evaluate reag weighted sync_lag score for IcsFeedEntry."""
        cal_reag_ics_fe_raw = (self.sync_lag_reag * weight) + 4.0
        cal_reag_ics_fe_clamped = max(13.0, min(166.0, cal_reag_ics_fe_raw))
        return round(cal_reag_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry report_aggregator invariants and sync_lag bounds [13.0, 166.0]."""
        cal_reag_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_reag_ics_fe_issues.append("CAL-reag-04: missing ics_feed_entry_id")
        if self.sync_lag_reag < 13.0 or self.sync_lag_reag > 166.0:
            cal_reag_ics_fe_issues.append(f"CAL-reag-04: sync_lag={self.sync_lag_reag} outside [13.0, 166.0]")
        if self.calendar_events_reag_stage not in CAL_REPORT_AGGREGATOR_STATES:
            cal_reag_ics_fe_issues.append(f"CAL-reag-04: invalid stage {self.calendar_events_reag_stage}")
        return len(cal_reag_ics_fe_issues) == 0, cal_reag_ics_fe_issues


class CalendarEventsReportAggregatorIcsFeedEntryProcessor:
    """Analytical Report Aggregator processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 166
    CAL_ICS_FEED_ENTRY_FACTOR = 1.6

    def __init__(self):
        self._cal_reag_ics_fe_registry: Dict[str, CalendarEventsReportAggregatorIcsFeedEntryRecord] = {}
        self._cal_reag_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_reag(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsReportAggregatorIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in report_aggregator."""
        cal_reag_ics_fe_rec = CalendarEventsReportAggregatorIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_reag_stage=stage,
            sync_lag_reag=float(value),
        )
        self._cal_reag_ics_fe_registry[rec_id] = cal_reag_ics_fe_rec
        self._cal_reag_ics_fe_audit.append(f"CAL:reag:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_reag_ics_fe_rec

    def entropy_ics_feed_entry_buckets(self, cal_reag_ics_fe_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for IcsFeedEntry."""
        if not cal_reag_ics_fe_points:
            return {"entity": "IcsFeedEntry", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        cal_reag_ics_fe_lo, cal_reag_ics_fe_hi = min(cal_reag_ics_fe_points), max(cal_reag_ics_fe_points)
        cal_reag_ics_fe_span = (cal_reag_ics_fe_hi - cal_reag_ics_fe_lo) or 1.0
        cal_reag_ics_fe_hist = [0] * bins
        for cal_reag_ics_fe_p in cal_reag_ics_fe_points:
            cal_reag_ics_fe_bi = min(bins - 1, int(((cal_reag_ics_fe_p - cal_reag_ics_fe_lo) / cal_reag_ics_fe_span) * bins))
            cal_reag_ics_fe_hist[cal_reag_ics_fe_bi] += 1
        cal_reag_ics_fe_tot = float(len(cal_reag_ics_fe_points))
        cal_reag_ics_fe_ent = -sum((c / cal_reag_ics_fe_tot) * math.log2(c / cal_reag_ics_fe_tot) for c in cal_reag_ics_fe_hist if c > 0)
        return {
            "entity": "IcsFeedEntry",
            "bins": cal_reag_ics_fe_hist,
            "entropy": round(cal_reag_ics_fe_ent, 4),
        }

    def filter_ics_feed_entry_above_reag(self, min_sync_lag: float = 23.5) -> List[CalendarEventsReportAggregatorIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in report_aggregator where sync_lag_reag >= threshold."""
        return [r for r in self._cal_reag_ics_fe_registry.values() if r.sync_lag_reag >= min_sync_lag]

    def export_ics_feed_entry_snapshot_reag(self) -> str:
        """Serialize IcsFeedEntry report_aggregator registry state as JSON snapshot."""
        cal_reag_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_reag_stage,
                "sync_lag": r.sync_lag_reag,
                "score": r.compute_ics_feed_entry_score_reag(),
            }
            for r in self._cal_reag_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "report_aggregator", "entity": "IcsFeedEntry", "rows": cal_reag_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsReportAggregatorHolidayBlockRecord:
    """Analytical Report Aggregator record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_reag_stage: str = "SCHEDULED"
    slot_density_reag: float = 27.1
    cal_reag_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "reag", "holiday_block"])
    cal_reag_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_reag(self, weight: float = 1.77) -> float:
        """Evaluate reag weighted slot_density score for HolidayBlock."""
        cal_reag_holida_raw = (self.slot_density_reag * weight) + 3.1
        cal_reag_holida_clamped = max(24.0, min(195.0, cal_reag_holida_raw))
        return round(cal_reag_holida_clamped, 4)

    def validate_holiday_block_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock report_aggregator invariants and slot_density bounds [24.0, 195.0]."""
        cal_reag_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_reag_holida_issues.append("CAL-reag-05: missing holiday_block_id")
        if self.slot_density_reag < 24.0 or self.slot_density_reag > 195.0:
            cal_reag_holida_issues.append(f"CAL-reag-05: slot_density={self.slot_density_reag} outside [24.0, 195.0]")
        if self.calendar_events_reag_stage not in CAL_REPORT_AGGREGATOR_STATES:
            cal_reag_holida_issues.append(f"CAL-reag-05: invalid stage {self.calendar_events_reag_stage}")
        return len(cal_reag_holida_issues) == 0, cal_reag_holida_issues


class CalendarEventsReportAggregatorHolidayBlockProcessor:
    """Analytical Report Aggregator processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 195
    CAL_HOLIDAY_BLOCK_FACTOR = 1.77

    def __init__(self):
        self._cal_reag_holida_registry: Dict[str, CalendarEventsReportAggregatorHolidayBlockRecord] = {}
        self._cal_reag_holida_audit: List[str] = []

    def upsert_holiday_block_reag(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsReportAggregatorHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in report_aggregator."""
        cal_reag_holida_rec = CalendarEventsReportAggregatorHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_reag_stage=stage,
            slot_density_reag=float(value),
        )
        self._cal_reag_holida_registry[rec_id] = cal_reag_holida_rec
        self._cal_reag_holida_audit.append(f"CAL:reag:HolidayBlock:{rec_id}={value:.2f}")
        return cal_reag_holida_rec

    def evaluate_holiday_block_cohort(self, cal_reag_holida_samples: List[float]) -> Dict[str, Any]:
        """Compute HolidayBlock cohort dispersion and z-score outlier count."""
        if not cal_reag_holida_samples:
            return {"entity": "HolidayBlock", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        cal_reag_holida_scaled = [round((v * self.CAL_HOLIDAY_BLOCK_FACTOR) + 3.1, 4) for v in cal_reag_holida_samples]
        cal_reag_holida_n = len(cal_reag_holida_scaled)
        cal_reag_holida_mean = sum(cal_reag_holida_scaled) / float(cal_reag_holida_n)
        cal_reag_holida_var = sum((x - cal_reag_holida_mean) ** 2 for x in cal_reag_holida_scaled) / float(cal_reag_holida_n)
        cal_reag_holida_std = math.sqrt(cal_reag_holida_var) or 1e-6
        cal_reag_holida_outliers = sum(1 for x in cal_reag_holida_scaled if abs(x - cal_reag_holida_mean) > 2.0 * cal_reag_holida_std)
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "count": cal_reag_holida_n,
            "mean": round(cal_reag_holida_mean, 4),
            "std_dev": round(cal_reag_holida_std, 4),
            "outliers": cal_reag_holida_outliers,
        }

    def filter_holiday_block_above_reag(self, min_slot_density: float = 38.0) -> List[CalendarEventsReportAggregatorHolidayBlockRecord]:
        """Return HolidayBlock records in report_aggregator where slot_density_reag >= threshold."""
        return [r for r in self._cal_reag_holida_registry.values() if r.slot_density_reag >= min_slot_density]

    def export_holiday_block_snapshot_reag(self) -> str:
        """Serialize HolidayBlock report_aggregator registry state as JSON snapshot."""
        cal_reag_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_reag_stage,
                "slot_density": r.slot_density_reag,
                "score": r.compute_holiday_block_score_reag(),
            }
            for r in self._cal_reag_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "report_aggregator", "entity": "HolidayBlock", "rows": cal_reag_holida_rows}, indent=2)

@dataclass
class CalendarEventsReportAggregatorReminderHookRecord:
    """Analytical Report Aggregator record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_reag_stage: str = "CONFIRMED"
    overlap_count_reag: float = 12.2
    cal_reag_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "reag", "reminder_hook"])
    cal_reag_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_reag(self, weight: float = 1.09) -> float:
        """Evaluate reag weighted overlap_count score for ReminderHook."""
        cal_reag_remind_raw = (self.overlap_count_reag * weight) + 2.2
        cal_reag_remind_clamped = max(10.0, min(74.0, cal_reag_remind_raw))
        return round(cal_reag_remind_clamped, 4)

    def validate_reminder_hook_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook report_aggregator invariants and overlap_count bounds [10.0, 74.0]."""
        cal_reag_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_reag_remind_issues.append("CAL-reag-06: missing reminder_hook_id")
        if self.overlap_count_reag < 10.0 or self.overlap_count_reag > 74.0:
            cal_reag_remind_issues.append(f"CAL-reag-06: overlap_count={self.overlap_count_reag} outside [10.0, 74.0]")
        if self.calendar_events_reag_stage not in CAL_REPORT_AGGREGATOR_STATES:
            cal_reag_remind_issues.append(f"CAL-reag-06: invalid stage {self.calendar_events_reag_stage}")
        return len(cal_reag_remind_issues) == 0, cal_reag_remind_issues


class CalendarEventsReportAggregatorReminderHookProcessor:
    """Analytical Report Aggregator processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 74
    CAL_REMINDER_HOOK_FACTOR = 1.09

    def __init__(self):
        self._cal_reag_remind_registry: Dict[str, CalendarEventsReportAggregatorReminderHookRecord] = {}
        self._cal_reag_remind_audit: List[str] = []

    def upsert_reminder_hook_reag(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsReportAggregatorReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in report_aggregator."""
        cal_reag_remind_rec = CalendarEventsReportAggregatorReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_reag_stage=stage,
            overlap_count_reag=float(value),
        )
        self._cal_reag_remind_registry[rec_id] = cal_reag_remind_rec
        self._cal_reag_remind_audit.append(f"CAL:reag:ReminderHook:{rec_id}={value:.2f}")
        return cal_reag_remind_rec

    def smooth_reminder_hook_series(self, cal_reag_remind_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over ReminderHook overlap_count time series."""
        if not cal_reag_remind_series:
            return {"entity": "ReminderHook", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cal_reag_remind_ema = cal_reag_remind_series[0] * self.CAL_REMINDER_HOOK_FACTOR
        cal_reag_remind_prev = cal_reag_remind_ema
        for cal_reag_remind_pt in cal_reag_remind_series[1:]:
            cal_reag_remind_prev = cal_reag_remind_ema
            cal_reag_remind_adj = (cal_reag_remind_pt * self.CAL_REMINDER_HOOK_FACTOR) + 2.2
            cal_reag_remind_ema = (alpha * cal_reag_remind_adj) + ((1.0 - alpha) * cal_reag_remind_ema)
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "ema": round(cal_reag_remind_ema, 4),
            "slope": round(cal_reag_remind_ema - cal_reag_remind_prev, 4),
        }

    def filter_reminder_hook_above_reag(self, min_overlap_count: float = 27.5) -> List[CalendarEventsReportAggregatorReminderHookRecord]:
        """Return ReminderHook records in report_aggregator where overlap_count_reag >= threshold."""
        return [r for r in self._cal_reag_remind_registry.values() if r.overlap_count_reag >= min_overlap_count]

    def export_reminder_hook_snapshot_reag(self) -> str:
        """Serialize ReminderHook report_aggregator registry state as JSON snapshot."""
        cal_reag_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_reag_stage,
                "overlap_count": r.overlap_count_reag,
                "score": r.compute_reminder_hook_score_reag(),
            }
            for r in self._cal_reag_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "report_aggregator", "entity": "ReminderHook", "rows": cal_reag_remind_rows}, indent=2)
