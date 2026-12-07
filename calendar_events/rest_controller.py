"""Enterprise LMS Calendar Events: REST API Endpoint Controller.

Domain Code: CAL | Module: calendar_events.rest_controller
Implements request validation, route dispatch, and structured response envelopes for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_REST_CONTROLLER_VERSION = "2.6.0"
CAL_REST_CONTROLLER_SEED = 200
CAL_REST_CONTROLLER_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_REST_CONTROLLER_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsRestControllerDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.25
    overlap_count: float = 2.0
    lead_minutes: float = 30.0
    sync_lag: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_rest_controller_200"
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

class CalendarEventsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 300):
        self.capacity = capacity
        self._calendar_events_rest_controller_items: Dict[str, CalendarEventsRestControllerDescriptor] = {}
        self._calendar_events_rest_controller_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsRestControllerDescriptor) -> CalendarEventsRestControllerDescriptor:
        """Register TermMilestone descriptor inside Calendar Events rest_controller."""
        uid = item.calendar_events_uid
        self._calendar_events_rest_controller_items[uid] = item
        self._calendar_events_rest_controller_events.append(f"CAL:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_rest_controller_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "rest_controller", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "rest_controller",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsRestControllerTermMilestoneRecord:
    """REST API Endpoint Controller record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_reco_stage: str = "SCHEDULED"
    slot_density_reco: float = 4.6
    cal_reco_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "reco", "term_milestone"])
    cal_reco_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_reco(self, weight: float = 1.3) -> float:
        """Evaluate reco weighted slot_density score for TermMilestone."""
        cal_reco_term_m_raw = (self.slot_density_reco * weight) + 3.6
        cal_reco_term_m_clamped = max(1.0, min(100.0, cal_reco_term_m_raw))
        return round(cal_reco_term_m_clamped, 4)

    def validate_term_milestone_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone rest_controller invariants and slot_density bounds [1.0, 100.0]."""
        cal_reco_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_reco_term_m_issues.append("CAL-reco-01: missing term_milestone_id")
        if self.slot_density_reco < 1.0 or self.slot_density_reco > 100.0:
            cal_reco_term_m_issues.append(f"CAL-reco-01: slot_density={self.slot_density_reco} outside [1.0, 100.0]")
        if self.calendar_events_reco_stage not in CAL_REST_CONTROLLER_STATES:
            cal_reco_term_m_issues.append(f"CAL-reco-01: invalid stage {self.calendar_events_reco_stage}")
        return len(cal_reco_term_m_issues) == 0, cal_reco_term_m_issues


class CalendarEventsRestControllerTermMilestoneProcessor:
    """REST API Endpoint Controller processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 100
    CAL_TERM_MILESTONE_FACTOR = 1.3

    def __init__(self):
        self._cal_reco_term_m_registry: Dict[str, CalendarEventsRestControllerTermMilestoneRecord] = {}
        self._cal_reco_term_m_audit: List[str] = []

    def upsert_term_milestone_reco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsRestControllerTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in rest_controller."""
        cal_reco_term_m_rec = CalendarEventsRestControllerTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_reco_stage=stage,
            slot_density_reco=float(value),
        )
        self._cal_reco_term_m_registry[rec_id] = cal_reco_term_m_rec
        self._cal_reco_term_m_audit.append(f"CAL:reco:TermMilestone:{rec_id}={value:.2f}")
        return cal_reco_term_m_rec

    def entropy_term_milestone_buckets(self, cal_reco_term_m_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TermMilestone."""
        if not cal_reco_term_m_points:
            return {"entity": "TermMilestone", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cal_reco_term_m_lo, cal_reco_term_m_hi = min(cal_reco_term_m_points), max(cal_reco_term_m_points)
        cal_reco_term_m_span = (cal_reco_term_m_hi - cal_reco_term_m_lo) or 1.0
        cal_reco_term_m_hist = [0] * bins
        for cal_reco_term_m_p in cal_reco_term_m_points:
            cal_reco_term_m_bi = min(bins - 1, int(((cal_reco_term_m_p - cal_reco_term_m_lo) / cal_reco_term_m_span) * bins))
            cal_reco_term_m_hist[cal_reco_term_m_bi] += 1
        cal_reco_term_m_tot = float(len(cal_reco_term_m_points))
        cal_reco_term_m_ent = -sum((c / cal_reco_term_m_tot) * math.log2(c / cal_reco_term_m_tot) for c in cal_reco_term_m_hist if c > 0)
        return {
            "entity": "TermMilestone",
            "bins": cal_reco_term_m_hist,
            "entropy": round(cal_reco_term_m_ent, 4),
        }

    def filter_term_milestone_above_reco(self, min_slot_density: float = 1.0) -> List[CalendarEventsRestControllerTermMilestoneRecord]:
        """Return TermMilestone records in rest_controller where slot_density_reco >= threshold."""
        return [r for r in self._cal_reco_term_m_registry.values() if r.slot_density_reco >= min_slot_density]

    def export_term_milestone_snapshot_reco(self) -> str:
        """Serialize TermMilestone rest_controller registry state as JSON snapshot."""
        cal_reco_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_reco_stage,
                "slot_density": r.slot_density_reco,
                "score": r.compute_term_milestone_score_reco(),
            }
            for r in self._cal_reco_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "rest_controller", "entity": "TermMilestone", "rows": cal_reco_term_m_rows}, indent=2)

@dataclass
class CalendarEventsRestControllerLectureSlotRecord:
    """REST API Endpoint Controller record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_reco_stage: str = "CONFIRMED"
    overlap_count_reco: float = 12.1
    cal_reco_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "reco", "lecture_slot"])
    cal_reco_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_reco(self, weight: float = 1.47) -> float:
        """Evaluate reco weighted overlap_count score for LectureSlot."""
        cal_reco_lectur_raw = (self.overlap_count_reco * weight) + 0.1
        cal_reco_lectur_clamped = max(12.0, min(129.0, cal_reco_lectur_raw))
        return round(cal_reco_lectur_clamped, 4)

    def validate_lecture_slot_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot rest_controller invariants and overlap_count bounds [12.0, 129.0]."""
        cal_reco_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_reco_lectur_issues.append("CAL-reco-02: missing lecture_slot_id")
        if self.overlap_count_reco < 12.0 or self.overlap_count_reco > 129.0:
            cal_reco_lectur_issues.append(f"CAL-reco-02: overlap_count={self.overlap_count_reco} outside [12.0, 129.0]")
        if self.calendar_events_reco_stage not in CAL_REST_CONTROLLER_STATES:
            cal_reco_lectur_issues.append(f"CAL-reco-02: invalid stage {self.calendar_events_reco_stage}")
        return len(cal_reco_lectur_issues) == 0, cal_reco_lectur_issues


class CalendarEventsRestControllerLectureSlotProcessor:
    """REST API Endpoint Controller processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 129
    CAL_LECTURE_SLOT_FACTOR = 1.47

    def __init__(self):
        self._cal_reco_lectur_registry: Dict[str, CalendarEventsRestControllerLectureSlotRecord] = {}
        self._cal_reco_lectur_audit: List[str] = []

    def upsert_lecture_slot_reco(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsRestControllerLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in rest_controller."""
        cal_reco_lectur_rec = CalendarEventsRestControllerLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_reco_stage=stage,
            overlap_count_reco=float(value),
        )
        self._cal_reco_lectur_registry[rec_id] = cal_reco_lectur_rec
        self._cal_reco_lectur_audit.append(f"CAL:reco:LectureSlot:{rec_id}={value:.2f}")
        return cal_reco_lectur_rec

    def evaluate_lecture_slot_cohort(self, cal_reco_lectur_samples: List[float]) -> Dict[str, Any]:
        """Compute LectureSlot cohort dispersion and z-score outlier count."""
        if not cal_reco_lectur_samples:
            return {"entity": "LectureSlot", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        cal_reco_lectur_scaled = [round((v * self.CAL_LECTURE_SLOT_FACTOR) + 0.1, 4) for v in cal_reco_lectur_samples]
        cal_reco_lectur_n = len(cal_reco_lectur_scaled)
        cal_reco_lectur_mean = sum(cal_reco_lectur_scaled) / float(cal_reco_lectur_n)
        cal_reco_lectur_var = sum((x - cal_reco_lectur_mean) ** 2 for x in cal_reco_lectur_scaled) / float(cal_reco_lectur_n)
        cal_reco_lectur_std = math.sqrt(cal_reco_lectur_var) or 1e-6
        cal_reco_lectur_outliers = sum(1 for x in cal_reco_lectur_scaled if abs(x - cal_reco_lectur_mean) > 2.0 * cal_reco_lectur_std)
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "count": cal_reco_lectur_n,
            "mean": round(cal_reco_lectur_mean, 4),
            "std_dev": round(cal_reco_lectur_std, 4),
            "outliers": cal_reco_lectur_outliers,
        }

    def filter_lecture_slot_above_reco(self, min_overlap_count: float = 15.5) -> List[CalendarEventsRestControllerLectureSlotRecord]:
        """Return LectureSlot records in rest_controller where overlap_count_reco >= threshold."""
        return [r for r in self._cal_reco_lectur_registry.values() if r.overlap_count_reco >= min_overlap_count]

    def export_lecture_slot_snapshot_reco(self) -> str:
        """Serialize LectureSlot rest_controller registry state as JSON snapshot."""
        cal_reco_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_reco_stage,
                "overlap_count": r.overlap_count_reco,
                "score": r.compute_lecture_slot_score_reco(),
            }
            for r in self._cal_reco_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "rest_controller", "entity": "LectureSlot", "rows": cal_reco_lectur_rows}, indent=2)

@dataclass
class CalendarEventsRestControllerConflictWindowRecord:
    """REST API Endpoint Controller record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_reco_stage: str = "RESCHEDULED"
    lead_minutes_reco: float = 24.3
    cal_reco_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "reco", "conflict_window"])
    cal_reco_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_reco(self, weight: float = 1.64) -> float:
        """Evaluate reco weighted lead_minutes score for ConflictWindow."""
        cal_reco_confli_raw = (self.lead_minutes_reco * weight) + 1.3
        cal_reco_confli_clamped = max(23.0, min(158.0, cal_reco_confli_raw))
        return round(cal_reco_confli_clamped, 4)

    def validate_conflict_window_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow rest_controller invariants and lead_minutes bounds [23.0, 158.0]."""
        cal_reco_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_reco_confli_issues.append("CAL-reco-03: missing conflict_window_id")
        if self.lead_minutes_reco < 23.0 or self.lead_minutes_reco > 158.0:
            cal_reco_confli_issues.append(f"CAL-reco-03: lead_minutes={self.lead_minutes_reco} outside [23.0, 158.0]")
        if self.calendar_events_reco_stage not in CAL_REST_CONTROLLER_STATES:
            cal_reco_confli_issues.append(f"CAL-reco-03: invalid stage {self.calendar_events_reco_stage}")
        return len(cal_reco_confli_issues) == 0, cal_reco_confli_issues


class CalendarEventsRestControllerConflictWindowProcessor:
    """REST API Endpoint Controller processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 158
    CAL_CONFLICT_WINDOW_FACTOR = 1.64

    def __init__(self):
        self._cal_reco_confli_registry: Dict[str, CalendarEventsRestControllerConflictWindowRecord] = {}
        self._cal_reco_confli_audit: List[str] = []

    def upsert_conflict_window_reco(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsRestControllerConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in rest_controller."""
        cal_reco_confli_rec = CalendarEventsRestControllerConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_reco_stage=stage,
            lead_minutes_reco=float(value),
        )
        self._cal_reco_confli_registry[rec_id] = cal_reco_confli_rec
        self._cal_reco_confli_audit.append(f"CAL:reco:ConflictWindow:{rec_id}={value:.2f}")
        return cal_reco_confli_rec

    def smooth_conflict_window_series(self, cal_reco_confli_series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over ConflictWindow lead_minutes time series."""
        if not cal_reco_confli_series:
            return {"entity": "ConflictWindow", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        cal_reco_confli_ema = cal_reco_confli_series[0] * self.CAL_CONFLICT_WINDOW_FACTOR
        cal_reco_confli_prev = cal_reco_confli_ema
        for cal_reco_confli_pt in cal_reco_confli_series[1:]:
            cal_reco_confli_prev = cal_reco_confli_ema
            cal_reco_confli_adj = (cal_reco_confli_pt * self.CAL_CONFLICT_WINDOW_FACTOR) + 1.3
            cal_reco_confli_ema = (alpha * cal_reco_confli_adj) + ((1.0 - alpha) * cal_reco_confli_ema)
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "ema": round(cal_reco_confli_ema, 4),
            "slope": round(cal_reco_confli_ema - cal_reco_confli_prev, 4),
        }

    def filter_conflict_window_above_reco(self, min_lead_minutes: float = 30.0) -> List[CalendarEventsRestControllerConflictWindowRecord]:
        """Return ConflictWindow records in rest_controller where lead_minutes_reco >= threshold."""
        return [r for r in self._cal_reco_confli_registry.values() if r.lead_minutes_reco >= min_lead_minutes]

    def export_conflict_window_snapshot_reco(self) -> str:
        """Serialize ConflictWindow rest_controller registry state as JSON snapshot."""
        cal_reco_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_reco_stage,
                "lead_minutes": r.lead_minutes_reco,
                "score": r.compute_conflict_window_score_reco(),
            }
            for r in self._cal_reco_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "rest_controller", "entity": "ConflictWindow", "rows": cal_reco_confli_rows}, indent=2)

@dataclass
class CalendarEventsRestControllerIcsFeedEntryRecord:
    """REST API Endpoint Controller record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_reco_stage: str = "CANCELLED"
    sync_lag_reco: float = 11.5
    cal_reco_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "reco", "ics_feed_entry"])
    cal_reco_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_reco(self, weight: float = 1.81) -> float:
        """Evaluate reco weighted sync_lag score for IcsFeedEntry."""
        cal_reco_ics_fe_raw = (self.sync_lag_reco * weight) + 2.5
        cal_reco_ics_fe_clamped = max(9.0, min(187.0, cal_reco_ics_fe_raw))
        return round(cal_reco_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry rest_controller invariants and sync_lag bounds [9.0, 187.0]."""
        cal_reco_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_reco_ics_fe_issues.append("CAL-reco-04: missing ics_feed_entry_id")
        if self.sync_lag_reco < 9.0 or self.sync_lag_reco > 187.0:
            cal_reco_ics_fe_issues.append(f"CAL-reco-04: sync_lag={self.sync_lag_reco} outside [9.0, 187.0]")
        if self.calendar_events_reco_stage not in CAL_REST_CONTROLLER_STATES:
            cal_reco_ics_fe_issues.append(f"CAL-reco-04: invalid stage {self.calendar_events_reco_stage}")
        return len(cal_reco_ics_fe_issues) == 0, cal_reco_ics_fe_issues


class CalendarEventsRestControllerIcsFeedEntryProcessor:
    """REST API Endpoint Controller processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 187
    CAL_ICS_FEED_ENTRY_FACTOR = 1.81

    def __init__(self):
        self._cal_reco_ics_fe_registry: Dict[str, CalendarEventsRestControllerIcsFeedEntryRecord] = {}
        self._cal_reco_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_reco(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsRestControllerIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in rest_controller."""
        cal_reco_ics_fe_rec = CalendarEventsRestControllerIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_reco_stage=stage,
            sync_lag_reco=float(value),
        )
        self._cal_reco_ics_fe_registry[rec_id] = cal_reco_ics_fe_rec
        self._cal_reco_ics_fe_audit.append(f"CAL:reco:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_reco_ics_fe_rec

    def quantiles_ics_feed_entry_band(self, cal_reco_ics_fe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IcsFeedEntry sync_lag."""
        if not cal_reco_ics_fe_values:
            return {"entity": "IcsFeedEntry", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_reco_ics_fe_sorted = sorted(round(v * self.CAL_ICS_FEED_ENTRY_FACTOR + 2.5, 4) for v in cal_reco_ics_fe_values)
        cal_reco_ics_fe_k = len(cal_reco_ics_fe_sorted) - 1
        cal_reco_ics_fe_p25 = cal_reco_ics_fe_sorted[int(0.25 * cal_reco_ics_fe_k)]
        cal_reco_ics_fe_p50 = cal_reco_ics_fe_sorted[int(0.50 * cal_reco_ics_fe_k)]
        cal_reco_ics_fe_p90 = cal_reco_ics_fe_sorted[int(0.90 * cal_reco_ics_fe_k)]
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "p25": cal_reco_ics_fe_p25,
            "p50": cal_reco_ics_fe_p50,
            "p90": cal_reco_ics_fe_p90,
        }

    def filter_ics_feed_entry_above_reco(self, min_sync_lag: float = 19.5) -> List[CalendarEventsRestControllerIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in rest_controller where sync_lag_reco >= threshold."""
        return [r for r in self._cal_reco_ics_fe_registry.values() if r.sync_lag_reco >= min_sync_lag]

    def export_ics_feed_entry_snapshot_reco(self) -> str:
        """Serialize IcsFeedEntry rest_controller registry state as JSON snapshot."""
        cal_reco_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_reco_stage,
                "sync_lag": r.sync_lag_reco,
                "score": r.compute_ics_feed_entry_score_reco(),
            }
            for r in self._cal_reco_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "rest_controller", "entity": "IcsFeedEntry", "rows": cal_reco_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsRestControllerHolidayBlockRecord:
    """REST API Endpoint Controller record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_reco_stage: str = "SCHEDULED"
    slot_density_reco: float = 23.7
    cal_reco_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "reco", "holiday_block"])
    cal_reco_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_reco(self, weight: float = 1.13) -> float:
        """Evaluate reco weighted slot_density score for HolidayBlock."""
        cal_reco_holida_raw = (self.slot_density_reco * weight) + 3.7
        cal_reco_holida_clamped = max(20.0, min(66.0, cal_reco_holida_raw))
        return round(cal_reco_holida_clamped, 4)

    def validate_holiday_block_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock rest_controller invariants and slot_density bounds [20.0, 66.0]."""
        cal_reco_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_reco_holida_issues.append("CAL-reco-05: missing holiday_block_id")
        if self.slot_density_reco < 20.0 or self.slot_density_reco > 66.0:
            cal_reco_holida_issues.append(f"CAL-reco-05: slot_density={self.slot_density_reco} outside [20.0, 66.0]")
        if self.calendar_events_reco_stage not in CAL_REST_CONTROLLER_STATES:
            cal_reco_holida_issues.append(f"CAL-reco-05: invalid stage {self.calendar_events_reco_stage}")
        return len(cal_reco_holida_issues) == 0, cal_reco_holida_issues


class CalendarEventsRestControllerHolidayBlockProcessor:
    """REST API Endpoint Controller processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 66
    CAL_HOLIDAY_BLOCK_FACTOR = 1.13

    def __init__(self):
        self._cal_reco_holida_registry: Dict[str, CalendarEventsRestControllerHolidayBlockRecord] = {}
        self._cal_reco_holida_audit: List[str] = []

    def upsert_holiday_block_reco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsRestControllerHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in rest_controller."""
        cal_reco_holida_rec = CalendarEventsRestControllerHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_reco_stage=stage,
            slot_density_reco=float(value),
        )
        self._cal_reco_holida_registry[rec_id] = cal_reco_holida_rec
        self._cal_reco_holida_audit.append(f"CAL:reco:HolidayBlock:{rec_id}={value:.2f}")
        return cal_reco_holida_rec

    def audit_holiday_block_drift(self, cal_reco_holida_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HolidayBlock threshold drift and integrity digest."""
        cal_reco_holida_breaches = [x for x in cal_reco_holida_obs if x < 20.0 or x > 66.0]
        cal_reco_holida_digest_src = f"CAL:reco:HolidayBlock:{len(cal_reco_holida_obs)}:{len(cal_reco_holida_breaches)}"
        cal_reco_holida_digest = hashlib.sha256(cal_reco_holida_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_reco_holida_ratio = round(len(cal_reco_holida_breaches) / float(len(cal_reco_holida_obs)), 4) if cal_reco_holida_obs else 0.0
        return {
            "entity": "HolidayBlock",
            "total": len(cal_reco_holida_obs),
            "breaches": len(cal_reco_holida_breaches),
            "breach_ratio": cal_reco_holida_ratio,
            "digest": cal_reco_holida_digest,
        }

    def filter_holiday_block_above_reco(self, min_slot_density: float = 34.0) -> List[CalendarEventsRestControllerHolidayBlockRecord]:
        """Return HolidayBlock records in rest_controller where slot_density_reco >= threshold."""
        return [r for r in self._cal_reco_holida_registry.values() if r.slot_density_reco >= min_slot_density]

    def export_holiday_block_snapshot_reco(self) -> str:
        """Serialize HolidayBlock rest_controller registry state as JSON snapshot."""
        cal_reco_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_reco_stage,
                "slot_density": r.slot_density_reco,
                "score": r.compute_holiday_block_score_reco(),
            }
            for r in self._cal_reco_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "rest_controller", "entity": "HolidayBlock", "rows": cal_reco_holida_rows}, indent=2)

@dataclass
class CalendarEventsRestControllerReminderHookRecord:
    """REST API Endpoint Controller record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_reco_stage: str = "CONFIRMED"
    overlap_count_reco: float = 6.2
    cal_reco_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "reco", "reminder_hook"])
    cal_reco_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_reco(self, weight: float = 1.3) -> float:
        """Evaluate reco weighted overlap_count score for ReminderHook."""
        cal_reco_remind_raw = (self.overlap_count_reco * weight) + 0.2
        cal_reco_remind_clamped = max(6.0, min(95.0, cal_reco_remind_raw))
        return round(cal_reco_remind_clamped, 4)

    def validate_reminder_hook_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook rest_controller invariants and overlap_count bounds [6.0, 95.0]."""
        cal_reco_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_reco_remind_issues.append("CAL-reco-06: missing reminder_hook_id")
        if self.overlap_count_reco < 6.0 or self.overlap_count_reco > 95.0:
            cal_reco_remind_issues.append(f"CAL-reco-06: overlap_count={self.overlap_count_reco} outside [6.0, 95.0]")
        if self.calendar_events_reco_stage not in CAL_REST_CONTROLLER_STATES:
            cal_reco_remind_issues.append(f"CAL-reco-06: invalid stage {self.calendar_events_reco_stage}")
        return len(cal_reco_remind_issues) == 0, cal_reco_remind_issues


class CalendarEventsRestControllerReminderHookProcessor:
    """REST API Endpoint Controller processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 95
    CAL_REMINDER_HOOK_FACTOR = 1.3

    def __init__(self):
        self._cal_reco_remind_registry: Dict[str, CalendarEventsRestControllerReminderHookRecord] = {}
        self._cal_reco_remind_audit: List[str] = []

    def upsert_reminder_hook_reco(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsRestControllerReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in rest_controller."""
        cal_reco_remind_rec = CalendarEventsRestControllerReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_reco_stage=stage,
            overlap_count_reco=float(value),
        )
        self._cal_reco_remind_registry[rec_id] = cal_reco_remind_rec
        self._cal_reco_remind_audit.append(f"CAL:reco:ReminderHook:{rec_id}={value:.2f}")
        return cal_reco_remind_rec

    def entropy_reminder_hook_buckets(self, cal_reco_remind_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReminderHook."""
        if not cal_reco_remind_points:
            return {"entity": "ReminderHook", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cal_reco_remind_lo, cal_reco_remind_hi = min(cal_reco_remind_points), max(cal_reco_remind_points)
        cal_reco_remind_span = (cal_reco_remind_hi - cal_reco_remind_lo) or 1.0
        cal_reco_remind_hist = [0] * bins
        for cal_reco_remind_p in cal_reco_remind_points:
            cal_reco_remind_bi = min(bins - 1, int(((cal_reco_remind_p - cal_reco_remind_lo) / cal_reco_remind_span) * bins))
            cal_reco_remind_hist[cal_reco_remind_bi] += 1
        cal_reco_remind_tot = float(len(cal_reco_remind_points))
        cal_reco_remind_ent = -sum((c / cal_reco_remind_tot) * math.log2(c / cal_reco_remind_tot) for c in cal_reco_remind_hist if c > 0)
        return {
            "entity": "ReminderHook",
            "bins": cal_reco_remind_hist,
            "entropy": round(cal_reco_remind_ent, 4),
        }

    def filter_reminder_hook_above_reco(self, min_overlap_count: float = 23.5) -> List[CalendarEventsRestControllerReminderHookRecord]:
        """Return ReminderHook records in rest_controller where overlap_count_reco >= threshold."""
        return [r for r in self._cal_reco_remind_registry.values() if r.overlap_count_reco >= min_overlap_count]

    def export_reminder_hook_snapshot_reco(self) -> str:
        """Serialize ReminderHook rest_controller registry state as JSON snapshot."""
        cal_reco_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_reco_stage,
                "overlap_count": r.overlap_count_reco,
                "score": r.compute_reminder_hook_score_reco(),
            }
            for r in self._cal_reco_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "rest_controller", "entity": "ReminderHook", "rows": cal_reco_remind_rows}, indent=2)
