"""Enterprise LMS Calendar Events: Entity Schema & Type Annotations.

Domain Code: CAL | Module: calendar_events.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_SCHEMA_DEFINITIONS_VERSION = "2.6.7"
CAL_SCHEMA_DEFINITIONS_SEED = 137
CAL_SCHEMA_DEFINITIONS_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_SCHEMA_DEFINITIONS_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsSchemaDefinitionsDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.62
    overlap_count: float = 1.85
    lead_minutes: float = 57.0
    sync_lag: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_schema_definitions_137"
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

class CalendarEventsSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 237):
        self.capacity = capacity
        self._calendar_events_schema_definitions_items: Dict[str, CalendarEventsSchemaDefinitionsDescriptor] = {}
        self._calendar_events_schema_definitions_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsSchemaDefinitionsDescriptor) -> CalendarEventsSchemaDefinitionsDescriptor:
        """Register TermMilestone descriptor inside Calendar Events schema_definitions."""
        uid = item.calendar_events_uid
        self._calendar_events_schema_definitions_items[uid] = item
        self._calendar_events_schema_definitions_events.append(f"CAL:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_schema_definitions_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "schema_definitions", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "schema_definitions",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsSchemaDefinitionsTermMilestoneRecord:
    """Entity Schema & Type Annotations record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_scde_stage: str = "SCHEDULED"
    slot_density_scde: float = 16.5
    cal_scde_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "scde", "term_milestone"])
    cal_scde_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_scde(self, weight: float = 1.52) -> float:
        """Evaluate scde weighted slot_density score for TermMilestone."""
        cal_scde_term_m_raw = (self.slot_density_scde * weight) + 3.5
        cal_scde_term_m_clamped = max(13.0, min(187.0, cal_scde_term_m_raw))
        return round(cal_scde_term_m_clamped, 4)

    def validate_term_milestone_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone schema_definitions invariants and slot_density bounds [13.0, 187.0]."""
        cal_scde_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_scde_term_m_issues.append("CAL-scde-01: missing term_milestone_id")
        if self.slot_density_scde < 13.0 or self.slot_density_scde > 187.0:
            cal_scde_term_m_issues.append(f"CAL-scde-01: slot_density={self.slot_density_scde} outside [13.0, 187.0]")
        if self.calendar_events_scde_stage not in CAL_SCHEMA_DEFINITIONS_STATES:
            cal_scde_term_m_issues.append(f"CAL-scde-01: invalid stage {self.calendar_events_scde_stage}")
        return len(cal_scde_term_m_issues) == 0, cal_scde_term_m_issues


class CalendarEventsSchemaDefinitionsTermMilestoneProcessor:
    """Entity Schema & Type Annotations processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 187
    CAL_TERM_MILESTONE_FACTOR = 1.52

    def __init__(self):
        self._cal_scde_term_m_registry: Dict[str, CalendarEventsSchemaDefinitionsTermMilestoneRecord] = {}
        self._cal_scde_term_m_audit: List[str] = []

    def upsert_term_milestone_scde(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsSchemaDefinitionsTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in schema_definitions."""
        cal_scde_term_m_rec = CalendarEventsSchemaDefinitionsTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_scde_stage=stage,
            slot_density_scde=float(value),
        )
        self._cal_scde_term_m_registry[rec_id] = cal_scde_term_m_rec
        self._cal_scde_term_m_audit.append(f"CAL:scde:TermMilestone:{rec_id}={value:.2f}")
        return cal_scde_term_m_rec

    def evaluate_term_milestone_cohort(self, cal_scde_term_m_samples: List[float]) -> Dict[str, Any]:
        """Compute TermMilestone cohort dispersion and z-score outlier count."""
        if not cal_scde_term_m_samples:
            return {"entity": "TermMilestone", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        cal_scde_term_m_scaled = [round((v * self.CAL_TERM_MILESTONE_FACTOR) + 3.5, 4) for v in cal_scde_term_m_samples]
        cal_scde_term_m_n = len(cal_scde_term_m_scaled)
        cal_scde_term_m_mean = sum(cal_scde_term_m_scaled) / float(cal_scde_term_m_n)
        cal_scde_term_m_var = sum((x - cal_scde_term_m_mean) ** 2 for x in cal_scde_term_m_scaled) / float(cal_scde_term_m_n)
        cal_scde_term_m_std = math.sqrt(cal_scde_term_m_var) or 1e-6
        cal_scde_term_m_outliers = sum(1 for x in cal_scde_term_m_scaled if abs(x - cal_scde_term_m_mean) > 2.0 * cal_scde_term_m_std)
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "count": cal_scde_term_m_n,
            "mean": round(cal_scde_term_m_mean, 4),
            "std_dev": round(cal_scde_term_m_std, 4),
            "outliers": cal_scde_term_m_outliers,
        }

    def filter_term_milestone_above_scde(self, min_slot_density: float = 13.0) -> List[CalendarEventsSchemaDefinitionsTermMilestoneRecord]:
        """Return TermMilestone records in schema_definitions where slot_density_scde >= threshold."""
        return [r for r in self._cal_scde_term_m_registry.values() if r.slot_density_scde >= min_slot_density]

    def export_term_milestone_snapshot_scde(self) -> str:
        """Serialize TermMilestone schema_definitions registry state as JSON snapshot."""
        cal_scde_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_scde_stage,
                "slot_density": r.slot_density_scde,
                "score": r.compute_term_milestone_score_scde(),
            }
            for r in self._cal_scde_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "schema_definitions", "entity": "TermMilestone", "rows": cal_scde_term_m_rows}, indent=2)

@dataclass
class CalendarEventsSchemaDefinitionsLectureSlotRecord:
    """Entity Schema & Type Annotations record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_scde_stage: str = "CONFIRMED"
    overlap_count_scde: float = 27.1
    cal_scde_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "scde", "lecture_slot"])
    cal_scde_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_scde(self, weight: float = 1.69) -> float:
        """Evaluate scde weighted overlap_count score for LectureSlot."""
        cal_scde_lectur_raw = (self.overlap_count_scde * weight) + 3.1
        cal_scde_lectur_clamped = max(24.0, min(66.0, cal_scde_lectur_raw))
        return round(cal_scde_lectur_clamped, 4)

    def validate_lecture_slot_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot schema_definitions invariants and overlap_count bounds [24.0, 66.0]."""
        cal_scde_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_scde_lectur_issues.append("CAL-scde-02: missing lecture_slot_id")
        if self.overlap_count_scde < 24.0 or self.overlap_count_scde > 66.0:
            cal_scde_lectur_issues.append(f"CAL-scde-02: overlap_count={self.overlap_count_scde} outside [24.0, 66.0]")
        if self.calendar_events_scde_stage not in CAL_SCHEMA_DEFINITIONS_STATES:
            cal_scde_lectur_issues.append(f"CAL-scde-02: invalid stage {self.calendar_events_scde_stage}")
        return len(cal_scde_lectur_issues) == 0, cal_scde_lectur_issues


class CalendarEventsSchemaDefinitionsLectureSlotProcessor:
    """Entity Schema & Type Annotations processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 66
    CAL_LECTURE_SLOT_FACTOR = 1.69

    def __init__(self):
        self._cal_scde_lectur_registry: Dict[str, CalendarEventsSchemaDefinitionsLectureSlotRecord] = {}
        self._cal_scde_lectur_audit: List[str] = []

    def upsert_lecture_slot_scde(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsSchemaDefinitionsLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in schema_definitions."""
        cal_scde_lectur_rec = CalendarEventsSchemaDefinitionsLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_scde_stage=stage,
            overlap_count_scde=float(value),
        )
        self._cal_scde_lectur_registry[rec_id] = cal_scde_lectur_rec
        self._cal_scde_lectur_audit.append(f"CAL:scde:LectureSlot:{rec_id}={value:.2f}")
        return cal_scde_lectur_rec

    def smooth_lecture_slot_series(self, cal_scde_lectur_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over LectureSlot overlap_count time series."""
        if not cal_scde_lectur_series:
            return {"entity": "LectureSlot", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        cal_scde_lectur_ema = cal_scde_lectur_series[0] * self.CAL_LECTURE_SLOT_FACTOR
        cal_scde_lectur_prev = cal_scde_lectur_ema
        for cal_scde_lectur_pt in cal_scde_lectur_series[1:]:
            cal_scde_lectur_prev = cal_scde_lectur_ema
            cal_scde_lectur_adj = (cal_scde_lectur_pt * self.CAL_LECTURE_SLOT_FACTOR) + 3.1
            cal_scde_lectur_ema = (alpha * cal_scde_lectur_adj) + ((1.0 - alpha) * cal_scde_lectur_ema)
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "ema": round(cal_scde_lectur_ema, 4),
            "slope": round(cal_scde_lectur_ema - cal_scde_lectur_prev, 4),
        }

    def filter_lecture_slot_above_scde(self, min_overlap_count: float = 27.5) -> List[CalendarEventsSchemaDefinitionsLectureSlotRecord]:
        """Return LectureSlot records in schema_definitions where overlap_count_scde >= threshold."""
        return [r for r in self._cal_scde_lectur_registry.values() if r.overlap_count_scde >= min_overlap_count]

    def export_lecture_slot_snapshot_scde(self) -> str:
        """Serialize LectureSlot schema_definitions registry state as JSON snapshot."""
        cal_scde_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_scde_stage,
                "overlap_count": r.overlap_count_scde,
                "score": r.compute_lecture_slot_score_scde(),
            }
            for r in self._cal_scde_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "schema_definitions", "entity": "LectureSlot", "rows": cal_scde_lectur_rows}, indent=2)

@dataclass
class CalendarEventsSchemaDefinitionsConflictWindowRecord:
    """Entity Schema & Type Annotations record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_scde_stage: str = "RESCHEDULED"
    lead_minutes_scde: float = 12.7
    cal_scde_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "scde", "conflict_window"])
    cal_scde_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_scde(self, weight: float = 1.01) -> float:
        """Evaluate scde weighted lead_minutes score for ConflictWindow."""
        cal_scde_confli_raw = (self.lead_minutes_scde * weight) + 2.7
        cal_scde_confli_clamped = max(10.0, min(95.0, cal_scde_confli_raw))
        return round(cal_scde_confli_clamped, 4)

    def validate_conflict_window_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow schema_definitions invariants and lead_minutes bounds [10.0, 95.0]."""
        cal_scde_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_scde_confli_issues.append("CAL-scde-03: missing conflict_window_id")
        if self.lead_minutes_scde < 10.0 or self.lead_minutes_scde > 95.0:
            cal_scde_confli_issues.append(f"CAL-scde-03: lead_minutes={self.lead_minutes_scde} outside [10.0, 95.0]")
        if self.calendar_events_scde_stage not in CAL_SCHEMA_DEFINITIONS_STATES:
            cal_scde_confli_issues.append(f"CAL-scde-03: invalid stage {self.calendar_events_scde_stage}")
        return len(cal_scde_confli_issues) == 0, cal_scde_confli_issues


class CalendarEventsSchemaDefinitionsConflictWindowProcessor:
    """Entity Schema & Type Annotations processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 95
    CAL_CONFLICT_WINDOW_FACTOR = 1.01

    def __init__(self):
        self._cal_scde_confli_registry: Dict[str, CalendarEventsSchemaDefinitionsConflictWindowRecord] = {}
        self._cal_scde_confli_audit: List[str] = []

    def upsert_conflict_window_scde(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsSchemaDefinitionsConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in schema_definitions."""
        cal_scde_confli_rec = CalendarEventsSchemaDefinitionsConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_scde_stage=stage,
            lead_minutes_scde=float(value),
        )
        self._cal_scde_confli_registry[rec_id] = cal_scde_confli_rec
        self._cal_scde_confli_audit.append(f"CAL:scde:ConflictWindow:{rec_id}={value:.2f}")
        return cal_scde_confli_rec

    def quantiles_conflict_window_band(self, cal_scde_confli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ConflictWindow lead_minutes."""
        if not cal_scde_confli_values:
            return {"entity": "ConflictWindow", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_scde_confli_sorted = sorted(round(v * self.CAL_CONFLICT_WINDOW_FACTOR + 2.7, 4) for v in cal_scde_confli_values)
        cal_scde_confli_k = len(cal_scde_confli_sorted) - 1
        cal_scde_confli_p25 = cal_scde_confli_sorted[int(0.25 * cal_scde_confli_k)]
        cal_scde_confli_p50 = cal_scde_confli_sorted[int(0.50 * cal_scde_confli_k)]
        cal_scde_confli_p90 = cal_scde_confli_sorted[int(0.90 * cal_scde_confli_k)]
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "p25": cal_scde_confli_p25,
            "p50": cal_scde_confli_p50,
            "p90": cal_scde_confli_p90,
        }

    def filter_conflict_window_above_scde(self, min_lead_minutes: float = 17.0) -> List[CalendarEventsSchemaDefinitionsConflictWindowRecord]:
        """Return ConflictWindow records in schema_definitions where lead_minutes_scde >= threshold."""
        return [r for r in self._cal_scde_confli_registry.values() if r.lead_minutes_scde >= min_lead_minutes]

    def export_conflict_window_snapshot_scde(self) -> str:
        """Serialize ConflictWindow schema_definitions registry state as JSON snapshot."""
        cal_scde_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_scde_stage,
                "lead_minutes": r.lead_minutes_scde,
                "score": r.compute_conflict_window_score_scde(),
            }
            for r in self._cal_scde_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "schema_definitions", "entity": "ConflictWindow", "rows": cal_scde_confli_rows}, indent=2)

@dataclass
class CalendarEventsSchemaDefinitionsIcsFeedEntryRecord:
    """Entity Schema & Type Annotations record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_scde_stage: str = "CANCELLED"
    sync_lag_scde: float = 23.3
    cal_scde_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "scde", "ics_feed_entry"])
    cal_scde_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_scde(self, weight: float = 1.18) -> float:
        """Evaluate scde weighted sync_lag score for IcsFeedEntry."""
        cal_scde_ics_fe_raw = (self.sync_lag_scde * weight) + 2.3
        cal_scde_ics_fe_clamped = max(21.0, min(124.0, cal_scde_ics_fe_raw))
        return round(cal_scde_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry schema_definitions invariants and sync_lag bounds [21.0, 124.0]."""
        cal_scde_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_scde_ics_fe_issues.append("CAL-scde-04: missing ics_feed_entry_id")
        if self.sync_lag_scde < 21.0 or self.sync_lag_scde > 124.0:
            cal_scde_ics_fe_issues.append(f"CAL-scde-04: sync_lag={self.sync_lag_scde} outside [21.0, 124.0]")
        if self.calendar_events_scde_stage not in CAL_SCHEMA_DEFINITIONS_STATES:
            cal_scde_ics_fe_issues.append(f"CAL-scde-04: invalid stage {self.calendar_events_scde_stage}")
        return len(cal_scde_ics_fe_issues) == 0, cal_scde_ics_fe_issues


class CalendarEventsSchemaDefinitionsIcsFeedEntryProcessor:
    """Entity Schema & Type Annotations processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 124
    CAL_ICS_FEED_ENTRY_FACTOR = 1.18

    def __init__(self):
        self._cal_scde_ics_fe_registry: Dict[str, CalendarEventsSchemaDefinitionsIcsFeedEntryRecord] = {}
        self._cal_scde_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_scde(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsSchemaDefinitionsIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in schema_definitions."""
        cal_scde_ics_fe_rec = CalendarEventsSchemaDefinitionsIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_scde_stage=stage,
            sync_lag_scde=float(value),
        )
        self._cal_scde_ics_fe_registry[rec_id] = cal_scde_ics_fe_rec
        self._cal_scde_ics_fe_audit.append(f"CAL:scde:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_scde_ics_fe_rec

    def audit_ics_feed_entry_drift(self, cal_scde_ics_fe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IcsFeedEntry threshold drift and integrity digest."""
        cal_scde_ics_fe_breaches = [x for x in cal_scde_ics_fe_obs if x < 21.0 or x > 124.0]
        cal_scde_ics_fe_digest_src = f"CAL:scde:IcsFeedEntry:{len(cal_scde_ics_fe_obs)}:{len(cal_scde_ics_fe_breaches)}"
        cal_scde_ics_fe_digest = hashlib.sha256(cal_scde_ics_fe_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_scde_ics_fe_ratio = round(len(cal_scde_ics_fe_breaches) / float(len(cal_scde_ics_fe_obs)), 4) if cal_scde_ics_fe_obs else 0.0
        return {
            "entity": "IcsFeedEntry",
            "total": len(cal_scde_ics_fe_obs),
            "breaches": len(cal_scde_ics_fe_breaches),
            "breach_ratio": cal_scde_ics_fe_ratio,
            "digest": cal_scde_ics_fe_digest,
        }

    def filter_ics_feed_entry_above_scde(self, min_sync_lag: float = 31.5) -> List[CalendarEventsSchemaDefinitionsIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in schema_definitions where sync_lag_scde >= threshold."""
        return [r for r in self._cal_scde_ics_fe_registry.values() if r.sync_lag_scde >= min_sync_lag]

    def export_ics_feed_entry_snapshot_scde(self) -> str:
        """Serialize IcsFeedEntry schema_definitions registry state as JSON snapshot."""
        cal_scde_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_scde_stage,
                "sync_lag": r.sync_lag_scde,
                "score": r.compute_ics_feed_entry_score_scde(),
            }
            for r in self._cal_scde_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "schema_definitions", "entity": "IcsFeedEntry", "rows": cal_scde_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsSchemaDefinitionsHolidayBlockRecord:
    """Entity Schema & Type Annotations record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_scde_stage: str = "SCHEDULED"
    slot_density_scde: float = 8.9
    cal_scde_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "scde", "holiday_block"])
    cal_scde_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_scde(self, weight: float = 1.35) -> float:
        """Evaluate scde weighted slot_density score for HolidayBlock."""
        cal_scde_holida_raw = (self.slot_density_scde * weight) + 1.9
        cal_scde_holida_clamped = max(7.0, min(153.0, cal_scde_holida_raw))
        return round(cal_scde_holida_clamped, 4)

    def validate_holiday_block_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock schema_definitions invariants and slot_density bounds [7.0, 153.0]."""
        cal_scde_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_scde_holida_issues.append("CAL-scde-05: missing holiday_block_id")
        if self.slot_density_scde < 7.0 or self.slot_density_scde > 153.0:
            cal_scde_holida_issues.append(f"CAL-scde-05: slot_density={self.slot_density_scde} outside [7.0, 153.0]")
        if self.calendar_events_scde_stage not in CAL_SCHEMA_DEFINITIONS_STATES:
            cal_scde_holida_issues.append(f"CAL-scde-05: invalid stage {self.calendar_events_scde_stage}")
        return len(cal_scde_holida_issues) == 0, cal_scde_holida_issues


class CalendarEventsSchemaDefinitionsHolidayBlockProcessor:
    """Entity Schema & Type Annotations processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 153
    CAL_HOLIDAY_BLOCK_FACTOR = 1.35

    def __init__(self):
        self._cal_scde_holida_registry: Dict[str, CalendarEventsSchemaDefinitionsHolidayBlockRecord] = {}
        self._cal_scde_holida_audit: List[str] = []

    def upsert_holiday_block_scde(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsSchemaDefinitionsHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in schema_definitions."""
        cal_scde_holida_rec = CalendarEventsSchemaDefinitionsHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_scde_stage=stage,
            slot_density_scde=float(value),
        )
        self._cal_scde_holida_registry[rec_id] = cal_scde_holida_rec
        self._cal_scde_holida_audit.append(f"CAL:scde:HolidayBlock:{rec_id}={value:.2f}")
        return cal_scde_holida_rec

    def entropy_holiday_block_buckets(self, cal_scde_holida_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for HolidayBlock."""
        if not cal_scde_holida_points:
            return {"entity": "HolidayBlock", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        cal_scde_holida_lo, cal_scde_holida_hi = min(cal_scde_holida_points), max(cal_scde_holida_points)
        cal_scde_holida_span = (cal_scde_holida_hi - cal_scde_holida_lo) or 1.0
        cal_scde_holida_hist = [0] * bins
        for cal_scde_holida_p in cal_scde_holida_points:
            cal_scde_holida_bi = min(bins - 1, int(((cal_scde_holida_p - cal_scde_holida_lo) / cal_scde_holida_span) * bins))
            cal_scde_holida_hist[cal_scde_holida_bi] += 1
        cal_scde_holida_tot = float(len(cal_scde_holida_points))
        cal_scde_holida_ent = -sum((c / cal_scde_holida_tot) * math.log2(c / cal_scde_holida_tot) for c in cal_scde_holida_hist if c > 0)
        return {
            "entity": "HolidayBlock",
            "bins": cal_scde_holida_hist,
            "entropy": round(cal_scde_holida_ent, 4),
        }

    def filter_holiday_block_above_scde(self, min_slot_density: float = 21.0) -> List[CalendarEventsSchemaDefinitionsHolidayBlockRecord]:
        """Return HolidayBlock records in schema_definitions where slot_density_scde >= threshold."""
        return [r for r in self._cal_scde_holida_registry.values() if r.slot_density_scde >= min_slot_density]

    def export_holiday_block_snapshot_scde(self) -> str:
        """Serialize HolidayBlock schema_definitions registry state as JSON snapshot."""
        cal_scde_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_scde_stage,
                "slot_density": r.slot_density_scde,
                "score": r.compute_holiday_block_score_scde(),
            }
            for r in self._cal_scde_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "schema_definitions", "entity": "HolidayBlock", "rows": cal_scde_holida_rows}, indent=2)

@dataclass
class CalendarEventsSchemaDefinitionsReminderHookRecord:
    """Entity Schema & Type Annotations record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_scde_stage: str = "CONFIRMED"
    overlap_count_scde: float = 19.5
    cal_scde_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "scde", "reminder_hook"])
    cal_scde_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_scde(self, weight: float = 1.52) -> float:
        """Evaluate scde weighted overlap_count score for ReminderHook."""
        cal_scde_remind_raw = (self.overlap_count_scde * weight) + 1.5
        cal_scde_remind_clamped = max(18.0, min(182.0, cal_scde_remind_raw))
        return round(cal_scde_remind_clamped, 4)

    def validate_reminder_hook_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook schema_definitions invariants and overlap_count bounds [18.0, 182.0]."""
        cal_scde_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_scde_remind_issues.append("CAL-scde-06: missing reminder_hook_id")
        if self.overlap_count_scde < 18.0 or self.overlap_count_scde > 182.0:
            cal_scde_remind_issues.append(f"CAL-scde-06: overlap_count={self.overlap_count_scde} outside [18.0, 182.0]")
        if self.calendar_events_scde_stage not in CAL_SCHEMA_DEFINITIONS_STATES:
            cal_scde_remind_issues.append(f"CAL-scde-06: invalid stage {self.calendar_events_scde_stage}")
        return len(cal_scde_remind_issues) == 0, cal_scde_remind_issues


class CalendarEventsSchemaDefinitionsReminderHookProcessor:
    """Entity Schema & Type Annotations processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 182
    CAL_REMINDER_HOOK_FACTOR = 1.52

    def __init__(self):
        self._cal_scde_remind_registry: Dict[str, CalendarEventsSchemaDefinitionsReminderHookRecord] = {}
        self._cal_scde_remind_audit: List[str] = []

    def upsert_reminder_hook_scde(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsSchemaDefinitionsReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in schema_definitions."""
        cal_scde_remind_rec = CalendarEventsSchemaDefinitionsReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_scde_stage=stage,
            overlap_count_scde=float(value),
        )
        self._cal_scde_remind_registry[rec_id] = cal_scde_remind_rec
        self._cal_scde_remind_audit.append(f"CAL:scde:ReminderHook:{rec_id}={value:.2f}")
        return cal_scde_remind_rec

    def evaluate_reminder_hook_cohort(self, cal_scde_remind_samples: List[float]) -> Dict[str, Any]:
        """Compute ReminderHook cohort dispersion and z-score outlier count."""
        if not cal_scde_remind_samples:
            return {"entity": "ReminderHook", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        cal_scde_remind_scaled = [round((v * self.CAL_REMINDER_HOOK_FACTOR) + 1.5, 4) for v in cal_scde_remind_samples]
        cal_scde_remind_n = len(cal_scde_remind_scaled)
        cal_scde_remind_mean = sum(cal_scde_remind_scaled) / float(cal_scde_remind_n)
        cal_scde_remind_var = sum((x - cal_scde_remind_mean) ** 2 for x in cal_scde_remind_scaled) / float(cal_scde_remind_n)
        cal_scde_remind_std = math.sqrt(cal_scde_remind_var) or 1e-6
        cal_scde_remind_outliers = sum(1 for x in cal_scde_remind_scaled if abs(x - cal_scde_remind_mean) > 2.0 * cal_scde_remind_std)
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "count": cal_scde_remind_n,
            "mean": round(cal_scde_remind_mean, 4),
            "std_dev": round(cal_scde_remind_std, 4),
            "outliers": cal_scde_remind_outliers,
        }

    def filter_reminder_hook_above_scde(self, min_overlap_count: float = 35.5) -> List[CalendarEventsSchemaDefinitionsReminderHookRecord]:
        """Return ReminderHook records in schema_definitions where overlap_count_scde >= threshold."""
        return [r for r in self._cal_scde_remind_registry.values() if r.overlap_count_scde >= min_overlap_count]

    def export_reminder_hook_snapshot_scde(self) -> str:
        """Serialize ReminderHook schema_definitions registry state as JSON snapshot."""
        cal_scde_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_scde_stage,
                "overlap_count": r.overlap_count_scde,
                "score": r.compute_reminder_hook_score_scde(),
            }
            for r in self._cal_scde_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "schema_definitions", "entity": "ReminderHook", "rows": cal_scde_remind_rows}, indent=2)
