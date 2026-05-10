"""Enterprise LMS Calendar Events: Business Invariant Validator.

Domain Code: CAL | Module: calendar_events.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_VALIDATION_PIPELINE_VERSION = "2.6.5"
CAL_VALIDATION_PIPELINE_SEED = 165
CAL_VALIDATION_PIPELINE_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_VALIDATION_PIPELINE_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsValidationPipelineDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.4
    overlap_count: float = 1.75
    lead_minutes: float = 85.0
    sync_lag: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_validation_pipeline_165"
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

class CalendarEventsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 265):
        self.capacity = capacity
        self._calendar_events_validation_pipeline_items: Dict[str, CalendarEventsValidationPipelineDescriptor] = {}
        self._calendar_events_validation_pipeline_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsValidationPipelineDescriptor) -> CalendarEventsValidationPipelineDescriptor:
        """Register TermMilestone descriptor inside Calendar Events validation_pipeline."""
        uid = item.calendar_events_uid
        self._calendar_events_validation_pipeline_items[uid] = item
        self._calendar_events_validation_pipeline_events.append(f"CAL:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_validation_pipeline_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "validation_pipeline", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "validation_pipeline",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsValidationPipelineTermMilestoneRecord:
    """Business Invariant Validator record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_vapi_stage: str = "SCHEDULED"
    slot_density_vapi: float = 18.5
    cal_vapi_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "vapi", "term_milestone"])
    cal_vapi_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_vapi(self, weight: float = 1.8) -> float:
        """Evaluate vapi weighted slot_density score for TermMilestone."""
        cal_vapi_term_m_raw = (self.slot_density_vapi * weight) + 2.5
        cal_vapi_term_m_clamped = max(16.0, min(65.0, cal_vapi_term_m_raw))
        return round(cal_vapi_term_m_clamped, 4)

    def validate_term_milestone_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone validation_pipeline invariants and slot_density bounds [16.0, 65.0]."""
        cal_vapi_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_vapi_term_m_issues.append("CAL-vapi-01: missing term_milestone_id")
        if self.slot_density_vapi < 16.0 or self.slot_density_vapi > 65.0:
            cal_vapi_term_m_issues.append(f"CAL-vapi-01: slot_density={self.slot_density_vapi} outside [16.0, 65.0]")
        if self.calendar_events_vapi_stage not in CAL_VALIDATION_PIPELINE_STATES:
            cal_vapi_term_m_issues.append(f"CAL-vapi-01: invalid stage {self.calendar_events_vapi_stage}")
        return len(cal_vapi_term_m_issues) == 0, cal_vapi_term_m_issues


class CalendarEventsValidationPipelineTermMilestoneProcessor:
    """Business Invariant Validator processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 65
    CAL_TERM_MILESTONE_FACTOR = 1.8

    def __init__(self):
        self._cal_vapi_term_m_registry: Dict[str, CalendarEventsValidationPipelineTermMilestoneRecord] = {}
        self._cal_vapi_term_m_audit: List[str] = []

    def upsert_term_milestone_vapi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsValidationPipelineTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in validation_pipeline."""
        cal_vapi_term_m_rec = CalendarEventsValidationPipelineTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_vapi_stage=stage,
            slot_density_vapi=float(value),
        )
        self._cal_vapi_term_m_registry[rec_id] = cal_vapi_term_m_rec
        self._cal_vapi_term_m_audit.append(f"CAL:vapi:TermMilestone:{rec_id}={value:.2f}")
        return cal_vapi_term_m_rec

    def entropy_term_milestone_buckets(self, cal_vapi_term_m_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TermMilestone."""
        if not cal_vapi_term_m_points:
            return {"entity": "TermMilestone", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cal_vapi_term_m_lo, cal_vapi_term_m_hi = min(cal_vapi_term_m_points), max(cal_vapi_term_m_points)
        cal_vapi_term_m_span = (cal_vapi_term_m_hi - cal_vapi_term_m_lo) or 1.0
        cal_vapi_term_m_hist = [0] * bins
        for cal_vapi_term_m_p in cal_vapi_term_m_points:
            cal_vapi_term_m_bi = min(bins - 1, int(((cal_vapi_term_m_p - cal_vapi_term_m_lo) / cal_vapi_term_m_span) * bins))
            cal_vapi_term_m_hist[cal_vapi_term_m_bi] += 1
        cal_vapi_term_m_tot = float(len(cal_vapi_term_m_points))
        cal_vapi_term_m_ent = -sum((c / cal_vapi_term_m_tot) * math.log2(c / cal_vapi_term_m_tot) for c in cal_vapi_term_m_hist if c > 0)
        return {
            "entity": "TermMilestone",
            "bins": cal_vapi_term_m_hist,
            "entropy": round(cal_vapi_term_m_ent, 4),
        }

    def filter_term_milestone_above_vapi(self, min_slot_density: float = 16.0) -> List[CalendarEventsValidationPipelineTermMilestoneRecord]:
        """Return TermMilestone records in validation_pipeline where slot_density_vapi >= threshold."""
        return [r for r in self._cal_vapi_term_m_registry.values() if r.slot_density_vapi >= min_slot_density]

    def export_term_milestone_snapshot_vapi(self) -> str:
        """Serialize TermMilestone validation_pipeline registry state as JSON snapshot."""
        cal_vapi_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_vapi_stage,
                "slot_density": r.slot_density_vapi,
                "score": r.compute_term_milestone_score_vapi(),
            }
            for r in self._cal_vapi_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "validation_pipeline", "entity": "TermMilestone", "rows": cal_vapi_term_m_rows}, indent=2)

@dataclass
class CalendarEventsValidationPipelineLectureSlotRecord:
    """Business Invariant Validator record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_vapi_stage: str = "CONFIRMED"
    overlap_count_vapi: float = 2.2
    cal_vapi_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "vapi", "lecture_slot"])
    cal_vapi_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_vapi(self, weight: float = 1.12) -> float:
        """Evaluate vapi weighted overlap_count score for LectureSlot."""
        cal_vapi_lectur_raw = (self.overlap_count_vapi * weight) + 0.2
        cal_vapi_lectur_clamped = max(2.0, min(94.0, cal_vapi_lectur_raw))
        return round(cal_vapi_lectur_clamped, 4)

    def validate_lecture_slot_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot validation_pipeline invariants and overlap_count bounds [2.0, 94.0]."""
        cal_vapi_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_vapi_lectur_issues.append("CAL-vapi-02: missing lecture_slot_id")
        if self.overlap_count_vapi < 2.0 or self.overlap_count_vapi > 94.0:
            cal_vapi_lectur_issues.append(f"CAL-vapi-02: overlap_count={self.overlap_count_vapi} outside [2.0, 94.0]")
        if self.calendar_events_vapi_stage not in CAL_VALIDATION_PIPELINE_STATES:
            cal_vapi_lectur_issues.append(f"CAL-vapi-02: invalid stage {self.calendar_events_vapi_stage}")
        return len(cal_vapi_lectur_issues) == 0, cal_vapi_lectur_issues


class CalendarEventsValidationPipelineLectureSlotProcessor:
    """Business Invariant Validator processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 94
    CAL_LECTURE_SLOT_FACTOR = 1.12

    def __init__(self):
        self._cal_vapi_lectur_registry: Dict[str, CalendarEventsValidationPipelineLectureSlotRecord] = {}
        self._cal_vapi_lectur_audit: List[str] = []

    def upsert_lecture_slot_vapi(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsValidationPipelineLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in validation_pipeline."""
        cal_vapi_lectur_rec = CalendarEventsValidationPipelineLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_vapi_stage=stage,
            overlap_count_vapi=float(value),
        )
        self._cal_vapi_lectur_registry[rec_id] = cal_vapi_lectur_rec
        self._cal_vapi_lectur_audit.append(f"CAL:vapi:LectureSlot:{rec_id}={value:.2f}")
        return cal_vapi_lectur_rec

    def evaluate_lecture_slot_cohort(self, cal_vapi_lectur_samples: List[float]) -> Dict[str, Any]:
        """Compute LectureSlot cohort dispersion and z-score outlier count."""
        if not cal_vapi_lectur_samples:
            return {"entity": "LectureSlot", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        cal_vapi_lectur_scaled = [round((v * self.CAL_LECTURE_SLOT_FACTOR) + 0.2, 4) for v in cal_vapi_lectur_samples]
        cal_vapi_lectur_n = len(cal_vapi_lectur_scaled)
        cal_vapi_lectur_mean = sum(cal_vapi_lectur_scaled) / float(cal_vapi_lectur_n)
        cal_vapi_lectur_var = sum((x - cal_vapi_lectur_mean) ** 2 for x in cal_vapi_lectur_scaled) / float(cal_vapi_lectur_n)
        cal_vapi_lectur_std = math.sqrt(cal_vapi_lectur_var) or 1e-6
        cal_vapi_lectur_outliers = sum(1 for x in cal_vapi_lectur_scaled if abs(x - cal_vapi_lectur_mean) > 2.0 * cal_vapi_lectur_std)
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "count": cal_vapi_lectur_n,
            "mean": round(cal_vapi_lectur_mean, 4),
            "std_dev": round(cal_vapi_lectur_std, 4),
            "outliers": cal_vapi_lectur_outliers,
        }

    def filter_lecture_slot_above_vapi(self, min_overlap_count: float = 5.5) -> List[CalendarEventsValidationPipelineLectureSlotRecord]:
        """Return LectureSlot records in validation_pipeline where overlap_count_vapi >= threshold."""
        return [r for r in self._cal_vapi_lectur_registry.values() if r.overlap_count_vapi >= min_overlap_count]

    def export_lecture_slot_snapshot_vapi(self) -> str:
        """Serialize LectureSlot validation_pipeline registry state as JSON snapshot."""
        cal_vapi_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_vapi_stage,
                "overlap_count": r.overlap_count_vapi,
                "score": r.compute_lecture_slot_score_vapi(),
            }
            for r in self._cal_vapi_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "validation_pipeline", "entity": "LectureSlot", "rows": cal_vapi_lectur_rows}, indent=2)

@dataclass
class CalendarEventsValidationPipelineConflictWindowRecord:
    """Business Invariant Validator record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_vapi_stage: str = "RESCHEDULED"
    lead_minutes_vapi: float = 15.6
    cal_vapi_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "vapi", "conflict_window"])
    cal_vapi_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_vapi(self, weight: float = 1.29) -> float:
        """Evaluate vapi weighted lead_minutes score for ConflictWindow."""
        cal_vapi_confli_raw = (self.lead_minutes_vapi * weight) + 2.6
        cal_vapi_confli_clamped = max(13.0, min(123.0, cal_vapi_confli_raw))
        return round(cal_vapi_confli_clamped, 4)

    def validate_conflict_window_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow validation_pipeline invariants and lead_minutes bounds [13.0, 123.0]."""
        cal_vapi_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_vapi_confli_issues.append("CAL-vapi-03: missing conflict_window_id")
        if self.lead_minutes_vapi < 13.0 or self.lead_minutes_vapi > 123.0:
            cal_vapi_confli_issues.append(f"CAL-vapi-03: lead_minutes={self.lead_minutes_vapi} outside [13.0, 123.0]")
        if self.calendar_events_vapi_stage not in CAL_VALIDATION_PIPELINE_STATES:
            cal_vapi_confli_issues.append(f"CAL-vapi-03: invalid stage {self.calendar_events_vapi_stage}")
        return len(cal_vapi_confli_issues) == 0, cal_vapi_confli_issues


class CalendarEventsValidationPipelineConflictWindowProcessor:
    """Business Invariant Validator processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 123
    CAL_CONFLICT_WINDOW_FACTOR = 1.29

    def __init__(self):
        self._cal_vapi_confli_registry: Dict[str, CalendarEventsValidationPipelineConflictWindowRecord] = {}
        self._cal_vapi_confli_audit: List[str] = []

    def upsert_conflict_window_vapi(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsValidationPipelineConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in validation_pipeline."""
        cal_vapi_confli_rec = CalendarEventsValidationPipelineConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_vapi_stage=stage,
            lead_minutes_vapi=float(value),
        )
        self._cal_vapi_confli_registry[rec_id] = cal_vapi_confli_rec
        self._cal_vapi_confli_audit.append(f"CAL:vapi:ConflictWindow:{rec_id}={value:.2f}")
        return cal_vapi_confli_rec

    def smooth_conflict_window_series(self, cal_vapi_confli_series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over ConflictWindow lead_minutes time series."""
        if not cal_vapi_confli_series:
            return {"entity": "ConflictWindow", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        cal_vapi_confli_ema = cal_vapi_confli_series[0] * self.CAL_CONFLICT_WINDOW_FACTOR
        cal_vapi_confli_prev = cal_vapi_confli_ema
        for cal_vapi_confli_pt in cal_vapi_confli_series[1:]:
            cal_vapi_confli_prev = cal_vapi_confli_ema
            cal_vapi_confli_adj = (cal_vapi_confli_pt * self.CAL_CONFLICT_WINDOW_FACTOR) + 2.6
            cal_vapi_confli_ema = (alpha * cal_vapi_confli_adj) + ((1.0 - alpha) * cal_vapi_confli_ema)
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "ema": round(cal_vapi_confli_ema, 4),
            "slope": round(cal_vapi_confli_ema - cal_vapi_confli_prev, 4),
        }

    def filter_conflict_window_above_vapi(self, min_lead_minutes: float = 20.0) -> List[CalendarEventsValidationPipelineConflictWindowRecord]:
        """Return ConflictWindow records in validation_pipeline where lead_minutes_vapi >= threshold."""
        return [r for r in self._cal_vapi_confli_registry.values() if r.lead_minutes_vapi >= min_lead_minutes]

    def export_conflict_window_snapshot_vapi(self) -> str:
        """Serialize ConflictWindow validation_pipeline registry state as JSON snapshot."""
        cal_vapi_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_vapi_stage,
                "lead_minutes": r.lead_minutes_vapi,
                "score": r.compute_conflict_window_score_vapi(),
            }
            for r in self._cal_vapi_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "validation_pipeline", "entity": "ConflictWindow", "rows": cal_vapi_confli_rows}, indent=2)

@dataclass
class CalendarEventsValidationPipelineIcsFeedEntryRecord:
    """Business Invariant Validator record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_vapi_stage: str = "CANCELLED"
    sync_lag_vapi: float = 24.3
    cal_vapi_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "vapi", "ics_feed_entry"])
    cal_vapi_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_vapi(self, weight: float = 1.46) -> float:
        """Evaluate vapi weighted sync_lag score for IcsFeedEntry."""
        cal_vapi_ics_fe_raw = (self.sync_lag_vapi * weight) + 0.3
        cal_vapi_ics_fe_clamped = max(24.0, min(152.0, cal_vapi_ics_fe_raw))
        return round(cal_vapi_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry validation_pipeline invariants and sync_lag bounds [24.0, 152.0]."""
        cal_vapi_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_vapi_ics_fe_issues.append("CAL-vapi-04: missing ics_feed_entry_id")
        if self.sync_lag_vapi < 24.0 or self.sync_lag_vapi > 152.0:
            cal_vapi_ics_fe_issues.append(f"CAL-vapi-04: sync_lag={self.sync_lag_vapi} outside [24.0, 152.0]")
        if self.calendar_events_vapi_stage not in CAL_VALIDATION_PIPELINE_STATES:
            cal_vapi_ics_fe_issues.append(f"CAL-vapi-04: invalid stage {self.calendar_events_vapi_stage}")
        return len(cal_vapi_ics_fe_issues) == 0, cal_vapi_ics_fe_issues


class CalendarEventsValidationPipelineIcsFeedEntryProcessor:
    """Business Invariant Validator processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 152
    CAL_ICS_FEED_ENTRY_FACTOR = 1.46

    def __init__(self):
        self._cal_vapi_ics_fe_registry: Dict[str, CalendarEventsValidationPipelineIcsFeedEntryRecord] = {}
        self._cal_vapi_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_vapi(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsValidationPipelineIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in validation_pipeline."""
        cal_vapi_ics_fe_rec = CalendarEventsValidationPipelineIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_vapi_stage=stage,
            sync_lag_vapi=float(value),
        )
        self._cal_vapi_ics_fe_registry[rec_id] = cal_vapi_ics_fe_rec
        self._cal_vapi_ics_fe_audit.append(f"CAL:vapi:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_vapi_ics_fe_rec

    def quantiles_ics_feed_entry_band(self, cal_vapi_ics_fe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IcsFeedEntry sync_lag."""
        if not cal_vapi_ics_fe_values:
            return {"entity": "IcsFeedEntry", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_vapi_ics_fe_sorted = sorted(round(v * self.CAL_ICS_FEED_ENTRY_FACTOR + 0.3, 4) for v in cal_vapi_ics_fe_values)
        cal_vapi_ics_fe_k = len(cal_vapi_ics_fe_sorted) - 1
        cal_vapi_ics_fe_p25 = cal_vapi_ics_fe_sorted[int(0.25 * cal_vapi_ics_fe_k)]
        cal_vapi_ics_fe_p50 = cal_vapi_ics_fe_sorted[int(0.50 * cal_vapi_ics_fe_k)]
        cal_vapi_ics_fe_p90 = cal_vapi_ics_fe_sorted[int(0.90 * cal_vapi_ics_fe_k)]
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "p25": cal_vapi_ics_fe_p25,
            "p50": cal_vapi_ics_fe_p50,
            "p90": cal_vapi_ics_fe_p90,
        }

    def filter_ics_feed_entry_above_vapi(self, min_sync_lag: float = 34.5) -> List[CalendarEventsValidationPipelineIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in validation_pipeline where sync_lag_vapi >= threshold."""
        return [r for r in self._cal_vapi_ics_fe_registry.values() if r.sync_lag_vapi >= min_sync_lag]

    def export_ics_feed_entry_snapshot_vapi(self) -> str:
        """Serialize IcsFeedEntry validation_pipeline registry state as JSON snapshot."""
        cal_vapi_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_vapi_stage,
                "sync_lag": r.sync_lag_vapi,
                "score": r.compute_ics_feed_entry_score_vapi(),
            }
            for r in self._cal_vapi_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "validation_pipeline", "entity": "IcsFeedEntry", "rows": cal_vapi_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsValidationPipelineHolidayBlockRecord:
    """Business Invariant Validator record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_vapi_stage: str = "SCHEDULED"
    slot_density_vapi: float = 12.7
    cal_vapi_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "vapi", "holiday_block"])
    cal_vapi_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_vapi(self, weight: float = 1.63) -> float:
        """Evaluate vapi weighted slot_density score for HolidayBlock."""
        cal_vapi_holida_raw = (self.slot_density_vapi * weight) + 2.7
        cal_vapi_holida_clamped = max(10.0, min(181.0, cal_vapi_holida_raw))
        return round(cal_vapi_holida_clamped, 4)

    def validate_holiday_block_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock validation_pipeline invariants and slot_density bounds [10.0, 181.0]."""
        cal_vapi_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_vapi_holida_issues.append("CAL-vapi-05: missing holiday_block_id")
        if self.slot_density_vapi < 10.0 or self.slot_density_vapi > 181.0:
            cal_vapi_holida_issues.append(f"CAL-vapi-05: slot_density={self.slot_density_vapi} outside [10.0, 181.0]")
        if self.calendar_events_vapi_stage not in CAL_VALIDATION_PIPELINE_STATES:
            cal_vapi_holida_issues.append(f"CAL-vapi-05: invalid stage {self.calendar_events_vapi_stage}")
        return len(cal_vapi_holida_issues) == 0, cal_vapi_holida_issues


class CalendarEventsValidationPipelineHolidayBlockProcessor:
    """Business Invariant Validator processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 181
    CAL_HOLIDAY_BLOCK_FACTOR = 1.63

    def __init__(self):
        self._cal_vapi_holida_registry: Dict[str, CalendarEventsValidationPipelineHolidayBlockRecord] = {}
        self._cal_vapi_holida_audit: List[str] = []

    def upsert_holiday_block_vapi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsValidationPipelineHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in validation_pipeline."""
        cal_vapi_holida_rec = CalendarEventsValidationPipelineHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_vapi_stage=stage,
            slot_density_vapi=float(value),
        )
        self._cal_vapi_holida_registry[rec_id] = cal_vapi_holida_rec
        self._cal_vapi_holida_audit.append(f"CAL:vapi:HolidayBlock:{rec_id}={value:.2f}")
        return cal_vapi_holida_rec

    def audit_holiday_block_drift(self, cal_vapi_holida_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HolidayBlock threshold drift and integrity digest."""
        cal_vapi_holida_breaches = [x for x in cal_vapi_holida_obs if x < 10.0 or x > 181.0]
        cal_vapi_holida_digest_src = f"CAL:vapi:HolidayBlock:{len(cal_vapi_holida_obs)}:{len(cal_vapi_holida_breaches)}"
        cal_vapi_holida_digest = hashlib.sha256(cal_vapi_holida_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_vapi_holida_ratio = round(len(cal_vapi_holida_breaches) / float(len(cal_vapi_holida_obs)), 4) if cal_vapi_holida_obs else 0.0
        return {
            "entity": "HolidayBlock",
            "total": len(cal_vapi_holida_obs),
            "breaches": len(cal_vapi_holida_breaches),
            "breach_ratio": cal_vapi_holida_ratio,
            "digest": cal_vapi_holida_digest,
        }

    def filter_holiday_block_above_vapi(self, min_slot_density: float = 24.0) -> List[CalendarEventsValidationPipelineHolidayBlockRecord]:
        """Return HolidayBlock records in validation_pipeline where slot_density_vapi >= threshold."""
        return [r for r in self._cal_vapi_holida_registry.values() if r.slot_density_vapi >= min_slot_density]

    def export_holiday_block_snapshot_vapi(self) -> str:
        """Serialize HolidayBlock validation_pipeline registry state as JSON snapshot."""
        cal_vapi_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_vapi_stage,
                "slot_density": r.slot_density_vapi,
                "score": r.compute_holiday_block_score_vapi(),
            }
            for r in self._cal_vapi_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "validation_pipeline", "entity": "HolidayBlock", "rows": cal_vapi_holida_rows}, indent=2)

@dataclass
class CalendarEventsValidationPipelineReminderHookRecord:
    """Business Invariant Validator record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_vapi_stage: str = "CONFIRMED"
    overlap_count_vapi: float = 21.4
    cal_vapi_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "vapi", "reminder_hook"])
    cal_vapi_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_vapi(self, weight: float = 1.8) -> float:
        """Evaluate vapi weighted overlap_count score for ReminderHook."""
        cal_vapi_remind_raw = (self.overlap_count_vapi * weight) + 0.4
        cal_vapi_remind_clamped = max(21.0, min(60.0, cal_vapi_remind_raw))
        return round(cal_vapi_remind_clamped, 4)

    def validate_reminder_hook_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook validation_pipeline invariants and overlap_count bounds [21.0, 60.0]."""
        cal_vapi_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_vapi_remind_issues.append("CAL-vapi-06: missing reminder_hook_id")
        if self.overlap_count_vapi < 21.0 or self.overlap_count_vapi > 60.0:
            cal_vapi_remind_issues.append(f"CAL-vapi-06: overlap_count={self.overlap_count_vapi} outside [21.0, 60.0]")
        if self.calendar_events_vapi_stage not in CAL_VALIDATION_PIPELINE_STATES:
            cal_vapi_remind_issues.append(f"CAL-vapi-06: invalid stage {self.calendar_events_vapi_stage}")
        return len(cal_vapi_remind_issues) == 0, cal_vapi_remind_issues


class CalendarEventsValidationPipelineReminderHookProcessor:
    """Business Invariant Validator processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 60
    CAL_REMINDER_HOOK_FACTOR = 1.8

    def __init__(self):
        self._cal_vapi_remind_registry: Dict[str, CalendarEventsValidationPipelineReminderHookRecord] = {}
        self._cal_vapi_remind_audit: List[str] = []

    def upsert_reminder_hook_vapi(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsValidationPipelineReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in validation_pipeline."""
        cal_vapi_remind_rec = CalendarEventsValidationPipelineReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_vapi_stage=stage,
            overlap_count_vapi=float(value),
        )
        self._cal_vapi_remind_registry[rec_id] = cal_vapi_remind_rec
        self._cal_vapi_remind_audit.append(f"CAL:vapi:ReminderHook:{rec_id}={value:.2f}")
        return cal_vapi_remind_rec

    def entropy_reminder_hook_buckets(self, cal_vapi_remind_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReminderHook."""
        if not cal_vapi_remind_points:
            return {"entity": "ReminderHook", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cal_vapi_remind_lo, cal_vapi_remind_hi = min(cal_vapi_remind_points), max(cal_vapi_remind_points)
        cal_vapi_remind_span = (cal_vapi_remind_hi - cal_vapi_remind_lo) or 1.0
        cal_vapi_remind_hist = [0] * bins
        for cal_vapi_remind_p in cal_vapi_remind_points:
            cal_vapi_remind_bi = min(bins - 1, int(((cal_vapi_remind_p - cal_vapi_remind_lo) / cal_vapi_remind_span) * bins))
            cal_vapi_remind_hist[cal_vapi_remind_bi] += 1
        cal_vapi_remind_tot = float(len(cal_vapi_remind_points))
        cal_vapi_remind_ent = -sum((c / cal_vapi_remind_tot) * math.log2(c / cal_vapi_remind_tot) for c in cal_vapi_remind_hist if c > 0)
        return {
            "entity": "ReminderHook",
            "bins": cal_vapi_remind_hist,
            "entropy": round(cal_vapi_remind_ent, 4),
        }

    def filter_reminder_hook_above_vapi(self, min_overlap_count: float = 38.5) -> List[CalendarEventsValidationPipelineReminderHookRecord]:
        """Return ReminderHook records in validation_pipeline where overlap_count_vapi >= threshold."""
        return [r for r in self._cal_vapi_remind_registry.values() if r.overlap_count_vapi >= min_overlap_count]

    def export_reminder_hook_snapshot_vapi(self) -> str:
        """Serialize ReminderHook validation_pipeline registry state as JSON snapshot."""
        cal_vapi_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_vapi_stage,
                "overlap_count": r.overlap_count_vapi,
                "score": r.compute_reminder_hook_score_vapi(),
            }
            for r in self._cal_vapi_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "validation_pipeline", "entity": "ReminderHook", "rows": cal_vapi_remind_rows}, indent=2)
