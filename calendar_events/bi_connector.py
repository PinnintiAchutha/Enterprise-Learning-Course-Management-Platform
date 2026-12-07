"""Enterprise LMS Calendar Events: Business Intelligence Data Connector.

Domain Code: CAL | Module: calendar_events.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_BI_CONNECTOR_VERSION = "2.6.3"
CAL_BI_CONNECTOR_SEED = 263
CAL_BI_CONNECTOR_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_BI_CONNECTOR_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsBiConnectorDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.38
    overlap_count: float = 2.15
    lead_minutes: float = 93.0
    sync_lag: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_bi_connector_263"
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

class CalendarEventsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 363):
        self.capacity = capacity
        self._calendar_events_bi_connector_items: Dict[str, CalendarEventsBiConnectorDescriptor] = {}
        self._calendar_events_bi_connector_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsBiConnectorDescriptor) -> CalendarEventsBiConnectorDescriptor:
        """Register TermMilestone descriptor inside Calendar Events bi_connector."""
        uid = item.calendar_events_uid
        self._calendar_events_bi_connector_items[uid] = item
        self._calendar_events_bi_connector_events.append(f"CAL:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_bi_connector_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "bi_connector", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "bi_connector",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsBiConnectorTermMilestoneRecord:
    """Business Intelligence Data Connector record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_bico_stage: str = "SCHEDULED"
    slot_density_bico: float = 17.7
    cal_bico_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "bico", "term_milestone"])
    cal_bico_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_bico(self, weight: float = 1.08) -> float:
        """Evaluate bico weighted slot_density score for TermMilestone."""
        cal_bico_term_m_raw = (self.slot_density_bico * weight) + 3.7
        cal_bico_term_m_clamped = max(14.0, min(163.0, cal_bico_term_m_raw))
        return round(cal_bico_term_m_clamped, 4)

    def validate_term_milestone_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone bi_connector invariants and slot_density bounds [14.0, 163.0]."""
        cal_bico_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_bico_term_m_issues.append("CAL-bico-01: missing term_milestone_id")
        if self.slot_density_bico < 14.0 or self.slot_density_bico > 163.0:
            cal_bico_term_m_issues.append(f"CAL-bico-01: slot_density={self.slot_density_bico} outside [14.0, 163.0]")
        if self.calendar_events_bico_stage not in CAL_BI_CONNECTOR_STATES:
            cal_bico_term_m_issues.append(f"CAL-bico-01: invalid stage {self.calendar_events_bico_stage}")
        return len(cal_bico_term_m_issues) == 0, cal_bico_term_m_issues


class CalendarEventsBiConnectorTermMilestoneProcessor:
    """Business Intelligence Data Connector processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 163
    CAL_TERM_MILESTONE_FACTOR = 1.08

    def __init__(self):
        self._cal_bico_term_m_registry: Dict[str, CalendarEventsBiConnectorTermMilestoneRecord] = {}
        self._cal_bico_term_m_audit: List[str] = []

    def upsert_term_milestone_bico(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsBiConnectorTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in bi_connector."""
        cal_bico_term_m_rec = CalendarEventsBiConnectorTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_bico_stage=stage,
            slot_density_bico=float(value),
        )
        self._cal_bico_term_m_registry[rec_id] = cal_bico_term_m_rec
        self._cal_bico_term_m_audit.append(f"CAL:bico:TermMilestone:{rec_id}={value:.2f}")
        return cal_bico_term_m_rec

    def audit_term_milestone_drift(self, cal_bico_term_m_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TermMilestone threshold drift and integrity digest."""
        cal_bico_term_m_breaches = [x for x in cal_bico_term_m_obs if x < 14.0 or x > 163.0]
        cal_bico_term_m_digest_src = f"CAL:bico:TermMilestone:{len(cal_bico_term_m_obs)}:{len(cal_bico_term_m_breaches)}"
        cal_bico_term_m_digest = hashlib.sha256(cal_bico_term_m_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_bico_term_m_ratio = round(len(cal_bico_term_m_breaches) / float(len(cal_bico_term_m_obs)), 4) if cal_bico_term_m_obs else 0.0
        return {
            "entity": "TermMilestone",
            "total": len(cal_bico_term_m_obs),
            "breaches": len(cal_bico_term_m_breaches),
            "breach_ratio": cal_bico_term_m_ratio,
            "digest": cal_bico_term_m_digest,
        }

    def filter_term_milestone_above_bico(self, min_slot_density: float = 14.0) -> List[CalendarEventsBiConnectorTermMilestoneRecord]:
        """Return TermMilestone records in bi_connector where slot_density_bico >= threshold."""
        return [r for r in self._cal_bico_term_m_registry.values() if r.slot_density_bico >= min_slot_density]

    def export_term_milestone_snapshot_bico(self) -> str:
        """Serialize TermMilestone bi_connector registry state as JSON snapshot."""
        cal_bico_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_bico_stage,
                "slot_density": r.slot_density_bico,
                "score": r.compute_term_milestone_score_bico(),
            }
            for r in self._cal_bico_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "bi_connector", "entity": "TermMilestone", "rows": cal_bico_term_m_rows}, indent=2)

@dataclass
class CalendarEventsBiConnectorLectureSlotRecord:
    """Business Intelligence Data Connector record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_bico_stage: str = "CONFIRMED"
    overlap_count_bico: float = 26.8
    cal_bico_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "bico", "lecture_slot"])
    cal_bico_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_bico(self, weight: float = 1.25) -> float:
        """Evaluate bico weighted overlap_count score for LectureSlot."""
        cal_bico_lectur_raw = (self.overlap_count_bico * weight) + 1.8
        cal_bico_lectur_clamped = max(25.0, min(192.0, cal_bico_lectur_raw))
        return round(cal_bico_lectur_clamped, 4)

    def validate_lecture_slot_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot bi_connector invariants and overlap_count bounds [25.0, 192.0]."""
        cal_bico_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_bico_lectur_issues.append("CAL-bico-02: missing lecture_slot_id")
        if self.overlap_count_bico < 25.0 or self.overlap_count_bico > 192.0:
            cal_bico_lectur_issues.append(f"CAL-bico-02: overlap_count={self.overlap_count_bico} outside [25.0, 192.0]")
        if self.calendar_events_bico_stage not in CAL_BI_CONNECTOR_STATES:
            cal_bico_lectur_issues.append(f"CAL-bico-02: invalid stage {self.calendar_events_bico_stage}")
        return len(cal_bico_lectur_issues) == 0, cal_bico_lectur_issues


class CalendarEventsBiConnectorLectureSlotProcessor:
    """Business Intelligence Data Connector processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 192
    CAL_LECTURE_SLOT_FACTOR = 1.25

    def __init__(self):
        self._cal_bico_lectur_registry: Dict[str, CalendarEventsBiConnectorLectureSlotRecord] = {}
        self._cal_bico_lectur_audit: List[str] = []

    def upsert_lecture_slot_bico(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsBiConnectorLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in bi_connector."""
        cal_bico_lectur_rec = CalendarEventsBiConnectorLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_bico_stage=stage,
            overlap_count_bico=float(value),
        )
        self._cal_bico_lectur_registry[rec_id] = cal_bico_lectur_rec
        self._cal_bico_lectur_audit.append(f"CAL:bico:LectureSlot:{rec_id}={value:.2f}")
        return cal_bico_lectur_rec

    def entropy_lecture_slot_buckets(self, cal_bico_lectur_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LectureSlot."""
        if not cal_bico_lectur_points:
            return {"entity": "LectureSlot", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        cal_bico_lectur_lo, cal_bico_lectur_hi = min(cal_bico_lectur_points), max(cal_bico_lectur_points)
        cal_bico_lectur_span = (cal_bico_lectur_hi - cal_bico_lectur_lo) or 1.0
        cal_bico_lectur_hist = [0] * bins
        for cal_bico_lectur_p in cal_bico_lectur_points:
            cal_bico_lectur_bi = min(bins - 1, int(((cal_bico_lectur_p - cal_bico_lectur_lo) / cal_bico_lectur_span) * bins))
            cal_bico_lectur_hist[cal_bico_lectur_bi] += 1
        cal_bico_lectur_tot = float(len(cal_bico_lectur_points))
        cal_bico_lectur_ent = -sum((c / cal_bico_lectur_tot) * math.log2(c / cal_bico_lectur_tot) for c in cal_bico_lectur_hist if c > 0)
        return {
            "entity": "LectureSlot",
            "bins": cal_bico_lectur_hist,
            "entropy": round(cal_bico_lectur_ent, 4),
        }

    def filter_lecture_slot_above_bico(self, min_overlap_count: float = 28.5) -> List[CalendarEventsBiConnectorLectureSlotRecord]:
        """Return LectureSlot records in bi_connector where overlap_count_bico >= threshold."""
        return [r for r in self._cal_bico_lectur_registry.values() if r.overlap_count_bico >= min_overlap_count]

    def export_lecture_slot_snapshot_bico(self) -> str:
        """Serialize LectureSlot bi_connector registry state as JSON snapshot."""
        cal_bico_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_bico_stage,
                "overlap_count": r.overlap_count_bico,
                "score": r.compute_lecture_slot_score_bico(),
            }
            for r in self._cal_bico_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "bi_connector", "entity": "LectureSlot", "rows": cal_bico_lectur_rows}, indent=2)

@dataclass
class CalendarEventsBiConnectorConflictWindowRecord:
    """Business Intelligence Data Connector record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_bico_stage: str = "RESCHEDULED"
    lead_minutes_bico: float = 15.6
    cal_bico_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "bico", "conflict_window"])
    cal_bico_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_bico(self, weight: float = 1.42) -> float:
        """Evaluate bico weighted lead_minutes score for ConflictWindow."""
        cal_bico_confli_raw = (self.lead_minutes_bico * weight) + 4.6
        cal_bico_confli_clamped = max(11.0, min(71.0, cal_bico_confli_raw))
        return round(cal_bico_confli_clamped, 4)

    def validate_conflict_window_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow bi_connector invariants and lead_minutes bounds [11.0, 71.0]."""
        cal_bico_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_bico_confli_issues.append("CAL-bico-03: missing conflict_window_id")
        if self.lead_minutes_bico < 11.0 or self.lead_minutes_bico > 71.0:
            cal_bico_confli_issues.append(f"CAL-bico-03: lead_minutes={self.lead_minutes_bico} outside [11.0, 71.0]")
        if self.calendar_events_bico_stage not in CAL_BI_CONNECTOR_STATES:
            cal_bico_confli_issues.append(f"CAL-bico-03: invalid stage {self.calendar_events_bico_stage}")
        return len(cal_bico_confli_issues) == 0, cal_bico_confli_issues


class CalendarEventsBiConnectorConflictWindowProcessor:
    """Business Intelligence Data Connector processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 71
    CAL_CONFLICT_WINDOW_FACTOR = 1.42

    def __init__(self):
        self._cal_bico_confli_registry: Dict[str, CalendarEventsBiConnectorConflictWindowRecord] = {}
        self._cal_bico_confli_audit: List[str] = []

    def upsert_conflict_window_bico(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsBiConnectorConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in bi_connector."""
        cal_bico_confli_rec = CalendarEventsBiConnectorConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_bico_stage=stage,
            lead_minutes_bico=float(value),
        )
        self._cal_bico_confli_registry[rec_id] = cal_bico_confli_rec
        self._cal_bico_confli_audit.append(f"CAL:bico:ConflictWindow:{rec_id}={value:.2f}")
        return cal_bico_confli_rec

    def evaluate_conflict_window_cohort(self, cal_bico_confli_samples: List[float]) -> Dict[str, Any]:
        """Compute ConflictWindow cohort dispersion and z-score outlier count."""
        if not cal_bico_confli_samples:
            return {"entity": "ConflictWindow", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        cal_bico_confli_scaled = [round((v * self.CAL_CONFLICT_WINDOW_FACTOR) + 4.6, 4) for v in cal_bico_confli_samples]
        cal_bico_confli_n = len(cal_bico_confli_scaled)
        cal_bico_confli_mean = sum(cal_bico_confli_scaled) / float(cal_bico_confli_n)
        cal_bico_confli_var = sum((x - cal_bico_confli_mean) ** 2 for x in cal_bico_confli_scaled) / float(cal_bico_confli_n)
        cal_bico_confli_std = math.sqrt(cal_bico_confli_var) or 1e-6
        cal_bico_confli_outliers = sum(1 for x in cal_bico_confli_scaled if abs(x - cal_bico_confli_mean) > 2.0 * cal_bico_confli_std)
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "count": cal_bico_confli_n,
            "mean": round(cal_bico_confli_mean, 4),
            "std_dev": round(cal_bico_confli_std, 4),
            "outliers": cal_bico_confli_outliers,
        }

    def filter_conflict_window_above_bico(self, min_lead_minutes: float = 18.0) -> List[CalendarEventsBiConnectorConflictWindowRecord]:
        """Return ConflictWindow records in bi_connector where lead_minutes_bico >= threshold."""
        return [r for r in self._cal_bico_confli_registry.values() if r.lead_minutes_bico >= min_lead_minutes]

    def export_conflict_window_snapshot_bico(self) -> str:
        """Serialize ConflictWindow bi_connector registry state as JSON snapshot."""
        cal_bico_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_bico_stage,
                "lead_minutes": r.lead_minutes_bico,
                "score": r.compute_conflict_window_score_bico(),
            }
            for r in self._cal_bico_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "bi_connector", "entity": "ConflictWindow", "rows": cal_bico_confli_rows}, indent=2)

@dataclass
class CalendarEventsBiConnectorIcsFeedEntryRecord:
    """Business Intelligence Data Connector record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_bico_stage: str = "CANCELLED"
    sync_lag_bico: float = 24.7
    cal_bico_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "bico", "ics_feed_entry"])
    cal_bico_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_bico(self, weight: float = 1.59) -> float:
        """Evaluate bico weighted sync_lag score for IcsFeedEntry."""
        cal_bico_ics_fe_raw = (self.sync_lag_bico * weight) + 2.7
        cal_bico_ics_fe_clamped = max(22.0, min(100.0, cal_bico_ics_fe_raw))
        return round(cal_bico_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry bi_connector invariants and sync_lag bounds [22.0, 100.0]."""
        cal_bico_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_bico_ics_fe_issues.append("CAL-bico-04: missing ics_feed_entry_id")
        if self.sync_lag_bico < 22.0 or self.sync_lag_bico > 100.0:
            cal_bico_ics_fe_issues.append(f"CAL-bico-04: sync_lag={self.sync_lag_bico} outside [22.0, 100.0]")
        if self.calendar_events_bico_stage not in CAL_BI_CONNECTOR_STATES:
            cal_bico_ics_fe_issues.append(f"CAL-bico-04: invalid stage {self.calendar_events_bico_stage}")
        return len(cal_bico_ics_fe_issues) == 0, cal_bico_ics_fe_issues


class CalendarEventsBiConnectorIcsFeedEntryProcessor:
    """Business Intelligence Data Connector processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 100
    CAL_ICS_FEED_ENTRY_FACTOR = 1.59

    def __init__(self):
        self._cal_bico_ics_fe_registry: Dict[str, CalendarEventsBiConnectorIcsFeedEntryRecord] = {}
        self._cal_bico_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_bico(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsBiConnectorIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in bi_connector."""
        cal_bico_ics_fe_rec = CalendarEventsBiConnectorIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_bico_stage=stage,
            sync_lag_bico=float(value),
        )
        self._cal_bico_ics_fe_registry[rec_id] = cal_bico_ics_fe_rec
        self._cal_bico_ics_fe_audit.append(f"CAL:bico:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_bico_ics_fe_rec

    def smooth_ics_feed_entry_series(self, cal_bico_ics_fe_series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over IcsFeedEntry sync_lag time series."""
        if not cal_bico_ics_fe_series:
            return {"entity": "IcsFeedEntry", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        cal_bico_ics_fe_ema = cal_bico_ics_fe_series[0] * self.CAL_ICS_FEED_ENTRY_FACTOR
        cal_bico_ics_fe_prev = cal_bico_ics_fe_ema
        for cal_bico_ics_fe_pt in cal_bico_ics_fe_series[1:]:
            cal_bico_ics_fe_prev = cal_bico_ics_fe_ema
            cal_bico_ics_fe_adj = (cal_bico_ics_fe_pt * self.CAL_ICS_FEED_ENTRY_FACTOR) + 2.7
            cal_bico_ics_fe_ema = (alpha * cal_bico_ics_fe_adj) + ((1.0 - alpha) * cal_bico_ics_fe_ema)
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "ema": round(cal_bico_ics_fe_ema, 4),
            "slope": round(cal_bico_ics_fe_ema - cal_bico_ics_fe_prev, 4),
        }

    def filter_ics_feed_entry_above_bico(self, min_sync_lag: float = 32.5) -> List[CalendarEventsBiConnectorIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in bi_connector where sync_lag_bico >= threshold."""
        return [r for r in self._cal_bico_ics_fe_registry.values() if r.sync_lag_bico >= min_sync_lag]

    def export_ics_feed_entry_snapshot_bico(self) -> str:
        """Serialize IcsFeedEntry bi_connector registry state as JSON snapshot."""
        cal_bico_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_bico_stage,
                "sync_lag": r.sync_lag_bico,
                "score": r.compute_ics_feed_entry_score_bico(),
            }
            for r in self._cal_bico_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "bi_connector", "entity": "IcsFeedEntry", "rows": cal_bico_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsBiConnectorHolidayBlockRecord:
    """Business Intelligence Data Connector record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_bico_stage: str = "SCHEDULED"
    slot_density_bico: float = 8.8
    cal_bico_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "bico", "holiday_block"])
    cal_bico_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_bico(self, weight: float = 1.76) -> float:
        """Evaluate bico weighted slot_density score for HolidayBlock."""
        cal_bico_holida_raw = (self.slot_density_bico * weight) + 0.8
        cal_bico_holida_clamped = max(8.0, min(129.0, cal_bico_holida_raw))
        return round(cal_bico_holida_clamped, 4)

    def validate_holiday_block_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock bi_connector invariants and slot_density bounds [8.0, 129.0]."""
        cal_bico_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_bico_holida_issues.append("CAL-bico-05: missing holiday_block_id")
        if self.slot_density_bico < 8.0 or self.slot_density_bico > 129.0:
            cal_bico_holida_issues.append(f"CAL-bico-05: slot_density={self.slot_density_bico} outside [8.0, 129.0]")
        if self.calendar_events_bico_stage not in CAL_BI_CONNECTOR_STATES:
            cal_bico_holida_issues.append(f"CAL-bico-05: invalid stage {self.calendar_events_bico_stage}")
        return len(cal_bico_holida_issues) == 0, cal_bico_holida_issues


class CalendarEventsBiConnectorHolidayBlockProcessor:
    """Business Intelligence Data Connector processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 129
    CAL_HOLIDAY_BLOCK_FACTOR = 1.76

    def __init__(self):
        self._cal_bico_holida_registry: Dict[str, CalendarEventsBiConnectorHolidayBlockRecord] = {}
        self._cal_bico_holida_audit: List[str] = []

    def upsert_holiday_block_bico(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsBiConnectorHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in bi_connector."""
        cal_bico_holida_rec = CalendarEventsBiConnectorHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_bico_stage=stage,
            slot_density_bico=float(value),
        )
        self._cal_bico_holida_registry[rec_id] = cal_bico_holida_rec
        self._cal_bico_holida_audit.append(f"CAL:bico:HolidayBlock:{rec_id}={value:.2f}")
        return cal_bico_holida_rec

    def quantiles_holiday_block_band(self, cal_bico_holida_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HolidayBlock slot_density."""
        if not cal_bico_holida_values:
            return {"entity": "HolidayBlock", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_bico_holida_sorted = sorted(round(v * self.CAL_HOLIDAY_BLOCK_FACTOR + 0.8, 4) for v in cal_bico_holida_values)
        cal_bico_holida_k = len(cal_bico_holida_sorted) - 1
        cal_bico_holida_p25 = cal_bico_holida_sorted[int(0.25 * cal_bico_holida_k)]
        cal_bico_holida_p50 = cal_bico_holida_sorted[int(0.50 * cal_bico_holida_k)]
        cal_bico_holida_p90 = cal_bico_holida_sorted[int(0.90 * cal_bico_holida_k)]
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "p25": cal_bico_holida_p25,
            "p50": cal_bico_holida_p50,
            "p90": cal_bico_holida_p90,
        }

    def filter_holiday_block_above_bico(self, min_slot_density: float = 22.0) -> List[CalendarEventsBiConnectorHolidayBlockRecord]:
        """Return HolidayBlock records in bi_connector where slot_density_bico >= threshold."""
        return [r for r in self._cal_bico_holida_registry.values() if r.slot_density_bico >= min_slot_density]

    def export_holiday_block_snapshot_bico(self) -> str:
        """Serialize HolidayBlock bi_connector registry state as JSON snapshot."""
        cal_bico_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_bico_stage,
                "slot_density": r.slot_density_bico,
                "score": r.compute_holiday_block_score_bico(),
            }
            for r in self._cal_bico_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "bi_connector", "entity": "HolidayBlock", "rows": cal_bico_holida_rows}, indent=2)

@dataclass
class CalendarEventsBiConnectorReminderHookRecord:
    """Business Intelligence Data Connector record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_bico_stage: str = "CONFIRMED"
    overlap_count_bico: float = 22.6
    cal_bico_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "bico", "reminder_hook"])
    cal_bico_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_bico(self, weight: float = 1.08) -> float:
        """Evaluate bico weighted overlap_count score for ReminderHook."""
        cal_bico_remind_raw = (self.overlap_count_bico * weight) + 3.6
        cal_bico_remind_clamped = max(19.0, min(158.0, cal_bico_remind_raw))
        return round(cal_bico_remind_clamped, 4)

    def validate_reminder_hook_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook bi_connector invariants and overlap_count bounds [19.0, 158.0]."""
        cal_bico_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_bico_remind_issues.append("CAL-bico-06: missing reminder_hook_id")
        if self.overlap_count_bico < 19.0 or self.overlap_count_bico > 158.0:
            cal_bico_remind_issues.append(f"CAL-bico-06: overlap_count={self.overlap_count_bico} outside [19.0, 158.0]")
        if self.calendar_events_bico_stage not in CAL_BI_CONNECTOR_STATES:
            cal_bico_remind_issues.append(f"CAL-bico-06: invalid stage {self.calendar_events_bico_stage}")
        return len(cal_bico_remind_issues) == 0, cal_bico_remind_issues


class CalendarEventsBiConnectorReminderHookProcessor:
    """Business Intelligence Data Connector processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 158
    CAL_REMINDER_HOOK_FACTOR = 1.08

    def __init__(self):
        self._cal_bico_remind_registry: Dict[str, CalendarEventsBiConnectorReminderHookRecord] = {}
        self._cal_bico_remind_audit: List[str] = []

    def upsert_reminder_hook_bico(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsBiConnectorReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in bi_connector."""
        cal_bico_remind_rec = CalendarEventsBiConnectorReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_bico_stage=stage,
            overlap_count_bico=float(value),
        )
        self._cal_bico_remind_registry[rec_id] = cal_bico_remind_rec
        self._cal_bico_remind_audit.append(f"CAL:bico:ReminderHook:{rec_id}={value:.2f}")
        return cal_bico_remind_rec

    def audit_reminder_hook_drift(self, cal_bico_remind_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReminderHook threshold drift and integrity digest."""
        cal_bico_remind_breaches = [x for x in cal_bico_remind_obs if x < 19.0 or x > 158.0]
        cal_bico_remind_digest_src = f"CAL:bico:ReminderHook:{len(cal_bico_remind_obs)}:{len(cal_bico_remind_breaches)}"
        cal_bico_remind_digest = hashlib.sha256(cal_bico_remind_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_bico_remind_ratio = round(len(cal_bico_remind_breaches) / float(len(cal_bico_remind_obs)), 4) if cal_bico_remind_obs else 0.0
        return {
            "entity": "ReminderHook",
            "total": len(cal_bico_remind_obs),
            "breaches": len(cal_bico_remind_breaches),
            "breach_ratio": cal_bico_remind_ratio,
            "digest": cal_bico_remind_digest,
        }

    def filter_reminder_hook_above_bico(self, min_overlap_count: float = 36.5) -> List[CalendarEventsBiConnectorReminderHookRecord]:
        """Return ReminderHook records in bi_connector where overlap_count_bico >= threshold."""
        return [r for r in self._cal_bico_remind_registry.values() if r.overlap_count_bico >= min_overlap_count]

    def export_reminder_hook_snapshot_bico(self) -> str:
        """Serialize ReminderHook bi_connector registry state as JSON snapshot."""
        cal_bico_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_bico_stage,
                "overlap_count": r.overlap_count_bico,
                "score": r.compute_reminder_hook_score_bico(),
            }
            for r in self._cal_bico_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "bi_connector", "entity": "ReminderHook", "rows": cal_bico_remind_rows}, indent=2)
