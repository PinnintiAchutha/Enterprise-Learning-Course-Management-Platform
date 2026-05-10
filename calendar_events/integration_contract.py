"""Enterprise LMS Calendar Events: API Integration Contract.

Domain Code: CAL | Module: calendar_events.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_INTEGRATION_CONTRACT_VERSION = "2.6.0"
CAL_INTEGRATION_CONTRACT_SEED = 270
CAL_INTEGRATION_CONTRACT_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_INTEGRATION_CONTRACT_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsIntegrationContractDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.45
    overlap_count: float = 1.0
    lead_minutes: float = 10.0
    sync_lag: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_integration_contract_270"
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

class CalendarEventsIntegrationContractService:
    """Specialized API Integration Contract controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 370):
        self.capacity = capacity
        self._calendar_events_integration_contract_items: Dict[str, CalendarEventsIntegrationContractDescriptor] = {}
        self._calendar_events_integration_contract_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsIntegrationContractDescriptor) -> CalendarEventsIntegrationContractDescriptor:
        """Register TermMilestone descriptor inside Calendar Events integration_contract."""
        uid = item.calendar_events_uid
        self._calendar_events_integration_contract_items[uid] = item
        self._calendar_events_integration_contract_events.append(f"CAL:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_integration_contract_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "integration_contract", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "integration_contract",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsIntegrationContractTermMilestoneRecord:
    """API Integration Contract record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_inco_stage: str = "SCHEDULED"
    slot_density_inco: float = 22.1
    cal_inco_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "inco", "term_milestone"])
    cal_inco_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_inco(self, weight: float = 1.15) -> float:
        """Evaluate inco weighted slot_density score for TermMilestone."""
        cal_inco_term_m_raw = (self.slot_density_inco * weight) + 1.1
        cal_inco_term_m_clamped = max(21.0, min(170.0, cal_inco_term_m_raw))
        return round(cal_inco_term_m_clamped, 4)

    def validate_term_milestone_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone integration_contract invariants and slot_density bounds [21.0, 170.0]."""
        cal_inco_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_inco_term_m_issues.append("CAL-inco-01: missing term_milestone_id")
        if self.slot_density_inco < 21.0 or self.slot_density_inco > 170.0:
            cal_inco_term_m_issues.append(f"CAL-inco-01: slot_density={self.slot_density_inco} outside [21.0, 170.0]")
        if self.calendar_events_inco_stage not in CAL_INTEGRATION_CONTRACT_STATES:
            cal_inco_term_m_issues.append(f"CAL-inco-01: invalid stage {self.calendar_events_inco_stage}")
        return len(cal_inco_term_m_issues) == 0, cal_inco_term_m_issues


class CalendarEventsIntegrationContractTermMilestoneProcessor:
    """API Integration Contract processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 170
    CAL_TERM_MILESTONE_FACTOR = 1.15

    def __init__(self):
        self._cal_inco_term_m_registry: Dict[str, CalendarEventsIntegrationContractTermMilestoneRecord] = {}
        self._cal_inco_term_m_audit: List[str] = []

    def upsert_term_milestone_inco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsIntegrationContractTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in integration_contract."""
        cal_inco_term_m_rec = CalendarEventsIntegrationContractTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_inco_stage=stage,
            slot_density_inco=float(value),
        )
        self._cal_inco_term_m_registry[rec_id] = cal_inco_term_m_rec
        self._cal_inco_term_m_audit.append(f"CAL:inco:TermMilestone:{rec_id}={value:.2f}")
        return cal_inco_term_m_rec

    def entropy_term_milestone_buckets(self, cal_inco_term_m_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TermMilestone."""
        if not cal_inco_term_m_points:
            return {"entity": "TermMilestone", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        cal_inco_term_m_lo, cal_inco_term_m_hi = min(cal_inco_term_m_points), max(cal_inco_term_m_points)
        cal_inco_term_m_span = (cal_inco_term_m_hi - cal_inco_term_m_lo) or 1.0
        cal_inco_term_m_hist = [0] * bins
        for cal_inco_term_m_p in cal_inco_term_m_points:
            cal_inco_term_m_bi = min(bins - 1, int(((cal_inco_term_m_p - cal_inco_term_m_lo) / cal_inco_term_m_span) * bins))
            cal_inco_term_m_hist[cal_inco_term_m_bi] += 1
        cal_inco_term_m_tot = float(len(cal_inco_term_m_points))
        cal_inco_term_m_ent = -sum((c / cal_inco_term_m_tot) * math.log2(c / cal_inco_term_m_tot) for c in cal_inco_term_m_hist if c > 0)
        return {
            "entity": "TermMilestone",
            "bins": cal_inco_term_m_hist,
            "entropy": round(cal_inco_term_m_ent, 4),
        }

    def filter_term_milestone_above_inco(self, min_slot_density: float = 21.0) -> List[CalendarEventsIntegrationContractTermMilestoneRecord]:
        """Return TermMilestone records in integration_contract where slot_density_inco >= threshold."""
        return [r for r in self._cal_inco_term_m_registry.values() if r.slot_density_inco >= min_slot_density]

    def export_term_milestone_snapshot_inco(self) -> str:
        """Serialize TermMilestone integration_contract registry state as JSON snapshot."""
        cal_inco_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_inco_stage,
                "slot_density": r.slot_density_inco,
                "score": r.compute_term_milestone_score_inco(),
            }
            for r in self._cal_inco_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "integration_contract", "entity": "TermMilestone", "rows": cal_inco_term_m_rows}, indent=2)

@dataclass
class CalendarEventsIntegrationContractLectureSlotRecord:
    """API Integration Contract record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_inco_stage: str = "CONFIRMED"
    overlap_count_inco: float = 11.6
    cal_inco_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "inco", "lecture_slot"])
    cal_inco_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_inco(self, weight: float = 1.32) -> float:
        """Evaluate inco weighted overlap_count score for LectureSlot."""
        cal_inco_lectur_raw = (self.overlap_count_inco * weight) + 4.6
        cal_inco_lectur_clamped = max(7.0, min(199.0, cal_inco_lectur_raw))
        return round(cal_inco_lectur_clamped, 4)

    def validate_lecture_slot_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot integration_contract invariants and overlap_count bounds [7.0, 199.0]."""
        cal_inco_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_inco_lectur_issues.append("CAL-inco-02: missing lecture_slot_id")
        if self.overlap_count_inco < 7.0 or self.overlap_count_inco > 199.0:
            cal_inco_lectur_issues.append(f"CAL-inco-02: overlap_count={self.overlap_count_inco} outside [7.0, 199.0]")
        if self.calendar_events_inco_stage not in CAL_INTEGRATION_CONTRACT_STATES:
            cal_inco_lectur_issues.append(f"CAL-inco-02: invalid stage {self.calendar_events_inco_stage}")
        return len(cal_inco_lectur_issues) == 0, cal_inco_lectur_issues


class CalendarEventsIntegrationContractLectureSlotProcessor:
    """API Integration Contract processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 199
    CAL_LECTURE_SLOT_FACTOR = 1.32

    def __init__(self):
        self._cal_inco_lectur_registry: Dict[str, CalendarEventsIntegrationContractLectureSlotRecord] = {}
        self._cal_inco_lectur_audit: List[str] = []

    def upsert_lecture_slot_inco(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsIntegrationContractLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in integration_contract."""
        cal_inco_lectur_rec = CalendarEventsIntegrationContractLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_inco_stage=stage,
            overlap_count_inco=float(value),
        )
        self._cal_inco_lectur_registry[rec_id] = cal_inco_lectur_rec
        self._cal_inco_lectur_audit.append(f"CAL:inco:LectureSlot:{rec_id}={value:.2f}")
        return cal_inco_lectur_rec

    def evaluate_lecture_slot_cohort(self, cal_inco_lectur_samples: List[float]) -> Dict[str, Any]:
        """Compute LectureSlot cohort dispersion and z-score outlier count."""
        if not cal_inco_lectur_samples:
            return {"entity": "LectureSlot", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        cal_inco_lectur_scaled = [round((v * self.CAL_LECTURE_SLOT_FACTOR) + 4.6, 4) for v in cal_inco_lectur_samples]
        cal_inco_lectur_n = len(cal_inco_lectur_scaled)
        cal_inco_lectur_mean = sum(cal_inco_lectur_scaled) / float(cal_inco_lectur_n)
        cal_inco_lectur_var = sum((x - cal_inco_lectur_mean) ** 2 for x in cal_inco_lectur_scaled) / float(cal_inco_lectur_n)
        cal_inco_lectur_std = math.sqrt(cal_inco_lectur_var) or 1e-6
        cal_inco_lectur_outliers = sum(1 for x in cal_inco_lectur_scaled if abs(x - cal_inco_lectur_mean) > 2.0 * cal_inco_lectur_std)
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "count": cal_inco_lectur_n,
            "mean": round(cal_inco_lectur_mean, 4),
            "std_dev": round(cal_inco_lectur_std, 4),
            "outliers": cal_inco_lectur_outliers,
        }

    def filter_lecture_slot_above_inco(self, min_overlap_count: float = 10.5) -> List[CalendarEventsIntegrationContractLectureSlotRecord]:
        """Return LectureSlot records in integration_contract where overlap_count_inco >= threshold."""
        return [r for r in self._cal_inco_lectur_registry.values() if r.overlap_count_inco >= min_overlap_count]

    def export_lecture_slot_snapshot_inco(self) -> str:
        """Serialize LectureSlot integration_contract registry state as JSON snapshot."""
        cal_inco_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_inco_stage,
                "overlap_count": r.overlap_count_inco,
                "score": r.compute_lecture_slot_score_inco(),
            }
            for r in self._cal_inco_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "integration_contract", "entity": "LectureSlot", "rows": cal_inco_lectur_rows}, indent=2)

@dataclass
class CalendarEventsIntegrationContractConflictWindowRecord:
    """API Integration Contract record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_inco_stage: str = "RESCHEDULED"
    lead_minutes_inco: float = 21.4
    cal_inco_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "inco", "conflict_window"])
    cal_inco_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_inco(self, weight: float = 1.49) -> float:
        """Evaluate inco weighted lead_minutes score for ConflictWindow."""
        cal_inco_confli_raw = (self.lead_minutes_inco * weight) + 3.4
        cal_inco_confli_clamped = max(18.0, min(78.0, cal_inco_confli_raw))
        return round(cal_inco_confli_clamped, 4)

    def validate_conflict_window_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow integration_contract invariants and lead_minutes bounds [18.0, 78.0]."""
        cal_inco_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_inco_confli_issues.append("CAL-inco-03: missing conflict_window_id")
        if self.lead_minutes_inco < 18.0 or self.lead_minutes_inco > 78.0:
            cal_inco_confli_issues.append(f"CAL-inco-03: lead_minutes={self.lead_minutes_inco} outside [18.0, 78.0]")
        if self.calendar_events_inco_stage not in CAL_INTEGRATION_CONTRACT_STATES:
            cal_inco_confli_issues.append(f"CAL-inco-03: invalid stage {self.calendar_events_inco_stage}")
        return len(cal_inco_confli_issues) == 0, cal_inco_confli_issues


class CalendarEventsIntegrationContractConflictWindowProcessor:
    """API Integration Contract processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 78
    CAL_CONFLICT_WINDOW_FACTOR = 1.49

    def __init__(self):
        self._cal_inco_confli_registry: Dict[str, CalendarEventsIntegrationContractConflictWindowRecord] = {}
        self._cal_inco_confli_audit: List[str] = []

    def upsert_conflict_window_inco(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsIntegrationContractConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in integration_contract."""
        cal_inco_confli_rec = CalendarEventsIntegrationContractConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_inco_stage=stage,
            lead_minutes_inco=float(value),
        )
        self._cal_inco_confli_registry[rec_id] = cal_inco_confli_rec
        self._cal_inco_confli_audit.append(f"CAL:inco:ConflictWindow:{rec_id}={value:.2f}")
        return cal_inco_confli_rec

    def smooth_conflict_window_series(self, cal_inco_confli_series: List[float], alpha: float = 0.47) -> Dict[str, Any]:
        """Apply exponential smoothing over ConflictWindow lead_minutes time series."""
        if not cal_inco_confli_series:
            return {"entity": "ConflictWindow", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        cal_inco_confli_ema = cal_inco_confli_series[0] * self.CAL_CONFLICT_WINDOW_FACTOR
        cal_inco_confli_prev = cal_inco_confli_ema
        for cal_inco_confli_pt in cal_inco_confli_series[1:]:
            cal_inco_confli_prev = cal_inco_confli_ema
            cal_inco_confli_adj = (cal_inco_confli_pt * self.CAL_CONFLICT_WINDOW_FACTOR) + 3.4
            cal_inco_confli_ema = (alpha * cal_inco_confli_adj) + ((1.0 - alpha) * cal_inco_confli_ema)
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "ema": round(cal_inco_confli_ema, 4),
            "slope": round(cal_inco_confli_ema - cal_inco_confli_prev, 4),
        }

    def filter_conflict_window_above_inco(self, min_lead_minutes: float = 25.0) -> List[CalendarEventsIntegrationContractConflictWindowRecord]:
        """Return ConflictWindow records in integration_contract where lead_minutes_inco >= threshold."""
        return [r for r in self._cal_inco_confli_registry.values() if r.lead_minutes_inco >= min_lead_minutes]

    def export_conflict_window_snapshot_inco(self) -> str:
        """Serialize ConflictWindow integration_contract registry state as JSON snapshot."""
        cal_inco_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_inco_stage,
                "lead_minutes": r.lead_minutes_inco,
                "score": r.compute_conflict_window_score_inco(),
            }
            for r in self._cal_inco_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "integration_contract", "entity": "ConflictWindow", "rows": cal_inco_confli_rows}, indent=2)

@dataclass
class CalendarEventsIntegrationContractIcsFeedEntryRecord:
    """API Integration Contract record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_inco_stage: str = "CANCELLED"
    sync_lag_inco: float = 6.2
    cal_inco_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "inco", "ics_feed_entry"])
    cal_inco_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_inco(self, weight: float = 1.66) -> float:
        """Evaluate inco weighted sync_lag score for IcsFeedEntry."""
        cal_inco_ics_fe_raw = (self.sync_lag_inco * weight) + 2.2
        cal_inco_ics_fe_clamped = max(4.0, min(107.0, cal_inco_ics_fe_raw))
        return round(cal_inco_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry integration_contract invariants and sync_lag bounds [4.0, 107.0]."""
        cal_inco_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_inco_ics_fe_issues.append("CAL-inco-04: missing ics_feed_entry_id")
        if self.sync_lag_inco < 4.0 or self.sync_lag_inco > 107.0:
            cal_inco_ics_fe_issues.append(f"CAL-inco-04: sync_lag={self.sync_lag_inco} outside [4.0, 107.0]")
        if self.calendar_events_inco_stage not in CAL_INTEGRATION_CONTRACT_STATES:
            cal_inco_ics_fe_issues.append(f"CAL-inco-04: invalid stage {self.calendar_events_inco_stage}")
        return len(cal_inco_ics_fe_issues) == 0, cal_inco_ics_fe_issues


class CalendarEventsIntegrationContractIcsFeedEntryProcessor:
    """API Integration Contract processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 107
    CAL_ICS_FEED_ENTRY_FACTOR = 1.66

    def __init__(self):
        self._cal_inco_ics_fe_registry: Dict[str, CalendarEventsIntegrationContractIcsFeedEntryRecord] = {}
        self._cal_inco_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_inco(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsIntegrationContractIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in integration_contract."""
        cal_inco_ics_fe_rec = CalendarEventsIntegrationContractIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_inco_stage=stage,
            sync_lag_inco=float(value),
        )
        self._cal_inco_ics_fe_registry[rec_id] = cal_inco_ics_fe_rec
        self._cal_inco_ics_fe_audit.append(f"CAL:inco:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_inco_ics_fe_rec

    def quantiles_ics_feed_entry_band(self, cal_inco_ics_fe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IcsFeedEntry sync_lag."""
        if not cal_inco_ics_fe_values:
            return {"entity": "IcsFeedEntry", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_inco_ics_fe_sorted = sorted(round(v * self.CAL_ICS_FEED_ENTRY_FACTOR + 2.2, 4) for v in cal_inco_ics_fe_values)
        cal_inco_ics_fe_k = len(cal_inco_ics_fe_sorted) - 1
        cal_inco_ics_fe_p25 = cal_inco_ics_fe_sorted[int(0.25 * cal_inco_ics_fe_k)]
        cal_inco_ics_fe_p50 = cal_inco_ics_fe_sorted[int(0.50 * cal_inco_ics_fe_k)]
        cal_inco_ics_fe_p90 = cal_inco_ics_fe_sorted[int(0.90 * cal_inco_ics_fe_k)]
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "p25": cal_inco_ics_fe_p25,
            "p50": cal_inco_ics_fe_p50,
            "p90": cal_inco_ics_fe_p90,
        }

    def filter_ics_feed_entry_above_inco(self, min_sync_lag: float = 14.5) -> List[CalendarEventsIntegrationContractIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in integration_contract where sync_lag_inco >= threshold."""
        return [r for r in self._cal_inco_ics_fe_registry.values() if r.sync_lag_inco >= min_sync_lag]

    def export_ics_feed_entry_snapshot_inco(self) -> str:
        """Serialize IcsFeedEntry integration_contract registry state as JSON snapshot."""
        cal_inco_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_inco_stage,
                "sync_lag": r.sync_lag_inco,
                "score": r.compute_ics_feed_entry_score_inco(),
            }
            for r in self._cal_inco_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "integration_contract", "entity": "IcsFeedEntry", "rows": cal_inco_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsIntegrationContractHolidayBlockRecord:
    """API Integration Contract record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_inco_stage: str = "SCHEDULED"
    slot_density_inco: float = 16.0
    cal_inco_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "inco", "holiday_block"])
    cal_inco_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_inco(self, weight: float = 1.83) -> float:
        """Evaluate inco weighted slot_density score for HolidayBlock."""
        cal_inco_holida_raw = (self.slot_density_inco * weight) + 1.0
        cal_inco_holida_clamped = max(15.0, min(136.0, cal_inco_holida_raw))
        return round(cal_inco_holida_clamped, 4)

    def validate_holiday_block_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock integration_contract invariants and slot_density bounds [15.0, 136.0]."""
        cal_inco_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_inco_holida_issues.append("CAL-inco-05: missing holiday_block_id")
        if self.slot_density_inco < 15.0 or self.slot_density_inco > 136.0:
            cal_inco_holida_issues.append(f"CAL-inco-05: slot_density={self.slot_density_inco} outside [15.0, 136.0]")
        if self.calendar_events_inco_stage not in CAL_INTEGRATION_CONTRACT_STATES:
            cal_inco_holida_issues.append(f"CAL-inco-05: invalid stage {self.calendar_events_inco_stage}")
        return len(cal_inco_holida_issues) == 0, cal_inco_holida_issues


class CalendarEventsIntegrationContractHolidayBlockProcessor:
    """API Integration Contract processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 136
    CAL_HOLIDAY_BLOCK_FACTOR = 1.83

    def __init__(self):
        self._cal_inco_holida_registry: Dict[str, CalendarEventsIntegrationContractHolidayBlockRecord] = {}
        self._cal_inco_holida_audit: List[str] = []

    def upsert_holiday_block_inco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsIntegrationContractHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in integration_contract."""
        cal_inco_holida_rec = CalendarEventsIntegrationContractHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_inco_stage=stage,
            slot_density_inco=float(value),
        )
        self._cal_inco_holida_registry[rec_id] = cal_inco_holida_rec
        self._cal_inco_holida_audit.append(f"CAL:inco:HolidayBlock:{rec_id}={value:.2f}")
        return cal_inco_holida_rec

    def audit_holiday_block_drift(self, cal_inco_holida_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HolidayBlock threshold drift and integrity digest."""
        cal_inco_holida_breaches = [x for x in cal_inco_holida_obs if x < 15.0 or x > 136.0]
        cal_inco_holida_digest_src = f"CAL:inco:HolidayBlock:{len(cal_inco_holida_obs)}:{len(cal_inco_holida_breaches)}"
        cal_inco_holida_digest = hashlib.sha256(cal_inco_holida_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_inco_holida_ratio = round(len(cal_inco_holida_breaches) / float(len(cal_inco_holida_obs)), 4) if cal_inco_holida_obs else 0.0
        return {
            "entity": "HolidayBlock",
            "total": len(cal_inco_holida_obs),
            "breaches": len(cal_inco_holida_breaches),
            "breach_ratio": cal_inco_holida_ratio,
            "digest": cal_inco_holida_digest,
        }

    def filter_holiday_block_above_inco(self, min_slot_density: float = 29.0) -> List[CalendarEventsIntegrationContractHolidayBlockRecord]:
        """Return HolidayBlock records in integration_contract where slot_density_inco >= threshold."""
        return [r for r in self._cal_inco_holida_registry.values() if r.slot_density_inco >= min_slot_density]

    def export_holiday_block_snapshot_inco(self) -> str:
        """Serialize HolidayBlock integration_contract registry state as JSON snapshot."""
        cal_inco_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_inco_stage,
                "slot_density": r.slot_density_inco,
                "score": r.compute_holiday_block_score_inco(),
            }
            for r in self._cal_inco_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "integration_contract", "entity": "HolidayBlock", "rows": cal_inco_holida_rows}, indent=2)

@dataclass
class CalendarEventsIntegrationContractReminderHookRecord:
    """API Integration Contract record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_inco_stage: str = "CONFIRMED"
    overlap_count_inco: float = 5.5
    cal_inco_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "inco", "reminder_hook"])
    cal_inco_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_inco(self, weight: float = 1.15) -> float:
        """Evaluate inco weighted overlap_count score for ReminderHook."""
        cal_inco_remind_raw = (self.overlap_count_inco * weight) + 4.5
        cal_inco_remind_clamped = max(1.0, min(165.0, cal_inco_remind_raw))
        return round(cal_inco_remind_clamped, 4)

    def validate_reminder_hook_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook integration_contract invariants and overlap_count bounds [1.0, 165.0]."""
        cal_inco_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_inco_remind_issues.append("CAL-inco-06: missing reminder_hook_id")
        if self.overlap_count_inco < 1.0 or self.overlap_count_inco > 165.0:
            cal_inco_remind_issues.append(f"CAL-inco-06: overlap_count={self.overlap_count_inco} outside [1.0, 165.0]")
        if self.calendar_events_inco_stage not in CAL_INTEGRATION_CONTRACT_STATES:
            cal_inco_remind_issues.append(f"CAL-inco-06: invalid stage {self.calendar_events_inco_stage}")
        return len(cal_inco_remind_issues) == 0, cal_inco_remind_issues


class CalendarEventsIntegrationContractReminderHookProcessor:
    """API Integration Contract processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 165
    CAL_REMINDER_HOOK_FACTOR = 1.15

    def __init__(self):
        self._cal_inco_remind_registry: Dict[str, CalendarEventsIntegrationContractReminderHookRecord] = {}
        self._cal_inco_remind_audit: List[str] = []

    def upsert_reminder_hook_inco(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsIntegrationContractReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in integration_contract."""
        cal_inco_remind_rec = CalendarEventsIntegrationContractReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_inco_stage=stage,
            overlap_count_inco=float(value),
        )
        self._cal_inco_remind_registry[rec_id] = cal_inco_remind_rec
        self._cal_inco_remind_audit.append(f"CAL:inco:ReminderHook:{rec_id}={value:.2f}")
        return cal_inco_remind_rec

    def entropy_reminder_hook_buckets(self, cal_inco_remind_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReminderHook."""
        if not cal_inco_remind_points:
            return {"entity": "ReminderHook", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        cal_inco_remind_lo, cal_inco_remind_hi = min(cal_inco_remind_points), max(cal_inco_remind_points)
        cal_inco_remind_span = (cal_inco_remind_hi - cal_inco_remind_lo) or 1.0
        cal_inco_remind_hist = [0] * bins
        for cal_inco_remind_p in cal_inco_remind_points:
            cal_inco_remind_bi = min(bins - 1, int(((cal_inco_remind_p - cal_inco_remind_lo) / cal_inco_remind_span) * bins))
            cal_inco_remind_hist[cal_inco_remind_bi] += 1
        cal_inco_remind_tot = float(len(cal_inco_remind_points))
        cal_inco_remind_ent = -sum((c / cal_inco_remind_tot) * math.log2(c / cal_inco_remind_tot) for c in cal_inco_remind_hist if c > 0)
        return {
            "entity": "ReminderHook",
            "bins": cal_inco_remind_hist,
            "entropy": round(cal_inco_remind_ent, 4),
        }

    def filter_reminder_hook_above_inco(self, min_overlap_count: float = 18.5) -> List[CalendarEventsIntegrationContractReminderHookRecord]:
        """Return ReminderHook records in integration_contract where overlap_count_inco >= threshold."""
        return [r for r in self._cal_inco_remind_registry.values() if r.overlap_count_inco >= min_overlap_count]

    def export_reminder_hook_snapshot_inco(self) -> str:
        """Serialize ReminderHook integration_contract registry state as JSON snapshot."""
        cal_inco_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_inco_stage,
                "overlap_count": r.overlap_count_inco,
                "score": r.compute_reminder_hook_score_inco(),
            }
            for r in self._cal_inco_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "integration_contract", "entity": "ReminderHook", "rows": cal_inco_remind_rows}, indent=2)
