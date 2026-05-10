"""Enterprise LMS Calendar Events: Institutional Policy Evaluator.

Domain Code: CAL | Module: calendar_events.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_POLICY_EVALUATOR_VERSION = "2.6.4"
CAL_POLICY_EVALUATOR_SEED = 214
CAL_POLICY_EVALUATOR_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_POLICY_EVALUATOR_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsPolicyEvaluatorDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.39
    overlap_count: float = 1.2
    lead_minutes: float = 44.0
    sync_lag: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_policy_evaluator_214"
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

class CalendarEventsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Calendar Events (CAL)."""

    def __init__(self, capacity: int = 314):
        self.capacity = capacity
        self._calendar_events_policy_evaluator_items: Dict[str, CalendarEventsPolicyEvaluatorDescriptor] = {}
        self._calendar_events_policy_evaluator_events: List[str] = []

    def register_term_milestone_cal(self, item: CalendarEventsPolicyEvaluatorDescriptor) -> CalendarEventsPolicyEvaluatorDescriptor:
        """Register TermMilestone descriptor inside Calendar Events policy_evaluator."""
        uid = item.calendar_events_uid
        self._calendar_events_policy_evaluator_items[uid] = item
        self._calendar_events_policy_evaluator_events.append(f"CAL:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_lecture_slot_cal(self) -> Dict[str, Any]:
        """Summarize slot_density and overlap_count across registered LectureSlot records."""
        items = list(self._calendar_events_policy_evaluator_items.values())
        if not items:
            return {"domain": "calendar_events", "archetype": "policy_evaluator", "count": 0, "slot_density_avg": 0.0}
        avg_m0 = sum(getattr(it, "slot_density", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "overlap_count", 0.0) for it in items) / len(items)
        return {
            "domain": "calendar_events",
            "archetype": "policy_evaluator",
            "count": len(items),
            "slot_density_avg": round(avg_m0, 4),
            "overlap_count_avg": round(avg_m1, 4),
        }

@dataclass
class CalendarEventsPolicyEvaluatorTermMilestoneRecord:
    """Institutional Policy Evaluator record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_poev_stage: str = "SCHEDULED"
    slot_density_poev: float = 18.1
    cal_poev_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "poev", "term_milestone"])
    cal_poev_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_poev(self, weight: float = 1.44) -> float:
        """Evaluate poev weighted slot_density score for TermMilestone."""
        cal_poev_term_m_raw = (self.slot_density_poev * weight) + 3.1
        cal_poev_term_m_clamped = max(15.0, min(114.0, cal_poev_term_m_raw))
        return round(cal_poev_term_m_clamped, 4)

    def validate_term_milestone_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone policy_evaluator invariants and slot_density bounds [15.0, 114.0]."""
        cal_poev_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_poev_term_m_issues.append("CAL-poev-01: missing term_milestone_id")
        if self.slot_density_poev < 15.0 or self.slot_density_poev > 114.0:
            cal_poev_term_m_issues.append(f"CAL-poev-01: slot_density={self.slot_density_poev} outside [15.0, 114.0]")
        if self.calendar_events_poev_stage not in CAL_POLICY_EVALUATOR_STATES:
            cal_poev_term_m_issues.append(f"CAL-poev-01: invalid stage {self.calendar_events_poev_stage}")
        return len(cal_poev_term_m_issues) == 0, cal_poev_term_m_issues


class CalendarEventsPolicyEvaluatorTermMilestoneProcessor:
    """Institutional Policy Evaluator processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 114
    CAL_TERM_MILESTONE_FACTOR = 1.44

    def __init__(self):
        self._cal_poev_term_m_registry: Dict[str, CalendarEventsPolicyEvaluatorTermMilestoneRecord] = {}
        self._cal_poev_term_m_audit: List[str] = []

    def upsert_term_milestone_poev(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsPolicyEvaluatorTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in policy_evaluator."""
        cal_poev_term_m_rec = CalendarEventsPolicyEvaluatorTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_poev_stage=stage,
            slot_density_poev=float(value),
        )
        self._cal_poev_term_m_registry[rec_id] = cal_poev_term_m_rec
        self._cal_poev_term_m_audit.append(f"CAL:poev:TermMilestone:{rec_id}={value:.2f}")
        return cal_poev_term_m_rec

    def smooth_term_milestone_series(self, cal_poev_term_m_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over TermMilestone slot_density time series."""
        if not cal_poev_term_m_series:
            return {"entity": "TermMilestone", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cal_poev_term_m_ema = cal_poev_term_m_series[0] * self.CAL_TERM_MILESTONE_FACTOR
        cal_poev_term_m_prev = cal_poev_term_m_ema
        for cal_poev_term_m_pt in cal_poev_term_m_series[1:]:
            cal_poev_term_m_prev = cal_poev_term_m_ema
            cal_poev_term_m_adj = (cal_poev_term_m_pt * self.CAL_TERM_MILESTONE_FACTOR) + 3.1
            cal_poev_term_m_ema = (alpha * cal_poev_term_m_adj) + ((1.0 - alpha) * cal_poev_term_m_ema)
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "ema": round(cal_poev_term_m_ema, 4),
            "slope": round(cal_poev_term_m_ema - cal_poev_term_m_prev, 4),
        }

    def filter_term_milestone_above_poev(self, min_slot_density: float = 15.0) -> List[CalendarEventsPolicyEvaluatorTermMilestoneRecord]:
        """Return TermMilestone records in policy_evaluator where slot_density_poev >= threshold."""
        return [r for r in self._cal_poev_term_m_registry.values() if r.slot_density_poev >= min_slot_density]

    def export_term_milestone_snapshot_poev(self) -> str:
        """Serialize TermMilestone policy_evaluator registry state as JSON snapshot."""
        cal_poev_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_poev_stage,
                "slot_density": r.slot_density_poev,
                "score": r.compute_term_milestone_score_poev(),
            }
            for r in self._cal_poev_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "policy_evaluator", "entity": "TermMilestone", "rows": cal_poev_term_m_rows}, indent=2)

@dataclass
class CalendarEventsPolicyEvaluatorLectureSlotRecord:
    """Institutional Policy Evaluator record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_poev_stage: str = "CONFIRMED"
    overlap_count_poev: float = 2.0
    cal_poev_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "poev", "lecture_slot"])
    cal_poev_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_poev(self, weight: float = 1.61) -> float:
        """Evaluate poev weighted overlap_count score for LectureSlot."""
        cal_poev_lectur_raw = (self.overlap_count_poev * weight) + 1.0
        cal_poev_lectur_clamped = max(1.0, min(143.0, cal_poev_lectur_raw))
        return round(cal_poev_lectur_clamped, 4)

    def validate_lecture_slot_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot policy_evaluator invariants and overlap_count bounds [1.0, 143.0]."""
        cal_poev_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_poev_lectur_issues.append("CAL-poev-02: missing lecture_slot_id")
        if self.overlap_count_poev < 1.0 or self.overlap_count_poev > 143.0:
            cal_poev_lectur_issues.append(f"CAL-poev-02: overlap_count={self.overlap_count_poev} outside [1.0, 143.0]")
        if self.calendar_events_poev_stage not in CAL_POLICY_EVALUATOR_STATES:
            cal_poev_lectur_issues.append(f"CAL-poev-02: invalid stage {self.calendar_events_poev_stage}")
        return len(cal_poev_lectur_issues) == 0, cal_poev_lectur_issues


class CalendarEventsPolicyEvaluatorLectureSlotProcessor:
    """Institutional Policy Evaluator processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 143
    CAL_LECTURE_SLOT_FACTOR = 1.61

    def __init__(self):
        self._cal_poev_lectur_registry: Dict[str, CalendarEventsPolicyEvaluatorLectureSlotRecord] = {}
        self._cal_poev_lectur_audit: List[str] = []

    def upsert_lecture_slot_poev(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsPolicyEvaluatorLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in policy_evaluator."""
        cal_poev_lectur_rec = CalendarEventsPolicyEvaluatorLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_poev_stage=stage,
            overlap_count_poev=float(value),
        )
        self._cal_poev_lectur_registry[rec_id] = cal_poev_lectur_rec
        self._cal_poev_lectur_audit.append(f"CAL:poev:LectureSlot:{rec_id}={value:.2f}")
        return cal_poev_lectur_rec

    def quantiles_lecture_slot_band(self, cal_poev_lectur_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LectureSlot overlap_count."""
        if not cal_poev_lectur_values:
            return {"entity": "LectureSlot", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_poev_lectur_sorted = sorted(round(v * self.CAL_LECTURE_SLOT_FACTOR + 1.0, 4) for v in cal_poev_lectur_values)
        cal_poev_lectur_k = len(cal_poev_lectur_sorted) - 1
        cal_poev_lectur_p25 = cal_poev_lectur_sorted[int(0.25 * cal_poev_lectur_k)]
        cal_poev_lectur_p50 = cal_poev_lectur_sorted[int(0.50 * cal_poev_lectur_k)]
        cal_poev_lectur_p90 = cal_poev_lectur_sorted[int(0.90 * cal_poev_lectur_k)]
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "p25": cal_poev_lectur_p25,
            "p50": cal_poev_lectur_p50,
            "p90": cal_poev_lectur_p90,
        }

    def filter_lecture_slot_above_poev(self, min_overlap_count: float = 4.5) -> List[CalendarEventsPolicyEvaluatorLectureSlotRecord]:
        """Return LectureSlot records in policy_evaluator where overlap_count_poev >= threshold."""
        return [r for r in self._cal_poev_lectur_registry.values() if r.overlap_count_poev >= min_overlap_count]

    def export_lecture_slot_snapshot_poev(self) -> str:
        """Serialize LectureSlot policy_evaluator registry state as JSON snapshot."""
        cal_poev_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_poev_stage,
                "overlap_count": r.overlap_count_poev,
                "score": r.compute_lecture_slot_score_poev(),
            }
            for r in self._cal_poev_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "policy_evaluator", "entity": "LectureSlot", "rows": cal_poev_lectur_rows}, indent=2)

@dataclass
class CalendarEventsPolicyEvaluatorConflictWindowRecord:
    """Institutional Policy Evaluator record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_poev_stage: str = "RESCHEDULED"
    lead_minutes_poev: float = 15.6
    cal_poev_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "poev", "conflict_window"])
    cal_poev_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_poev(self, weight: float = 1.78) -> float:
        """Evaluate poev weighted lead_minutes score for ConflictWindow."""
        cal_poev_confli_raw = (self.lead_minutes_poev * weight) + 3.6
        cal_poev_confli_clamped = max(12.0, min(172.0, cal_poev_confli_raw))
        return round(cal_poev_confli_clamped, 4)

    def validate_conflict_window_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow policy_evaluator invariants and lead_minutes bounds [12.0, 172.0]."""
        cal_poev_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_poev_confli_issues.append("CAL-poev-03: missing conflict_window_id")
        if self.lead_minutes_poev < 12.0 or self.lead_minutes_poev > 172.0:
            cal_poev_confli_issues.append(f"CAL-poev-03: lead_minutes={self.lead_minutes_poev} outside [12.0, 172.0]")
        if self.calendar_events_poev_stage not in CAL_POLICY_EVALUATOR_STATES:
            cal_poev_confli_issues.append(f"CAL-poev-03: invalid stage {self.calendar_events_poev_stage}")
        return len(cal_poev_confli_issues) == 0, cal_poev_confli_issues


class CalendarEventsPolicyEvaluatorConflictWindowProcessor:
    """Institutional Policy Evaluator processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 172
    CAL_CONFLICT_WINDOW_FACTOR = 1.78

    def __init__(self):
        self._cal_poev_confli_registry: Dict[str, CalendarEventsPolicyEvaluatorConflictWindowRecord] = {}
        self._cal_poev_confli_audit: List[str] = []

    def upsert_conflict_window_poev(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsPolicyEvaluatorConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in policy_evaluator."""
        cal_poev_confli_rec = CalendarEventsPolicyEvaluatorConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_poev_stage=stage,
            lead_minutes_poev=float(value),
        )
        self._cal_poev_confli_registry[rec_id] = cal_poev_confli_rec
        self._cal_poev_confli_audit.append(f"CAL:poev:ConflictWindow:{rec_id}={value:.2f}")
        return cal_poev_confli_rec

    def audit_conflict_window_drift(self, cal_poev_confli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ConflictWindow threshold drift and integrity digest."""
        cal_poev_confli_breaches = [x for x in cal_poev_confli_obs if x < 12.0 or x > 172.0]
        cal_poev_confli_digest_src = f"CAL:poev:ConflictWindow:{len(cal_poev_confli_obs)}:{len(cal_poev_confli_breaches)}"
        cal_poev_confli_digest = hashlib.sha256(cal_poev_confli_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_poev_confli_ratio = round(len(cal_poev_confli_breaches) / float(len(cal_poev_confli_obs)), 4) if cal_poev_confli_obs else 0.0
        return {
            "entity": "ConflictWindow",
            "total": len(cal_poev_confli_obs),
            "breaches": len(cal_poev_confli_breaches),
            "breach_ratio": cal_poev_confli_ratio,
            "digest": cal_poev_confli_digest,
        }

    def filter_conflict_window_above_poev(self, min_lead_minutes: float = 19.0) -> List[CalendarEventsPolicyEvaluatorConflictWindowRecord]:
        """Return ConflictWindow records in policy_evaluator where lead_minutes_poev >= threshold."""
        return [r for r in self._cal_poev_confli_registry.values() if r.lead_minutes_poev >= min_lead_minutes]

    def export_conflict_window_snapshot_poev(self) -> str:
        """Serialize ConflictWindow policy_evaluator registry state as JSON snapshot."""
        cal_poev_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_poev_stage,
                "lead_minutes": r.lead_minutes_poev,
                "score": r.compute_conflict_window_score_poev(),
            }
            for r in self._cal_poev_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "policy_evaluator", "entity": "ConflictWindow", "rows": cal_poev_confli_rows}, indent=2)

@dataclass
class CalendarEventsPolicyEvaluatorIcsFeedEntryRecord:
    """Institutional Policy Evaluator record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_poev_stage: str = "CANCELLED"
    sync_lag_poev: float = 24.5
    cal_poev_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "poev", "ics_feed_entry"])
    cal_poev_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_poev(self, weight: float = 1.1) -> float:
        """Evaluate poev weighted sync_lag score for IcsFeedEntry."""
        cal_poev_ics_fe_raw = (self.sync_lag_poev * weight) + 1.5
        cal_poev_ics_fe_clamped = max(23.0, min(51.0, cal_poev_ics_fe_raw))
        return round(cal_poev_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry policy_evaluator invariants and sync_lag bounds [23.0, 51.0]."""
        cal_poev_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_poev_ics_fe_issues.append("CAL-poev-04: missing ics_feed_entry_id")
        if self.sync_lag_poev < 23.0 or self.sync_lag_poev > 51.0:
            cal_poev_ics_fe_issues.append(f"CAL-poev-04: sync_lag={self.sync_lag_poev} outside [23.0, 51.0]")
        if self.calendar_events_poev_stage not in CAL_POLICY_EVALUATOR_STATES:
            cal_poev_ics_fe_issues.append(f"CAL-poev-04: invalid stage {self.calendar_events_poev_stage}")
        return len(cal_poev_ics_fe_issues) == 0, cal_poev_ics_fe_issues


class CalendarEventsPolicyEvaluatorIcsFeedEntryProcessor:
    """Institutional Policy Evaluator processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 51
    CAL_ICS_FEED_ENTRY_FACTOR = 1.1

    def __init__(self):
        self._cal_poev_ics_fe_registry: Dict[str, CalendarEventsPolicyEvaluatorIcsFeedEntryRecord] = {}
        self._cal_poev_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_poev(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsPolicyEvaluatorIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in policy_evaluator."""
        cal_poev_ics_fe_rec = CalendarEventsPolicyEvaluatorIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_poev_stage=stage,
            sync_lag_poev=float(value),
        )
        self._cal_poev_ics_fe_registry[rec_id] = cal_poev_ics_fe_rec
        self._cal_poev_ics_fe_audit.append(f"CAL:poev:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_poev_ics_fe_rec

    def entropy_ics_feed_entry_buckets(self, cal_poev_ics_fe_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for IcsFeedEntry."""
        if not cal_poev_ics_fe_points:
            return {"entity": "IcsFeedEntry", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        cal_poev_ics_fe_lo, cal_poev_ics_fe_hi = min(cal_poev_ics_fe_points), max(cal_poev_ics_fe_points)
        cal_poev_ics_fe_span = (cal_poev_ics_fe_hi - cal_poev_ics_fe_lo) or 1.0
        cal_poev_ics_fe_hist = [0] * bins
        for cal_poev_ics_fe_p in cal_poev_ics_fe_points:
            cal_poev_ics_fe_bi = min(bins - 1, int(((cal_poev_ics_fe_p - cal_poev_ics_fe_lo) / cal_poev_ics_fe_span) * bins))
            cal_poev_ics_fe_hist[cal_poev_ics_fe_bi] += 1
        cal_poev_ics_fe_tot = float(len(cal_poev_ics_fe_points))
        cal_poev_ics_fe_ent = -sum((c / cal_poev_ics_fe_tot) * math.log2(c / cal_poev_ics_fe_tot) for c in cal_poev_ics_fe_hist if c > 0)
        return {
            "entity": "IcsFeedEntry",
            "bins": cal_poev_ics_fe_hist,
            "entropy": round(cal_poev_ics_fe_ent, 4),
        }

    def filter_ics_feed_entry_above_poev(self, min_sync_lag: float = 33.5) -> List[CalendarEventsPolicyEvaluatorIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in policy_evaluator where sync_lag_poev >= threshold."""
        return [r for r in self._cal_poev_ics_fe_registry.values() if r.sync_lag_poev >= min_sync_lag]

    def export_ics_feed_entry_snapshot_poev(self) -> str:
        """Serialize IcsFeedEntry policy_evaluator registry state as JSON snapshot."""
        cal_poev_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_poev_stage,
                "sync_lag": r.sync_lag_poev,
                "score": r.compute_ics_feed_entry_score_poev(),
            }
            for r in self._cal_poev_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "policy_evaluator", "entity": "IcsFeedEntry", "rows": cal_poev_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsPolicyEvaluatorHolidayBlockRecord:
    """Institutional Policy Evaluator record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_poev_stage: str = "SCHEDULED"
    slot_density_poev: float = 13.1
    cal_poev_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "poev", "holiday_block"])
    cal_poev_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_poev(self, weight: float = 1.27) -> float:
        """Evaluate poev weighted slot_density score for HolidayBlock."""
        cal_poev_holida_raw = (self.slot_density_poev * weight) + 4.1
        cal_poev_holida_clamped = max(9.0, min(80.0, cal_poev_holida_raw))
        return round(cal_poev_holida_clamped, 4)

    def validate_holiday_block_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock policy_evaluator invariants and slot_density bounds [9.0, 80.0]."""
        cal_poev_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_poev_holida_issues.append("CAL-poev-05: missing holiday_block_id")
        if self.slot_density_poev < 9.0 or self.slot_density_poev > 80.0:
            cal_poev_holida_issues.append(f"CAL-poev-05: slot_density={self.slot_density_poev} outside [9.0, 80.0]")
        if self.calendar_events_poev_stage not in CAL_POLICY_EVALUATOR_STATES:
            cal_poev_holida_issues.append(f"CAL-poev-05: invalid stage {self.calendar_events_poev_stage}")
        return len(cal_poev_holida_issues) == 0, cal_poev_holida_issues


class CalendarEventsPolicyEvaluatorHolidayBlockProcessor:
    """Institutional Policy Evaluator processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 80
    CAL_HOLIDAY_BLOCK_FACTOR = 1.27

    def __init__(self):
        self._cal_poev_holida_registry: Dict[str, CalendarEventsPolicyEvaluatorHolidayBlockRecord] = {}
        self._cal_poev_holida_audit: List[str] = []

    def upsert_holiday_block_poev(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsPolicyEvaluatorHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in policy_evaluator."""
        cal_poev_holida_rec = CalendarEventsPolicyEvaluatorHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_poev_stage=stage,
            slot_density_poev=float(value),
        )
        self._cal_poev_holida_registry[rec_id] = cal_poev_holida_rec
        self._cal_poev_holida_audit.append(f"CAL:poev:HolidayBlock:{rec_id}={value:.2f}")
        return cal_poev_holida_rec

    def evaluate_holiday_block_cohort(self, cal_poev_holida_samples: List[float]) -> Dict[str, Any]:
        """Compute HolidayBlock cohort dispersion and z-score outlier count."""
        if not cal_poev_holida_samples:
            return {"entity": "HolidayBlock", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        cal_poev_holida_scaled = [round((v * self.CAL_HOLIDAY_BLOCK_FACTOR) + 4.1, 4) for v in cal_poev_holida_samples]
        cal_poev_holida_n = len(cal_poev_holida_scaled)
        cal_poev_holida_mean = sum(cal_poev_holida_scaled) / float(cal_poev_holida_n)
        cal_poev_holida_var = sum((x - cal_poev_holida_mean) ** 2 for x in cal_poev_holida_scaled) / float(cal_poev_holida_n)
        cal_poev_holida_std = math.sqrt(cal_poev_holida_var) or 1e-6
        cal_poev_holida_outliers = sum(1 for x in cal_poev_holida_scaled if abs(x - cal_poev_holida_mean) > 2.0 * cal_poev_holida_std)
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "count": cal_poev_holida_n,
            "mean": round(cal_poev_holida_mean, 4),
            "std_dev": round(cal_poev_holida_std, 4),
            "outliers": cal_poev_holida_outliers,
        }

    def filter_holiday_block_above_poev(self, min_slot_density: float = 23.0) -> List[CalendarEventsPolicyEvaluatorHolidayBlockRecord]:
        """Return HolidayBlock records in policy_evaluator where slot_density_poev >= threshold."""
        return [r for r in self._cal_poev_holida_registry.values() if r.slot_density_poev >= min_slot_density]

    def export_holiday_block_snapshot_poev(self) -> str:
        """Serialize HolidayBlock policy_evaluator registry state as JSON snapshot."""
        cal_poev_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_poev_stage,
                "slot_density": r.slot_density_poev,
                "score": r.compute_holiday_block_score_poev(),
            }
            for r in self._cal_poev_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "policy_evaluator", "entity": "HolidayBlock", "rows": cal_poev_holida_rows}, indent=2)

@dataclass
class CalendarEventsPolicyEvaluatorReminderHookRecord:
    """Institutional Policy Evaluator record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_poev_stage: str = "CONFIRMED"
    overlap_count_poev: float = 22.0
    cal_poev_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "poev", "reminder_hook"])
    cal_poev_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_poev(self, weight: float = 1.44) -> float:
        """Evaluate poev weighted overlap_count score for ReminderHook."""
        cal_poev_remind_raw = (self.overlap_count_poev * weight) + 2.0
        cal_poev_remind_clamped = max(20.0, min(109.0, cal_poev_remind_raw))
        return round(cal_poev_remind_clamped, 4)

    def validate_reminder_hook_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook policy_evaluator invariants and overlap_count bounds [20.0, 109.0]."""
        cal_poev_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_poev_remind_issues.append("CAL-poev-06: missing reminder_hook_id")
        if self.overlap_count_poev < 20.0 or self.overlap_count_poev > 109.0:
            cal_poev_remind_issues.append(f"CAL-poev-06: overlap_count={self.overlap_count_poev} outside [20.0, 109.0]")
        if self.calendar_events_poev_stage not in CAL_POLICY_EVALUATOR_STATES:
            cal_poev_remind_issues.append(f"CAL-poev-06: invalid stage {self.calendar_events_poev_stage}")
        return len(cal_poev_remind_issues) == 0, cal_poev_remind_issues


class CalendarEventsPolicyEvaluatorReminderHookProcessor:
    """Institutional Policy Evaluator processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 109
    CAL_REMINDER_HOOK_FACTOR = 1.44

    def __init__(self):
        self._cal_poev_remind_registry: Dict[str, CalendarEventsPolicyEvaluatorReminderHookRecord] = {}
        self._cal_poev_remind_audit: List[str] = []

    def upsert_reminder_hook_poev(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsPolicyEvaluatorReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in policy_evaluator."""
        cal_poev_remind_rec = CalendarEventsPolicyEvaluatorReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_poev_stage=stage,
            overlap_count_poev=float(value),
        )
        self._cal_poev_remind_registry[rec_id] = cal_poev_remind_rec
        self._cal_poev_remind_audit.append(f"CAL:poev:ReminderHook:{rec_id}={value:.2f}")
        return cal_poev_remind_rec

    def smooth_reminder_hook_series(self, cal_poev_remind_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over ReminderHook overlap_count time series."""
        if not cal_poev_remind_series:
            return {"entity": "ReminderHook", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cal_poev_remind_ema = cal_poev_remind_series[0] * self.CAL_REMINDER_HOOK_FACTOR
        cal_poev_remind_prev = cal_poev_remind_ema
        for cal_poev_remind_pt in cal_poev_remind_series[1:]:
            cal_poev_remind_prev = cal_poev_remind_ema
            cal_poev_remind_adj = (cal_poev_remind_pt * self.CAL_REMINDER_HOOK_FACTOR) + 2.0
            cal_poev_remind_ema = (alpha * cal_poev_remind_adj) + ((1.0 - alpha) * cal_poev_remind_ema)
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "ema": round(cal_poev_remind_ema, 4),
            "slope": round(cal_poev_remind_ema - cal_poev_remind_prev, 4),
        }

    def filter_reminder_hook_above_poev(self, min_overlap_count: float = 37.5) -> List[CalendarEventsPolicyEvaluatorReminderHookRecord]:
        """Return ReminderHook records in policy_evaluator where overlap_count_poev >= threshold."""
        return [r for r in self._cal_poev_remind_registry.values() if r.overlap_count_poev >= min_overlap_count]

    def export_reminder_hook_snapshot_poev(self) -> str:
        """Serialize ReminderHook policy_evaluator registry state as JSON snapshot."""
        cal_poev_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_poev_stage,
                "overlap_count": r.overlap_count_poev,
                "score": r.compute_reminder_hook_score_poev(),
            }
            for r in self._cal_poev_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "policy_evaluator", "entity": "ReminderHook", "rows": cal_poev_remind_rows}, indent=2)
