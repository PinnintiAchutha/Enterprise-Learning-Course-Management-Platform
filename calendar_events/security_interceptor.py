"""Enterprise LMS Calendar Events: Security Boundary Interceptor.

Domain Code: CAL | Module: calendar_events.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
CAL_SECURITY_INTERCEPTOR_SEED = 235
CAL_SECURITY_INTERCEPTOR_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_SECURITY_INTERCEPTOR_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsSecurityInterceptorDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.6
    overlap_count: float = 2.25
    lead_minutes: float = 65.0
    sync_lag: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_security_interceptor_235"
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

class CalendarEventsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Calendar Events (CAL)."""

    def __init__(self, capacity: float = 55.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._calendar_events_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_term_milestone_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for TermMilestone actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._calendar_events_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._calendar_events_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._calendar_events_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_lecture_slot_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from LectureSlot input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class CalendarEventsSecurityInterceptorTermMilestoneRecord:
    """Security Boundary Interceptor record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_sein_stage: str = "SCHEDULED"
    slot_density_sein: float = 11.0
    cal_sein_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "term_milestone"])
    cal_sein_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_sein(self, weight: float = 1.65) -> float:
        """Evaluate sein weighted slot_density score for TermMilestone."""
        cal_sein_term_m_raw = (self.slot_density_sein * weight) + 0.0
        cal_sein_term_m_clamped = max(11.0, min(135.0, cal_sein_term_m_raw))
        return round(cal_sein_term_m_clamped, 4)

    def validate_term_milestone_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone security_interceptor invariants and slot_density bounds [11.0, 135.0]."""
        cal_sein_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_sein_term_m_issues.append("CAL-sein-01: missing term_milestone_id")
        if self.slot_density_sein < 11.0 or self.slot_density_sein > 135.0:
            cal_sein_term_m_issues.append(f"CAL-sein-01: slot_density={self.slot_density_sein} outside [11.0, 135.0]")
        if self.calendar_events_sein_stage not in CAL_SECURITY_INTERCEPTOR_STATES:
            cal_sein_term_m_issues.append(f"CAL-sein-01: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_term_m_issues) == 0, cal_sein_term_m_issues


class CalendarEventsSecurityInterceptorTermMilestoneProcessor:
    """Security Boundary Interceptor processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 135
    CAL_TERM_MILESTONE_FACTOR = 1.65

    def __init__(self):
        self._cal_sein_term_m_registry: Dict[str, CalendarEventsSecurityInterceptorTermMilestoneRecord] = {}
        self._cal_sein_term_m_audit: List[str] = []

    def upsert_term_milestone_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsSecurityInterceptorTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in security_interceptor."""
        cal_sein_term_m_rec = CalendarEventsSecurityInterceptorTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_sein_stage=stage,
            slot_density_sein=float(value),
        )
        self._cal_sein_term_m_registry[rec_id] = cal_sein_term_m_rec
        self._cal_sein_term_m_audit.append(f"CAL:sein:TermMilestone:{rec_id}={value:.2f}")
        return cal_sein_term_m_rec

    def entropy_term_milestone_buckets(self, cal_sein_term_m_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TermMilestone."""
        if not cal_sein_term_m_points:
            return {"entity": "TermMilestone", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cal_sein_term_m_lo, cal_sein_term_m_hi = min(cal_sein_term_m_points), max(cal_sein_term_m_points)
        cal_sein_term_m_span = (cal_sein_term_m_hi - cal_sein_term_m_lo) or 1.0
        cal_sein_term_m_hist = [0] * bins
        for cal_sein_term_m_p in cal_sein_term_m_points:
            cal_sein_term_m_bi = min(bins - 1, int(((cal_sein_term_m_p - cal_sein_term_m_lo) / cal_sein_term_m_span) * bins))
            cal_sein_term_m_hist[cal_sein_term_m_bi] += 1
        cal_sein_term_m_tot = float(len(cal_sein_term_m_points))
        cal_sein_term_m_ent = -sum((c / cal_sein_term_m_tot) * math.log2(c / cal_sein_term_m_tot) for c in cal_sein_term_m_hist if c > 0)
        return {
            "entity": "TermMilestone",
            "bins": cal_sein_term_m_hist,
            "entropy": round(cal_sein_term_m_ent, 4),
        }

    def filter_term_milestone_above_sein(self, min_slot_density: float = 11.0) -> List[CalendarEventsSecurityInterceptorTermMilestoneRecord]:
        """Return TermMilestone records in security_interceptor where slot_density_sein >= threshold."""
        return [r for r in self._cal_sein_term_m_registry.values() if r.slot_density_sein >= min_slot_density]

    def export_term_milestone_snapshot_sein(self) -> str:
        """Serialize TermMilestone security_interceptor registry state as JSON snapshot."""
        cal_sein_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_sein_stage,
                "slot_density": r.slot_density_sein,
                "score": r.compute_term_milestone_score_sein(),
            }
            for r in self._cal_sein_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "security_interceptor", "entity": "TermMilestone", "rows": cal_sein_term_m_rows}, indent=2)

@dataclass
class CalendarEventsSecurityInterceptorLectureSlotRecord:
    """Security Boundary Interceptor record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_sein_stage: str = "CONFIRMED"
    overlap_count_sein: float = 22.0
    cal_sein_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "lecture_slot"])
    cal_sein_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_sein(self, weight: float = 1.82) -> float:
        """Evaluate sein weighted overlap_count score for LectureSlot."""
        cal_sein_lectur_raw = (self.overlap_count_sein * weight) + 0.0
        cal_sein_lectur_clamped = max(22.0, min(164.0, cal_sein_lectur_raw))
        return round(cal_sein_lectur_clamped, 4)

    def validate_lecture_slot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot security_interceptor invariants and overlap_count bounds [22.0, 164.0]."""
        cal_sein_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_sein_lectur_issues.append("CAL-sein-02: missing lecture_slot_id")
        if self.overlap_count_sein < 22.0 or self.overlap_count_sein > 164.0:
            cal_sein_lectur_issues.append(f"CAL-sein-02: overlap_count={self.overlap_count_sein} outside [22.0, 164.0]")
        if self.calendar_events_sein_stage not in CAL_SECURITY_INTERCEPTOR_STATES:
            cal_sein_lectur_issues.append(f"CAL-sein-02: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_lectur_issues) == 0, cal_sein_lectur_issues


class CalendarEventsSecurityInterceptorLectureSlotProcessor:
    """Security Boundary Interceptor processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 164
    CAL_LECTURE_SLOT_FACTOR = 1.82

    def __init__(self):
        self._cal_sein_lectur_registry: Dict[str, CalendarEventsSecurityInterceptorLectureSlotRecord] = {}
        self._cal_sein_lectur_audit: List[str] = []

    def upsert_lecture_slot_sein(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsSecurityInterceptorLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in security_interceptor."""
        cal_sein_lectur_rec = CalendarEventsSecurityInterceptorLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_sein_stage=stage,
            overlap_count_sein=float(value),
        )
        self._cal_sein_lectur_registry[rec_id] = cal_sein_lectur_rec
        self._cal_sein_lectur_audit.append(f"CAL:sein:LectureSlot:{rec_id}={value:.2f}")
        return cal_sein_lectur_rec

    def evaluate_lecture_slot_cohort(self, cal_sein_lectur_samples: List[float]) -> Dict[str, Any]:
        """Compute LectureSlot cohort dispersion and z-score outlier count."""
        if not cal_sein_lectur_samples:
            return {"entity": "LectureSlot", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cal_sein_lectur_scaled = [round((v * self.CAL_LECTURE_SLOT_FACTOR) + 0.0, 4) for v in cal_sein_lectur_samples]
        cal_sein_lectur_n = len(cal_sein_lectur_scaled)
        cal_sein_lectur_mean = sum(cal_sein_lectur_scaled) / float(cal_sein_lectur_n)
        cal_sein_lectur_var = sum((x - cal_sein_lectur_mean) ** 2 for x in cal_sein_lectur_scaled) / float(cal_sein_lectur_n)
        cal_sein_lectur_std = math.sqrt(cal_sein_lectur_var) or 1e-6
        cal_sein_lectur_outliers = sum(1 for x in cal_sein_lectur_scaled if abs(x - cal_sein_lectur_mean) > 2.0 * cal_sein_lectur_std)
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "count": cal_sein_lectur_n,
            "mean": round(cal_sein_lectur_mean, 4),
            "std_dev": round(cal_sein_lectur_std, 4),
            "outliers": cal_sein_lectur_outliers,
        }

    def filter_lecture_slot_above_sein(self, min_overlap_count: float = 25.5) -> List[CalendarEventsSecurityInterceptorLectureSlotRecord]:
        """Return LectureSlot records in security_interceptor where overlap_count_sein >= threshold."""
        return [r for r in self._cal_sein_lectur_registry.values() if r.overlap_count_sein >= min_overlap_count]

    def export_lecture_slot_snapshot_sein(self) -> str:
        """Serialize LectureSlot security_interceptor registry state as JSON snapshot."""
        cal_sein_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_sein_stage,
                "overlap_count": r.overlap_count_sein,
                "score": r.compute_lecture_slot_score_sein(),
            }
            for r in self._cal_sein_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "security_interceptor", "entity": "LectureSlot", "rows": cal_sein_lectur_rows}, indent=2)

@dataclass
class CalendarEventsSecurityInterceptorConflictWindowRecord:
    """Security Boundary Interceptor record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_sein_stage: str = "RESCHEDULED"
    lead_minutes_sein: float = 8.0
    cal_sein_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "conflict_window"])
    cal_sein_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_sein(self, weight: float = 1.14) -> float:
        """Evaluate sein weighted lead_minutes score for ConflictWindow."""
        cal_sein_confli_raw = (self.lead_minutes_sein * weight) + 0.0
        cal_sein_confli_clamped = max(8.0, min(193.0, cal_sein_confli_raw))
        return round(cal_sein_confli_clamped, 4)

    def validate_conflict_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow security_interceptor invariants and lead_minutes bounds [8.0, 193.0]."""
        cal_sein_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_sein_confli_issues.append("CAL-sein-03: missing conflict_window_id")
        if self.lead_minutes_sein < 8.0 or self.lead_minutes_sein > 193.0:
            cal_sein_confli_issues.append(f"CAL-sein-03: lead_minutes={self.lead_minutes_sein} outside [8.0, 193.0]")
        if self.calendar_events_sein_stage not in CAL_SECURITY_INTERCEPTOR_STATES:
            cal_sein_confli_issues.append(f"CAL-sein-03: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_confli_issues) == 0, cal_sein_confli_issues


class CalendarEventsSecurityInterceptorConflictWindowProcessor:
    """Security Boundary Interceptor processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 193
    CAL_CONFLICT_WINDOW_FACTOR = 1.14

    def __init__(self):
        self._cal_sein_confli_registry: Dict[str, CalendarEventsSecurityInterceptorConflictWindowRecord] = {}
        self._cal_sein_confli_audit: List[str] = []

    def upsert_conflict_window_sein(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsSecurityInterceptorConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in security_interceptor."""
        cal_sein_confli_rec = CalendarEventsSecurityInterceptorConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_sein_stage=stage,
            lead_minutes_sein=float(value),
        )
        self._cal_sein_confli_registry[rec_id] = cal_sein_confli_rec
        self._cal_sein_confli_audit.append(f"CAL:sein:ConflictWindow:{rec_id}={value:.2f}")
        return cal_sein_confli_rec

    def smooth_conflict_window_series(self, cal_sein_confli_series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over ConflictWindow lead_minutes time series."""
        if not cal_sein_confli_series:
            return {"entity": "ConflictWindow", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cal_sein_confli_ema = cal_sein_confli_series[0] * self.CAL_CONFLICT_WINDOW_FACTOR
        cal_sein_confli_prev = cal_sein_confli_ema
        for cal_sein_confli_pt in cal_sein_confli_series[1:]:
            cal_sein_confli_prev = cal_sein_confli_ema
            cal_sein_confli_adj = (cal_sein_confli_pt * self.CAL_CONFLICT_WINDOW_FACTOR) + 0.0
            cal_sein_confli_ema = (alpha * cal_sein_confli_adj) + ((1.0 - alpha) * cal_sein_confli_ema)
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "ema": round(cal_sein_confli_ema, 4),
            "slope": round(cal_sein_confli_ema - cal_sein_confli_prev, 4),
        }

    def filter_conflict_window_above_sein(self, min_lead_minutes: float = 15.0) -> List[CalendarEventsSecurityInterceptorConflictWindowRecord]:
        """Return ConflictWindow records in security_interceptor where lead_minutes_sein >= threshold."""
        return [r for r in self._cal_sein_confli_registry.values() if r.lead_minutes_sein >= min_lead_minutes]

    def export_conflict_window_snapshot_sein(self) -> str:
        """Serialize ConflictWindow security_interceptor registry state as JSON snapshot."""
        cal_sein_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_sein_stage,
                "lead_minutes": r.lead_minutes_sein,
                "score": r.compute_conflict_window_score_sein(),
            }
            for r in self._cal_sein_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "security_interceptor", "entity": "ConflictWindow", "rows": cal_sein_confli_rows}, indent=2)

@dataclass
class CalendarEventsSecurityInterceptorIcsFeedEntryRecord:
    """Security Boundary Interceptor record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_sein_stage: str = "CANCELLED"
    sync_lag_sein: float = 19.0
    cal_sein_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "ics_feed_entry"])
    cal_sein_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_sein(self, weight: float = 1.31) -> float:
        """Evaluate sein weighted sync_lag score for IcsFeedEntry."""
        cal_sein_ics_fe_raw = (self.sync_lag_sein * weight) + 0.0
        cal_sein_ics_fe_clamped = max(19.0, min(72.0, cal_sein_ics_fe_raw))
        return round(cal_sein_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry security_interceptor invariants and sync_lag bounds [19.0, 72.0]."""
        cal_sein_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_sein_ics_fe_issues.append("CAL-sein-04: missing ics_feed_entry_id")
        if self.sync_lag_sein < 19.0 or self.sync_lag_sein > 72.0:
            cal_sein_ics_fe_issues.append(f"CAL-sein-04: sync_lag={self.sync_lag_sein} outside [19.0, 72.0]")
        if self.calendar_events_sein_stage not in CAL_SECURITY_INTERCEPTOR_STATES:
            cal_sein_ics_fe_issues.append(f"CAL-sein-04: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_ics_fe_issues) == 0, cal_sein_ics_fe_issues


class CalendarEventsSecurityInterceptorIcsFeedEntryProcessor:
    """Security Boundary Interceptor processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 72
    CAL_ICS_FEED_ENTRY_FACTOR = 1.31

    def __init__(self):
        self._cal_sein_ics_fe_registry: Dict[str, CalendarEventsSecurityInterceptorIcsFeedEntryRecord] = {}
        self._cal_sein_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_sein(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsSecurityInterceptorIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in security_interceptor."""
        cal_sein_ics_fe_rec = CalendarEventsSecurityInterceptorIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_sein_stage=stage,
            sync_lag_sein=float(value),
        )
        self._cal_sein_ics_fe_registry[rec_id] = cal_sein_ics_fe_rec
        self._cal_sein_ics_fe_audit.append(f"CAL:sein:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_sein_ics_fe_rec

    def quantiles_ics_feed_entry_band(self, cal_sein_ics_fe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IcsFeedEntry sync_lag."""
        if not cal_sein_ics_fe_values:
            return {"entity": "IcsFeedEntry", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_sein_ics_fe_sorted = sorted(round(v * self.CAL_ICS_FEED_ENTRY_FACTOR + 0.0, 4) for v in cal_sein_ics_fe_values)
        cal_sein_ics_fe_k = len(cal_sein_ics_fe_sorted) - 1
        cal_sein_ics_fe_p25 = cal_sein_ics_fe_sorted[int(0.25 * cal_sein_ics_fe_k)]
        cal_sein_ics_fe_p50 = cal_sein_ics_fe_sorted[int(0.50 * cal_sein_ics_fe_k)]
        cal_sein_ics_fe_p90 = cal_sein_ics_fe_sorted[int(0.90 * cal_sein_ics_fe_k)]
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "p25": cal_sein_ics_fe_p25,
            "p50": cal_sein_ics_fe_p50,
            "p90": cal_sein_ics_fe_p90,
        }

    def filter_ics_feed_entry_above_sein(self, min_sync_lag: float = 29.5) -> List[CalendarEventsSecurityInterceptorIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in security_interceptor where sync_lag_sein >= threshold."""
        return [r for r in self._cal_sein_ics_fe_registry.values() if r.sync_lag_sein >= min_sync_lag]

    def export_ics_feed_entry_snapshot_sein(self) -> str:
        """Serialize IcsFeedEntry security_interceptor registry state as JSON snapshot."""
        cal_sein_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_sein_stage,
                "sync_lag": r.sync_lag_sein,
                "score": r.compute_ics_feed_entry_score_sein(),
            }
            for r in self._cal_sein_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "security_interceptor", "entity": "IcsFeedEntry", "rows": cal_sein_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsSecurityInterceptorHolidayBlockRecord:
    """Security Boundary Interceptor record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_sein_stage: str = "SCHEDULED"
    slot_density_sein: float = 5.0
    cal_sein_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "holiday_block"])
    cal_sein_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_sein(self, weight: float = 1.48) -> float:
        """Evaluate sein weighted slot_density score for HolidayBlock."""
        cal_sein_holida_raw = (self.slot_density_sein * weight) + 0.0
        cal_sein_holida_clamped = max(5.0, min(101.0, cal_sein_holida_raw))
        return round(cal_sein_holida_clamped, 4)

    def validate_holiday_block_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock security_interceptor invariants and slot_density bounds [5.0, 101.0]."""
        cal_sein_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_sein_holida_issues.append("CAL-sein-05: missing holiday_block_id")
        if self.slot_density_sein < 5.0 or self.slot_density_sein > 101.0:
            cal_sein_holida_issues.append(f"CAL-sein-05: slot_density={self.slot_density_sein} outside [5.0, 101.0]")
        if self.calendar_events_sein_stage not in CAL_SECURITY_INTERCEPTOR_STATES:
            cal_sein_holida_issues.append(f"CAL-sein-05: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_holida_issues) == 0, cal_sein_holida_issues


class CalendarEventsSecurityInterceptorHolidayBlockProcessor:
    """Security Boundary Interceptor processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 101
    CAL_HOLIDAY_BLOCK_FACTOR = 1.48

    def __init__(self):
        self._cal_sein_holida_registry: Dict[str, CalendarEventsSecurityInterceptorHolidayBlockRecord] = {}
        self._cal_sein_holida_audit: List[str] = []

    def upsert_holiday_block_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsSecurityInterceptorHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in security_interceptor."""
        cal_sein_holida_rec = CalendarEventsSecurityInterceptorHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_sein_stage=stage,
            slot_density_sein=float(value),
        )
        self._cal_sein_holida_registry[rec_id] = cal_sein_holida_rec
        self._cal_sein_holida_audit.append(f"CAL:sein:HolidayBlock:{rec_id}={value:.2f}")
        return cal_sein_holida_rec

    def audit_holiday_block_drift(self, cal_sein_holida_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HolidayBlock threshold drift and integrity digest."""
        cal_sein_holida_breaches = [x for x in cal_sein_holida_obs if x < 5.0 or x > 101.0]
        cal_sein_holida_digest_src = f"CAL:sein:HolidayBlock:{len(cal_sein_holida_obs)}:{len(cal_sein_holida_breaches)}"
        cal_sein_holida_digest = hashlib.sha256(cal_sein_holida_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_sein_holida_ratio = round(len(cal_sein_holida_breaches) / float(len(cal_sein_holida_obs)), 4) if cal_sein_holida_obs else 0.0
        return {
            "entity": "HolidayBlock",
            "total": len(cal_sein_holida_obs),
            "breaches": len(cal_sein_holida_breaches),
            "breach_ratio": cal_sein_holida_ratio,
            "digest": cal_sein_holida_digest,
        }

    def filter_holiday_block_above_sein(self, min_slot_density: float = 19.0) -> List[CalendarEventsSecurityInterceptorHolidayBlockRecord]:
        """Return HolidayBlock records in security_interceptor where slot_density_sein >= threshold."""
        return [r for r in self._cal_sein_holida_registry.values() if r.slot_density_sein >= min_slot_density]

    def export_holiday_block_snapshot_sein(self) -> str:
        """Serialize HolidayBlock security_interceptor registry state as JSON snapshot."""
        cal_sein_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_sein_stage,
                "slot_density": r.slot_density_sein,
                "score": r.compute_holiday_block_score_sein(),
            }
            for r in self._cal_sein_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "security_interceptor", "entity": "HolidayBlock", "rows": cal_sein_holida_rows}, indent=2)

@dataclass
class CalendarEventsSecurityInterceptorReminderHookRecord:
    """Security Boundary Interceptor record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_sein_stage: str = "CONFIRMED"
    overlap_count_sein: float = 16.0
    cal_sein_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "reminder_hook"])
    cal_sein_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_sein(self, weight: float = 1.65) -> float:
        """Evaluate sein weighted overlap_count score for ReminderHook."""
        cal_sein_remind_raw = (self.overlap_count_sein * weight) + 0.0
        cal_sein_remind_clamped = max(16.0, min(130.0, cal_sein_remind_raw))
        return round(cal_sein_remind_clamped, 4)

    def validate_reminder_hook_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook security_interceptor invariants and overlap_count bounds [16.0, 130.0]."""
        cal_sein_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_sein_remind_issues.append("CAL-sein-06: missing reminder_hook_id")
        if self.overlap_count_sein < 16.0 or self.overlap_count_sein > 130.0:
            cal_sein_remind_issues.append(f"CAL-sein-06: overlap_count={self.overlap_count_sein} outside [16.0, 130.0]")
        if self.calendar_events_sein_stage not in CAL_SECURITY_INTERCEPTOR_STATES:
            cal_sein_remind_issues.append(f"CAL-sein-06: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_remind_issues) == 0, cal_sein_remind_issues


class CalendarEventsSecurityInterceptorReminderHookProcessor:
    """Security Boundary Interceptor processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 130
    CAL_REMINDER_HOOK_FACTOR = 1.65

    def __init__(self):
        self._cal_sein_remind_registry: Dict[str, CalendarEventsSecurityInterceptorReminderHookRecord] = {}
        self._cal_sein_remind_audit: List[str] = []

    def upsert_reminder_hook_sein(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsSecurityInterceptorReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in security_interceptor."""
        cal_sein_remind_rec = CalendarEventsSecurityInterceptorReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_sein_stage=stage,
            overlap_count_sein=float(value),
        )
        self._cal_sein_remind_registry[rec_id] = cal_sein_remind_rec
        self._cal_sein_remind_audit.append(f"CAL:sein:ReminderHook:{rec_id}={value:.2f}")
        return cal_sein_remind_rec

    def entropy_reminder_hook_buckets(self, cal_sein_remind_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReminderHook."""
        if not cal_sein_remind_points:
            return {"entity": "ReminderHook", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cal_sein_remind_lo, cal_sein_remind_hi = min(cal_sein_remind_points), max(cal_sein_remind_points)
        cal_sein_remind_span = (cal_sein_remind_hi - cal_sein_remind_lo) or 1.0
        cal_sein_remind_hist = [0] * bins
        for cal_sein_remind_p in cal_sein_remind_points:
            cal_sein_remind_bi = min(bins - 1, int(((cal_sein_remind_p - cal_sein_remind_lo) / cal_sein_remind_span) * bins))
            cal_sein_remind_hist[cal_sein_remind_bi] += 1
        cal_sein_remind_tot = float(len(cal_sein_remind_points))
        cal_sein_remind_ent = -sum((c / cal_sein_remind_tot) * math.log2(c / cal_sein_remind_tot) for c in cal_sein_remind_hist if c > 0)
        return {
            "entity": "ReminderHook",
            "bins": cal_sein_remind_hist,
            "entropy": round(cal_sein_remind_ent, 4),
        }

    def filter_reminder_hook_above_sein(self, min_overlap_count: float = 33.5) -> List[CalendarEventsSecurityInterceptorReminderHookRecord]:
        """Return ReminderHook records in security_interceptor where overlap_count_sein >= threshold."""
        return [r for r in self._cal_sein_remind_registry.values() if r.overlap_count_sein >= min_overlap_count]

    def export_reminder_hook_snapshot_sein(self) -> str:
        """Serialize ReminderHook security_interceptor registry state as JSON snapshot."""
        cal_sein_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_sein_stage,
                "overlap_count": r.overlap_count_sein,
                "score": r.compute_reminder_hook_score_sein(),
            }
            for r in self._cal_sein_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "security_interceptor", "entity": "ReminderHook", "rows": cal_sein_remind_rows}, indent=2)
