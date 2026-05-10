"""Enterprise LMS Calendar Events: Finite State Machine Engine.

Domain Code: CAL | Module: calendar_events.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
CAL_WORKFLOW_STATE_MACHINE_SEED = 249
CAL_WORKFLOW_STATE_MACHINE_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_WORKFLOW_STATE_MACHINE_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsWorkflowStateMachineDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.74
    overlap_count: float = 1.45
    lead_minutes: float = 79.0
    sync_lag: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_workflow_state_machine_249"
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

class CalendarEventsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Calendar Events (CAL)."""

    TRANSITIONS_CAL: Dict[str, Set[str]] = {
        "SCHEDULED": {"CONFIRMED", "CANCELLED"},
        "CONFIRMED": {"RESCHEDULED", "CANCELLED"},
        "RESCHEDULED": {"CANCELLED", "CONFIRMED"},
        "CANCELLED": set(),
    }

    def __init__(self):
        self._calendar_events_states: Dict[str, str] = {}
        self._calendar_events_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_term_milestone_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_lecture_slot(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for LectureSlot to target_state."""
        current = self._calendar_events_states.get(entity_id, "SCHEDULED")
        allowed = self.TRANSITIONS_CAL.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed calendar_events transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked calendar_events transition {current} -> {target_state}"
        self._calendar_events_states[entity_id] = target_state
        self._calendar_events_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CalendarEventsWorkflowStateMachineTermMilestoneRecord:
    """Finite State Machine Engine record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_wostma_stage: str = "SCHEDULED"
    slot_density_wostma: float = 29.2
    cal_wostma_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "wostma", "term_milestone"])
    cal_wostma_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_wostma(self, weight: float = 1.79) -> float:
        """Evaluate wostma weighted slot_density score for TermMilestone."""
        cal_wostma_term_m_raw = (self.slot_density_wostma * weight) + 4.2
        cal_wostma_term_m_clamped = max(25.0, min(149.0, cal_wostma_term_m_raw))
        return round(cal_wostma_term_m_clamped, 4)

    def validate_term_milestone_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone workflow_state_machine invariants and slot_density bounds [25.0, 149.0]."""
        cal_wostma_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_wostma_term_m_issues.append("CAL-wostma-01: missing term_milestone_id")
        if self.slot_density_wostma < 25.0 or self.slot_density_wostma > 149.0:
            cal_wostma_term_m_issues.append(f"CAL-wostma-01: slot_density={self.slot_density_wostma} outside [25.0, 149.0]")
        if self.calendar_events_wostma_stage not in CAL_WORKFLOW_STATE_MACHINE_STATES:
            cal_wostma_term_m_issues.append(f"CAL-wostma-01: invalid stage {self.calendar_events_wostma_stage}")
        return len(cal_wostma_term_m_issues) == 0, cal_wostma_term_m_issues


class CalendarEventsWorkflowStateMachineTermMilestoneProcessor:
    """Finite State Machine Engine processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 149
    CAL_TERM_MILESTONE_FACTOR = 1.79

    def __init__(self):
        self._cal_wostma_term_m_registry: Dict[str, CalendarEventsWorkflowStateMachineTermMilestoneRecord] = {}
        self._cal_wostma_term_m_audit: List[str] = []

    def upsert_term_milestone_wostma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsWorkflowStateMachineTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in workflow_state_machine."""
        cal_wostma_term_m_rec = CalendarEventsWorkflowStateMachineTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_wostma_stage=stage,
            slot_density_wostma=float(value),
        )
        self._cal_wostma_term_m_registry[rec_id] = cal_wostma_term_m_rec
        self._cal_wostma_term_m_audit.append(f"CAL:wostma:TermMilestone:{rec_id}={value:.2f}")
        return cal_wostma_term_m_rec

    def smooth_term_milestone_series(self, cal_wostma_term_m_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over TermMilestone slot_density time series."""
        if not cal_wostma_term_m_series:
            return {"entity": "TermMilestone", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cal_wostma_term_m_ema = cal_wostma_term_m_series[0] * self.CAL_TERM_MILESTONE_FACTOR
        cal_wostma_term_m_prev = cal_wostma_term_m_ema
        for cal_wostma_term_m_pt in cal_wostma_term_m_series[1:]:
            cal_wostma_term_m_prev = cal_wostma_term_m_ema
            cal_wostma_term_m_adj = (cal_wostma_term_m_pt * self.CAL_TERM_MILESTONE_FACTOR) + 4.2
            cal_wostma_term_m_ema = (alpha * cal_wostma_term_m_adj) + ((1.0 - alpha) * cal_wostma_term_m_ema)
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "ema": round(cal_wostma_term_m_ema, 4),
            "slope": round(cal_wostma_term_m_ema - cal_wostma_term_m_prev, 4),
        }

    def filter_term_milestone_above_wostma(self, min_slot_density: float = 25.0) -> List[CalendarEventsWorkflowStateMachineTermMilestoneRecord]:
        """Return TermMilestone records in workflow_state_machine where slot_density_wostma >= threshold."""
        return [r for r in self._cal_wostma_term_m_registry.values() if r.slot_density_wostma >= min_slot_density]

    def export_term_milestone_snapshot_wostma(self) -> str:
        """Serialize TermMilestone workflow_state_machine registry state as JSON snapshot."""
        cal_wostma_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_wostma_stage,
                "slot_density": r.slot_density_wostma,
                "score": r.compute_term_milestone_score_wostma(),
            }
            for r in self._cal_wostma_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "workflow_state_machine", "entity": "TermMilestone", "rows": cal_wostma_term_m_rows}, indent=2)

@dataclass
class CalendarEventsWorkflowStateMachineLectureSlotRecord:
    """Finite State Machine Engine record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_wostma_stage: str = "CONFIRMED"
    overlap_count_wostma: float = 11.9
    cal_wostma_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "wostma", "lecture_slot"])
    cal_wostma_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_wostma(self, weight: float = 1.11) -> float:
        """Evaluate wostma weighted overlap_count score for LectureSlot."""
        cal_wostma_lectur_raw = (self.overlap_count_wostma * weight) + 0.9
        cal_wostma_lectur_clamped = max(11.0, min(178.0, cal_wostma_lectur_raw))
        return round(cal_wostma_lectur_clamped, 4)

    def validate_lecture_slot_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot workflow_state_machine invariants and overlap_count bounds [11.0, 178.0]."""
        cal_wostma_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_wostma_lectur_issues.append("CAL-wostma-02: missing lecture_slot_id")
        if self.overlap_count_wostma < 11.0 or self.overlap_count_wostma > 178.0:
            cal_wostma_lectur_issues.append(f"CAL-wostma-02: overlap_count={self.overlap_count_wostma} outside [11.0, 178.0]")
        if self.calendar_events_wostma_stage not in CAL_WORKFLOW_STATE_MACHINE_STATES:
            cal_wostma_lectur_issues.append(f"CAL-wostma-02: invalid stage {self.calendar_events_wostma_stage}")
        return len(cal_wostma_lectur_issues) == 0, cal_wostma_lectur_issues


class CalendarEventsWorkflowStateMachineLectureSlotProcessor:
    """Finite State Machine Engine processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 178
    CAL_LECTURE_SLOT_FACTOR = 1.11

    def __init__(self):
        self._cal_wostma_lectur_registry: Dict[str, CalendarEventsWorkflowStateMachineLectureSlotRecord] = {}
        self._cal_wostma_lectur_audit: List[str] = []

    def upsert_lecture_slot_wostma(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsWorkflowStateMachineLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in workflow_state_machine."""
        cal_wostma_lectur_rec = CalendarEventsWorkflowStateMachineLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_wostma_stage=stage,
            overlap_count_wostma=float(value),
        )
        self._cal_wostma_lectur_registry[rec_id] = cal_wostma_lectur_rec
        self._cal_wostma_lectur_audit.append(f"CAL:wostma:LectureSlot:{rec_id}={value:.2f}")
        return cal_wostma_lectur_rec

    def quantiles_lecture_slot_band(self, cal_wostma_lectur_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LectureSlot overlap_count."""
        if not cal_wostma_lectur_values:
            return {"entity": "LectureSlot", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_wostma_lectur_sorted = sorted(round(v * self.CAL_LECTURE_SLOT_FACTOR + 0.9, 4) for v in cal_wostma_lectur_values)
        cal_wostma_lectur_k = len(cal_wostma_lectur_sorted) - 1
        cal_wostma_lectur_p25 = cal_wostma_lectur_sorted[int(0.25 * cal_wostma_lectur_k)]
        cal_wostma_lectur_p50 = cal_wostma_lectur_sorted[int(0.50 * cal_wostma_lectur_k)]
        cal_wostma_lectur_p90 = cal_wostma_lectur_sorted[int(0.90 * cal_wostma_lectur_k)]
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "p25": cal_wostma_lectur_p25,
            "p50": cal_wostma_lectur_p50,
            "p90": cal_wostma_lectur_p90,
        }

    def filter_lecture_slot_above_wostma(self, min_overlap_count: float = 14.5) -> List[CalendarEventsWorkflowStateMachineLectureSlotRecord]:
        """Return LectureSlot records in workflow_state_machine where overlap_count_wostma >= threshold."""
        return [r for r in self._cal_wostma_lectur_registry.values() if r.overlap_count_wostma >= min_overlap_count]

    def export_lecture_slot_snapshot_wostma(self) -> str:
        """Serialize LectureSlot workflow_state_machine registry state as JSON snapshot."""
        cal_wostma_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_wostma_stage,
                "overlap_count": r.overlap_count_wostma,
                "score": r.compute_lecture_slot_score_wostma(),
            }
            for r in self._cal_wostma_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "workflow_state_machine", "entity": "LectureSlot", "rows": cal_wostma_lectur_rows}, indent=2)

@dataclass
class CalendarEventsWorkflowStateMachineConflictWindowRecord:
    """Finite State Machine Engine record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_wostma_stage: str = "RESCHEDULED"
    lead_minutes_wostma: float = 24.3
    cal_wostma_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "wostma", "conflict_window"])
    cal_wostma_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_wostma(self, weight: float = 1.28) -> float:
        """Evaluate wostma weighted lead_minutes score for ConflictWindow."""
        cal_wostma_confli_raw = (self.lead_minutes_wostma * weight) + 2.3
        cal_wostma_confli_clamped = max(22.0, min(57.0, cal_wostma_confli_raw))
        return round(cal_wostma_confli_clamped, 4)

    def validate_conflict_window_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow workflow_state_machine invariants and lead_minutes bounds [22.0, 57.0]."""
        cal_wostma_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_wostma_confli_issues.append("CAL-wostma-03: missing conflict_window_id")
        if self.lead_minutes_wostma < 22.0 or self.lead_minutes_wostma > 57.0:
            cal_wostma_confli_issues.append(f"CAL-wostma-03: lead_minutes={self.lead_minutes_wostma} outside [22.0, 57.0]")
        if self.calendar_events_wostma_stage not in CAL_WORKFLOW_STATE_MACHINE_STATES:
            cal_wostma_confli_issues.append(f"CAL-wostma-03: invalid stage {self.calendar_events_wostma_stage}")
        return len(cal_wostma_confli_issues) == 0, cal_wostma_confli_issues


class CalendarEventsWorkflowStateMachineConflictWindowProcessor:
    """Finite State Machine Engine processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 57
    CAL_CONFLICT_WINDOW_FACTOR = 1.28

    def __init__(self):
        self._cal_wostma_confli_registry: Dict[str, CalendarEventsWorkflowStateMachineConflictWindowRecord] = {}
        self._cal_wostma_confli_audit: List[str] = []

    def upsert_conflict_window_wostma(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsWorkflowStateMachineConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in workflow_state_machine."""
        cal_wostma_confli_rec = CalendarEventsWorkflowStateMachineConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_wostma_stage=stage,
            lead_minutes_wostma=float(value),
        )
        self._cal_wostma_confli_registry[rec_id] = cal_wostma_confli_rec
        self._cal_wostma_confli_audit.append(f"CAL:wostma:ConflictWindow:{rec_id}={value:.2f}")
        return cal_wostma_confli_rec

    def audit_conflict_window_drift(self, cal_wostma_confli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ConflictWindow threshold drift and integrity digest."""
        cal_wostma_confli_breaches = [x for x in cal_wostma_confli_obs if x < 22.0 or x > 57.0]
        cal_wostma_confli_digest_src = f"CAL:wostma:ConflictWindow:{len(cal_wostma_confli_obs)}:{len(cal_wostma_confli_breaches)}"
        cal_wostma_confli_digest = hashlib.sha256(cal_wostma_confli_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_wostma_confli_ratio = round(len(cal_wostma_confli_breaches) / float(len(cal_wostma_confli_obs)), 4) if cal_wostma_confli_obs else 0.0
        return {
            "entity": "ConflictWindow",
            "total": len(cal_wostma_confli_obs),
            "breaches": len(cal_wostma_confli_breaches),
            "breach_ratio": cal_wostma_confli_ratio,
            "digest": cal_wostma_confli_digest,
        }

    def filter_conflict_window_above_wostma(self, min_lead_minutes: float = 29.0) -> List[CalendarEventsWorkflowStateMachineConflictWindowRecord]:
        """Return ConflictWindow records in workflow_state_machine where lead_minutes_wostma >= threshold."""
        return [r for r in self._cal_wostma_confli_registry.values() if r.lead_minutes_wostma >= min_lead_minutes]

    def export_conflict_window_snapshot_wostma(self) -> str:
        """Serialize ConflictWindow workflow_state_machine registry state as JSON snapshot."""
        cal_wostma_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_wostma_stage,
                "lead_minutes": r.lead_minutes_wostma,
                "score": r.compute_conflict_window_score_wostma(),
            }
            for r in self._cal_wostma_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "workflow_state_machine", "entity": "ConflictWindow", "rows": cal_wostma_confli_rows}, indent=2)

@dataclass
class CalendarEventsWorkflowStateMachineIcsFeedEntryRecord:
    """Finite State Machine Engine record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_wostma_stage: str = "CANCELLED"
    sync_lag_wostma: float = 11.7
    cal_wostma_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "wostma", "ics_feed_entry"])
    cal_wostma_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_wostma(self, weight: float = 1.45) -> float:
        """Evaluate wostma weighted sync_lag score for IcsFeedEntry."""
        cal_wostma_ics_fe_raw = (self.sync_lag_wostma * weight) + 3.7
        cal_wostma_ics_fe_clamped = max(8.0, min(86.0, cal_wostma_ics_fe_raw))
        return round(cal_wostma_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry workflow_state_machine invariants and sync_lag bounds [8.0, 86.0]."""
        cal_wostma_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_wostma_ics_fe_issues.append("CAL-wostma-04: missing ics_feed_entry_id")
        if self.sync_lag_wostma < 8.0 or self.sync_lag_wostma > 86.0:
            cal_wostma_ics_fe_issues.append(f"CAL-wostma-04: sync_lag={self.sync_lag_wostma} outside [8.0, 86.0]")
        if self.calendar_events_wostma_stage not in CAL_WORKFLOW_STATE_MACHINE_STATES:
            cal_wostma_ics_fe_issues.append(f"CAL-wostma-04: invalid stage {self.calendar_events_wostma_stage}")
        return len(cal_wostma_ics_fe_issues) == 0, cal_wostma_ics_fe_issues


class CalendarEventsWorkflowStateMachineIcsFeedEntryProcessor:
    """Finite State Machine Engine processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 86
    CAL_ICS_FEED_ENTRY_FACTOR = 1.45

    def __init__(self):
        self._cal_wostma_ics_fe_registry: Dict[str, CalendarEventsWorkflowStateMachineIcsFeedEntryRecord] = {}
        self._cal_wostma_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_wostma(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsWorkflowStateMachineIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in workflow_state_machine."""
        cal_wostma_ics_fe_rec = CalendarEventsWorkflowStateMachineIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_wostma_stage=stage,
            sync_lag_wostma=float(value),
        )
        self._cal_wostma_ics_fe_registry[rec_id] = cal_wostma_ics_fe_rec
        self._cal_wostma_ics_fe_audit.append(f"CAL:wostma:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_wostma_ics_fe_rec

    def entropy_ics_feed_entry_buckets(self, cal_wostma_ics_fe_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for IcsFeedEntry."""
        if not cal_wostma_ics_fe_points:
            return {"entity": "IcsFeedEntry", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        cal_wostma_ics_fe_lo, cal_wostma_ics_fe_hi = min(cal_wostma_ics_fe_points), max(cal_wostma_ics_fe_points)
        cal_wostma_ics_fe_span = (cal_wostma_ics_fe_hi - cal_wostma_ics_fe_lo) or 1.0
        cal_wostma_ics_fe_hist = [0] * bins
        for cal_wostma_ics_fe_p in cal_wostma_ics_fe_points:
            cal_wostma_ics_fe_bi = min(bins - 1, int(((cal_wostma_ics_fe_p - cal_wostma_ics_fe_lo) / cal_wostma_ics_fe_span) * bins))
            cal_wostma_ics_fe_hist[cal_wostma_ics_fe_bi] += 1
        cal_wostma_ics_fe_tot = float(len(cal_wostma_ics_fe_points))
        cal_wostma_ics_fe_ent = -sum((c / cal_wostma_ics_fe_tot) * math.log2(c / cal_wostma_ics_fe_tot) for c in cal_wostma_ics_fe_hist if c > 0)
        return {
            "entity": "IcsFeedEntry",
            "bins": cal_wostma_ics_fe_hist,
            "entropy": round(cal_wostma_ics_fe_ent, 4),
        }

    def filter_ics_feed_entry_above_wostma(self, min_sync_lag: float = 18.5) -> List[CalendarEventsWorkflowStateMachineIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in workflow_state_machine where sync_lag_wostma >= threshold."""
        return [r for r in self._cal_wostma_ics_fe_registry.values() if r.sync_lag_wostma >= min_sync_lag]

    def export_ics_feed_entry_snapshot_wostma(self) -> str:
        """Serialize IcsFeedEntry workflow_state_machine registry state as JSON snapshot."""
        cal_wostma_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_wostma_stage,
                "sync_lag": r.sync_lag_wostma,
                "score": r.compute_ics_feed_entry_score_wostma(),
            }
            for r in self._cal_wostma_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "workflow_state_machine", "entity": "IcsFeedEntry", "rows": cal_wostma_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsWorkflowStateMachineHolidayBlockRecord:
    """Finite State Machine Engine record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_wostma_stage: str = "SCHEDULED"
    slot_density_wostma: float = 19.4
    cal_wostma_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "wostma", "holiday_block"])
    cal_wostma_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_wostma(self, weight: float = 1.62) -> float:
        """Evaluate wostma weighted slot_density score for HolidayBlock."""
        cal_wostma_holida_raw = (self.slot_density_wostma * weight) + 0.4
        cal_wostma_holida_clamped = max(19.0, min(115.0, cal_wostma_holida_raw))
        return round(cal_wostma_holida_clamped, 4)

    def validate_holiday_block_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock workflow_state_machine invariants and slot_density bounds [19.0, 115.0]."""
        cal_wostma_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_wostma_holida_issues.append("CAL-wostma-05: missing holiday_block_id")
        if self.slot_density_wostma < 19.0 or self.slot_density_wostma > 115.0:
            cal_wostma_holida_issues.append(f"CAL-wostma-05: slot_density={self.slot_density_wostma} outside [19.0, 115.0]")
        if self.calendar_events_wostma_stage not in CAL_WORKFLOW_STATE_MACHINE_STATES:
            cal_wostma_holida_issues.append(f"CAL-wostma-05: invalid stage {self.calendar_events_wostma_stage}")
        return len(cal_wostma_holida_issues) == 0, cal_wostma_holida_issues


class CalendarEventsWorkflowStateMachineHolidayBlockProcessor:
    """Finite State Machine Engine processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 115
    CAL_HOLIDAY_BLOCK_FACTOR = 1.62

    def __init__(self):
        self._cal_wostma_holida_registry: Dict[str, CalendarEventsWorkflowStateMachineHolidayBlockRecord] = {}
        self._cal_wostma_holida_audit: List[str] = []

    def upsert_holiday_block_wostma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsWorkflowStateMachineHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in workflow_state_machine."""
        cal_wostma_holida_rec = CalendarEventsWorkflowStateMachineHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_wostma_stage=stage,
            slot_density_wostma=float(value),
        )
        self._cal_wostma_holida_registry[rec_id] = cal_wostma_holida_rec
        self._cal_wostma_holida_audit.append(f"CAL:wostma:HolidayBlock:{rec_id}={value:.2f}")
        return cal_wostma_holida_rec

    def evaluate_holiday_block_cohort(self, cal_wostma_holida_samples: List[float]) -> Dict[str, Any]:
        """Compute HolidayBlock cohort dispersion and z-score outlier count."""
        if not cal_wostma_holida_samples:
            return {"entity": "HolidayBlock", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        cal_wostma_holida_scaled = [round((v * self.CAL_HOLIDAY_BLOCK_FACTOR) + 0.4, 4) for v in cal_wostma_holida_samples]
        cal_wostma_holida_n = len(cal_wostma_holida_scaled)
        cal_wostma_holida_mean = sum(cal_wostma_holida_scaled) / float(cal_wostma_holida_n)
        cal_wostma_holida_var = sum((x - cal_wostma_holida_mean) ** 2 for x in cal_wostma_holida_scaled) / float(cal_wostma_holida_n)
        cal_wostma_holida_std = math.sqrt(cal_wostma_holida_var) or 1e-6
        cal_wostma_holida_outliers = sum(1 for x in cal_wostma_holida_scaled if abs(x - cal_wostma_holida_mean) > 2.0 * cal_wostma_holida_std)
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "count": cal_wostma_holida_n,
            "mean": round(cal_wostma_holida_mean, 4),
            "std_dev": round(cal_wostma_holida_std, 4),
            "outliers": cal_wostma_holida_outliers,
        }

    def filter_holiday_block_above_wostma(self, min_slot_density: float = 33.0) -> List[CalendarEventsWorkflowStateMachineHolidayBlockRecord]:
        """Return HolidayBlock records in workflow_state_machine where slot_density_wostma >= threshold."""
        return [r for r in self._cal_wostma_holida_registry.values() if r.slot_density_wostma >= min_slot_density]

    def export_holiday_block_snapshot_wostma(self) -> str:
        """Serialize HolidayBlock workflow_state_machine registry state as JSON snapshot."""
        cal_wostma_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_wostma_stage,
                "slot_density": r.slot_density_wostma,
                "score": r.compute_holiday_block_score_wostma(),
            }
            for r in self._cal_wostma_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "workflow_state_machine", "entity": "HolidayBlock", "rows": cal_wostma_holida_rows}, indent=2)

@dataclass
class CalendarEventsWorkflowStateMachineReminderHookRecord:
    """Finite State Machine Engine record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_wostma_stage: str = "CONFIRMED"
    overlap_count_wostma: float = 6.8
    cal_wostma_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "wostma", "reminder_hook"])
    cal_wostma_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_wostma(self, weight: float = 1.79) -> float:
        """Evaluate wostma weighted overlap_count score for ReminderHook."""
        cal_wostma_remind_raw = (self.overlap_count_wostma * weight) + 1.8
        cal_wostma_remind_clamped = max(5.0, min(144.0, cal_wostma_remind_raw))
        return round(cal_wostma_remind_clamped, 4)

    def validate_reminder_hook_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook workflow_state_machine invariants and overlap_count bounds [5.0, 144.0]."""
        cal_wostma_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_wostma_remind_issues.append("CAL-wostma-06: missing reminder_hook_id")
        if self.overlap_count_wostma < 5.0 or self.overlap_count_wostma > 144.0:
            cal_wostma_remind_issues.append(f"CAL-wostma-06: overlap_count={self.overlap_count_wostma} outside [5.0, 144.0]")
        if self.calendar_events_wostma_stage not in CAL_WORKFLOW_STATE_MACHINE_STATES:
            cal_wostma_remind_issues.append(f"CAL-wostma-06: invalid stage {self.calendar_events_wostma_stage}")
        return len(cal_wostma_remind_issues) == 0, cal_wostma_remind_issues


class CalendarEventsWorkflowStateMachineReminderHookProcessor:
    """Finite State Machine Engine processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 144
    CAL_REMINDER_HOOK_FACTOR = 1.79

    def __init__(self):
        self._cal_wostma_remind_registry: Dict[str, CalendarEventsWorkflowStateMachineReminderHookRecord] = {}
        self._cal_wostma_remind_audit: List[str] = []

    def upsert_reminder_hook_wostma(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsWorkflowStateMachineReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in workflow_state_machine."""
        cal_wostma_remind_rec = CalendarEventsWorkflowStateMachineReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_wostma_stage=stage,
            overlap_count_wostma=float(value),
        )
        self._cal_wostma_remind_registry[rec_id] = cal_wostma_remind_rec
        self._cal_wostma_remind_audit.append(f"CAL:wostma:ReminderHook:{rec_id}={value:.2f}")
        return cal_wostma_remind_rec

    def smooth_reminder_hook_series(self, cal_wostma_remind_series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over ReminderHook overlap_count time series."""
        if not cal_wostma_remind_series:
            return {"entity": "ReminderHook", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cal_wostma_remind_ema = cal_wostma_remind_series[0] * self.CAL_REMINDER_HOOK_FACTOR
        cal_wostma_remind_prev = cal_wostma_remind_ema
        for cal_wostma_remind_pt in cal_wostma_remind_series[1:]:
            cal_wostma_remind_prev = cal_wostma_remind_ema
            cal_wostma_remind_adj = (cal_wostma_remind_pt * self.CAL_REMINDER_HOOK_FACTOR) + 1.8
            cal_wostma_remind_ema = (alpha * cal_wostma_remind_adj) + ((1.0 - alpha) * cal_wostma_remind_ema)
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "ema": round(cal_wostma_remind_ema, 4),
            "slope": round(cal_wostma_remind_ema - cal_wostma_remind_prev, 4),
        }

    def filter_reminder_hook_above_wostma(self, min_overlap_count: float = 22.5) -> List[CalendarEventsWorkflowStateMachineReminderHookRecord]:
        """Return ReminderHook records in workflow_state_machine where overlap_count_wostma >= threshold."""
        return [r for r in self._cal_wostma_remind_registry.values() if r.overlap_count_wostma >= min_overlap_count]

    def export_reminder_hook_snapshot_wostma(self) -> str:
        """Serialize ReminderHook workflow_state_machine registry state as JSON snapshot."""
        cal_wostma_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_wostma_stage,
                "overlap_count": r.overlap_count_wostma,
                "score": r.compute_reminder_hook_score_wostma(),
            }
            for r in self._cal_wostma_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "workflow_state_machine", "entity": "ReminderHook", "rows": cal_wostma_remind_rows}, indent=2)
