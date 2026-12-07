"""Enterprise LMS Calendar Events: Transaction & Rollback Manager.

Domain Code: CAL | Module: calendar_events.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_TRANSACTION_MANAGER_VERSION = "2.6.1"
CAL_TRANSACTION_MANAGER_SEED = 151
CAL_TRANSACTION_MANAGER_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_TRANSACTION_MANAGER_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsTransactionManagerDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.26
    overlap_count: float = 1.05
    lead_minutes: float = 71.0
    sync_lag: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_transaction_manager_151"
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

class CalendarEventsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Calendar Events (CAL)."""

    def __init__(self):
        self._calendar_events_locks: Dict[str, str] = {}
        self._calendar_events_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_term_milestone_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on TermMilestone resource_key for tx_id."""
        holder = self._calendar_events_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._calendar_events_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._calendar_events_journal)
        return True

    def record_lecture_slot_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._calendar_events_journal.append((tx_id, key, dict(previous_state)))

    def rollback_lecture_slot(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo LectureSlot mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._calendar_events_journal) > mark:
            j_tx, j_key, prev = self._calendar_events_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._calendar_events_locks.items() if v == tx_id]:
            del self._calendar_events_locks[rk]
        return reverted

@dataclass
class CalendarEventsTransactionManagerTermMilestoneRecord:
    """Transaction & Rollback Manager record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_trma_stage: str = "SCHEDULED"
    slot_density_trma: float = 5.0
    cal_trma_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "trma", "term_milestone"])
    cal_trma_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_trma(self, weight: float = 1.66) -> float:
        """Evaluate trma weighted slot_density score for TermMilestone."""
        cal_trma_term_m_raw = (self.slot_density_trma * weight) + 3.0
        cal_trma_term_m_clamped = max(2.0, min(51.0, cal_trma_term_m_raw))
        return round(cal_trma_term_m_clamped, 4)

    def validate_term_milestone_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone transaction_manager invariants and slot_density bounds [2.0, 51.0]."""
        cal_trma_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_trma_term_m_issues.append("CAL-trma-01: missing term_milestone_id")
        if self.slot_density_trma < 2.0 or self.slot_density_trma > 51.0:
            cal_trma_term_m_issues.append(f"CAL-trma-01: slot_density={self.slot_density_trma} outside [2.0, 51.0]")
        if self.calendar_events_trma_stage not in CAL_TRANSACTION_MANAGER_STATES:
            cal_trma_term_m_issues.append(f"CAL-trma-01: invalid stage {self.calendar_events_trma_stage}")
        return len(cal_trma_term_m_issues) == 0, cal_trma_term_m_issues


class CalendarEventsTransactionManagerTermMilestoneProcessor:
    """Transaction & Rollback Manager processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 51
    CAL_TERM_MILESTONE_FACTOR = 1.66

    def __init__(self):
        self._cal_trma_term_m_registry: Dict[str, CalendarEventsTransactionManagerTermMilestoneRecord] = {}
        self._cal_trma_term_m_audit: List[str] = []

    def upsert_term_milestone_trma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsTransactionManagerTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in transaction_manager."""
        cal_trma_term_m_rec = CalendarEventsTransactionManagerTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_trma_stage=stage,
            slot_density_trma=float(value),
        )
        self._cal_trma_term_m_registry[rec_id] = cal_trma_term_m_rec
        self._cal_trma_term_m_audit.append(f"CAL:trma:TermMilestone:{rec_id}={value:.2f}")
        return cal_trma_term_m_rec

    def quantiles_term_milestone_band(self, cal_trma_term_m_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TermMilestone slot_density."""
        if not cal_trma_term_m_values:
            return {"entity": "TermMilestone", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_trma_term_m_sorted = sorted(round(v * self.CAL_TERM_MILESTONE_FACTOR + 3.0, 4) for v in cal_trma_term_m_values)
        cal_trma_term_m_k = len(cal_trma_term_m_sorted) - 1
        cal_trma_term_m_p25 = cal_trma_term_m_sorted[int(0.25 * cal_trma_term_m_k)]
        cal_trma_term_m_p50 = cal_trma_term_m_sorted[int(0.50 * cal_trma_term_m_k)]
        cal_trma_term_m_p90 = cal_trma_term_m_sorted[int(0.90 * cal_trma_term_m_k)]
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "p25": cal_trma_term_m_p25,
            "p50": cal_trma_term_m_p50,
            "p90": cal_trma_term_m_p90,
        }

    def filter_term_milestone_above_trma(self, min_slot_density: float = 2.0) -> List[CalendarEventsTransactionManagerTermMilestoneRecord]:
        """Return TermMilestone records in transaction_manager where slot_density_trma >= threshold."""
        return [r for r in self._cal_trma_term_m_registry.values() if r.slot_density_trma >= min_slot_density]

    def export_term_milestone_snapshot_trma(self) -> str:
        """Serialize TermMilestone transaction_manager registry state as JSON snapshot."""
        cal_trma_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_trma_stage,
                "slot_density": r.slot_density_trma,
                "score": r.compute_term_milestone_score_trma(),
            }
            for r in self._cal_trma_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "transaction_manager", "entity": "TermMilestone", "rows": cal_trma_term_m_rows}, indent=2)

@dataclass
class CalendarEventsTransactionManagerLectureSlotRecord:
    """Transaction & Rollback Manager record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_trma_stage: str = "CONFIRMED"
    overlap_count_trma: float = 17.0
    cal_trma_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "trma", "lecture_slot"])
    cal_trma_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_trma(self, weight: float = 1.83) -> float:
        """Evaluate trma weighted overlap_count score for LectureSlot."""
        cal_trma_lectur_raw = (self.overlap_count_trma * weight) + 4.0
        cal_trma_lectur_clamped = max(13.0, min(80.0, cal_trma_lectur_raw))
        return round(cal_trma_lectur_clamped, 4)

    def validate_lecture_slot_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot transaction_manager invariants and overlap_count bounds [13.0, 80.0]."""
        cal_trma_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_trma_lectur_issues.append("CAL-trma-02: missing lecture_slot_id")
        if self.overlap_count_trma < 13.0 or self.overlap_count_trma > 80.0:
            cal_trma_lectur_issues.append(f"CAL-trma-02: overlap_count={self.overlap_count_trma} outside [13.0, 80.0]")
        if self.calendar_events_trma_stage not in CAL_TRANSACTION_MANAGER_STATES:
            cal_trma_lectur_issues.append(f"CAL-trma-02: invalid stage {self.calendar_events_trma_stage}")
        return len(cal_trma_lectur_issues) == 0, cal_trma_lectur_issues


class CalendarEventsTransactionManagerLectureSlotProcessor:
    """Transaction & Rollback Manager processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 80
    CAL_LECTURE_SLOT_FACTOR = 1.83

    def __init__(self):
        self._cal_trma_lectur_registry: Dict[str, CalendarEventsTransactionManagerLectureSlotRecord] = {}
        self._cal_trma_lectur_audit: List[str] = []

    def upsert_lecture_slot_trma(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsTransactionManagerLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in transaction_manager."""
        cal_trma_lectur_rec = CalendarEventsTransactionManagerLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_trma_stage=stage,
            overlap_count_trma=float(value),
        )
        self._cal_trma_lectur_registry[rec_id] = cal_trma_lectur_rec
        self._cal_trma_lectur_audit.append(f"CAL:trma:LectureSlot:{rec_id}={value:.2f}")
        return cal_trma_lectur_rec

    def audit_lecture_slot_drift(self, cal_trma_lectur_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LectureSlot threshold drift and integrity digest."""
        cal_trma_lectur_breaches = [x for x in cal_trma_lectur_obs if x < 13.0 or x > 80.0]
        cal_trma_lectur_digest_src = f"CAL:trma:LectureSlot:{len(cal_trma_lectur_obs)}:{len(cal_trma_lectur_breaches)}"
        cal_trma_lectur_digest = hashlib.sha256(cal_trma_lectur_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_trma_lectur_ratio = round(len(cal_trma_lectur_breaches) / float(len(cal_trma_lectur_obs)), 4) if cal_trma_lectur_obs else 0.0
        return {
            "entity": "LectureSlot",
            "total": len(cal_trma_lectur_obs),
            "breaches": len(cal_trma_lectur_breaches),
            "breach_ratio": cal_trma_lectur_ratio,
            "digest": cal_trma_lectur_digest,
        }

    def filter_lecture_slot_above_trma(self, min_overlap_count: float = 16.5) -> List[CalendarEventsTransactionManagerLectureSlotRecord]:
        """Return LectureSlot records in transaction_manager where overlap_count_trma >= threshold."""
        return [r for r in self._cal_trma_lectur_registry.values() if r.overlap_count_trma >= min_overlap_count]

    def export_lecture_slot_snapshot_trma(self) -> str:
        """Serialize LectureSlot transaction_manager registry state as JSON snapshot."""
        cal_trma_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_trma_stage,
                "overlap_count": r.overlap_count_trma,
                "score": r.compute_lecture_slot_score_trma(),
            }
            for r in self._cal_trma_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "transaction_manager", "entity": "LectureSlot", "rows": cal_trma_lectur_rows}, indent=2)

@dataclass
class CalendarEventsTransactionManagerConflictWindowRecord:
    """Transaction & Rollback Manager record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_trma_stage: str = "RESCHEDULED"
    lead_minutes_trma: float = 24.3
    cal_trma_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "trma", "conflict_window"])
    cal_trma_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_trma(self, weight: float = 1.15) -> float:
        """Evaluate trma weighted lead_minutes score for ConflictWindow."""
        cal_trma_confli_raw = (self.lead_minutes_trma * weight) + 0.3
        cal_trma_confli_clamped = max(24.0, min(109.0, cal_trma_confli_raw))
        return round(cal_trma_confli_clamped, 4)

    def validate_conflict_window_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow transaction_manager invariants and lead_minutes bounds [24.0, 109.0]."""
        cal_trma_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_trma_confli_issues.append("CAL-trma-03: missing conflict_window_id")
        if self.lead_minutes_trma < 24.0 or self.lead_minutes_trma > 109.0:
            cal_trma_confli_issues.append(f"CAL-trma-03: lead_minutes={self.lead_minutes_trma} outside [24.0, 109.0]")
        if self.calendar_events_trma_stage not in CAL_TRANSACTION_MANAGER_STATES:
            cal_trma_confli_issues.append(f"CAL-trma-03: invalid stage {self.calendar_events_trma_stage}")
        return len(cal_trma_confli_issues) == 0, cal_trma_confli_issues


class CalendarEventsTransactionManagerConflictWindowProcessor:
    """Transaction & Rollback Manager processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 109
    CAL_CONFLICT_WINDOW_FACTOR = 1.15

    def __init__(self):
        self._cal_trma_confli_registry: Dict[str, CalendarEventsTransactionManagerConflictWindowRecord] = {}
        self._cal_trma_confli_audit: List[str] = []

    def upsert_conflict_window_trma(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsTransactionManagerConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in transaction_manager."""
        cal_trma_confli_rec = CalendarEventsTransactionManagerConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_trma_stage=stage,
            lead_minutes_trma=float(value),
        )
        self._cal_trma_confli_registry[rec_id] = cal_trma_confli_rec
        self._cal_trma_confli_audit.append(f"CAL:trma:ConflictWindow:{rec_id}={value:.2f}")
        return cal_trma_confli_rec

    def entropy_conflict_window_buckets(self, cal_trma_confli_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ConflictWindow."""
        if not cal_trma_confli_points:
            return {"entity": "ConflictWindow", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        cal_trma_confli_lo, cal_trma_confli_hi = min(cal_trma_confli_points), max(cal_trma_confli_points)
        cal_trma_confli_span = (cal_trma_confli_hi - cal_trma_confli_lo) or 1.0
        cal_trma_confli_hist = [0] * bins
        for cal_trma_confli_p in cal_trma_confli_points:
            cal_trma_confli_bi = min(bins - 1, int(((cal_trma_confli_p - cal_trma_confli_lo) / cal_trma_confli_span) * bins))
            cal_trma_confli_hist[cal_trma_confli_bi] += 1
        cal_trma_confli_tot = float(len(cal_trma_confli_points))
        cal_trma_confli_ent = -sum((c / cal_trma_confli_tot) * math.log2(c / cal_trma_confli_tot) for c in cal_trma_confli_hist if c > 0)
        return {
            "entity": "ConflictWindow",
            "bins": cal_trma_confli_hist,
            "entropy": round(cal_trma_confli_ent, 4),
        }

    def filter_conflict_window_above_trma(self, min_lead_minutes: float = 31.0) -> List[CalendarEventsTransactionManagerConflictWindowRecord]:
        """Return ConflictWindow records in transaction_manager where lead_minutes_trma >= threshold."""
        return [r for r in self._cal_trma_confli_registry.values() if r.lead_minutes_trma >= min_lead_minutes]

    def export_conflict_window_snapshot_trma(self) -> str:
        """Serialize ConflictWindow transaction_manager registry state as JSON snapshot."""
        cal_trma_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_trma_stage,
                "lead_minutes": r.lead_minutes_trma,
                "score": r.compute_conflict_window_score_trma(),
            }
            for r in self._cal_trma_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "transaction_manager", "entity": "ConflictWindow", "rows": cal_trma_confli_rows}, indent=2)

@dataclass
class CalendarEventsTransactionManagerIcsFeedEntryRecord:
    """Transaction & Rollback Manager record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_trma_stage: str = "CANCELLED"
    sync_lag_trma: float = 11.3
    cal_trma_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "trma", "ics_feed_entry"])
    cal_trma_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_trma(self, weight: float = 1.32) -> float:
        """Evaluate trma weighted sync_lag score for IcsFeedEntry."""
        cal_trma_ics_fe_raw = (self.sync_lag_trma * weight) + 1.3
        cal_trma_ics_fe_clamped = max(10.0, min(138.0, cal_trma_ics_fe_raw))
        return round(cal_trma_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry transaction_manager invariants and sync_lag bounds [10.0, 138.0]."""
        cal_trma_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_trma_ics_fe_issues.append("CAL-trma-04: missing ics_feed_entry_id")
        if self.sync_lag_trma < 10.0 or self.sync_lag_trma > 138.0:
            cal_trma_ics_fe_issues.append(f"CAL-trma-04: sync_lag={self.sync_lag_trma} outside [10.0, 138.0]")
        if self.calendar_events_trma_stage not in CAL_TRANSACTION_MANAGER_STATES:
            cal_trma_ics_fe_issues.append(f"CAL-trma-04: invalid stage {self.calendar_events_trma_stage}")
        return len(cal_trma_ics_fe_issues) == 0, cal_trma_ics_fe_issues


class CalendarEventsTransactionManagerIcsFeedEntryProcessor:
    """Transaction & Rollback Manager processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 138
    CAL_ICS_FEED_ENTRY_FACTOR = 1.32

    def __init__(self):
        self._cal_trma_ics_fe_registry: Dict[str, CalendarEventsTransactionManagerIcsFeedEntryRecord] = {}
        self._cal_trma_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_trma(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsTransactionManagerIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in transaction_manager."""
        cal_trma_ics_fe_rec = CalendarEventsTransactionManagerIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_trma_stage=stage,
            sync_lag_trma=float(value),
        )
        self._cal_trma_ics_fe_registry[rec_id] = cal_trma_ics_fe_rec
        self._cal_trma_ics_fe_audit.append(f"CAL:trma:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_trma_ics_fe_rec

    def evaluate_ics_feed_entry_cohort(self, cal_trma_ics_fe_samples: List[float]) -> Dict[str, Any]:
        """Compute IcsFeedEntry cohort dispersion and z-score outlier count."""
        if not cal_trma_ics_fe_samples:
            return {"entity": "IcsFeedEntry", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        cal_trma_ics_fe_scaled = [round((v * self.CAL_ICS_FEED_ENTRY_FACTOR) + 1.3, 4) for v in cal_trma_ics_fe_samples]
        cal_trma_ics_fe_n = len(cal_trma_ics_fe_scaled)
        cal_trma_ics_fe_mean = sum(cal_trma_ics_fe_scaled) / float(cal_trma_ics_fe_n)
        cal_trma_ics_fe_var = sum((x - cal_trma_ics_fe_mean) ** 2 for x in cal_trma_ics_fe_scaled) / float(cal_trma_ics_fe_n)
        cal_trma_ics_fe_std = math.sqrt(cal_trma_ics_fe_var) or 1e-6
        cal_trma_ics_fe_outliers = sum(1 for x in cal_trma_ics_fe_scaled if abs(x - cal_trma_ics_fe_mean) > 2.0 * cal_trma_ics_fe_std)
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "count": cal_trma_ics_fe_n,
            "mean": round(cal_trma_ics_fe_mean, 4),
            "std_dev": round(cal_trma_ics_fe_std, 4),
            "outliers": cal_trma_ics_fe_outliers,
        }

    def filter_ics_feed_entry_above_trma(self, min_sync_lag: float = 20.5) -> List[CalendarEventsTransactionManagerIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in transaction_manager where sync_lag_trma >= threshold."""
        return [r for r in self._cal_trma_ics_fe_registry.values() if r.sync_lag_trma >= min_sync_lag]

    def export_ics_feed_entry_snapshot_trma(self) -> str:
        """Serialize IcsFeedEntry transaction_manager registry state as JSON snapshot."""
        cal_trma_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_trma_stage,
                "sync_lag": r.sync_lag_trma,
                "score": r.compute_ics_feed_entry_score_trma(),
            }
            for r in self._cal_trma_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "transaction_manager", "entity": "IcsFeedEntry", "rows": cal_trma_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsTransactionManagerHolidayBlockRecord:
    """Transaction & Rollback Manager record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_trma_stage: str = "SCHEDULED"
    slot_density_trma: float = 23.3
    cal_trma_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "trma", "holiday_block"])
    cal_trma_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_trma(self, weight: float = 1.49) -> float:
        """Evaluate trma weighted slot_density score for HolidayBlock."""
        cal_trma_holida_raw = (self.slot_density_trma * weight) + 2.3
        cal_trma_holida_clamped = max(21.0, min(167.0, cal_trma_holida_raw))
        return round(cal_trma_holida_clamped, 4)

    def validate_holiday_block_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock transaction_manager invariants and slot_density bounds [21.0, 167.0]."""
        cal_trma_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_trma_holida_issues.append("CAL-trma-05: missing holiday_block_id")
        if self.slot_density_trma < 21.0 or self.slot_density_trma > 167.0:
            cal_trma_holida_issues.append(f"CAL-trma-05: slot_density={self.slot_density_trma} outside [21.0, 167.0]")
        if self.calendar_events_trma_stage not in CAL_TRANSACTION_MANAGER_STATES:
            cal_trma_holida_issues.append(f"CAL-trma-05: invalid stage {self.calendar_events_trma_stage}")
        return len(cal_trma_holida_issues) == 0, cal_trma_holida_issues


class CalendarEventsTransactionManagerHolidayBlockProcessor:
    """Transaction & Rollback Manager processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 167
    CAL_HOLIDAY_BLOCK_FACTOR = 1.49

    def __init__(self):
        self._cal_trma_holida_registry: Dict[str, CalendarEventsTransactionManagerHolidayBlockRecord] = {}
        self._cal_trma_holida_audit: List[str] = []

    def upsert_holiday_block_trma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsTransactionManagerHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in transaction_manager."""
        cal_trma_holida_rec = CalendarEventsTransactionManagerHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_trma_stage=stage,
            slot_density_trma=float(value),
        )
        self._cal_trma_holida_registry[rec_id] = cal_trma_holida_rec
        self._cal_trma_holida_audit.append(f"CAL:trma:HolidayBlock:{rec_id}={value:.2f}")
        return cal_trma_holida_rec

    def smooth_holiday_block_series(self, cal_trma_holida_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over HolidayBlock slot_density time series."""
        if not cal_trma_holida_series:
            return {"entity": "HolidayBlock", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        cal_trma_holida_ema = cal_trma_holida_series[0] * self.CAL_HOLIDAY_BLOCK_FACTOR
        cal_trma_holida_prev = cal_trma_holida_ema
        for cal_trma_holida_pt in cal_trma_holida_series[1:]:
            cal_trma_holida_prev = cal_trma_holida_ema
            cal_trma_holida_adj = (cal_trma_holida_pt * self.CAL_HOLIDAY_BLOCK_FACTOR) + 2.3
            cal_trma_holida_ema = (alpha * cal_trma_holida_adj) + ((1.0 - alpha) * cal_trma_holida_ema)
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "ema": round(cal_trma_holida_ema, 4),
            "slope": round(cal_trma_holida_ema - cal_trma_holida_prev, 4),
        }

    def filter_holiday_block_above_trma(self, min_slot_density: float = 35.0) -> List[CalendarEventsTransactionManagerHolidayBlockRecord]:
        """Return HolidayBlock records in transaction_manager where slot_density_trma >= threshold."""
        return [r for r in self._cal_trma_holida_registry.values() if r.slot_density_trma >= min_slot_density]

    def export_holiday_block_snapshot_trma(self) -> str:
        """Serialize HolidayBlock transaction_manager registry state as JSON snapshot."""
        cal_trma_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_trma_stage,
                "slot_density": r.slot_density_trma,
                "score": r.compute_holiday_block_score_trma(),
            }
            for r in self._cal_trma_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "transaction_manager", "entity": "HolidayBlock", "rows": cal_trma_holida_rows}, indent=2)

@dataclass
class CalendarEventsTransactionManagerReminderHookRecord:
    """Transaction & Rollback Manager record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_trma_stage: str = "CONFIRMED"
    overlap_count_trma: float = 10.3
    cal_trma_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "trma", "reminder_hook"])
    cal_trma_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_trma(self, weight: float = 1.66) -> float:
        """Evaluate trma weighted overlap_count score for ReminderHook."""
        cal_trma_remind_raw = (self.overlap_count_trma * weight) + 3.3
        cal_trma_remind_clamped = max(7.0, min(196.0, cal_trma_remind_raw))
        return round(cal_trma_remind_clamped, 4)

    def validate_reminder_hook_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook transaction_manager invariants and overlap_count bounds [7.0, 196.0]."""
        cal_trma_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_trma_remind_issues.append("CAL-trma-06: missing reminder_hook_id")
        if self.overlap_count_trma < 7.0 or self.overlap_count_trma > 196.0:
            cal_trma_remind_issues.append(f"CAL-trma-06: overlap_count={self.overlap_count_trma} outside [7.0, 196.0]")
        if self.calendar_events_trma_stage not in CAL_TRANSACTION_MANAGER_STATES:
            cal_trma_remind_issues.append(f"CAL-trma-06: invalid stage {self.calendar_events_trma_stage}")
        return len(cal_trma_remind_issues) == 0, cal_trma_remind_issues


class CalendarEventsTransactionManagerReminderHookProcessor:
    """Transaction & Rollback Manager processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 196
    CAL_REMINDER_HOOK_FACTOR = 1.66

    def __init__(self):
        self._cal_trma_remind_registry: Dict[str, CalendarEventsTransactionManagerReminderHookRecord] = {}
        self._cal_trma_remind_audit: List[str] = []

    def upsert_reminder_hook_trma(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsTransactionManagerReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in transaction_manager."""
        cal_trma_remind_rec = CalendarEventsTransactionManagerReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_trma_stage=stage,
            overlap_count_trma=float(value),
        )
        self._cal_trma_remind_registry[rec_id] = cal_trma_remind_rec
        self._cal_trma_remind_audit.append(f"CAL:trma:ReminderHook:{rec_id}={value:.2f}")
        return cal_trma_remind_rec

    def quantiles_reminder_hook_band(self, cal_trma_remind_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReminderHook overlap_count."""
        if not cal_trma_remind_values:
            return {"entity": "ReminderHook", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_trma_remind_sorted = sorted(round(v * self.CAL_REMINDER_HOOK_FACTOR + 3.3, 4) for v in cal_trma_remind_values)
        cal_trma_remind_k = len(cal_trma_remind_sorted) - 1
        cal_trma_remind_p25 = cal_trma_remind_sorted[int(0.25 * cal_trma_remind_k)]
        cal_trma_remind_p50 = cal_trma_remind_sorted[int(0.50 * cal_trma_remind_k)]
        cal_trma_remind_p90 = cal_trma_remind_sorted[int(0.90 * cal_trma_remind_k)]
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "p25": cal_trma_remind_p25,
            "p50": cal_trma_remind_p50,
            "p90": cal_trma_remind_p90,
        }

    def filter_reminder_hook_above_trma(self, min_overlap_count: float = 24.5) -> List[CalendarEventsTransactionManagerReminderHookRecord]:
        """Return ReminderHook records in transaction_manager where overlap_count_trma >= threshold."""
        return [r for r in self._cal_trma_remind_registry.values() if r.overlap_count_trma >= min_overlap_count]

    def export_reminder_hook_snapshot_trma(self) -> str:
        """Serialize ReminderHook transaction_manager registry state as JSON snapshot."""
        cal_trma_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_trma_stage,
                "overlap_count": r.overlap_count_trma,
                "score": r.compute_reminder_hook_score_trma(),
            }
            for r in self._cal_trma_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "transaction_manager", "entity": "ReminderHook", "rows": cal_trma_remind_rows}, indent=2)
