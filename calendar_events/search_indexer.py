"""Enterprise LMS Calendar Events: Full-Text Search Indexer.

Domain Code: CAL | Module: calendar_events.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_SEARCH_INDEXER_VERSION = "2.6.2"
CAL_SEARCH_INDEXER_SEED = 242
CAL_SEARCH_INDEXER_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_SEARCH_INDEXER_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsSearchIndexerDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.67
    overlap_count: float = 1.1
    lead_minutes: float = 72.0
    sync_lag: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_search_indexer_242"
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

class CalendarEventsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Calendar Events (CAL)."""

    def __init__(self):
        self._calendar_events_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_cal(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_term_milestone(self, doc_id: str, text: str) -> int:
        """Index TermMilestone document text into inverted postings."""
        tokens = self._tokenize_cal(text)
        self._calendar_events_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_lecture_slot(self, query: str, limit: int = 12) -> List[Tuple[str, float]]:
        """Rank matching LectureSlot documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_cal(query)
        n_docs = len(self._calendar_events_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class CalendarEventsSearchIndexerTermMilestoneRecord:
    """Full-Text Search Indexer record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_sein_stage: str = "SCHEDULED"
    slot_density_sein: float = 20.1
    cal_sein_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "term_milestone"])
    cal_sein_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted slot_density score for TermMilestone."""
        cal_sein_term_m_raw = (self.slot_density_sein * weight) + 2.1
        cal_sein_term_m_clamped = max(18.0, min(142.0, cal_sein_term_m_raw))
        return round(cal_sein_term_m_clamped, 4)

    def validate_term_milestone_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone search_indexer invariants and slot_density bounds [18.0, 142.0]."""
        cal_sein_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_sein_term_m_issues.append("CAL-sein-01: missing term_milestone_id")
        if self.slot_density_sein < 18.0 or self.slot_density_sein > 142.0:
            cal_sein_term_m_issues.append(f"CAL-sein-01: slot_density={self.slot_density_sein} outside [18.0, 142.0]")
        if self.calendar_events_sein_stage not in CAL_SEARCH_INDEXER_STATES:
            cal_sein_term_m_issues.append(f"CAL-sein-01: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_term_m_issues) == 0, cal_sein_term_m_issues


class CalendarEventsSearchIndexerTermMilestoneProcessor:
    """Full-Text Search Indexer processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 142
    CAL_TERM_MILESTONE_FACTOR = 1.72

    def __init__(self):
        self._cal_sein_term_m_registry: Dict[str, CalendarEventsSearchIndexerTermMilestoneRecord] = {}
        self._cal_sein_term_m_audit: List[str] = []

    def upsert_term_milestone_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsSearchIndexerTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in search_indexer."""
        cal_sein_term_m_rec = CalendarEventsSearchIndexerTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_sein_stage=stage,
            slot_density_sein=float(value),
        )
        self._cal_sein_term_m_registry[rec_id] = cal_sein_term_m_rec
        self._cal_sein_term_m_audit.append(f"CAL:sein:TermMilestone:{rec_id}={value:.2f}")
        return cal_sein_term_m_rec

    def evaluate_term_milestone_cohort(self, cal_sein_term_m_samples: List[float]) -> Dict[str, Any]:
        """Compute TermMilestone cohort dispersion and z-score outlier count."""
        if not cal_sein_term_m_samples:
            return {"entity": "TermMilestone", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cal_sein_term_m_scaled = [round((v * self.CAL_TERM_MILESTONE_FACTOR) + 2.1, 4) for v in cal_sein_term_m_samples]
        cal_sein_term_m_n = len(cal_sein_term_m_scaled)
        cal_sein_term_m_mean = sum(cal_sein_term_m_scaled) / float(cal_sein_term_m_n)
        cal_sein_term_m_var = sum((x - cal_sein_term_m_mean) ** 2 for x in cal_sein_term_m_scaled) / float(cal_sein_term_m_n)
        cal_sein_term_m_std = math.sqrt(cal_sein_term_m_var) or 1e-6
        cal_sein_term_m_outliers = sum(1 for x in cal_sein_term_m_scaled if abs(x - cal_sein_term_m_mean) > 2.0 * cal_sein_term_m_std)
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "count": cal_sein_term_m_n,
            "mean": round(cal_sein_term_m_mean, 4),
            "std_dev": round(cal_sein_term_m_std, 4),
            "outliers": cal_sein_term_m_outliers,
        }

    def filter_term_milestone_above_sein(self, min_slot_density: float = 18.0) -> List[CalendarEventsSearchIndexerTermMilestoneRecord]:
        """Return TermMilestone records in search_indexer where slot_density_sein >= threshold."""
        return [r for r in self._cal_sein_term_m_registry.values() if r.slot_density_sein >= min_slot_density]

    def export_term_milestone_snapshot_sein(self) -> str:
        """Serialize TermMilestone search_indexer registry state as JSON snapshot."""
        cal_sein_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_sein_stage,
                "slot_density": r.slot_density_sein,
                "score": r.compute_term_milestone_score_sein(),
            }
            for r in self._cal_sein_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "search_indexer", "entity": "TermMilestone", "rows": cal_sein_term_m_rows}, indent=2)

@dataclass
class CalendarEventsSearchIndexerLectureSlotRecord:
    """Full-Text Search Indexer record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_sein_stage: str = "CONFIRMED"
    overlap_count_sein: float = 6.8
    cal_sein_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "lecture_slot"])
    cal_sein_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_sein(self, weight: float = 1.04) -> float:
        """Evaluate sein weighted overlap_count score for LectureSlot."""
        cal_sein_lectur_raw = (self.overlap_count_sein * weight) + 2.8
        cal_sein_lectur_clamped = max(4.0, min(171.0, cal_sein_lectur_raw))
        return round(cal_sein_lectur_clamped, 4)

    def validate_lecture_slot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot search_indexer invariants and overlap_count bounds [4.0, 171.0]."""
        cal_sein_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_sein_lectur_issues.append("CAL-sein-02: missing lecture_slot_id")
        if self.overlap_count_sein < 4.0 or self.overlap_count_sein > 171.0:
            cal_sein_lectur_issues.append(f"CAL-sein-02: overlap_count={self.overlap_count_sein} outside [4.0, 171.0]")
        if self.calendar_events_sein_stage not in CAL_SEARCH_INDEXER_STATES:
            cal_sein_lectur_issues.append(f"CAL-sein-02: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_lectur_issues) == 0, cal_sein_lectur_issues


class CalendarEventsSearchIndexerLectureSlotProcessor:
    """Full-Text Search Indexer processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 171
    CAL_LECTURE_SLOT_FACTOR = 1.04

    def __init__(self):
        self._cal_sein_lectur_registry: Dict[str, CalendarEventsSearchIndexerLectureSlotRecord] = {}
        self._cal_sein_lectur_audit: List[str] = []

    def upsert_lecture_slot_sein(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsSearchIndexerLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in search_indexer."""
        cal_sein_lectur_rec = CalendarEventsSearchIndexerLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_sein_stage=stage,
            overlap_count_sein=float(value),
        )
        self._cal_sein_lectur_registry[rec_id] = cal_sein_lectur_rec
        self._cal_sein_lectur_audit.append(f"CAL:sein:LectureSlot:{rec_id}={value:.2f}")
        return cal_sein_lectur_rec

    def smooth_lecture_slot_series(self, cal_sein_lectur_series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over LectureSlot overlap_count time series."""
        if not cal_sein_lectur_series:
            return {"entity": "LectureSlot", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cal_sein_lectur_ema = cal_sein_lectur_series[0] * self.CAL_LECTURE_SLOT_FACTOR
        cal_sein_lectur_prev = cal_sein_lectur_ema
        for cal_sein_lectur_pt in cal_sein_lectur_series[1:]:
            cal_sein_lectur_prev = cal_sein_lectur_ema
            cal_sein_lectur_adj = (cal_sein_lectur_pt * self.CAL_LECTURE_SLOT_FACTOR) + 2.8
            cal_sein_lectur_ema = (alpha * cal_sein_lectur_adj) + ((1.0 - alpha) * cal_sein_lectur_ema)
        return {
            "entity": "LectureSlot",
            "metric": "overlap_count",
            "ema": round(cal_sein_lectur_ema, 4),
            "slope": round(cal_sein_lectur_ema - cal_sein_lectur_prev, 4),
        }

    def filter_lecture_slot_above_sein(self, min_overlap_count: float = 7.5) -> List[CalendarEventsSearchIndexerLectureSlotRecord]:
        """Return LectureSlot records in search_indexer where overlap_count_sein >= threshold."""
        return [r for r in self._cal_sein_lectur_registry.values() if r.overlap_count_sein >= min_overlap_count]

    def export_lecture_slot_snapshot_sein(self) -> str:
        """Serialize LectureSlot search_indexer registry state as JSON snapshot."""
        cal_sein_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_sein_stage,
                "overlap_count": r.overlap_count_sein,
                "score": r.compute_lecture_slot_score_sein(),
            }
            for r in self._cal_sein_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "search_indexer", "entity": "LectureSlot", "rows": cal_sein_lectur_rows}, indent=2)

@dataclass
class CalendarEventsSearchIndexerConflictWindowRecord:
    """Full-Text Search Indexer record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_sein_stage: str = "RESCHEDULED"
    lead_minutes_sein: float = 18.5
    cal_sein_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "conflict_window"])
    cal_sein_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_sein(self, weight: float = 1.21) -> float:
        """Evaluate sein weighted lead_minutes score for ConflictWindow."""
        cal_sein_confli_raw = (self.lead_minutes_sein * weight) + 3.5
        cal_sein_confli_clamped = max(15.0, min(50.0, cal_sein_confli_raw))
        return round(cal_sein_confli_clamped, 4)

    def validate_conflict_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow search_indexer invariants and lead_minutes bounds [15.0, 50.0]."""
        cal_sein_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_sein_confli_issues.append("CAL-sein-03: missing conflict_window_id")
        if self.lead_minutes_sein < 15.0 or self.lead_minutes_sein > 50.0:
            cal_sein_confli_issues.append(f"CAL-sein-03: lead_minutes={self.lead_minutes_sein} outside [15.0, 50.0]")
        if self.calendar_events_sein_stage not in CAL_SEARCH_INDEXER_STATES:
            cal_sein_confli_issues.append(f"CAL-sein-03: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_confli_issues) == 0, cal_sein_confli_issues


class CalendarEventsSearchIndexerConflictWindowProcessor:
    """Full-Text Search Indexer processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 50
    CAL_CONFLICT_WINDOW_FACTOR = 1.21

    def __init__(self):
        self._cal_sein_confli_registry: Dict[str, CalendarEventsSearchIndexerConflictWindowRecord] = {}
        self._cal_sein_confli_audit: List[str] = []

    def upsert_conflict_window_sein(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsSearchIndexerConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in search_indexer."""
        cal_sein_confli_rec = CalendarEventsSearchIndexerConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_sein_stage=stage,
            lead_minutes_sein=float(value),
        )
        self._cal_sein_confli_registry[rec_id] = cal_sein_confli_rec
        self._cal_sein_confli_audit.append(f"CAL:sein:ConflictWindow:{rec_id}={value:.2f}")
        return cal_sein_confli_rec

    def quantiles_conflict_window_band(self, cal_sein_confli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ConflictWindow lead_minutes."""
        if not cal_sein_confli_values:
            return {"entity": "ConflictWindow", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_sein_confli_sorted = sorted(round(v * self.CAL_CONFLICT_WINDOW_FACTOR + 3.5, 4) for v in cal_sein_confli_values)
        cal_sein_confli_k = len(cal_sein_confli_sorted) - 1
        cal_sein_confli_p25 = cal_sein_confli_sorted[int(0.25 * cal_sein_confli_k)]
        cal_sein_confli_p50 = cal_sein_confli_sorted[int(0.50 * cal_sein_confli_k)]
        cal_sein_confli_p90 = cal_sein_confli_sorted[int(0.90 * cal_sein_confli_k)]
        return {
            "entity": "ConflictWindow",
            "metric": "lead_minutes",
            "p25": cal_sein_confli_p25,
            "p50": cal_sein_confli_p50,
            "p90": cal_sein_confli_p90,
        }

    def filter_conflict_window_above_sein(self, min_lead_minutes: float = 22.0) -> List[CalendarEventsSearchIndexerConflictWindowRecord]:
        """Return ConflictWindow records in search_indexer where lead_minutes_sein >= threshold."""
        return [r for r in self._cal_sein_confli_registry.values() if r.lead_minutes_sein >= min_lead_minutes]

    def export_conflict_window_snapshot_sein(self) -> str:
        """Serialize ConflictWindow search_indexer registry state as JSON snapshot."""
        cal_sein_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_sein_stage,
                "lead_minutes": r.lead_minutes_sein,
                "score": r.compute_conflict_window_score_sein(),
            }
            for r in self._cal_sein_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "search_indexer", "entity": "ConflictWindow", "rows": cal_sein_confli_rows}, indent=2)

@dataclass
class CalendarEventsSearchIndexerIcsFeedEntryRecord:
    """Full-Text Search Indexer record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_sein_stage: str = "CANCELLED"
    sync_lag_sein: float = 5.2
    cal_sein_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "ics_feed_entry"])
    cal_sein_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_sein(self, weight: float = 1.38) -> float:
        """Evaluate sein weighted sync_lag score for IcsFeedEntry."""
        cal_sein_ics_fe_raw = (self.sync_lag_sein * weight) + 4.2
        cal_sein_ics_fe_clamped = max(1.0, min(79.0, cal_sein_ics_fe_raw))
        return round(cal_sein_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry search_indexer invariants and sync_lag bounds [1.0, 79.0]."""
        cal_sein_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_sein_ics_fe_issues.append("CAL-sein-04: missing ics_feed_entry_id")
        if self.sync_lag_sein < 1.0 or self.sync_lag_sein > 79.0:
            cal_sein_ics_fe_issues.append(f"CAL-sein-04: sync_lag={self.sync_lag_sein} outside [1.0, 79.0]")
        if self.calendar_events_sein_stage not in CAL_SEARCH_INDEXER_STATES:
            cal_sein_ics_fe_issues.append(f"CAL-sein-04: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_ics_fe_issues) == 0, cal_sein_ics_fe_issues


class CalendarEventsSearchIndexerIcsFeedEntryProcessor:
    """Full-Text Search Indexer processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 79
    CAL_ICS_FEED_ENTRY_FACTOR = 1.38

    def __init__(self):
        self._cal_sein_ics_fe_registry: Dict[str, CalendarEventsSearchIndexerIcsFeedEntryRecord] = {}
        self._cal_sein_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_sein(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsSearchIndexerIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in search_indexer."""
        cal_sein_ics_fe_rec = CalendarEventsSearchIndexerIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_sein_stage=stage,
            sync_lag_sein=float(value),
        )
        self._cal_sein_ics_fe_registry[rec_id] = cal_sein_ics_fe_rec
        self._cal_sein_ics_fe_audit.append(f"CAL:sein:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_sein_ics_fe_rec

    def audit_ics_feed_entry_drift(self, cal_sein_ics_fe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IcsFeedEntry threshold drift and integrity digest."""
        cal_sein_ics_fe_breaches = [x for x in cal_sein_ics_fe_obs if x < 1.0 or x > 79.0]
        cal_sein_ics_fe_digest_src = f"CAL:sein:IcsFeedEntry:{len(cal_sein_ics_fe_obs)}:{len(cal_sein_ics_fe_breaches)}"
        cal_sein_ics_fe_digest = hashlib.sha256(cal_sein_ics_fe_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_sein_ics_fe_ratio = round(len(cal_sein_ics_fe_breaches) / float(len(cal_sein_ics_fe_obs)), 4) if cal_sein_ics_fe_obs else 0.0
        return {
            "entity": "IcsFeedEntry",
            "total": len(cal_sein_ics_fe_obs),
            "breaches": len(cal_sein_ics_fe_breaches),
            "breach_ratio": cal_sein_ics_fe_ratio,
            "digest": cal_sein_ics_fe_digest,
        }

    def filter_ics_feed_entry_above_sein(self, min_sync_lag: float = 11.5) -> List[CalendarEventsSearchIndexerIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in search_indexer where sync_lag_sein >= threshold."""
        return [r for r in self._cal_sein_ics_fe_registry.values() if r.sync_lag_sein >= min_sync_lag]

    def export_ics_feed_entry_snapshot_sein(self) -> str:
        """Serialize IcsFeedEntry search_indexer registry state as JSON snapshot."""
        cal_sein_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_sein_stage,
                "sync_lag": r.sync_lag_sein,
                "score": r.compute_ics_feed_entry_score_sein(),
            }
            for r in self._cal_sein_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "search_indexer", "entity": "IcsFeedEntry", "rows": cal_sein_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsSearchIndexerHolidayBlockRecord:
    """Full-Text Search Indexer record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_sein_stage: str = "SCHEDULED"
    slot_density_sein: float = 12.2
    cal_sein_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "holiday_block"])
    cal_sein_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_sein(self, weight: float = 1.55) -> float:
        """Evaluate sein weighted slot_density score for HolidayBlock."""
        cal_sein_holida_raw = (self.slot_density_sein * weight) + 0.2
        cal_sein_holida_clamped = max(12.0, min(108.0, cal_sein_holida_raw))
        return round(cal_sein_holida_clamped, 4)

    def validate_holiday_block_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock search_indexer invariants and slot_density bounds [12.0, 108.0]."""
        cal_sein_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_sein_holida_issues.append("CAL-sein-05: missing holiday_block_id")
        if self.slot_density_sein < 12.0 or self.slot_density_sein > 108.0:
            cal_sein_holida_issues.append(f"CAL-sein-05: slot_density={self.slot_density_sein} outside [12.0, 108.0]")
        if self.calendar_events_sein_stage not in CAL_SEARCH_INDEXER_STATES:
            cal_sein_holida_issues.append(f"CAL-sein-05: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_holida_issues) == 0, cal_sein_holida_issues


class CalendarEventsSearchIndexerHolidayBlockProcessor:
    """Full-Text Search Indexer processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 108
    CAL_HOLIDAY_BLOCK_FACTOR = 1.55

    def __init__(self):
        self._cal_sein_holida_registry: Dict[str, CalendarEventsSearchIndexerHolidayBlockRecord] = {}
        self._cal_sein_holida_audit: List[str] = []

    def upsert_holiday_block_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsSearchIndexerHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in search_indexer."""
        cal_sein_holida_rec = CalendarEventsSearchIndexerHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_sein_stage=stage,
            slot_density_sein=float(value),
        )
        self._cal_sein_holida_registry[rec_id] = cal_sein_holida_rec
        self._cal_sein_holida_audit.append(f"CAL:sein:HolidayBlock:{rec_id}={value:.2f}")
        return cal_sein_holida_rec

    def entropy_holiday_block_buckets(self, cal_sein_holida_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for HolidayBlock."""
        if not cal_sein_holida_points:
            return {"entity": "HolidayBlock", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cal_sein_holida_lo, cal_sein_holida_hi = min(cal_sein_holida_points), max(cal_sein_holida_points)
        cal_sein_holida_span = (cal_sein_holida_hi - cal_sein_holida_lo) or 1.0
        cal_sein_holida_hist = [0] * bins
        for cal_sein_holida_p in cal_sein_holida_points:
            cal_sein_holida_bi = min(bins - 1, int(((cal_sein_holida_p - cal_sein_holida_lo) / cal_sein_holida_span) * bins))
            cal_sein_holida_hist[cal_sein_holida_bi] += 1
        cal_sein_holida_tot = float(len(cal_sein_holida_points))
        cal_sein_holida_ent = -sum((c / cal_sein_holida_tot) * math.log2(c / cal_sein_holida_tot) for c in cal_sein_holida_hist if c > 0)
        return {
            "entity": "HolidayBlock",
            "bins": cal_sein_holida_hist,
            "entropy": round(cal_sein_holida_ent, 4),
        }

    def filter_holiday_block_above_sein(self, min_slot_density: float = 26.0) -> List[CalendarEventsSearchIndexerHolidayBlockRecord]:
        """Return HolidayBlock records in search_indexer where slot_density_sein >= threshold."""
        return [r for r in self._cal_sein_holida_registry.values() if r.slot_density_sein >= min_slot_density]

    def export_holiday_block_snapshot_sein(self) -> str:
        """Serialize HolidayBlock search_indexer registry state as JSON snapshot."""
        cal_sein_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_sein_stage,
                "slot_density": r.slot_density_sein,
                "score": r.compute_holiday_block_score_sein(),
            }
            for r in self._cal_sein_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "search_indexer", "entity": "HolidayBlock", "rows": cal_sein_holida_rows}, indent=2)

@dataclass
class CalendarEventsSearchIndexerReminderHookRecord:
    """Full-Text Search Indexer record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_sein_stage: str = "CONFIRMED"
    overlap_count_sein: float = 23.9
    cal_sein_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "sein", "reminder_hook"])
    cal_sein_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted overlap_count score for ReminderHook."""
        cal_sein_remind_raw = (self.overlap_count_sein * weight) + 0.9
        cal_sein_remind_clamped = max(23.0, min(137.0, cal_sein_remind_raw))
        return round(cal_sein_remind_clamped, 4)

    def validate_reminder_hook_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook search_indexer invariants and overlap_count bounds [23.0, 137.0]."""
        cal_sein_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_sein_remind_issues.append("CAL-sein-06: missing reminder_hook_id")
        if self.overlap_count_sein < 23.0 or self.overlap_count_sein > 137.0:
            cal_sein_remind_issues.append(f"CAL-sein-06: overlap_count={self.overlap_count_sein} outside [23.0, 137.0]")
        if self.calendar_events_sein_stage not in CAL_SEARCH_INDEXER_STATES:
            cal_sein_remind_issues.append(f"CAL-sein-06: invalid stage {self.calendar_events_sein_stage}")
        return len(cal_sein_remind_issues) == 0, cal_sein_remind_issues


class CalendarEventsSearchIndexerReminderHookProcessor:
    """Full-Text Search Indexer processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 137
    CAL_REMINDER_HOOK_FACTOR = 1.72

    def __init__(self):
        self._cal_sein_remind_registry: Dict[str, CalendarEventsSearchIndexerReminderHookRecord] = {}
        self._cal_sein_remind_audit: List[str] = []

    def upsert_reminder_hook_sein(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsSearchIndexerReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in search_indexer."""
        cal_sein_remind_rec = CalendarEventsSearchIndexerReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_sein_stage=stage,
            overlap_count_sein=float(value),
        )
        self._cal_sein_remind_registry[rec_id] = cal_sein_remind_rec
        self._cal_sein_remind_audit.append(f"CAL:sein:ReminderHook:{rec_id}={value:.2f}")
        return cal_sein_remind_rec

    def evaluate_reminder_hook_cohort(self, cal_sein_remind_samples: List[float]) -> Dict[str, Any]:
        """Compute ReminderHook cohort dispersion and z-score outlier count."""
        if not cal_sein_remind_samples:
            return {"entity": "ReminderHook", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cal_sein_remind_scaled = [round((v * self.CAL_REMINDER_HOOK_FACTOR) + 0.9, 4) for v in cal_sein_remind_samples]
        cal_sein_remind_n = len(cal_sein_remind_scaled)
        cal_sein_remind_mean = sum(cal_sein_remind_scaled) / float(cal_sein_remind_n)
        cal_sein_remind_var = sum((x - cal_sein_remind_mean) ** 2 for x in cal_sein_remind_scaled) / float(cal_sein_remind_n)
        cal_sein_remind_std = math.sqrt(cal_sein_remind_var) or 1e-6
        cal_sein_remind_outliers = sum(1 for x in cal_sein_remind_scaled if abs(x - cal_sein_remind_mean) > 2.0 * cal_sein_remind_std)
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "count": cal_sein_remind_n,
            "mean": round(cal_sein_remind_mean, 4),
            "std_dev": round(cal_sein_remind_std, 4),
            "outliers": cal_sein_remind_outliers,
        }

    def filter_reminder_hook_above_sein(self, min_overlap_count: float = 40.5) -> List[CalendarEventsSearchIndexerReminderHookRecord]:
        """Return ReminderHook records in search_indexer where overlap_count_sein >= threshold."""
        return [r for r in self._cal_sein_remind_registry.values() if r.overlap_count_sein >= min_overlap_count]

    def export_reminder_hook_snapshot_sein(self) -> str:
        """Serialize ReminderHook search_indexer registry state as JSON snapshot."""
        cal_sein_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_sein_stage,
                "overlap_count": r.overlap_count_sein,
                "score": r.compute_reminder_hook_score_sein(),
            }
            for r in self._cal_sein_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "search_indexer", "entity": "ReminderHook", "rows": cal_sein_remind_rows}, indent=2)
