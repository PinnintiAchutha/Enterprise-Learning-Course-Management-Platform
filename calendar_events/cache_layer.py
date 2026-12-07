"""Enterprise LMS Calendar Events: Distributed Cache Adapter.

Domain Code: CAL | Module: calendar_events.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for TermMilestone, LectureSlot, and ConflictWindow.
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

CAL_CACHE_LAYER_VERSION = "2.6.6"
CAL_CACHE_LAYER_SEED = 186
CAL_CACHE_LAYER_STATES = ('SCHEDULED', 'CONFIRMED', 'RESCHEDULED', 'CANCELLED')
CAL_CACHE_LAYER_METRICS = ('slot_density', 'overlap_count', 'lead_minutes', 'sync_lag')


@dataclass
class CalendarEventsCacheLayerDescriptor:
    """Typed descriptor for Calendar Events TermMilestone (CAL)."""
    calendar_events_uid: str = field(default_factory=lambda: f"CAL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TermMilestone"
    lifecycle_state: str = "SCHEDULED"
    slot_density: float = 0.61
    overlap_count: float = 1.3
    lead_minutes: float = 16.0
    sync_lag: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["calendar_events", "cal", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cal(self) -> str:
        """Generate deterministic SHA-256 signature for TermMilestone."""
        raw_str = f"{self.calendar_events_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.slot_density:.4f}|cal_cache_layer_186"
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

class CalendarEventsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Calendar Events (CAL)."""

    def __init__(self, max_entries: int = 442, default_ttl: float = 126.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._calendar_events_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_term_milestone(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store TermMilestone payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._calendar_events_store:
            self._calendar_events_store.move_to_end(key)
        self._calendar_events_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._calendar_events_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._calendar_events_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_term_milestone(self, key: str, default: Any = None) -> Any:
        """Fetch cached TermMilestone entry if present and unexpired."""
        entry = self._calendar_events_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._calendar_events_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._calendar_events_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_lecture_slot_tag(self, tag: str) -> int:
        """Invalidate all LectureSlot keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._calendar_events_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_cal(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "calendar_events",
            "entries": len(self._calendar_events_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class CalendarEventsCacheLayerTermMilestoneRecord:
    """Distributed Cache Adapter record for TermMilestone in Calendar Events (CAL)."""
    term_milestone_id: str
    calendar_events_cala_stage: str = "SCHEDULED"
    slot_density_cala: float = 16.1
    cal_cala_term_m_tags: List[str] = field(default_factory=lambda: ["CAL", "cala", "term_milestone"])
    cal_cala_term_m_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_milestone_score_cala(self, weight: float = 1.16) -> float:
        """Evaluate cala weighted slot_density score for TermMilestone."""
        cal_cala_term_m_raw = (self.slot_density_cala * weight) + 4.1
        cal_cala_term_m_clamped = max(12.0, min(86.0, cal_cala_term_m_raw))
        return round(cal_cala_term_m_clamped, 4)

    def validate_term_milestone_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify TermMilestone cache_layer invariants and slot_density bounds [12.0, 86.0]."""
        cal_cala_term_m_issues: List[str] = []
        if not self.term_milestone_id:
            cal_cala_term_m_issues.append("CAL-cala-01: missing term_milestone_id")
        if self.slot_density_cala < 12.0 or self.slot_density_cala > 86.0:
            cal_cala_term_m_issues.append(f"CAL-cala-01: slot_density={self.slot_density_cala} outside [12.0, 86.0]")
        if self.calendar_events_cala_stage not in CAL_CACHE_LAYER_STATES:
            cal_cala_term_m_issues.append(f"CAL-cala-01: invalid stage {self.calendar_events_cala_stage}")
        return len(cal_cala_term_m_issues) == 0, cal_cala_term_m_issues


class CalendarEventsCacheLayerTermMilestoneProcessor:
    """Distributed Cache Adapter processor for TermMilestone within Calendar Events (CAL)."""

    CAL_TERM_MILESTONE_LIMIT = 86
    CAL_TERM_MILESTONE_FACTOR = 1.16

    def __init__(self):
        self._cal_cala_term_m_registry: Dict[str, CalendarEventsCacheLayerTermMilestoneRecord] = {}
        self._cal_cala_term_m_audit: List[str] = []

    def upsert_term_milestone_cala(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsCacheLayerTermMilestoneRecord:
        """Create or update TermMilestone record with slot_density in cache_layer."""
        cal_cala_term_m_rec = CalendarEventsCacheLayerTermMilestoneRecord(
            term_milestone_id=rec_id,
            calendar_events_cala_stage=stage,
            slot_density_cala=float(value),
        )
        self._cal_cala_term_m_registry[rec_id] = cal_cala_term_m_rec
        self._cal_cala_term_m_audit.append(f"CAL:cala:TermMilestone:{rec_id}={value:.2f}")
        return cal_cala_term_m_rec

    def quantiles_term_milestone_band(self, cal_cala_term_m_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TermMilestone slot_density."""
        if not cal_cala_term_m_values:
            return {"entity": "TermMilestone", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_cala_term_m_sorted = sorted(round(v * self.CAL_TERM_MILESTONE_FACTOR + 4.1, 4) for v in cal_cala_term_m_values)
        cal_cala_term_m_k = len(cal_cala_term_m_sorted) - 1
        cal_cala_term_m_p25 = cal_cala_term_m_sorted[int(0.25 * cal_cala_term_m_k)]
        cal_cala_term_m_p50 = cal_cala_term_m_sorted[int(0.50 * cal_cala_term_m_k)]
        cal_cala_term_m_p90 = cal_cala_term_m_sorted[int(0.90 * cal_cala_term_m_k)]
        return {
            "entity": "TermMilestone",
            "metric": "slot_density",
            "p25": cal_cala_term_m_p25,
            "p50": cal_cala_term_m_p50,
            "p90": cal_cala_term_m_p90,
        }

    def filter_term_milestone_above_cala(self, min_slot_density: float = 12.0) -> List[CalendarEventsCacheLayerTermMilestoneRecord]:
        """Return TermMilestone records in cache_layer where slot_density_cala >= threshold."""
        return [r for r in self._cal_cala_term_m_registry.values() if r.slot_density_cala >= min_slot_density]

    def export_term_milestone_snapshot_cala(self) -> str:
        """Serialize TermMilestone cache_layer registry state as JSON snapshot."""
        cal_cala_term_m_rows = [
            {
                "id": r.term_milestone_id,
                "stage": r.calendar_events_cala_stage,
                "slot_density": r.slot_density_cala,
                "score": r.compute_term_milestone_score_cala(),
            }
            for r in self._cal_cala_term_m_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "cache_layer", "entity": "TermMilestone", "rows": cal_cala_term_m_rows}, indent=2)

@dataclass
class CalendarEventsCacheLayerLectureSlotRecord:
    """Distributed Cache Adapter record for LectureSlot in Calendar Events (CAL)."""
    lecture_slot_id: str
    calendar_events_cala_stage: str = "CONFIRMED"
    overlap_count_cala: float = 26.9
    cal_cala_lectur_tags: List[str] = field(default_factory=lambda: ["CAL", "cala", "lecture_slot"])
    cal_cala_lectur_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lecture_slot_score_cala(self, weight: float = 1.33) -> float:
        """Evaluate cala weighted overlap_count score for LectureSlot."""
        cal_cala_lectur_raw = (self.overlap_count_cala * weight) + 3.9
        cal_cala_lectur_clamped = max(23.0, min(115.0, cal_cala_lectur_raw))
        return round(cal_cala_lectur_clamped, 4)

    def validate_lecture_slot_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify LectureSlot cache_layer invariants and overlap_count bounds [23.0, 115.0]."""
        cal_cala_lectur_issues: List[str] = []
        if not self.lecture_slot_id:
            cal_cala_lectur_issues.append("CAL-cala-02: missing lecture_slot_id")
        if self.overlap_count_cala < 23.0 or self.overlap_count_cala > 115.0:
            cal_cala_lectur_issues.append(f"CAL-cala-02: overlap_count={self.overlap_count_cala} outside [23.0, 115.0]")
        if self.calendar_events_cala_stage not in CAL_CACHE_LAYER_STATES:
            cal_cala_lectur_issues.append(f"CAL-cala-02: invalid stage {self.calendar_events_cala_stage}")
        return len(cal_cala_lectur_issues) == 0, cal_cala_lectur_issues


class CalendarEventsCacheLayerLectureSlotProcessor:
    """Distributed Cache Adapter processor for LectureSlot within Calendar Events (CAL)."""

    CAL_LECTURE_SLOT_LIMIT = 115
    CAL_LECTURE_SLOT_FACTOR = 1.33

    def __init__(self):
        self._cal_cala_lectur_registry: Dict[str, CalendarEventsCacheLayerLectureSlotRecord] = {}
        self._cal_cala_lectur_audit: List[str] = []

    def upsert_lecture_slot_cala(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsCacheLayerLectureSlotRecord:
        """Create or update LectureSlot record with overlap_count in cache_layer."""
        cal_cala_lectur_rec = CalendarEventsCacheLayerLectureSlotRecord(
            lecture_slot_id=rec_id,
            calendar_events_cala_stage=stage,
            overlap_count_cala=float(value),
        )
        self._cal_cala_lectur_registry[rec_id] = cal_cala_lectur_rec
        self._cal_cala_lectur_audit.append(f"CAL:cala:LectureSlot:{rec_id}={value:.2f}")
        return cal_cala_lectur_rec

    def audit_lecture_slot_drift(self, cal_cala_lectur_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LectureSlot threshold drift and integrity digest."""
        cal_cala_lectur_breaches = [x for x in cal_cala_lectur_obs if x < 23.0 or x > 115.0]
        cal_cala_lectur_digest_src = f"CAL:cala:LectureSlot:{len(cal_cala_lectur_obs)}:{len(cal_cala_lectur_breaches)}"
        cal_cala_lectur_digest = hashlib.sha256(cal_cala_lectur_digest_src.encode("utf-8")).hexdigest()[:16]
        cal_cala_lectur_ratio = round(len(cal_cala_lectur_breaches) / float(len(cal_cala_lectur_obs)), 4) if cal_cala_lectur_obs else 0.0
        return {
            "entity": "LectureSlot",
            "total": len(cal_cala_lectur_obs),
            "breaches": len(cal_cala_lectur_breaches),
            "breach_ratio": cal_cala_lectur_ratio,
            "digest": cal_cala_lectur_digest,
        }

    def filter_lecture_slot_above_cala(self, min_overlap_count: float = 26.5) -> List[CalendarEventsCacheLayerLectureSlotRecord]:
        """Return LectureSlot records in cache_layer where overlap_count_cala >= threshold."""
        return [r for r in self._cal_cala_lectur_registry.values() if r.overlap_count_cala >= min_overlap_count]

    def export_lecture_slot_snapshot_cala(self) -> str:
        """Serialize LectureSlot cache_layer registry state as JSON snapshot."""
        cal_cala_lectur_rows = [
            {
                "id": r.lecture_slot_id,
                "stage": r.calendar_events_cala_stage,
                "overlap_count": r.overlap_count_cala,
                "score": r.compute_lecture_slot_score_cala(),
            }
            for r in self._cal_cala_lectur_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "cache_layer", "entity": "LectureSlot", "rows": cal_cala_lectur_rows}, indent=2)

@dataclass
class CalendarEventsCacheLayerConflictWindowRecord:
    """Distributed Cache Adapter record for ConflictWindow in Calendar Events (CAL)."""
    conflict_window_id: str
    calendar_events_cala_stage: str = "RESCHEDULED"
    lead_minutes_cala: float = 12.7
    cal_cala_confli_tags: List[str] = field(default_factory=lambda: ["CAL", "cala", "conflict_window"])
    cal_cala_confli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_conflict_window_score_cala(self, weight: float = 1.5) -> float:
        """Evaluate cala weighted lead_minutes score for ConflictWindow."""
        cal_cala_confli_raw = (self.lead_minutes_cala * weight) + 3.7
        cal_cala_confli_clamped = max(9.0, min(144.0, cal_cala_confli_raw))
        return round(cal_cala_confli_clamped, 4)

    def validate_conflict_window_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ConflictWindow cache_layer invariants and lead_minutes bounds [9.0, 144.0]."""
        cal_cala_confli_issues: List[str] = []
        if not self.conflict_window_id:
            cal_cala_confli_issues.append("CAL-cala-03: missing conflict_window_id")
        if self.lead_minutes_cala < 9.0 or self.lead_minutes_cala > 144.0:
            cal_cala_confli_issues.append(f"CAL-cala-03: lead_minutes={self.lead_minutes_cala} outside [9.0, 144.0]")
        if self.calendar_events_cala_stage not in CAL_CACHE_LAYER_STATES:
            cal_cala_confli_issues.append(f"CAL-cala-03: invalid stage {self.calendar_events_cala_stage}")
        return len(cal_cala_confli_issues) == 0, cal_cala_confli_issues


class CalendarEventsCacheLayerConflictWindowProcessor:
    """Distributed Cache Adapter processor for ConflictWindow within Calendar Events (CAL)."""

    CAL_CONFLICT_WINDOW_LIMIT = 144
    CAL_CONFLICT_WINDOW_FACTOR = 1.5

    def __init__(self):
        self._cal_cala_confli_registry: Dict[str, CalendarEventsCacheLayerConflictWindowRecord] = {}
        self._cal_cala_confli_audit: List[str] = []

    def upsert_conflict_window_cala(self, rec_id: str, value: float, stage: str = "RESCHEDULED") -> CalendarEventsCacheLayerConflictWindowRecord:
        """Create or update ConflictWindow record with lead_minutes in cache_layer."""
        cal_cala_confli_rec = CalendarEventsCacheLayerConflictWindowRecord(
            conflict_window_id=rec_id,
            calendar_events_cala_stage=stage,
            lead_minutes_cala=float(value),
        )
        self._cal_cala_confli_registry[rec_id] = cal_cala_confli_rec
        self._cal_cala_confli_audit.append(f"CAL:cala:ConflictWindow:{rec_id}={value:.2f}")
        return cal_cala_confli_rec

    def entropy_conflict_window_buckets(self, cal_cala_confli_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ConflictWindow."""
        if not cal_cala_confli_points:
            return {"entity": "ConflictWindow", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        cal_cala_confli_lo, cal_cala_confli_hi = min(cal_cala_confli_points), max(cal_cala_confli_points)
        cal_cala_confli_span = (cal_cala_confli_hi - cal_cala_confli_lo) or 1.0
        cal_cala_confli_hist = [0] * bins
        for cal_cala_confli_p in cal_cala_confli_points:
            cal_cala_confli_bi = min(bins - 1, int(((cal_cala_confli_p - cal_cala_confli_lo) / cal_cala_confli_span) * bins))
            cal_cala_confli_hist[cal_cala_confli_bi] += 1
        cal_cala_confli_tot = float(len(cal_cala_confli_points))
        cal_cala_confli_ent = -sum((c / cal_cala_confli_tot) * math.log2(c / cal_cala_confli_tot) for c in cal_cala_confli_hist if c > 0)
        return {
            "entity": "ConflictWindow",
            "bins": cal_cala_confli_hist,
            "entropy": round(cal_cala_confli_ent, 4),
        }

    def filter_conflict_window_above_cala(self, min_lead_minutes: float = 16.0) -> List[CalendarEventsCacheLayerConflictWindowRecord]:
        """Return ConflictWindow records in cache_layer where lead_minutes_cala >= threshold."""
        return [r for r in self._cal_cala_confli_registry.values() if r.lead_minutes_cala >= min_lead_minutes]

    def export_conflict_window_snapshot_cala(self) -> str:
        """Serialize ConflictWindow cache_layer registry state as JSON snapshot."""
        cal_cala_confli_rows = [
            {
                "id": r.conflict_window_id,
                "stage": r.calendar_events_cala_stage,
                "lead_minutes": r.lead_minutes_cala,
                "score": r.compute_conflict_window_score_cala(),
            }
            for r in self._cal_cala_confli_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "cache_layer", "entity": "ConflictWindow", "rows": cal_cala_confli_rows}, indent=2)

@dataclass
class CalendarEventsCacheLayerIcsFeedEntryRecord:
    """Distributed Cache Adapter record for IcsFeedEntry in Calendar Events (CAL)."""
    ics_feed_entry_id: str
    calendar_events_cala_stage: str = "CANCELLED"
    sync_lag_cala: float = 23.5
    cal_cala_ics_fe_tags: List[str] = field(default_factory=lambda: ["CAL", "cala", "ics_feed_entry"])
    cal_cala_ics_fe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ics_feed_entry_score_cala(self, weight: float = 1.67) -> float:
        """Evaluate cala weighted sync_lag score for IcsFeedEntry."""
        cal_cala_ics_fe_raw = (self.sync_lag_cala * weight) + 3.5
        cal_cala_ics_fe_clamped = max(20.0, min(173.0, cal_cala_ics_fe_raw))
        return round(cal_cala_ics_fe_clamped, 4)

    def validate_ics_feed_entry_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify IcsFeedEntry cache_layer invariants and sync_lag bounds [20.0, 173.0]."""
        cal_cala_ics_fe_issues: List[str] = []
        if not self.ics_feed_entry_id:
            cal_cala_ics_fe_issues.append("CAL-cala-04: missing ics_feed_entry_id")
        if self.sync_lag_cala < 20.0 or self.sync_lag_cala > 173.0:
            cal_cala_ics_fe_issues.append(f"CAL-cala-04: sync_lag={self.sync_lag_cala} outside [20.0, 173.0]")
        if self.calendar_events_cala_stage not in CAL_CACHE_LAYER_STATES:
            cal_cala_ics_fe_issues.append(f"CAL-cala-04: invalid stage {self.calendar_events_cala_stage}")
        return len(cal_cala_ics_fe_issues) == 0, cal_cala_ics_fe_issues


class CalendarEventsCacheLayerIcsFeedEntryProcessor:
    """Distributed Cache Adapter processor for IcsFeedEntry within Calendar Events (CAL)."""

    CAL_ICS_FEED_ENTRY_LIMIT = 173
    CAL_ICS_FEED_ENTRY_FACTOR = 1.67

    def __init__(self):
        self._cal_cala_ics_fe_registry: Dict[str, CalendarEventsCacheLayerIcsFeedEntryRecord] = {}
        self._cal_cala_ics_fe_audit: List[str] = []

    def upsert_ics_feed_entry_cala(self, rec_id: str, value: float, stage: str = "CANCELLED") -> CalendarEventsCacheLayerIcsFeedEntryRecord:
        """Create or update IcsFeedEntry record with sync_lag in cache_layer."""
        cal_cala_ics_fe_rec = CalendarEventsCacheLayerIcsFeedEntryRecord(
            ics_feed_entry_id=rec_id,
            calendar_events_cala_stage=stage,
            sync_lag_cala=float(value),
        )
        self._cal_cala_ics_fe_registry[rec_id] = cal_cala_ics_fe_rec
        self._cal_cala_ics_fe_audit.append(f"CAL:cala:IcsFeedEntry:{rec_id}={value:.2f}")
        return cal_cala_ics_fe_rec

    def evaluate_ics_feed_entry_cohort(self, cal_cala_ics_fe_samples: List[float]) -> Dict[str, Any]:
        """Compute IcsFeedEntry cohort dispersion and z-score outlier count."""
        if not cal_cala_ics_fe_samples:
            return {"entity": "IcsFeedEntry", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        cal_cala_ics_fe_scaled = [round((v * self.CAL_ICS_FEED_ENTRY_FACTOR) + 3.5, 4) for v in cal_cala_ics_fe_samples]
        cal_cala_ics_fe_n = len(cal_cala_ics_fe_scaled)
        cal_cala_ics_fe_mean = sum(cal_cala_ics_fe_scaled) / float(cal_cala_ics_fe_n)
        cal_cala_ics_fe_var = sum((x - cal_cala_ics_fe_mean) ** 2 for x in cal_cala_ics_fe_scaled) / float(cal_cala_ics_fe_n)
        cal_cala_ics_fe_std = math.sqrt(cal_cala_ics_fe_var) or 1e-6
        cal_cala_ics_fe_outliers = sum(1 for x in cal_cala_ics_fe_scaled if abs(x - cal_cala_ics_fe_mean) > 2.0 * cal_cala_ics_fe_std)
        return {
            "entity": "IcsFeedEntry",
            "metric": "sync_lag",
            "count": cal_cala_ics_fe_n,
            "mean": round(cal_cala_ics_fe_mean, 4),
            "std_dev": round(cal_cala_ics_fe_std, 4),
            "outliers": cal_cala_ics_fe_outliers,
        }

    def filter_ics_feed_entry_above_cala(self, min_sync_lag: float = 30.5) -> List[CalendarEventsCacheLayerIcsFeedEntryRecord]:
        """Return IcsFeedEntry records in cache_layer where sync_lag_cala >= threshold."""
        return [r for r in self._cal_cala_ics_fe_registry.values() if r.sync_lag_cala >= min_sync_lag]

    def export_ics_feed_entry_snapshot_cala(self) -> str:
        """Serialize IcsFeedEntry cache_layer registry state as JSON snapshot."""
        cal_cala_ics_fe_rows = [
            {
                "id": r.ics_feed_entry_id,
                "stage": r.calendar_events_cala_stage,
                "sync_lag": r.sync_lag_cala,
                "score": r.compute_ics_feed_entry_score_cala(),
            }
            for r in self._cal_cala_ics_fe_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "cache_layer", "entity": "IcsFeedEntry", "rows": cal_cala_ics_fe_rows}, indent=2)

@dataclass
class CalendarEventsCacheLayerHolidayBlockRecord:
    """Distributed Cache Adapter record for HolidayBlock in Calendar Events (CAL)."""
    holiday_block_id: str
    calendar_events_cala_stage: str = "SCHEDULED"
    slot_density_cala: float = 9.3
    cal_cala_holida_tags: List[str] = field(default_factory=lambda: ["CAL", "cala", "holiday_block"])
    cal_cala_holida_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_holiday_block_score_cala(self, weight: float = 1.84) -> float:
        """Evaluate cala weighted slot_density score for HolidayBlock."""
        cal_cala_holida_raw = (self.slot_density_cala * weight) + 3.3
        cal_cala_holida_clamped = max(6.0, min(52.0, cal_cala_holida_raw))
        return round(cal_cala_holida_clamped, 4)

    def validate_holiday_block_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify HolidayBlock cache_layer invariants and slot_density bounds [6.0, 52.0]."""
        cal_cala_holida_issues: List[str] = []
        if not self.holiday_block_id:
            cal_cala_holida_issues.append("CAL-cala-05: missing holiday_block_id")
        if self.slot_density_cala < 6.0 or self.slot_density_cala > 52.0:
            cal_cala_holida_issues.append(f"CAL-cala-05: slot_density={self.slot_density_cala} outside [6.0, 52.0]")
        if self.calendar_events_cala_stage not in CAL_CACHE_LAYER_STATES:
            cal_cala_holida_issues.append(f"CAL-cala-05: invalid stage {self.calendar_events_cala_stage}")
        return len(cal_cala_holida_issues) == 0, cal_cala_holida_issues


class CalendarEventsCacheLayerHolidayBlockProcessor:
    """Distributed Cache Adapter processor for HolidayBlock within Calendar Events (CAL)."""

    CAL_HOLIDAY_BLOCK_LIMIT = 52
    CAL_HOLIDAY_BLOCK_FACTOR = 1.84

    def __init__(self):
        self._cal_cala_holida_registry: Dict[str, CalendarEventsCacheLayerHolidayBlockRecord] = {}
        self._cal_cala_holida_audit: List[str] = []

    def upsert_holiday_block_cala(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> CalendarEventsCacheLayerHolidayBlockRecord:
        """Create or update HolidayBlock record with slot_density in cache_layer."""
        cal_cala_holida_rec = CalendarEventsCacheLayerHolidayBlockRecord(
            holiday_block_id=rec_id,
            calendar_events_cala_stage=stage,
            slot_density_cala=float(value),
        )
        self._cal_cala_holida_registry[rec_id] = cal_cala_holida_rec
        self._cal_cala_holida_audit.append(f"CAL:cala:HolidayBlock:{rec_id}={value:.2f}")
        return cal_cala_holida_rec

    def smooth_holiday_block_series(self, cal_cala_holida_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over HolidayBlock slot_density time series."""
        if not cal_cala_holida_series:
            return {"entity": "HolidayBlock", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        cal_cala_holida_ema = cal_cala_holida_series[0] * self.CAL_HOLIDAY_BLOCK_FACTOR
        cal_cala_holida_prev = cal_cala_holida_ema
        for cal_cala_holida_pt in cal_cala_holida_series[1:]:
            cal_cala_holida_prev = cal_cala_holida_ema
            cal_cala_holida_adj = (cal_cala_holida_pt * self.CAL_HOLIDAY_BLOCK_FACTOR) + 3.3
            cal_cala_holida_ema = (alpha * cal_cala_holida_adj) + ((1.0 - alpha) * cal_cala_holida_ema)
        return {
            "entity": "HolidayBlock",
            "metric": "slot_density",
            "ema": round(cal_cala_holida_ema, 4),
            "slope": round(cal_cala_holida_ema - cal_cala_holida_prev, 4),
        }

    def filter_holiday_block_above_cala(self, min_slot_density: float = 20.0) -> List[CalendarEventsCacheLayerHolidayBlockRecord]:
        """Return HolidayBlock records in cache_layer where slot_density_cala >= threshold."""
        return [r for r in self._cal_cala_holida_registry.values() if r.slot_density_cala >= min_slot_density]

    def export_holiday_block_snapshot_cala(self) -> str:
        """Serialize HolidayBlock cache_layer registry state as JSON snapshot."""
        cal_cala_holida_rows = [
            {
                "id": r.holiday_block_id,
                "stage": r.calendar_events_cala_stage,
                "slot_density": r.slot_density_cala,
                "score": r.compute_holiday_block_score_cala(),
            }
            for r in self._cal_cala_holida_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "cache_layer", "entity": "HolidayBlock", "rows": cal_cala_holida_rows}, indent=2)

@dataclass
class CalendarEventsCacheLayerReminderHookRecord:
    """Distributed Cache Adapter record for ReminderHook in Calendar Events (CAL)."""
    reminder_hook_id: str
    calendar_events_cala_stage: str = "CONFIRMED"
    overlap_count_cala: float = 20.1
    cal_cala_remind_tags: List[str] = field(default_factory=lambda: ["CAL", "cala", "reminder_hook"])
    cal_cala_remind_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reminder_hook_score_cala(self, weight: float = 1.16) -> float:
        """Evaluate cala weighted overlap_count score for ReminderHook."""
        cal_cala_remind_raw = (self.overlap_count_cala * weight) + 3.1
        cal_cala_remind_clamped = max(17.0, min(81.0, cal_cala_remind_raw))
        return round(cal_cala_remind_clamped, 4)

    def validate_reminder_hook_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ReminderHook cache_layer invariants and overlap_count bounds [17.0, 81.0]."""
        cal_cala_remind_issues: List[str] = []
        if not self.reminder_hook_id:
            cal_cala_remind_issues.append("CAL-cala-06: missing reminder_hook_id")
        if self.overlap_count_cala < 17.0 or self.overlap_count_cala > 81.0:
            cal_cala_remind_issues.append(f"CAL-cala-06: overlap_count={self.overlap_count_cala} outside [17.0, 81.0]")
        if self.calendar_events_cala_stage not in CAL_CACHE_LAYER_STATES:
            cal_cala_remind_issues.append(f"CAL-cala-06: invalid stage {self.calendar_events_cala_stage}")
        return len(cal_cala_remind_issues) == 0, cal_cala_remind_issues


class CalendarEventsCacheLayerReminderHookProcessor:
    """Distributed Cache Adapter processor for ReminderHook within Calendar Events (CAL)."""

    CAL_REMINDER_HOOK_LIMIT = 81
    CAL_REMINDER_HOOK_FACTOR = 1.16

    def __init__(self):
        self._cal_cala_remind_registry: Dict[str, CalendarEventsCacheLayerReminderHookRecord] = {}
        self._cal_cala_remind_audit: List[str] = []

    def upsert_reminder_hook_cala(self, rec_id: str, value: float, stage: str = "CONFIRMED") -> CalendarEventsCacheLayerReminderHookRecord:
        """Create or update ReminderHook record with overlap_count in cache_layer."""
        cal_cala_remind_rec = CalendarEventsCacheLayerReminderHookRecord(
            reminder_hook_id=rec_id,
            calendar_events_cala_stage=stage,
            overlap_count_cala=float(value),
        )
        self._cal_cala_remind_registry[rec_id] = cal_cala_remind_rec
        self._cal_cala_remind_audit.append(f"CAL:cala:ReminderHook:{rec_id}={value:.2f}")
        return cal_cala_remind_rec

    def quantiles_reminder_hook_band(self, cal_cala_remind_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReminderHook overlap_count."""
        if not cal_cala_remind_values:
            return {"entity": "ReminderHook", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cal_cala_remind_sorted = sorted(round(v * self.CAL_REMINDER_HOOK_FACTOR + 3.1, 4) for v in cal_cala_remind_values)
        cal_cala_remind_k = len(cal_cala_remind_sorted) - 1
        cal_cala_remind_p25 = cal_cala_remind_sorted[int(0.25 * cal_cala_remind_k)]
        cal_cala_remind_p50 = cal_cala_remind_sorted[int(0.50 * cal_cala_remind_k)]
        cal_cala_remind_p90 = cal_cala_remind_sorted[int(0.90 * cal_cala_remind_k)]
        return {
            "entity": "ReminderHook",
            "metric": "overlap_count",
            "p25": cal_cala_remind_p25,
            "p50": cal_cala_remind_p50,
            "p90": cal_cala_remind_p90,
        }

    def filter_reminder_hook_above_cala(self, min_overlap_count: float = 34.5) -> List[CalendarEventsCacheLayerReminderHookRecord]:
        """Return ReminderHook records in cache_layer where overlap_count_cala >= threshold."""
        return [r for r in self._cal_cala_remind_registry.values() if r.overlap_count_cala >= min_overlap_count]

    def export_reminder_hook_snapshot_cala(self) -> str:
        """Serialize ReminderHook cache_layer registry state as JSON snapshot."""
        cal_cala_remind_rows = [
            {
                "id": r.reminder_hook_id,
                "stage": r.calendar_events_cala_stage,
                "overlap_count": r.overlap_count_cala,
                "score": r.compute_reminder_hook_score_cala(),
            }
            for r in self._cal_cala_remind_registry.values()
        ]
        return json.dumps({"domain": "calendar_events", "module": "cache_layer", "entity": "ReminderHook", "rows": cal_cala_remind_rows}, indent=2)
