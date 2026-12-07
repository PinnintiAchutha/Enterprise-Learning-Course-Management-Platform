"""Enterprise LMS Examinations: Distributed Cache Adapter.

Domain Code: EXM | Module: examinations.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_CACHE_LAYER_VERSION = "2.6.2"
EXM_CACHE_LAYER_SEED = 242
EXM_CACHE_LAYER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_CACHE_LAYER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsCacheLayerDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.67
    duration_min: float = 1.1
    variant_skew: float = 72.0
    violation_idx: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_cache_layer_242"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_exm_map(self) -> Dict[str, Any]:
        """Convert ExamBlueprint descriptor to canonical dictionary."""
        return {
            "examinations_uid": self.examinations_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "seat_distance": self.seat_distance,
            "duration_min": self.duration_min,
            "variant_skew": self.variant_skew,
            "violation_idx": self.violation_idx,
            "signature": self.signature_exm(),
        }

class ExaminationsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Examinations (EXM)."""

    def __init__(self, max_entries: int = 498, default_ttl: float = 182.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._examinations_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_exam_blueprint(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store ExamBlueprint payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._examinations_store:
            self._examinations_store.move_to_end(key)
        self._examinations_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._examinations_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._examinations_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_exam_blueprint(self, key: str, default: Any = None) -> Any:
        """Fetch cached ExamBlueprint entry if present and unexpired."""
        entry = self._examinations_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._examinations_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._examinations_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_seating_grid_tag(self, tag: str) -> int:
        """Invalidate all SeatingGrid keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._examinations_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_exm(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "examinations",
            "entries": len(self._examinations_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class ExaminationsCacheLayerExamBlueprintRecord:
    """Distributed Cache Adapter record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_cala_stage: str = "SCHEDULED"
    seat_distance_cala: float = 20.1
    exm_cala_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "cala", "exam_blueprint"])
    exm_cala_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_cala(self, weight: float = 1.72) -> float:
        """Evaluate cala weighted seat_distance score for ExamBlueprint."""
        exm_cala_exam_b_raw = (self.seat_distance_cala * weight) + 2.1
        exm_cala_exam_b_clamped = max(18.0, min(142.0, exm_cala_exam_b_raw))
        return round(exm_cala_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint cache_layer invariants and seat_distance bounds [18.0, 142.0]."""
        exm_cala_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_cala_exam_b_issues.append("EXM-cala-01: missing exam_blueprint_id")
        if self.seat_distance_cala < 18.0 or self.seat_distance_cala > 142.0:
            exm_cala_exam_b_issues.append(f"EXM-cala-01: seat_distance={self.seat_distance_cala} outside [18.0, 142.0]")
        if self.examinations_cala_stage not in EXM_CACHE_LAYER_STATES:
            exm_cala_exam_b_issues.append(f"EXM-cala-01: invalid stage {self.examinations_cala_stage}")
        return len(exm_cala_exam_b_issues) == 0, exm_cala_exam_b_issues


class ExaminationsCacheLayerExamBlueprintProcessor:
    """Distributed Cache Adapter processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 142
    EXM_EXAM_BLUEPRINT_FACTOR = 1.72

    def __init__(self):
        self._exm_cala_exam_b_registry: Dict[str, ExaminationsCacheLayerExamBlueprintRecord] = {}
        self._exm_cala_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_cala(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsCacheLayerExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in cache_layer."""
        exm_cala_exam_b_rec = ExaminationsCacheLayerExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_cala_stage=stage,
            seat_distance_cala=float(value),
        )
        self._exm_cala_exam_b_registry[rec_id] = exm_cala_exam_b_rec
        self._exm_cala_exam_b_audit.append(f"EXM:cala:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_cala_exam_b_rec

    def quantiles_exam_blueprint_band(self, exm_cala_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlueprint seat_distance."""
        if not exm_cala_exam_b_values:
            return {"entity": "ExamBlueprint", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_cala_exam_b_sorted = sorted(round(v * self.EXM_EXAM_BLUEPRINT_FACTOR + 2.1, 4) for v in exm_cala_exam_b_values)
        exm_cala_exam_b_k = len(exm_cala_exam_b_sorted) - 1
        exm_cala_exam_b_p25 = exm_cala_exam_b_sorted[int(0.25 * exm_cala_exam_b_k)]
        exm_cala_exam_b_p50 = exm_cala_exam_b_sorted[int(0.50 * exm_cala_exam_b_k)]
        exm_cala_exam_b_p90 = exm_cala_exam_b_sorted[int(0.90 * exm_cala_exam_b_k)]
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "p25": exm_cala_exam_b_p25,
            "p50": exm_cala_exam_b_p50,
            "p90": exm_cala_exam_b_p90,
        }

    def filter_exam_blueprint_above_cala(self, min_seat_distance: float = 18.0) -> List[ExaminationsCacheLayerExamBlueprintRecord]:
        """Return ExamBlueprint records in cache_layer where seat_distance_cala >= threshold."""
        return [r for r in self._exm_cala_exam_b_registry.values() if r.seat_distance_cala >= min_seat_distance]

    def export_exam_blueprint_snapshot_cala(self) -> str:
        """Serialize ExamBlueprint cache_layer registry state as JSON snapshot."""
        exm_cala_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_cala_stage,
                "seat_distance": r.seat_distance_cala,
                "score": r.compute_exam_blueprint_score_cala(),
            }
            for r in self._exm_cala_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "cache_layer", "entity": "ExamBlueprint", "rows": exm_cala_exam_b_rows}, indent=2)

@dataclass
class ExaminationsCacheLayerSeatingGridRecord:
    """Distributed Cache Adapter record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_cala_stage: str = "SEATED"
    duration_min_cala: float = 6.8
    exm_cala_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "cala", "seating_grid"])
    exm_cala_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_cala(self, weight: float = 1.04) -> float:
        """Evaluate cala weighted duration_min score for SeatingGrid."""
        exm_cala_seatin_raw = (self.duration_min_cala * weight) + 2.8
        exm_cala_seatin_clamped = max(4.0, min(171.0, exm_cala_seatin_raw))
        return round(exm_cala_seatin_clamped, 4)

    def validate_seating_grid_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid cache_layer invariants and duration_min bounds [4.0, 171.0]."""
        exm_cala_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_cala_seatin_issues.append("EXM-cala-02: missing seating_grid_id")
        if self.duration_min_cala < 4.0 or self.duration_min_cala > 171.0:
            exm_cala_seatin_issues.append(f"EXM-cala-02: duration_min={self.duration_min_cala} outside [4.0, 171.0]")
        if self.examinations_cala_stage not in EXM_CACHE_LAYER_STATES:
            exm_cala_seatin_issues.append(f"EXM-cala-02: invalid stage {self.examinations_cala_stage}")
        return len(exm_cala_seatin_issues) == 0, exm_cala_seatin_issues


class ExaminationsCacheLayerSeatingGridProcessor:
    """Distributed Cache Adapter processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 171
    EXM_SEATING_GRID_FACTOR = 1.04

    def __init__(self):
        self._exm_cala_seatin_registry: Dict[str, ExaminationsCacheLayerSeatingGridRecord] = {}
        self._exm_cala_seatin_audit: List[str] = []

    def upsert_seating_grid_cala(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsCacheLayerSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in cache_layer."""
        exm_cala_seatin_rec = ExaminationsCacheLayerSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_cala_stage=stage,
            duration_min_cala=float(value),
        )
        self._exm_cala_seatin_registry[rec_id] = exm_cala_seatin_rec
        self._exm_cala_seatin_audit.append(f"EXM:cala:SeatingGrid:{rec_id}={value:.2f}")
        return exm_cala_seatin_rec

    def audit_seating_grid_drift(self, exm_cala_seatin_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SeatingGrid threshold drift and integrity digest."""
        exm_cala_seatin_breaches = [x for x in exm_cala_seatin_obs if x < 4.0 or x > 171.0]
        exm_cala_seatin_digest_src = f"EXM:cala:SeatingGrid:{len(exm_cala_seatin_obs)}:{len(exm_cala_seatin_breaches)}"
        exm_cala_seatin_digest = hashlib.sha256(exm_cala_seatin_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_cala_seatin_ratio = round(len(exm_cala_seatin_breaches) / float(len(exm_cala_seatin_obs)), 4) if exm_cala_seatin_obs else 0.0
        return {
            "entity": "SeatingGrid",
            "total": len(exm_cala_seatin_obs),
            "breaches": len(exm_cala_seatin_breaches),
            "breach_ratio": exm_cala_seatin_ratio,
            "digest": exm_cala_seatin_digest,
        }

    def filter_seating_grid_above_cala(self, min_duration_min: float = 7.5) -> List[ExaminationsCacheLayerSeatingGridRecord]:
        """Return SeatingGrid records in cache_layer where duration_min_cala >= threshold."""
        return [r for r in self._exm_cala_seatin_registry.values() if r.duration_min_cala >= min_duration_min]

    def export_seating_grid_snapshot_cala(self) -> str:
        """Serialize SeatingGrid cache_layer registry state as JSON snapshot."""
        exm_cala_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_cala_stage,
                "duration_min": r.duration_min_cala,
                "score": r.compute_seating_grid_score_cala(),
            }
            for r in self._exm_cala_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "cache_layer", "entity": "SeatingGrid", "rows": exm_cala_seatin_rows}, indent=2)

@dataclass
class ExaminationsCacheLayerProctorRosterRecord:
    """Distributed Cache Adapter record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_cala_stage: str = "IN_PROGRESS"
    variant_skew_cala: float = 18.5
    exm_cala_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "cala", "proctor_roster"])
    exm_cala_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_cala(self, weight: float = 1.21) -> float:
        """Evaluate cala weighted variant_skew score for ProctorRoster."""
        exm_cala_procto_raw = (self.variant_skew_cala * weight) + 3.5
        exm_cala_procto_clamped = max(15.0, min(50.0, exm_cala_procto_raw))
        return round(exm_cala_procto_clamped, 4)

    def validate_proctor_roster_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster cache_layer invariants and variant_skew bounds [15.0, 50.0]."""
        exm_cala_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_cala_procto_issues.append("EXM-cala-03: missing proctor_roster_id")
        if self.variant_skew_cala < 15.0 or self.variant_skew_cala > 50.0:
            exm_cala_procto_issues.append(f"EXM-cala-03: variant_skew={self.variant_skew_cala} outside [15.0, 50.0]")
        if self.examinations_cala_stage not in EXM_CACHE_LAYER_STATES:
            exm_cala_procto_issues.append(f"EXM-cala-03: invalid stage {self.examinations_cala_stage}")
        return len(exm_cala_procto_issues) == 0, exm_cala_procto_issues


class ExaminationsCacheLayerProctorRosterProcessor:
    """Distributed Cache Adapter processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 50
    EXM_PROCTOR_ROSTER_FACTOR = 1.21

    def __init__(self):
        self._exm_cala_procto_registry: Dict[str, ExaminationsCacheLayerProctorRosterRecord] = {}
        self._exm_cala_procto_audit: List[str] = []

    def upsert_proctor_roster_cala(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsCacheLayerProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in cache_layer."""
        exm_cala_procto_rec = ExaminationsCacheLayerProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_cala_stage=stage,
            variant_skew_cala=float(value),
        )
        self._exm_cala_procto_registry[rec_id] = exm_cala_procto_rec
        self._exm_cala_procto_audit.append(f"EXM:cala:ProctorRoster:{rec_id}={value:.2f}")
        return exm_cala_procto_rec

    def entropy_proctor_roster_buckets(self, exm_cala_procto_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ProctorRoster."""
        if not exm_cala_procto_points:
            return {"entity": "ProctorRoster", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        exm_cala_procto_lo, exm_cala_procto_hi = min(exm_cala_procto_points), max(exm_cala_procto_points)
        exm_cala_procto_span = (exm_cala_procto_hi - exm_cala_procto_lo) or 1.0
        exm_cala_procto_hist = [0] * bins
        for exm_cala_procto_p in exm_cala_procto_points:
            exm_cala_procto_bi = min(bins - 1, int(((exm_cala_procto_p - exm_cala_procto_lo) / exm_cala_procto_span) * bins))
            exm_cala_procto_hist[exm_cala_procto_bi] += 1
        exm_cala_procto_tot = float(len(exm_cala_procto_points))
        exm_cala_procto_ent = -sum((c / exm_cala_procto_tot) * math.log2(c / exm_cala_procto_tot) for c in exm_cala_procto_hist if c > 0)
        return {
            "entity": "ProctorRoster",
            "bins": exm_cala_procto_hist,
            "entropy": round(exm_cala_procto_ent, 4),
        }

    def filter_proctor_roster_above_cala(self, min_variant_skew: float = 22.0) -> List[ExaminationsCacheLayerProctorRosterRecord]:
        """Return ProctorRoster records in cache_layer where variant_skew_cala >= threshold."""
        return [r for r in self._exm_cala_procto_registry.values() if r.variant_skew_cala >= min_variant_skew]

    def export_proctor_roster_snapshot_cala(self) -> str:
        """Serialize ProctorRoster cache_layer registry state as JSON snapshot."""
        exm_cala_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_cala_stage,
                "variant_skew": r.variant_skew_cala,
                "score": r.compute_proctor_roster_score_cala(),
            }
            for r in self._exm_cala_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "cache_layer", "entity": "ProctorRoster", "rows": exm_cala_procto_rows}, indent=2)

@dataclass
class ExaminationsCacheLayerTimerLockRecord:
    """Distributed Cache Adapter record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_cala_stage: str = "SUBMITTED"
    violation_idx_cala: float = 5.2
    exm_cala_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "cala", "timer_lock"])
    exm_cala_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_cala(self, weight: float = 1.38) -> float:
        """Evaluate cala weighted violation_idx score for TimerLock."""
        exm_cala_timer__raw = (self.violation_idx_cala * weight) + 4.2
        exm_cala_timer__clamped = max(1.0, min(79.0, exm_cala_timer__raw))
        return round(exm_cala_timer__clamped, 4)

    def validate_timer_lock_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock cache_layer invariants and violation_idx bounds [1.0, 79.0]."""
        exm_cala_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_cala_timer__issues.append("EXM-cala-04: missing timer_lock_id")
        if self.violation_idx_cala < 1.0 or self.violation_idx_cala > 79.0:
            exm_cala_timer__issues.append(f"EXM-cala-04: violation_idx={self.violation_idx_cala} outside [1.0, 79.0]")
        if self.examinations_cala_stage not in EXM_CACHE_LAYER_STATES:
            exm_cala_timer__issues.append(f"EXM-cala-04: invalid stage {self.examinations_cala_stage}")
        return len(exm_cala_timer__issues) == 0, exm_cala_timer__issues


class ExaminationsCacheLayerTimerLockProcessor:
    """Distributed Cache Adapter processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 79
    EXM_TIMER_LOCK_FACTOR = 1.38

    def __init__(self):
        self._exm_cala_timer__registry: Dict[str, ExaminationsCacheLayerTimerLockRecord] = {}
        self._exm_cala_timer__audit: List[str] = []

    def upsert_timer_lock_cala(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsCacheLayerTimerLockRecord:
        """Create or update TimerLock record with violation_idx in cache_layer."""
        exm_cala_timer__rec = ExaminationsCacheLayerTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_cala_stage=stage,
            violation_idx_cala=float(value),
        )
        self._exm_cala_timer__registry[rec_id] = exm_cala_timer__rec
        self._exm_cala_timer__audit.append(f"EXM:cala:TimerLock:{rec_id}={value:.2f}")
        return exm_cala_timer__rec

    def evaluate_timer_lock_cohort(self, exm_cala_timer__samples: List[float]) -> Dict[str, Any]:
        """Compute TimerLock cohort dispersion and z-score outlier count."""
        if not exm_cala_timer__samples:
            return {"entity": "TimerLock", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        exm_cala_timer__scaled = [round((v * self.EXM_TIMER_LOCK_FACTOR) + 4.2, 4) for v in exm_cala_timer__samples]
        exm_cala_timer__n = len(exm_cala_timer__scaled)
        exm_cala_timer__mean = sum(exm_cala_timer__scaled) / float(exm_cala_timer__n)
        exm_cala_timer__var = sum((x - exm_cala_timer__mean) ** 2 for x in exm_cala_timer__scaled) / float(exm_cala_timer__n)
        exm_cala_timer__std = math.sqrt(exm_cala_timer__var) or 1e-6
        exm_cala_timer__outliers = sum(1 for x in exm_cala_timer__scaled if abs(x - exm_cala_timer__mean) > 2.0 * exm_cala_timer__std)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "count": exm_cala_timer__n,
            "mean": round(exm_cala_timer__mean, 4),
            "std_dev": round(exm_cala_timer__std, 4),
            "outliers": exm_cala_timer__outliers,
        }

    def filter_timer_lock_above_cala(self, min_violation_idx: float = 11.5) -> List[ExaminationsCacheLayerTimerLockRecord]:
        """Return TimerLock records in cache_layer where violation_idx_cala >= threshold."""
        return [r for r in self._exm_cala_timer__registry.values() if r.violation_idx_cala >= min_violation_idx]

    def export_timer_lock_snapshot_cala(self) -> str:
        """Serialize TimerLock cache_layer registry state as JSON snapshot."""
        exm_cala_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_cala_stage,
                "violation_idx": r.violation_idx_cala,
                "score": r.compute_timer_lock_score_cala(),
            }
            for r in self._exm_cala_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "cache_layer", "entity": "TimerLock", "rows": exm_cala_timer__rows}, indent=2)

@dataclass
class ExaminationsCacheLayerIncidentSlipRecord:
    """Distributed Cache Adapter record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_cala_stage: str = "SCHEDULED"
    seat_distance_cala: float = 12.2
    exm_cala_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "cala", "incident_slip"])
    exm_cala_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_cala(self, weight: float = 1.55) -> float:
        """Evaluate cala weighted seat_distance score for IncidentSlip."""
        exm_cala_incide_raw = (self.seat_distance_cala * weight) + 0.2
        exm_cala_incide_clamped = max(12.0, min(108.0, exm_cala_incide_raw))
        return round(exm_cala_incide_clamped, 4)

    def validate_incident_slip_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip cache_layer invariants and seat_distance bounds [12.0, 108.0]."""
        exm_cala_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_cala_incide_issues.append("EXM-cala-05: missing incident_slip_id")
        if self.seat_distance_cala < 12.0 or self.seat_distance_cala > 108.0:
            exm_cala_incide_issues.append(f"EXM-cala-05: seat_distance={self.seat_distance_cala} outside [12.0, 108.0]")
        if self.examinations_cala_stage not in EXM_CACHE_LAYER_STATES:
            exm_cala_incide_issues.append(f"EXM-cala-05: invalid stage {self.examinations_cala_stage}")
        return len(exm_cala_incide_issues) == 0, exm_cala_incide_issues


class ExaminationsCacheLayerIncidentSlipProcessor:
    """Distributed Cache Adapter processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 108
    EXM_INCIDENT_SLIP_FACTOR = 1.55

    def __init__(self):
        self._exm_cala_incide_registry: Dict[str, ExaminationsCacheLayerIncidentSlipRecord] = {}
        self._exm_cala_incide_audit: List[str] = []

    def upsert_incident_slip_cala(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsCacheLayerIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in cache_layer."""
        exm_cala_incide_rec = ExaminationsCacheLayerIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_cala_stage=stage,
            seat_distance_cala=float(value),
        )
        self._exm_cala_incide_registry[rec_id] = exm_cala_incide_rec
        self._exm_cala_incide_audit.append(f"EXM:cala:IncidentSlip:{rec_id}={value:.2f}")
        return exm_cala_incide_rec

    def smooth_incident_slip_series(self, exm_cala_incide_series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over IncidentSlip seat_distance time series."""
        if not exm_cala_incide_series:
            return {"entity": "IncidentSlip", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        exm_cala_incide_ema = exm_cala_incide_series[0] * self.EXM_INCIDENT_SLIP_FACTOR
        exm_cala_incide_prev = exm_cala_incide_ema
        for exm_cala_incide_pt in exm_cala_incide_series[1:]:
            exm_cala_incide_prev = exm_cala_incide_ema
            exm_cala_incide_adj = (exm_cala_incide_pt * self.EXM_INCIDENT_SLIP_FACTOR) + 0.2
            exm_cala_incide_ema = (alpha * exm_cala_incide_adj) + ((1.0 - alpha) * exm_cala_incide_ema)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "ema": round(exm_cala_incide_ema, 4),
            "slope": round(exm_cala_incide_ema - exm_cala_incide_prev, 4),
        }

    def filter_incident_slip_above_cala(self, min_seat_distance: float = 26.0) -> List[ExaminationsCacheLayerIncidentSlipRecord]:
        """Return IncidentSlip records in cache_layer where seat_distance_cala >= threshold."""
        return [r for r in self._exm_cala_incide_registry.values() if r.seat_distance_cala >= min_seat_distance]

    def export_incident_slip_snapshot_cala(self) -> str:
        """Serialize IncidentSlip cache_layer registry state as JSON snapshot."""
        exm_cala_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_cala_stage,
                "seat_distance": r.seat_distance_cala,
                "score": r.compute_incident_slip_score_cala(),
            }
            for r in self._exm_cala_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "cache_layer", "entity": "IncidentSlip", "rows": exm_cala_incide_rows}, indent=2)

@dataclass
class ExaminationsCacheLayerPaperVariantRecord:
    """Distributed Cache Adapter record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_cala_stage: str = "SEATED"
    duration_min_cala: float = 23.9
    exm_cala_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "cala", "paper_variant"])
    exm_cala_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_cala(self, weight: float = 1.72) -> float:
        """Evaluate cala weighted duration_min score for PaperVariant."""
        exm_cala_paper__raw = (self.duration_min_cala * weight) + 0.9
        exm_cala_paper__clamped = max(23.0, min(137.0, exm_cala_paper__raw))
        return round(exm_cala_paper__clamped, 4)

    def validate_paper_variant_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant cache_layer invariants and duration_min bounds [23.0, 137.0]."""
        exm_cala_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_cala_paper__issues.append("EXM-cala-06: missing paper_variant_id")
        if self.duration_min_cala < 23.0 or self.duration_min_cala > 137.0:
            exm_cala_paper__issues.append(f"EXM-cala-06: duration_min={self.duration_min_cala} outside [23.0, 137.0]")
        if self.examinations_cala_stage not in EXM_CACHE_LAYER_STATES:
            exm_cala_paper__issues.append(f"EXM-cala-06: invalid stage {self.examinations_cala_stage}")
        return len(exm_cala_paper__issues) == 0, exm_cala_paper__issues


class ExaminationsCacheLayerPaperVariantProcessor:
    """Distributed Cache Adapter processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 137
    EXM_PAPER_VARIANT_FACTOR = 1.72

    def __init__(self):
        self._exm_cala_paper__registry: Dict[str, ExaminationsCacheLayerPaperVariantRecord] = {}
        self._exm_cala_paper__audit: List[str] = []

    def upsert_paper_variant_cala(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsCacheLayerPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in cache_layer."""
        exm_cala_paper__rec = ExaminationsCacheLayerPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_cala_stage=stage,
            duration_min_cala=float(value),
        )
        self._exm_cala_paper__registry[rec_id] = exm_cala_paper__rec
        self._exm_cala_paper__audit.append(f"EXM:cala:PaperVariant:{rec_id}={value:.2f}")
        return exm_cala_paper__rec

    def quantiles_paper_variant_band(self, exm_cala_paper__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PaperVariant duration_min."""
        if not exm_cala_paper__values:
            return {"entity": "PaperVariant", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_cala_paper__sorted = sorted(round(v * self.EXM_PAPER_VARIANT_FACTOR + 0.9, 4) for v in exm_cala_paper__values)
        exm_cala_paper__k = len(exm_cala_paper__sorted) - 1
        exm_cala_paper__p25 = exm_cala_paper__sorted[int(0.25 * exm_cala_paper__k)]
        exm_cala_paper__p50 = exm_cala_paper__sorted[int(0.50 * exm_cala_paper__k)]
        exm_cala_paper__p90 = exm_cala_paper__sorted[int(0.90 * exm_cala_paper__k)]
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "p25": exm_cala_paper__p25,
            "p50": exm_cala_paper__p50,
            "p90": exm_cala_paper__p90,
        }

    def filter_paper_variant_above_cala(self, min_duration_min: float = 40.5) -> List[ExaminationsCacheLayerPaperVariantRecord]:
        """Return PaperVariant records in cache_layer where duration_min_cala >= threshold."""
        return [r for r in self._exm_cala_paper__registry.values() if r.duration_min_cala >= min_duration_min]

    def export_paper_variant_snapshot_cala(self) -> str:
        """Serialize PaperVariant cache_layer registry state as JSON snapshot."""
        exm_cala_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_cala_stage,
                "duration_min": r.duration_min_cala,
                "score": r.compute_paper_variant_score_cala(),
            }
            for r in self._exm_cala_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "cache_layer", "entity": "PaperVariant", "rows": exm_cala_paper__rows}, indent=2)
