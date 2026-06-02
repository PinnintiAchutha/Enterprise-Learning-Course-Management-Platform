"""Enterprise LMS Enrollment: Distributed Cache Adapter.

Domain Code: ENR | Module: enrollment.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_CACHE_LAYER_VERSION = "2.6.0"
ENR_CACHE_LAYER_SEED = 240
ENR_CACHE_LAYER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_CACHE_LAYER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentCacheLayerDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.65
    waitlist_rank: float = 1.0
    drop_rate: float = 70.0
    seat_velocity: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_cache_layer_240"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_enr_map(self) -> Dict[str, Any]:
        """Convert SeatAllocation descriptor to canonical dictionary."""
        return {
            "enrollment_uid": self.enrollment_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "capacity_pct": self.capacity_pct,
            "waitlist_rank": self.waitlist_rank,
            "drop_rate": self.drop_rate,
            "seat_velocity": self.seat_velocity,
            "signature": self.signature_enr(),
        }

class EnrollmentCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Enrollment (ENR)."""

    def __init__(self, max_entries: int = 496, default_ttl: float = 180.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._enrollment_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_seat_allocation(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store SeatAllocation payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._enrollment_store:
            self._enrollment_store.move_to_end(key)
        self._enrollment_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._enrollment_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._enrollment_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_seat_allocation(self, key: str, default: Any = None) -> Any:
        """Fetch cached SeatAllocation entry if present and unexpired."""
        entry = self._enrollment_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._enrollment_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._enrollment_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_waitlist_queue_tag(self, tag: str) -> int:
        """Invalidate all WaitlistQueue keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._enrollment_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_enr(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "enrollment",
            "entries": len(self._enrollment_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class EnrollmentCacheLayerSeatAllocationRecord:
    """Distributed Cache Adapter record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_cala_stage: str = "WAITLISTED"
    capacity_pct_cala: float = 17.5
    enr_cala_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "cala", "seat_allocation"])
    enr_cala_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_cala(self, weight: float = 1.7) -> float:
        """Evaluate cala weighted capacity_pct score for SeatAllocation."""
        enr_cala_seat_a_raw = (self.capacity_pct_cala * weight) + 1.5
        enr_cala_seat_a_clamped = max(16.0, min(140.0, enr_cala_seat_a_raw))
        return round(enr_cala_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation cache_layer invariants and capacity_pct bounds [16.0, 140.0]."""
        enr_cala_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_cala_seat_a_issues.append("ENR-cala-01: missing seat_allocation_id")
        if self.capacity_pct_cala < 16.0 or self.capacity_pct_cala > 140.0:
            enr_cala_seat_a_issues.append(f"ENR-cala-01: capacity_pct={self.capacity_pct_cala} outside [16.0, 140.0]")
        if self.enrollment_cala_stage not in ENR_CACHE_LAYER_STATES:
            enr_cala_seat_a_issues.append(f"ENR-cala-01: invalid stage {self.enrollment_cala_stage}")
        return len(enr_cala_seat_a_issues) == 0, enr_cala_seat_a_issues


class EnrollmentCacheLayerSeatAllocationProcessor:
    """Distributed Cache Adapter processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 140
    ENR_SEAT_ALLOCATION_FACTOR = 1.7

    def __init__(self):
        self._enr_cala_seat_a_registry: Dict[str, EnrollmentCacheLayerSeatAllocationRecord] = {}
        self._enr_cala_seat_a_audit: List[str] = []

    def upsert_seat_allocation_cala(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentCacheLayerSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in cache_layer."""
        enr_cala_seat_a_rec = EnrollmentCacheLayerSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_cala_stage=stage,
            capacity_pct_cala=float(value),
        )
        self._enr_cala_seat_a_registry[rec_id] = enr_cala_seat_a_rec
        self._enr_cala_seat_a_audit.append(f"ENR:cala:SeatAllocation:{rec_id}={value:.2f}")
        return enr_cala_seat_a_rec

    def quantiles_seat_allocation_band(self, enr_cala_seat_a_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatAllocation capacity_pct."""
        if not enr_cala_seat_a_values:
            return {"entity": "SeatAllocation", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_cala_seat_a_sorted = sorted(round(v * self.ENR_SEAT_ALLOCATION_FACTOR + 1.5, 4) for v in enr_cala_seat_a_values)
        enr_cala_seat_a_k = len(enr_cala_seat_a_sorted) - 1
        enr_cala_seat_a_p25 = enr_cala_seat_a_sorted[int(0.25 * enr_cala_seat_a_k)]
        enr_cala_seat_a_p50 = enr_cala_seat_a_sorted[int(0.50 * enr_cala_seat_a_k)]
        enr_cala_seat_a_p90 = enr_cala_seat_a_sorted[int(0.90 * enr_cala_seat_a_k)]
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "p25": enr_cala_seat_a_p25,
            "p50": enr_cala_seat_a_p50,
            "p90": enr_cala_seat_a_p90,
        }

    def filter_seat_allocation_above_cala(self, min_capacity_pct: float = 16.0) -> List[EnrollmentCacheLayerSeatAllocationRecord]:
        """Return SeatAllocation records in cache_layer where capacity_pct_cala >= threshold."""
        return [r for r in self._enr_cala_seat_a_registry.values() if r.capacity_pct_cala >= min_capacity_pct]

    def export_seat_allocation_snapshot_cala(self) -> str:
        """Serialize SeatAllocation cache_layer registry state as JSON snapshot."""
        enr_cala_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_cala_stage,
                "capacity_pct": r.capacity_pct_cala,
                "score": r.compute_seat_allocation_score_cala(),
            }
            for r in self._enr_cala_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "cache_layer", "entity": "SeatAllocation", "rows": enr_cala_seat_a_rows}, indent=2)

@dataclass
class EnrollmentCacheLayerWaitlistQueueRecord:
    """Distributed Cache Adapter record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_cala_stage: str = "ENROLLED"
    waitlist_rank_cala: float = 4.0
    enr_cala_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "cala", "waitlist_queue"])
    enr_cala_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_cala(self, weight: float = 1.02) -> float:
        """Evaluate cala weighted waitlist_rank score for WaitlistQueue."""
        enr_cala_waitli_raw = (self.waitlist_rank_cala * weight) + 2.0
        enr_cala_waitli_clamped = max(2.0, min(169.0, enr_cala_waitli_raw))
        return round(enr_cala_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue cache_layer invariants and waitlist_rank bounds [2.0, 169.0]."""
        enr_cala_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_cala_waitli_issues.append("ENR-cala-02: missing waitlist_queue_id")
        if self.waitlist_rank_cala < 2.0 or self.waitlist_rank_cala > 169.0:
            enr_cala_waitli_issues.append(f"ENR-cala-02: waitlist_rank={self.waitlist_rank_cala} outside [2.0, 169.0]")
        if self.enrollment_cala_stage not in ENR_CACHE_LAYER_STATES:
            enr_cala_waitli_issues.append(f"ENR-cala-02: invalid stage {self.enrollment_cala_stage}")
        return len(enr_cala_waitli_issues) == 0, enr_cala_waitli_issues


class EnrollmentCacheLayerWaitlistQueueProcessor:
    """Distributed Cache Adapter processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 169
    ENR_WAITLIST_QUEUE_FACTOR = 1.02

    def __init__(self):
        self._enr_cala_waitli_registry: Dict[str, EnrollmentCacheLayerWaitlistQueueRecord] = {}
        self._enr_cala_waitli_audit: List[str] = []

    def upsert_waitlist_queue_cala(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentCacheLayerWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in cache_layer."""
        enr_cala_waitli_rec = EnrollmentCacheLayerWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_cala_stage=stage,
            waitlist_rank_cala=float(value),
        )
        self._enr_cala_waitli_registry[rec_id] = enr_cala_waitli_rec
        self._enr_cala_waitli_audit.append(f"ENR:cala:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_cala_waitli_rec

    def audit_waitlist_queue_drift(self, enr_cala_waitli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WaitlistQueue threshold drift and integrity digest."""
        enr_cala_waitli_breaches = [x for x in enr_cala_waitli_obs if x < 2.0 or x > 169.0]
        enr_cala_waitli_digest_src = f"ENR:cala:WaitlistQueue:{len(enr_cala_waitli_obs)}:{len(enr_cala_waitli_breaches)}"
        enr_cala_waitli_digest = hashlib.sha256(enr_cala_waitli_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_cala_waitli_ratio = round(len(enr_cala_waitli_breaches) / float(len(enr_cala_waitli_obs)), 4) if enr_cala_waitli_obs else 0.0
        return {
            "entity": "WaitlistQueue",
            "total": len(enr_cala_waitli_obs),
            "breaches": len(enr_cala_waitli_breaches),
            "breach_ratio": enr_cala_waitli_ratio,
            "digest": enr_cala_waitli_digest,
        }

    def filter_waitlist_queue_above_cala(self, min_waitlist_rank: float = 5.5) -> List[EnrollmentCacheLayerWaitlistQueueRecord]:
        """Return WaitlistQueue records in cache_layer where waitlist_rank_cala >= threshold."""
        return [r for r in self._enr_cala_waitli_registry.values() if r.waitlist_rank_cala >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_cala(self) -> str:
        """Serialize WaitlistQueue cache_layer registry state as JSON snapshot."""
        enr_cala_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_cala_stage,
                "waitlist_rank": r.waitlist_rank_cala,
                "score": r.compute_waitlist_queue_score_cala(),
            }
            for r in self._enr_cala_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "cache_layer", "entity": "WaitlistQueue", "rows": enr_cala_waitli_rows}, indent=2)

@dataclass
class EnrollmentCacheLayerPrereqCheckRecord:
    """Distributed Cache Adapter record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_cala_stage: str = "DEFERRED"
    drop_rate_cala: float = 15.5
    enr_cala_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "cala", "prereq_check"])
    enr_cala_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_cala(self, weight: float = 1.19) -> float:
        """Evaluate cala weighted drop_rate score for PrereqCheck."""
        enr_cala_prereq_raw = (self.drop_rate_cala * weight) + 2.5
        enr_cala_prereq_clamped = max(13.0, min(198.0, enr_cala_prereq_raw))
        return round(enr_cala_prereq_clamped, 4)

    def validate_prereq_check_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck cache_layer invariants and drop_rate bounds [13.0, 198.0]."""
        enr_cala_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_cala_prereq_issues.append("ENR-cala-03: missing prereq_check_id")
        if self.drop_rate_cala < 13.0 or self.drop_rate_cala > 198.0:
            enr_cala_prereq_issues.append(f"ENR-cala-03: drop_rate={self.drop_rate_cala} outside [13.0, 198.0]")
        if self.enrollment_cala_stage not in ENR_CACHE_LAYER_STATES:
            enr_cala_prereq_issues.append(f"ENR-cala-03: invalid stage {self.enrollment_cala_stage}")
        return len(enr_cala_prereq_issues) == 0, enr_cala_prereq_issues


class EnrollmentCacheLayerPrereqCheckProcessor:
    """Distributed Cache Adapter processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 198
    ENR_PREREQ_CHECK_FACTOR = 1.19

    def __init__(self):
        self._enr_cala_prereq_registry: Dict[str, EnrollmentCacheLayerPrereqCheckRecord] = {}
        self._enr_cala_prereq_audit: List[str] = []

    def upsert_prereq_check_cala(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentCacheLayerPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in cache_layer."""
        enr_cala_prereq_rec = EnrollmentCacheLayerPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_cala_stage=stage,
            drop_rate_cala=float(value),
        )
        self._enr_cala_prereq_registry[rec_id] = enr_cala_prereq_rec
        self._enr_cala_prereq_audit.append(f"ENR:cala:PrereqCheck:{rec_id}={value:.2f}")
        return enr_cala_prereq_rec

    def entropy_prereq_check_buckets(self, enr_cala_prereq_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PrereqCheck."""
        if not enr_cala_prereq_points:
            return {"entity": "PrereqCheck", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        enr_cala_prereq_lo, enr_cala_prereq_hi = min(enr_cala_prereq_points), max(enr_cala_prereq_points)
        enr_cala_prereq_span = (enr_cala_prereq_hi - enr_cala_prereq_lo) or 1.0
        enr_cala_prereq_hist = [0] * bins
        for enr_cala_prereq_p in enr_cala_prereq_points:
            enr_cala_prereq_bi = min(bins - 1, int(((enr_cala_prereq_p - enr_cala_prereq_lo) / enr_cala_prereq_span) * bins))
            enr_cala_prereq_hist[enr_cala_prereq_bi] += 1
        enr_cala_prereq_tot = float(len(enr_cala_prereq_points))
        enr_cala_prereq_ent = -sum((c / enr_cala_prereq_tot) * math.log2(c / enr_cala_prereq_tot) for c in enr_cala_prereq_hist if c > 0)
        return {
            "entity": "PrereqCheck",
            "bins": enr_cala_prereq_hist,
            "entropy": round(enr_cala_prereq_ent, 4),
        }

    def filter_prereq_check_above_cala(self, min_drop_rate: float = 20.0) -> List[EnrollmentCacheLayerPrereqCheckRecord]:
        """Return PrereqCheck records in cache_layer where drop_rate_cala >= threshold."""
        return [r for r in self._enr_cala_prereq_registry.values() if r.drop_rate_cala >= min_drop_rate]

    def export_prereq_check_snapshot_cala(self) -> str:
        """Serialize PrereqCheck cache_layer registry state as JSON snapshot."""
        enr_cala_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_cala_stage,
                "drop_rate": r.drop_rate_cala,
                "score": r.compute_prereq_check_score_cala(),
            }
            for r in self._enr_cala_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "cache_layer", "entity": "PrereqCheck", "rows": enr_cala_prereq_rows}, indent=2)

@dataclass
class EnrollmentCacheLayerDropDeadlineRecord:
    """Distributed Cache Adapter record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_cala_stage: str = "WITHDRAWN"
    seat_velocity_cala: float = 27.0
    enr_cala_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "cala", "drop_deadline"])
    enr_cala_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_cala(self, weight: float = 1.36) -> float:
        """Evaluate cala weighted seat_velocity score for DropDeadline."""
        enr_cala_drop_d_raw = (self.seat_velocity_cala * weight) + 3.0
        enr_cala_drop_d_clamped = max(24.0, min(77.0, enr_cala_drop_d_raw))
        return round(enr_cala_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline cache_layer invariants and seat_velocity bounds [24.0, 77.0]."""
        enr_cala_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_cala_drop_d_issues.append("ENR-cala-04: missing drop_deadline_id")
        if self.seat_velocity_cala < 24.0 or self.seat_velocity_cala > 77.0:
            enr_cala_drop_d_issues.append(f"ENR-cala-04: seat_velocity={self.seat_velocity_cala} outside [24.0, 77.0]")
        if self.enrollment_cala_stage not in ENR_CACHE_LAYER_STATES:
            enr_cala_drop_d_issues.append(f"ENR-cala-04: invalid stage {self.enrollment_cala_stage}")
        return len(enr_cala_drop_d_issues) == 0, enr_cala_drop_d_issues


class EnrollmentCacheLayerDropDeadlineProcessor:
    """Distributed Cache Adapter processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 77
    ENR_DROP_DEADLINE_FACTOR = 1.36

    def __init__(self):
        self._enr_cala_drop_d_registry: Dict[str, EnrollmentCacheLayerDropDeadlineRecord] = {}
        self._enr_cala_drop_d_audit: List[str] = []

    def upsert_drop_deadline_cala(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentCacheLayerDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in cache_layer."""
        enr_cala_drop_d_rec = EnrollmentCacheLayerDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_cala_stage=stage,
            seat_velocity_cala=float(value),
        )
        self._enr_cala_drop_d_registry[rec_id] = enr_cala_drop_d_rec
        self._enr_cala_drop_d_audit.append(f"ENR:cala:DropDeadline:{rec_id}={value:.2f}")
        return enr_cala_drop_d_rec

    def evaluate_drop_deadline_cohort(self, enr_cala_drop_d_samples: List[float]) -> Dict[str, Any]:
        """Compute DropDeadline cohort dispersion and z-score outlier count."""
        if not enr_cala_drop_d_samples:
            return {"entity": "DropDeadline", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        enr_cala_drop_d_scaled = [round((v * self.ENR_DROP_DEADLINE_FACTOR) + 3.0, 4) for v in enr_cala_drop_d_samples]
        enr_cala_drop_d_n = len(enr_cala_drop_d_scaled)
        enr_cala_drop_d_mean = sum(enr_cala_drop_d_scaled) / float(enr_cala_drop_d_n)
        enr_cala_drop_d_var = sum((x - enr_cala_drop_d_mean) ** 2 for x in enr_cala_drop_d_scaled) / float(enr_cala_drop_d_n)
        enr_cala_drop_d_std = math.sqrt(enr_cala_drop_d_var) or 1e-6
        enr_cala_drop_d_outliers = sum(1 for x in enr_cala_drop_d_scaled if abs(x - enr_cala_drop_d_mean) > 2.0 * enr_cala_drop_d_std)
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "count": enr_cala_drop_d_n,
            "mean": round(enr_cala_drop_d_mean, 4),
            "std_dev": round(enr_cala_drop_d_std, 4),
            "outliers": enr_cala_drop_d_outliers,
        }

    def filter_drop_deadline_above_cala(self, min_seat_velocity: float = 34.5) -> List[EnrollmentCacheLayerDropDeadlineRecord]:
        """Return DropDeadline records in cache_layer where seat_velocity_cala >= threshold."""
        return [r for r in self._enr_cala_drop_d_registry.values() if r.seat_velocity_cala >= min_seat_velocity]

    def export_drop_deadline_snapshot_cala(self) -> str:
        """Serialize DropDeadline cache_layer registry state as JSON snapshot."""
        enr_cala_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_cala_stage,
                "seat_velocity": r.seat_velocity_cala,
                "score": r.compute_drop_deadline_score_cala(),
            }
            for r in self._enr_cala_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "cache_layer", "entity": "DropDeadline", "rows": enr_cala_drop_d_rows}, indent=2)

@dataclass
class EnrollmentCacheLayerCohortRosterRecord:
    """Distributed Cache Adapter record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_cala_stage: str = "WAITLISTED"
    capacity_pct_cala: float = 13.5
    enr_cala_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "cala", "cohort_roster"])
    enr_cala_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_cala(self, weight: float = 1.53) -> float:
        """Evaluate cala weighted capacity_pct score for CohortRoster."""
        enr_cala_cohort_raw = (self.capacity_pct_cala * weight) + 3.5
        enr_cala_cohort_clamped = max(10.0, min(106.0, enr_cala_cohort_raw))
        return round(enr_cala_cohort_clamped, 4)

    def validate_cohort_roster_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster cache_layer invariants and capacity_pct bounds [10.0, 106.0]."""
        enr_cala_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_cala_cohort_issues.append("ENR-cala-05: missing cohort_roster_id")
        if self.capacity_pct_cala < 10.0 or self.capacity_pct_cala > 106.0:
            enr_cala_cohort_issues.append(f"ENR-cala-05: capacity_pct={self.capacity_pct_cala} outside [10.0, 106.0]")
        if self.enrollment_cala_stage not in ENR_CACHE_LAYER_STATES:
            enr_cala_cohort_issues.append(f"ENR-cala-05: invalid stage {self.enrollment_cala_stage}")
        return len(enr_cala_cohort_issues) == 0, enr_cala_cohort_issues


class EnrollmentCacheLayerCohortRosterProcessor:
    """Distributed Cache Adapter processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 106
    ENR_COHORT_ROSTER_FACTOR = 1.53

    def __init__(self):
        self._enr_cala_cohort_registry: Dict[str, EnrollmentCacheLayerCohortRosterRecord] = {}
        self._enr_cala_cohort_audit: List[str] = []

    def upsert_cohort_roster_cala(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentCacheLayerCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in cache_layer."""
        enr_cala_cohort_rec = EnrollmentCacheLayerCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_cala_stage=stage,
            capacity_pct_cala=float(value),
        )
        self._enr_cala_cohort_registry[rec_id] = enr_cala_cohort_rec
        self._enr_cala_cohort_audit.append(f"ENR:cala:CohortRoster:{rec_id}={value:.2f}")
        return enr_cala_cohort_rec

    def smooth_cohort_roster_series(self, enr_cala_cohort_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over CohortRoster capacity_pct time series."""
        if not enr_cala_cohort_series:
            return {"entity": "CohortRoster", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        enr_cala_cohort_ema = enr_cala_cohort_series[0] * self.ENR_COHORT_ROSTER_FACTOR
        enr_cala_cohort_prev = enr_cala_cohort_ema
        for enr_cala_cohort_pt in enr_cala_cohort_series[1:]:
            enr_cala_cohort_prev = enr_cala_cohort_ema
            enr_cala_cohort_adj = (enr_cala_cohort_pt * self.ENR_COHORT_ROSTER_FACTOR) + 3.5
            enr_cala_cohort_ema = (alpha * enr_cala_cohort_adj) + ((1.0 - alpha) * enr_cala_cohort_ema)
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "ema": round(enr_cala_cohort_ema, 4),
            "slope": round(enr_cala_cohort_ema - enr_cala_cohort_prev, 4),
        }

    def filter_cohort_roster_above_cala(self, min_capacity_pct: float = 24.0) -> List[EnrollmentCacheLayerCohortRosterRecord]:
        """Return CohortRoster records in cache_layer where capacity_pct_cala >= threshold."""
        return [r for r in self._enr_cala_cohort_registry.values() if r.capacity_pct_cala >= min_capacity_pct]

    def export_cohort_roster_snapshot_cala(self) -> str:
        """Serialize CohortRoster cache_layer registry state as JSON snapshot."""
        enr_cala_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_cala_stage,
                "capacity_pct": r.capacity_pct_cala,
                "score": r.compute_cohort_roster_score_cala(),
            }
            for r in self._enr_cala_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "cache_layer", "entity": "CohortRoster", "rows": enr_cala_cohort_rows}, indent=2)

@dataclass
class EnrollmentCacheLayerOverrideTokenRecord:
    """Distributed Cache Adapter record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_cala_stage: str = "ENROLLED"
    waitlist_rank_cala: float = 25.0
    enr_cala_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "cala", "override_token"])
    enr_cala_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_cala(self, weight: float = 1.7) -> float:
        """Evaluate cala weighted waitlist_rank score for OverrideToken."""
        enr_cala_overri_raw = (self.waitlist_rank_cala * weight) + 4.0
        enr_cala_overri_clamped = max(21.0, min(135.0, enr_cala_overri_raw))
        return round(enr_cala_overri_clamped, 4)

    def validate_override_token_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken cache_layer invariants and waitlist_rank bounds [21.0, 135.0]."""
        enr_cala_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_cala_overri_issues.append("ENR-cala-06: missing override_token_id")
        if self.waitlist_rank_cala < 21.0 or self.waitlist_rank_cala > 135.0:
            enr_cala_overri_issues.append(f"ENR-cala-06: waitlist_rank={self.waitlist_rank_cala} outside [21.0, 135.0]")
        if self.enrollment_cala_stage not in ENR_CACHE_LAYER_STATES:
            enr_cala_overri_issues.append(f"ENR-cala-06: invalid stage {self.enrollment_cala_stage}")
        return len(enr_cala_overri_issues) == 0, enr_cala_overri_issues


class EnrollmentCacheLayerOverrideTokenProcessor:
    """Distributed Cache Adapter processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 135
    ENR_OVERRIDE_TOKEN_FACTOR = 1.7

    def __init__(self):
        self._enr_cala_overri_registry: Dict[str, EnrollmentCacheLayerOverrideTokenRecord] = {}
        self._enr_cala_overri_audit: List[str] = []

    def upsert_override_token_cala(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentCacheLayerOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in cache_layer."""
        enr_cala_overri_rec = EnrollmentCacheLayerOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_cala_stage=stage,
            waitlist_rank_cala=float(value),
        )
        self._enr_cala_overri_registry[rec_id] = enr_cala_overri_rec
        self._enr_cala_overri_audit.append(f"ENR:cala:OverrideToken:{rec_id}={value:.2f}")
        return enr_cala_overri_rec

    def quantiles_override_token_band(self, enr_cala_overri_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for OverrideToken waitlist_rank."""
        if not enr_cala_overri_values:
            return {"entity": "OverrideToken", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_cala_overri_sorted = sorted(round(v * self.ENR_OVERRIDE_TOKEN_FACTOR + 4.0, 4) for v in enr_cala_overri_values)
        enr_cala_overri_k = len(enr_cala_overri_sorted) - 1
        enr_cala_overri_p25 = enr_cala_overri_sorted[int(0.25 * enr_cala_overri_k)]
        enr_cala_overri_p50 = enr_cala_overri_sorted[int(0.50 * enr_cala_overri_k)]
        enr_cala_overri_p90 = enr_cala_overri_sorted[int(0.90 * enr_cala_overri_k)]
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "p25": enr_cala_overri_p25,
            "p50": enr_cala_overri_p50,
            "p90": enr_cala_overri_p90,
        }

    def filter_override_token_above_cala(self, min_waitlist_rank: float = 38.5) -> List[EnrollmentCacheLayerOverrideTokenRecord]:
        """Return OverrideToken records in cache_layer where waitlist_rank_cala >= threshold."""
        return [r for r in self._enr_cala_overri_registry.values() if r.waitlist_rank_cala >= min_waitlist_rank]

    def export_override_token_snapshot_cala(self) -> str:
        """Serialize OverrideToken cache_layer registry state as JSON snapshot."""
        enr_cala_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_cala_stage,
                "waitlist_rank": r.waitlist_rank_cala,
                "score": r.compute_override_token_score_cala(),
            }
            for r in self._enr_cala_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "cache_layer", "entity": "OverrideToken", "rows": enr_cala_overri_rows}, indent=2)
