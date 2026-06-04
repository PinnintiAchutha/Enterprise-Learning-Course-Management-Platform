"""Enterprise LMS Enrollment: Full-Text Search Indexer.

Domain Code: ENR | Module: enrollment.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_SEARCH_INDEXER_VERSION = "2.6.6"
ENR_SEARCH_INDEXER_SEED = 296
ENR_SEARCH_INDEXER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_SEARCH_INDEXER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentSearchIndexerDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.71
    waitlist_rank: float = 2.3
    drop_rate: float = 36.0
    seat_velocity: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_search_indexer_296"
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

class EnrollmentSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Enrollment (ENR)."""

    def __init__(self):
        self._enrollment_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_enr(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_seat_allocation(self, doc_id: str, text: str) -> int:
        """Index SeatAllocation document text into inverted postings."""
        tokens = self._tokenize_enr(text)
        self._enrollment_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_waitlist_queue(self, query: str, limit: int = 21) -> List[Tuple[str, float]]:
        """Rank matching WaitlistQueue documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_enr(query)
        n_docs = len(self._enrollment_docs)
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
class EnrollmentSearchIndexerSeatAllocationRecord:
    """Full-Text Search Indexer record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_sein_stage: str = "WAITLISTED"
    capacity_pct_sein: float = 26.2
    enr_sein_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "seat_allocation"])
    enr_sein_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted capacity_pct score for SeatAllocation."""
        enr_sein_seat_a_raw = (self.capacity_pct_sein * weight) + 4.2
        enr_sein_seat_a_clamped = max(22.0, min(196.0, enr_sein_seat_a_raw))
        return round(enr_sein_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation search_indexer invariants and capacity_pct bounds [22.0, 196.0]."""
        enr_sein_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_sein_seat_a_issues.append("ENR-sein-01: missing seat_allocation_id")
        if self.capacity_pct_sein < 22.0 or self.capacity_pct_sein > 196.0:
            enr_sein_seat_a_issues.append(f"ENR-sein-01: capacity_pct={self.capacity_pct_sein} outside [22.0, 196.0]")
        if self.enrollment_sein_stage not in ENR_SEARCH_INDEXER_STATES:
            enr_sein_seat_a_issues.append(f"ENR-sein-01: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_seat_a_issues) == 0, enr_sein_seat_a_issues


class EnrollmentSearchIndexerSeatAllocationProcessor:
    """Full-Text Search Indexer processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 196
    ENR_SEAT_ALLOCATION_FACTOR = 1.41

    def __init__(self):
        self._enr_sein_seat_a_registry: Dict[str, EnrollmentSearchIndexerSeatAllocationRecord] = {}
        self._enr_sein_seat_a_audit: List[str] = []

    def upsert_seat_allocation_sein(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentSearchIndexerSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in search_indexer."""
        enr_sein_seat_a_rec = EnrollmentSearchIndexerSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_sein_stage=stage,
            capacity_pct_sein=float(value),
        )
        self._enr_sein_seat_a_registry[rec_id] = enr_sein_seat_a_rec
        self._enr_sein_seat_a_audit.append(f"ENR:sein:SeatAllocation:{rec_id}={value:.2f}")
        return enr_sein_seat_a_rec

    def evaluate_seat_allocation_cohort(self, enr_sein_seat_a_samples: List[float]) -> Dict[str, Any]:
        """Compute SeatAllocation cohort dispersion and z-score outlier count."""
        if not enr_sein_seat_a_samples:
            return {"entity": "SeatAllocation", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        enr_sein_seat_a_scaled = [round((v * self.ENR_SEAT_ALLOCATION_FACTOR) + 4.2, 4) for v in enr_sein_seat_a_samples]
        enr_sein_seat_a_n = len(enr_sein_seat_a_scaled)
        enr_sein_seat_a_mean = sum(enr_sein_seat_a_scaled) / float(enr_sein_seat_a_n)
        enr_sein_seat_a_var = sum((x - enr_sein_seat_a_mean) ** 2 for x in enr_sein_seat_a_scaled) / float(enr_sein_seat_a_n)
        enr_sein_seat_a_std = math.sqrt(enr_sein_seat_a_var) or 1e-6
        enr_sein_seat_a_outliers = sum(1 for x in enr_sein_seat_a_scaled if abs(x - enr_sein_seat_a_mean) > 2.0 * enr_sein_seat_a_std)
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "count": enr_sein_seat_a_n,
            "mean": round(enr_sein_seat_a_mean, 4),
            "std_dev": round(enr_sein_seat_a_std, 4),
            "outliers": enr_sein_seat_a_outliers,
        }

    def filter_seat_allocation_above_sein(self, min_capacity_pct: float = 22.0) -> List[EnrollmentSearchIndexerSeatAllocationRecord]:
        """Return SeatAllocation records in search_indexer where capacity_pct_sein >= threshold."""
        return [r for r in self._enr_sein_seat_a_registry.values() if r.capacity_pct_sein >= min_capacity_pct]

    def export_seat_allocation_snapshot_sein(self) -> str:
        """Serialize SeatAllocation search_indexer registry state as JSON snapshot."""
        enr_sein_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_sein_stage,
                "capacity_pct": r.capacity_pct_sein,
                "score": r.compute_seat_allocation_score_sein(),
            }
            for r in self._enr_sein_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "search_indexer", "entity": "SeatAllocation", "rows": enr_sein_seat_a_rows}, indent=2)

@dataclass
class EnrollmentSearchIndexerWaitlistQueueRecord:
    """Full-Text Search Indexer record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_sein_stage: str = "ENROLLED"
    waitlist_rank_sein: float = 8.9
    enr_sein_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "waitlist_queue"])
    enr_sein_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_sein(self, weight: float = 1.58) -> float:
        """Evaluate sein weighted waitlist_rank score for WaitlistQueue."""
        enr_sein_waitli_raw = (self.waitlist_rank_sein * weight) + 0.9
        enr_sein_waitli_clamped = max(8.0, min(75.0, enr_sein_waitli_raw))
        return round(enr_sein_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue search_indexer invariants and waitlist_rank bounds [8.0, 75.0]."""
        enr_sein_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_sein_waitli_issues.append("ENR-sein-02: missing waitlist_queue_id")
        if self.waitlist_rank_sein < 8.0 or self.waitlist_rank_sein > 75.0:
            enr_sein_waitli_issues.append(f"ENR-sein-02: waitlist_rank={self.waitlist_rank_sein} outside [8.0, 75.0]")
        if self.enrollment_sein_stage not in ENR_SEARCH_INDEXER_STATES:
            enr_sein_waitli_issues.append(f"ENR-sein-02: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_waitli_issues) == 0, enr_sein_waitli_issues


class EnrollmentSearchIndexerWaitlistQueueProcessor:
    """Full-Text Search Indexer processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 75
    ENR_WAITLIST_QUEUE_FACTOR = 1.58

    def __init__(self):
        self._enr_sein_waitli_registry: Dict[str, EnrollmentSearchIndexerWaitlistQueueRecord] = {}
        self._enr_sein_waitli_audit: List[str] = []

    def upsert_waitlist_queue_sein(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentSearchIndexerWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in search_indexer."""
        enr_sein_waitli_rec = EnrollmentSearchIndexerWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_sein_stage=stage,
            waitlist_rank_sein=float(value),
        )
        self._enr_sein_waitli_registry[rec_id] = enr_sein_waitli_rec
        self._enr_sein_waitli_audit.append(f"ENR:sein:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_sein_waitli_rec

    def smooth_waitlist_queue_series(self, enr_sein_waitli_series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over WaitlistQueue waitlist_rank time series."""
        if not enr_sein_waitli_series:
            return {"entity": "WaitlistQueue", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        enr_sein_waitli_ema = enr_sein_waitli_series[0] * self.ENR_WAITLIST_QUEUE_FACTOR
        enr_sein_waitli_prev = enr_sein_waitli_ema
        for enr_sein_waitli_pt in enr_sein_waitli_series[1:]:
            enr_sein_waitli_prev = enr_sein_waitli_ema
            enr_sein_waitli_adj = (enr_sein_waitli_pt * self.ENR_WAITLIST_QUEUE_FACTOR) + 0.9
            enr_sein_waitli_ema = (alpha * enr_sein_waitli_adj) + ((1.0 - alpha) * enr_sein_waitli_ema)
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "ema": round(enr_sein_waitli_ema, 4),
            "slope": round(enr_sein_waitli_ema - enr_sein_waitli_prev, 4),
        }

    def filter_waitlist_queue_above_sein(self, min_waitlist_rank: float = 11.5) -> List[EnrollmentSearchIndexerWaitlistQueueRecord]:
        """Return WaitlistQueue records in search_indexer where waitlist_rank_sein >= threshold."""
        return [r for r in self._enr_sein_waitli_registry.values() if r.waitlist_rank_sein >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_sein(self) -> str:
        """Serialize WaitlistQueue search_indexer registry state as JSON snapshot."""
        enr_sein_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_sein_stage,
                "waitlist_rank": r.waitlist_rank_sein,
                "score": r.compute_waitlist_queue_score_sein(),
            }
            for r in self._enr_sein_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "search_indexer", "entity": "WaitlistQueue", "rows": enr_sein_waitli_rows}, indent=2)

@dataclass
class EnrollmentSearchIndexerPrereqCheckRecord:
    """Full-Text Search Indexer record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_sein_stage: str = "DEFERRED"
    drop_rate_sein: float = 21.3
    enr_sein_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "prereq_check"])
    enr_sein_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_sein(self, weight: float = 1.75) -> float:
        """Evaluate sein weighted drop_rate score for PrereqCheck."""
        enr_sein_prereq_raw = (self.drop_rate_sein * weight) + 2.3
        enr_sein_prereq_clamped = max(19.0, min(104.0, enr_sein_prereq_raw))
        return round(enr_sein_prereq_clamped, 4)

    def validate_prereq_check_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck search_indexer invariants and drop_rate bounds [19.0, 104.0]."""
        enr_sein_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_sein_prereq_issues.append("ENR-sein-03: missing prereq_check_id")
        if self.drop_rate_sein < 19.0 or self.drop_rate_sein > 104.0:
            enr_sein_prereq_issues.append(f"ENR-sein-03: drop_rate={self.drop_rate_sein} outside [19.0, 104.0]")
        if self.enrollment_sein_stage not in ENR_SEARCH_INDEXER_STATES:
            enr_sein_prereq_issues.append(f"ENR-sein-03: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_prereq_issues) == 0, enr_sein_prereq_issues


class EnrollmentSearchIndexerPrereqCheckProcessor:
    """Full-Text Search Indexer processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 104
    ENR_PREREQ_CHECK_FACTOR = 1.75

    def __init__(self):
        self._enr_sein_prereq_registry: Dict[str, EnrollmentSearchIndexerPrereqCheckRecord] = {}
        self._enr_sein_prereq_audit: List[str] = []

    def upsert_prereq_check_sein(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentSearchIndexerPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in search_indexer."""
        enr_sein_prereq_rec = EnrollmentSearchIndexerPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_sein_stage=stage,
            drop_rate_sein=float(value),
        )
        self._enr_sein_prereq_registry[rec_id] = enr_sein_prereq_rec
        self._enr_sein_prereq_audit.append(f"ENR:sein:PrereqCheck:{rec_id}={value:.2f}")
        return enr_sein_prereq_rec

    def quantiles_prereq_check_band(self, enr_sein_prereq_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PrereqCheck drop_rate."""
        if not enr_sein_prereq_values:
            return {"entity": "PrereqCheck", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_sein_prereq_sorted = sorted(round(v * self.ENR_PREREQ_CHECK_FACTOR + 2.3, 4) for v in enr_sein_prereq_values)
        enr_sein_prereq_k = len(enr_sein_prereq_sorted) - 1
        enr_sein_prereq_p25 = enr_sein_prereq_sorted[int(0.25 * enr_sein_prereq_k)]
        enr_sein_prereq_p50 = enr_sein_prereq_sorted[int(0.50 * enr_sein_prereq_k)]
        enr_sein_prereq_p90 = enr_sein_prereq_sorted[int(0.90 * enr_sein_prereq_k)]
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "p25": enr_sein_prereq_p25,
            "p50": enr_sein_prereq_p50,
            "p90": enr_sein_prereq_p90,
        }

    def filter_prereq_check_above_sein(self, min_drop_rate: float = 26.0) -> List[EnrollmentSearchIndexerPrereqCheckRecord]:
        """Return PrereqCheck records in search_indexer where drop_rate_sein >= threshold."""
        return [r for r in self._enr_sein_prereq_registry.values() if r.drop_rate_sein >= min_drop_rate]

    def export_prereq_check_snapshot_sein(self) -> str:
        """Serialize PrereqCheck search_indexer registry state as JSON snapshot."""
        enr_sein_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_sein_stage,
                "drop_rate": r.drop_rate_sein,
                "score": r.compute_prereq_check_score_sein(),
            }
            for r in self._enr_sein_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "search_indexer", "entity": "PrereqCheck", "rows": enr_sein_prereq_rows}, indent=2)

@dataclass
class EnrollmentSearchIndexerDropDeadlineRecord:
    """Full-Text Search Indexer record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_sein_stage: str = "WITHDRAWN"
    seat_velocity_sein: float = 8.7
    enr_sein_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "drop_deadline"])
    enr_sein_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_sein(self, weight: float = 1.07) -> float:
        """Evaluate sein weighted seat_velocity score for DropDeadline."""
        enr_sein_drop_d_raw = (self.seat_velocity_sein * weight) + 3.7
        enr_sein_drop_d_clamped = max(5.0, min(133.0, enr_sein_drop_d_raw))
        return round(enr_sein_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline search_indexer invariants and seat_velocity bounds [5.0, 133.0]."""
        enr_sein_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_sein_drop_d_issues.append("ENR-sein-04: missing drop_deadline_id")
        if self.seat_velocity_sein < 5.0 or self.seat_velocity_sein > 133.0:
            enr_sein_drop_d_issues.append(f"ENR-sein-04: seat_velocity={self.seat_velocity_sein} outside [5.0, 133.0]")
        if self.enrollment_sein_stage not in ENR_SEARCH_INDEXER_STATES:
            enr_sein_drop_d_issues.append(f"ENR-sein-04: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_drop_d_issues) == 0, enr_sein_drop_d_issues


class EnrollmentSearchIndexerDropDeadlineProcessor:
    """Full-Text Search Indexer processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 133
    ENR_DROP_DEADLINE_FACTOR = 1.07

    def __init__(self):
        self._enr_sein_drop_d_registry: Dict[str, EnrollmentSearchIndexerDropDeadlineRecord] = {}
        self._enr_sein_drop_d_audit: List[str] = []

    def upsert_drop_deadline_sein(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentSearchIndexerDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in search_indexer."""
        enr_sein_drop_d_rec = EnrollmentSearchIndexerDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_sein_stage=stage,
            seat_velocity_sein=float(value),
        )
        self._enr_sein_drop_d_registry[rec_id] = enr_sein_drop_d_rec
        self._enr_sein_drop_d_audit.append(f"ENR:sein:DropDeadline:{rec_id}={value:.2f}")
        return enr_sein_drop_d_rec

    def audit_drop_deadline_drift(self, enr_sein_drop_d_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DropDeadline threshold drift and integrity digest."""
        enr_sein_drop_d_breaches = [x for x in enr_sein_drop_d_obs if x < 5.0 or x > 133.0]
        enr_sein_drop_d_digest_src = f"ENR:sein:DropDeadline:{len(enr_sein_drop_d_obs)}:{len(enr_sein_drop_d_breaches)}"
        enr_sein_drop_d_digest = hashlib.sha256(enr_sein_drop_d_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_sein_drop_d_ratio = round(len(enr_sein_drop_d_breaches) / float(len(enr_sein_drop_d_obs)), 4) if enr_sein_drop_d_obs else 0.0
        return {
            "entity": "DropDeadline",
            "total": len(enr_sein_drop_d_obs),
            "breaches": len(enr_sein_drop_d_breaches),
            "breach_ratio": enr_sein_drop_d_ratio,
            "digest": enr_sein_drop_d_digest,
        }

    def filter_drop_deadline_above_sein(self, min_seat_velocity: float = 15.5) -> List[EnrollmentSearchIndexerDropDeadlineRecord]:
        """Return DropDeadline records in search_indexer where seat_velocity_sein >= threshold."""
        return [r for r in self._enr_sein_drop_d_registry.values() if r.seat_velocity_sein >= min_seat_velocity]

    def export_drop_deadline_snapshot_sein(self) -> str:
        """Serialize DropDeadline search_indexer registry state as JSON snapshot."""
        enr_sein_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_sein_stage,
                "seat_velocity": r.seat_velocity_sein,
                "score": r.compute_drop_deadline_score_sein(),
            }
            for r in self._enr_sein_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "search_indexer", "entity": "DropDeadline", "rows": enr_sein_drop_d_rows}, indent=2)

@dataclass
class EnrollmentSearchIndexerCohortRosterRecord:
    """Full-Text Search Indexer record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_sein_stage: str = "WAITLISTED"
    capacity_pct_sein: float = 16.4
    enr_sein_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "cohort_roster"])
    enr_sein_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_sein(self, weight: float = 1.24) -> float:
        """Evaluate sein weighted capacity_pct score for CohortRoster."""
        enr_sein_cohort_raw = (self.capacity_pct_sein * weight) + 0.4
        enr_sein_cohort_clamped = max(16.0, min(162.0, enr_sein_cohort_raw))
        return round(enr_sein_cohort_clamped, 4)

    def validate_cohort_roster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster search_indexer invariants and capacity_pct bounds [16.0, 162.0]."""
        enr_sein_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_sein_cohort_issues.append("ENR-sein-05: missing cohort_roster_id")
        if self.capacity_pct_sein < 16.0 or self.capacity_pct_sein > 162.0:
            enr_sein_cohort_issues.append(f"ENR-sein-05: capacity_pct={self.capacity_pct_sein} outside [16.0, 162.0]")
        if self.enrollment_sein_stage not in ENR_SEARCH_INDEXER_STATES:
            enr_sein_cohort_issues.append(f"ENR-sein-05: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_cohort_issues) == 0, enr_sein_cohort_issues


class EnrollmentSearchIndexerCohortRosterProcessor:
    """Full-Text Search Indexer processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 162
    ENR_COHORT_ROSTER_FACTOR = 1.24

    def __init__(self):
        self._enr_sein_cohort_registry: Dict[str, EnrollmentSearchIndexerCohortRosterRecord] = {}
        self._enr_sein_cohort_audit: List[str] = []

    def upsert_cohort_roster_sein(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentSearchIndexerCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in search_indexer."""
        enr_sein_cohort_rec = EnrollmentSearchIndexerCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_sein_stage=stage,
            capacity_pct_sein=float(value),
        )
        self._enr_sein_cohort_registry[rec_id] = enr_sein_cohort_rec
        self._enr_sein_cohort_audit.append(f"ENR:sein:CohortRoster:{rec_id}={value:.2f}")
        return enr_sein_cohort_rec

    def entropy_cohort_roster_buckets(self, enr_sein_cohort_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CohortRoster."""
        if not enr_sein_cohort_points:
            return {"entity": "CohortRoster", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        enr_sein_cohort_lo, enr_sein_cohort_hi = min(enr_sein_cohort_points), max(enr_sein_cohort_points)
        enr_sein_cohort_span = (enr_sein_cohort_hi - enr_sein_cohort_lo) or 1.0
        enr_sein_cohort_hist = [0] * bins
        for enr_sein_cohort_p in enr_sein_cohort_points:
            enr_sein_cohort_bi = min(bins - 1, int(((enr_sein_cohort_p - enr_sein_cohort_lo) / enr_sein_cohort_span) * bins))
            enr_sein_cohort_hist[enr_sein_cohort_bi] += 1
        enr_sein_cohort_tot = float(len(enr_sein_cohort_points))
        enr_sein_cohort_ent = -sum((c / enr_sein_cohort_tot) * math.log2(c / enr_sein_cohort_tot) for c in enr_sein_cohort_hist if c > 0)
        return {
            "entity": "CohortRoster",
            "bins": enr_sein_cohort_hist,
            "entropy": round(enr_sein_cohort_ent, 4),
        }

    def filter_cohort_roster_above_sein(self, min_capacity_pct: float = 30.0) -> List[EnrollmentSearchIndexerCohortRosterRecord]:
        """Return CohortRoster records in search_indexer where capacity_pct_sein >= threshold."""
        return [r for r in self._enr_sein_cohort_registry.values() if r.capacity_pct_sein >= min_capacity_pct]

    def export_cohort_roster_snapshot_sein(self) -> str:
        """Serialize CohortRoster search_indexer registry state as JSON snapshot."""
        enr_sein_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_sein_stage,
                "capacity_pct": r.capacity_pct_sein,
                "score": r.compute_cohort_roster_score_sein(),
            }
            for r in self._enr_sein_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "search_indexer", "entity": "CohortRoster", "rows": enr_sein_cohort_rows}, indent=2)

@dataclass
class EnrollmentSearchIndexerOverrideTokenRecord:
    """Full-Text Search Indexer record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_sein_stage: str = "ENROLLED"
    waitlist_rank_sein: float = 3.8
    enr_sein_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "override_token"])
    enr_sein_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted waitlist_rank score for OverrideToken."""
        enr_sein_overri_raw = (self.waitlist_rank_sein * weight) + 1.8
        enr_sein_overri_clamped = max(2.0, min(191.0, enr_sein_overri_raw))
        return round(enr_sein_overri_clamped, 4)

    def validate_override_token_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken search_indexer invariants and waitlist_rank bounds [2.0, 191.0]."""
        enr_sein_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_sein_overri_issues.append("ENR-sein-06: missing override_token_id")
        if self.waitlist_rank_sein < 2.0 or self.waitlist_rank_sein > 191.0:
            enr_sein_overri_issues.append(f"ENR-sein-06: waitlist_rank={self.waitlist_rank_sein} outside [2.0, 191.0]")
        if self.enrollment_sein_stage not in ENR_SEARCH_INDEXER_STATES:
            enr_sein_overri_issues.append(f"ENR-sein-06: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_overri_issues) == 0, enr_sein_overri_issues


class EnrollmentSearchIndexerOverrideTokenProcessor:
    """Full-Text Search Indexer processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 191
    ENR_OVERRIDE_TOKEN_FACTOR = 1.41

    def __init__(self):
        self._enr_sein_overri_registry: Dict[str, EnrollmentSearchIndexerOverrideTokenRecord] = {}
        self._enr_sein_overri_audit: List[str] = []

    def upsert_override_token_sein(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentSearchIndexerOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in search_indexer."""
        enr_sein_overri_rec = EnrollmentSearchIndexerOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_sein_stage=stage,
            waitlist_rank_sein=float(value),
        )
        self._enr_sein_overri_registry[rec_id] = enr_sein_overri_rec
        self._enr_sein_overri_audit.append(f"ENR:sein:OverrideToken:{rec_id}={value:.2f}")
        return enr_sein_overri_rec

    def evaluate_override_token_cohort(self, enr_sein_overri_samples: List[float]) -> Dict[str, Any]:
        """Compute OverrideToken cohort dispersion and z-score outlier count."""
        if not enr_sein_overri_samples:
            return {"entity": "OverrideToken", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        enr_sein_overri_scaled = [round((v * self.ENR_OVERRIDE_TOKEN_FACTOR) + 1.8, 4) for v in enr_sein_overri_samples]
        enr_sein_overri_n = len(enr_sein_overri_scaled)
        enr_sein_overri_mean = sum(enr_sein_overri_scaled) / float(enr_sein_overri_n)
        enr_sein_overri_var = sum((x - enr_sein_overri_mean) ** 2 for x in enr_sein_overri_scaled) / float(enr_sein_overri_n)
        enr_sein_overri_std = math.sqrt(enr_sein_overri_var) or 1e-6
        enr_sein_overri_outliers = sum(1 for x in enr_sein_overri_scaled if abs(x - enr_sein_overri_mean) > 2.0 * enr_sein_overri_std)
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "count": enr_sein_overri_n,
            "mean": round(enr_sein_overri_mean, 4),
            "std_dev": round(enr_sein_overri_std, 4),
            "outliers": enr_sein_overri_outliers,
        }

    def filter_override_token_above_sein(self, min_waitlist_rank: float = 19.5) -> List[EnrollmentSearchIndexerOverrideTokenRecord]:
        """Return OverrideToken records in search_indexer where waitlist_rank_sein >= threshold."""
        return [r for r in self._enr_sein_overri_registry.values() if r.waitlist_rank_sein >= min_waitlist_rank]

    def export_override_token_snapshot_sein(self) -> str:
        """Serialize OverrideToken search_indexer registry state as JSON snapshot."""
        enr_sein_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_sein_stage,
                "waitlist_rank": r.waitlist_rank_sein,
                "score": r.compute_override_token_score_sein(),
            }
            for r in self._enr_sein_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "search_indexer", "entity": "OverrideToken", "rows": enr_sein_overri_rows}, indent=2)
