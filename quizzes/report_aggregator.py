"""Enterprise LMS Quizzes: Analytical Report Aggregator.

Domain Code: QUZ | Module: quizzes.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for TimedAttempt, AdaptiveStep, and ShuffleSeed.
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

QUZ_REPORT_AGGREGATOR_VERSION = "2.6.9"
QUZ_REPORT_AGGREGATOR_SEED = 319
QUZ_REPORT_AGGREGATOR_STATES = ('STARTED', 'PAUSED', 'SUBMITTED', 'GRADED')
QUZ_REPORT_AGGREGATOR_METRICS = ('theta_est', 'elapsed_sec', 'accuracy_pct', 'item_entropy')


@dataclass
class QuizzesReportAggregatorDescriptor:
    """Typed descriptor for Quizzes TimedAttempt (QUZ)."""
    quizzes_uid: str = field(default_factory=lambda: f"QUZ-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TimedAttempt"
    lifecycle_state: str = "STARTED"
    theta_est: float = 0.44
    elapsed_sec: float = 1.95
    accuracy_pct: float = 59.0
    item_entropy: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["quizzes", "quz", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_quz(self) -> str:
        """Generate deterministic SHA-256 signature for TimedAttempt."""
        raw_str = f"{self.quizzes_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.theta_est:.4f}|quz_report_aggregator_319"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_quz_map(self) -> Dict[str, Any]:
        """Convert TimedAttempt descriptor to canonical dictionary."""
        return {
            "quizzes_uid": self.quizzes_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "theta_est": self.theta_est,
            "elapsed_sec": self.elapsed_sec,
            "accuracy_pct": self.accuracy_pct,
            "item_entropy": self.item_entropy,
            "signature": self.signature_quz(),
        }

class QuizzesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Quizzes (QUZ)."""

    def __init__(self, capacity: int = 419):
        self.capacity = capacity
        self._quizzes_report_aggregator_items: Dict[str, QuizzesReportAggregatorDescriptor] = {}
        self._quizzes_report_aggregator_events: List[str] = []

    def register_timed_attempt_quz(self, item: QuizzesReportAggregatorDescriptor) -> QuizzesReportAggregatorDescriptor:
        """Register TimedAttempt descriptor inside Quizzes report_aggregator."""
        uid = item.quizzes_uid
        self._quizzes_report_aggregator_items[uid] = item
        self._quizzes_report_aggregator_events.append(f"QUZ:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_adaptive_step_quz(self) -> Dict[str, Any]:
        """Summarize theta_est and elapsed_sec across registered AdaptiveStep records."""
        items = list(self._quizzes_report_aggregator_items.values())
        if not items:
            return {"domain": "quizzes", "archetype": "report_aggregator", "count": 0, "theta_est_avg": 0.0}
        avg_m0 = sum(getattr(it, "theta_est", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "elapsed_sec", 0.0) for it in items) / len(items)
        return {
            "domain": "quizzes",
            "archetype": "report_aggregator",
            "count": len(items),
            "theta_est_avg": round(avg_m0, 4),
            "elapsed_sec_avg": round(avg_m1, 4),
        }

@dataclass
class QuizzesReportAggregatorTimedAttemptRecord:
    """Analytical Report Aggregator record for TimedAttempt in Quizzes (QUZ)."""
    timed_attempt_id: str
    quizzes_reag_stage: str = "STARTED"
    theta_est_reag: float = 21.7
    quz_reag_timed__tags: List[str] = field(default_factory=lambda: ["QUZ", "reag", "timed_attempt"])
    quz_reag_timed__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timed_attempt_score_reag(self, weight: float = 1.64) -> float:
        """Evaluate reag weighted theta_est score for TimedAttempt."""
        quz_reag_timed__raw = (self.theta_est_reag * weight) + 1.7
        quz_reag_timed__clamped = max(20.0, min(69.0, quz_reag_timed__raw))
        return round(quz_reag_timed__clamped, 4)

    def validate_timed_attempt_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TimedAttempt report_aggregator invariants and theta_est bounds [20.0, 69.0]."""
        quz_reag_timed__issues: List[str] = []
        if not self.timed_attempt_id:
            quz_reag_timed__issues.append("QUZ-reag-01: missing timed_attempt_id")
        if self.theta_est_reag < 20.0 or self.theta_est_reag > 69.0:
            quz_reag_timed__issues.append(f"QUZ-reag-01: theta_est={self.theta_est_reag} outside [20.0, 69.0]")
        if self.quizzes_reag_stage not in QUZ_REPORT_AGGREGATOR_STATES:
            quz_reag_timed__issues.append(f"QUZ-reag-01: invalid stage {self.quizzes_reag_stage}")
        return len(quz_reag_timed__issues) == 0, quz_reag_timed__issues


class QuizzesReportAggregatorTimedAttemptProcessor:
    """Analytical Report Aggregator processor for TimedAttempt within Quizzes (QUZ)."""

    QUZ_TIMED_ATTEMPT_LIMIT = 69
    QUZ_TIMED_ATTEMPT_FACTOR = 1.64

    def __init__(self):
        self._quz_reag_timed__registry: Dict[str, QuizzesReportAggregatorTimedAttemptRecord] = {}
        self._quz_reag_timed__audit: List[str] = []

    def upsert_timed_attempt_reag(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesReportAggregatorTimedAttemptRecord:
        """Create or update TimedAttempt record with theta_est in report_aggregator."""
        quz_reag_timed__rec = QuizzesReportAggregatorTimedAttemptRecord(
            timed_attempt_id=rec_id,
            quizzes_reag_stage=stage,
            theta_est_reag=float(value),
        )
        self._quz_reag_timed__registry[rec_id] = quz_reag_timed__rec
        self._quz_reag_timed__audit.append(f"QUZ:reag:TimedAttempt:{rec_id}={value:.2f}")
        return quz_reag_timed__rec

    def smooth_timed_attempt_series(self, quz_reag_timed__series: List[float], alpha: float = 0.34) -> Dict[str, Any]:
        """Apply exponential smoothing over TimedAttempt theta_est time series."""
        if not quz_reag_timed__series:
            return {"entity": "TimedAttempt", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        quz_reag_timed__ema = quz_reag_timed__series[0] * self.QUZ_TIMED_ATTEMPT_FACTOR
        quz_reag_timed__prev = quz_reag_timed__ema
        for quz_reag_timed__pt in quz_reag_timed__series[1:]:
            quz_reag_timed__prev = quz_reag_timed__ema
            quz_reag_timed__adj = (quz_reag_timed__pt * self.QUZ_TIMED_ATTEMPT_FACTOR) + 1.7
            quz_reag_timed__ema = (alpha * quz_reag_timed__adj) + ((1.0 - alpha) * quz_reag_timed__ema)
        return {
            "entity": "TimedAttempt",
            "metric": "theta_est",
            "ema": round(quz_reag_timed__ema, 4),
            "slope": round(quz_reag_timed__ema - quz_reag_timed__prev, 4),
        }

    def filter_timed_attempt_above_reag(self, min_theta_est: float = 20.0) -> List[QuizzesReportAggregatorTimedAttemptRecord]:
        """Return TimedAttempt records in report_aggregator where theta_est_reag >= threshold."""
        return [r for r in self._quz_reag_timed__registry.values() if r.theta_est_reag >= min_theta_est]

    def export_timed_attempt_snapshot_reag(self) -> str:
        """Serialize TimedAttempt report_aggregator registry state as JSON snapshot."""
        quz_reag_timed__rows = [
            {
                "id": r.timed_attempt_id,
                "stage": r.quizzes_reag_stage,
                "theta_est": r.theta_est_reag,
                "score": r.compute_timed_attempt_score_reag(),
            }
            for r in self._quz_reag_timed__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "report_aggregator", "entity": "TimedAttempt", "rows": quz_reag_timed__rows}, indent=2)

@dataclass
class QuizzesReportAggregatorAdaptiveStepRecord:
    """Analytical Report Aggregator record for AdaptiveStep in Quizzes (QUZ)."""
    adaptive_step_id: str
    quizzes_reag_stage: str = "PAUSED"
    elapsed_sec_reag: float = 6.7
    quz_reag_adapti_tags: List[str] = field(default_factory=lambda: ["QUZ", "reag", "adaptive_step"])
    quz_reag_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_step_score_reag(self, weight: float = 1.81) -> float:
        """Evaluate reag weighted elapsed_sec score for AdaptiveStep."""
        quz_reag_adapti_raw = (self.elapsed_sec_reag * weight) + 0.7
        quz_reag_adapti_clamped = max(6.0, min(98.0, quz_reag_adapti_raw))
        return round(quz_reag_adapti_clamped, 4)

    def validate_adaptive_step_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveStep report_aggregator invariants and elapsed_sec bounds [6.0, 98.0]."""
        quz_reag_adapti_issues: List[str] = []
        if not self.adaptive_step_id:
            quz_reag_adapti_issues.append("QUZ-reag-02: missing adaptive_step_id")
        if self.elapsed_sec_reag < 6.0 or self.elapsed_sec_reag > 98.0:
            quz_reag_adapti_issues.append(f"QUZ-reag-02: elapsed_sec={self.elapsed_sec_reag} outside [6.0, 98.0]")
        if self.quizzes_reag_stage not in QUZ_REPORT_AGGREGATOR_STATES:
            quz_reag_adapti_issues.append(f"QUZ-reag-02: invalid stage {self.quizzes_reag_stage}")
        return len(quz_reag_adapti_issues) == 0, quz_reag_adapti_issues


class QuizzesReportAggregatorAdaptiveStepProcessor:
    """Analytical Report Aggregator processor for AdaptiveStep within Quizzes (QUZ)."""

    QUZ_ADAPTIVE_STEP_LIMIT = 98
    QUZ_ADAPTIVE_STEP_FACTOR = 1.81

    def __init__(self):
        self._quz_reag_adapti_registry: Dict[str, QuizzesReportAggregatorAdaptiveStepRecord] = {}
        self._quz_reag_adapti_audit: List[str] = []

    def upsert_adaptive_step_reag(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesReportAggregatorAdaptiveStepRecord:
        """Create or update AdaptiveStep record with elapsed_sec in report_aggregator."""
        quz_reag_adapti_rec = QuizzesReportAggregatorAdaptiveStepRecord(
            adaptive_step_id=rec_id,
            quizzes_reag_stage=stage,
            elapsed_sec_reag=float(value),
        )
        self._quz_reag_adapti_registry[rec_id] = quz_reag_adapti_rec
        self._quz_reag_adapti_audit.append(f"QUZ:reag:AdaptiveStep:{rec_id}={value:.2f}")
        return quz_reag_adapti_rec

    def quantiles_adaptive_step_band(self, quz_reag_adapti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdaptiveStep elapsed_sec."""
        if not quz_reag_adapti_values:
            return {"entity": "AdaptiveStep", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        quz_reag_adapti_sorted = sorted(round(v * self.QUZ_ADAPTIVE_STEP_FACTOR + 0.7, 4) for v in quz_reag_adapti_values)
        quz_reag_adapti_k = len(quz_reag_adapti_sorted) - 1
        quz_reag_adapti_p25 = quz_reag_adapti_sorted[int(0.25 * quz_reag_adapti_k)]
        quz_reag_adapti_p50 = quz_reag_adapti_sorted[int(0.50 * quz_reag_adapti_k)]
        quz_reag_adapti_p90 = quz_reag_adapti_sorted[int(0.90 * quz_reag_adapti_k)]
        return {
            "entity": "AdaptiveStep",
            "metric": "elapsed_sec",
            "p25": quz_reag_adapti_p25,
            "p50": quz_reag_adapti_p50,
            "p90": quz_reag_adapti_p90,
        }

    def filter_adaptive_step_above_reag(self, min_elapsed_sec: float = 9.5) -> List[QuizzesReportAggregatorAdaptiveStepRecord]:
        """Return AdaptiveStep records in report_aggregator where elapsed_sec_reag >= threshold."""
        return [r for r in self._quz_reag_adapti_registry.values() if r.elapsed_sec_reag >= min_elapsed_sec]

    def export_adaptive_step_snapshot_reag(self) -> str:
        """Serialize AdaptiveStep report_aggregator registry state as JSON snapshot."""
        quz_reag_adapti_rows = [
            {
                "id": r.adaptive_step_id,
                "stage": r.quizzes_reag_stage,
                "elapsed_sec": r.elapsed_sec_reag,
                "score": r.compute_adaptive_step_score_reag(),
            }
            for r in self._quz_reag_adapti_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "report_aggregator", "entity": "AdaptiveStep", "rows": quz_reag_adapti_rows}, indent=2)

@dataclass
class QuizzesReportAggregatorShuffleSeedRecord:
    """Analytical Report Aggregator record for ShuffleSeed in Quizzes (QUZ)."""
    shuffle_seed_id: str
    quizzes_reag_stage: str = "SUBMITTED"
    accuracy_pct_reag: float = 21.4
    quz_reag_shuffl_tags: List[str] = field(default_factory=lambda: ["QUZ", "reag", "shuffle_seed"])
    quz_reag_shuffl_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_shuffle_seed_score_reag(self, weight: float = 1.13) -> float:
        """Evaluate reag weighted accuracy_pct score for ShuffleSeed."""
        quz_reag_shuffl_raw = (self.accuracy_pct_reag * weight) + 4.4
        quz_reag_shuffl_clamped = max(17.0, min(127.0, quz_reag_shuffl_raw))
        return round(quz_reag_shuffl_clamped, 4)

    def validate_shuffle_seed_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ShuffleSeed report_aggregator invariants and accuracy_pct bounds [17.0, 127.0]."""
        quz_reag_shuffl_issues: List[str] = []
        if not self.shuffle_seed_id:
            quz_reag_shuffl_issues.append("QUZ-reag-03: missing shuffle_seed_id")
        if self.accuracy_pct_reag < 17.0 or self.accuracy_pct_reag > 127.0:
            quz_reag_shuffl_issues.append(f"QUZ-reag-03: accuracy_pct={self.accuracy_pct_reag} outside [17.0, 127.0]")
        if self.quizzes_reag_stage not in QUZ_REPORT_AGGREGATOR_STATES:
            quz_reag_shuffl_issues.append(f"QUZ-reag-03: invalid stage {self.quizzes_reag_stage}")
        return len(quz_reag_shuffl_issues) == 0, quz_reag_shuffl_issues


class QuizzesReportAggregatorShuffleSeedProcessor:
    """Analytical Report Aggregator processor for ShuffleSeed within Quizzes (QUZ)."""

    QUZ_SHUFFLE_SEED_LIMIT = 127
    QUZ_SHUFFLE_SEED_FACTOR = 1.13

    def __init__(self):
        self._quz_reag_shuffl_registry: Dict[str, QuizzesReportAggregatorShuffleSeedRecord] = {}
        self._quz_reag_shuffl_audit: List[str] = []

    def upsert_shuffle_seed_reag(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> QuizzesReportAggregatorShuffleSeedRecord:
        """Create or update ShuffleSeed record with accuracy_pct in report_aggregator."""
        quz_reag_shuffl_rec = QuizzesReportAggregatorShuffleSeedRecord(
            shuffle_seed_id=rec_id,
            quizzes_reag_stage=stage,
            accuracy_pct_reag=float(value),
        )
        self._quz_reag_shuffl_registry[rec_id] = quz_reag_shuffl_rec
        self._quz_reag_shuffl_audit.append(f"QUZ:reag:ShuffleSeed:{rec_id}={value:.2f}")
        return quz_reag_shuffl_rec

    def audit_shuffle_seed_drift(self, quz_reag_shuffl_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ShuffleSeed threshold drift and integrity digest."""
        quz_reag_shuffl_breaches = [x for x in quz_reag_shuffl_obs if x < 17.0 or x > 127.0]
        quz_reag_shuffl_digest_src = f"QUZ:reag:ShuffleSeed:{len(quz_reag_shuffl_obs)}:{len(quz_reag_shuffl_breaches)}"
        quz_reag_shuffl_digest = hashlib.sha256(quz_reag_shuffl_digest_src.encode("utf-8")).hexdigest()[:16]
        quz_reag_shuffl_ratio = round(len(quz_reag_shuffl_breaches) / float(len(quz_reag_shuffl_obs)), 4) if quz_reag_shuffl_obs else 0.0
        return {
            "entity": "ShuffleSeed",
            "total": len(quz_reag_shuffl_obs),
            "breaches": len(quz_reag_shuffl_breaches),
            "breach_ratio": quz_reag_shuffl_ratio,
            "digest": quz_reag_shuffl_digest,
        }

    def filter_shuffle_seed_above_reag(self, min_accuracy_pct: float = 24.0) -> List[QuizzesReportAggregatorShuffleSeedRecord]:
        """Return ShuffleSeed records in report_aggregator where accuracy_pct_reag >= threshold."""
        return [r for r in self._quz_reag_shuffl_registry.values() if r.accuracy_pct_reag >= min_accuracy_pct]

    def export_shuffle_seed_snapshot_reag(self) -> str:
        """Serialize ShuffleSeed report_aggregator registry state as JSON snapshot."""
        quz_reag_shuffl_rows = [
            {
                "id": r.shuffle_seed_id,
                "stage": r.quizzes_reag_stage,
                "accuracy_pct": r.accuracy_pct_reag,
                "score": r.compute_shuffle_seed_score_reag(),
            }
            for r in self._quz_reag_shuffl_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "report_aggregator", "entity": "ShuffleSeed", "rows": quz_reag_shuffl_rows}, indent=2)

@dataclass
class QuizzesReportAggregatorAnswerSheetRecord:
    """Analytical Report Aggregator record for AnswerSheet in Quizzes (QUZ)."""
    answer_sheet_id: str
    quizzes_reag_stage: str = "GRADED"
    item_entropy_reag: float = 6.4
    quz_reag_answer_tags: List[str] = field(default_factory=lambda: ["QUZ", "reag", "answer_sheet"])
    quz_reag_answer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_answer_sheet_score_reag(self, weight: float = 1.3) -> float:
        """Evaluate reag weighted item_entropy score for AnswerSheet."""
        quz_reag_answer_raw = (self.item_entropy_reag * weight) + 3.4
        quz_reag_answer_clamped = max(3.0, min(156.0, quz_reag_answer_raw))
        return round(quz_reag_answer_clamped, 4)

    def validate_answer_sheet_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AnswerSheet report_aggregator invariants and item_entropy bounds [3.0, 156.0]."""
        quz_reag_answer_issues: List[str] = []
        if not self.answer_sheet_id:
            quz_reag_answer_issues.append("QUZ-reag-04: missing answer_sheet_id")
        if self.item_entropy_reag < 3.0 or self.item_entropy_reag > 156.0:
            quz_reag_answer_issues.append(f"QUZ-reag-04: item_entropy={self.item_entropy_reag} outside [3.0, 156.0]")
        if self.quizzes_reag_stage not in QUZ_REPORT_AGGREGATOR_STATES:
            quz_reag_answer_issues.append(f"QUZ-reag-04: invalid stage {self.quizzes_reag_stage}")
        return len(quz_reag_answer_issues) == 0, quz_reag_answer_issues


class QuizzesReportAggregatorAnswerSheetProcessor:
    """Analytical Report Aggregator processor for AnswerSheet within Quizzes (QUZ)."""

    QUZ_ANSWER_SHEET_LIMIT = 156
    QUZ_ANSWER_SHEET_FACTOR = 1.3

    def __init__(self):
        self._quz_reag_answer_registry: Dict[str, QuizzesReportAggregatorAnswerSheetRecord] = {}
        self._quz_reag_answer_audit: List[str] = []

    def upsert_answer_sheet_reag(self, rec_id: str, value: float, stage: str = "GRADED") -> QuizzesReportAggregatorAnswerSheetRecord:
        """Create or update AnswerSheet record with item_entropy in report_aggregator."""
        quz_reag_answer_rec = QuizzesReportAggregatorAnswerSheetRecord(
            answer_sheet_id=rec_id,
            quizzes_reag_stage=stage,
            item_entropy_reag=float(value),
        )
        self._quz_reag_answer_registry[rec_id] = quz_reag_answer_rec
        self._quz_reag_answer_audit.append(f"QUZ:reag:AnswerSheet:{rec_id}={value:.2f}")
        return quz_reag_answer_rec

    def entropy_answer_sheet_buckets(self, quz_reag_answer_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AnswerSheet."""
        if not quz_reag_answer_points:
            return {"entity": "AnswerSheet", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        quz_reag_answer_lo, quz_reag_answer_hi = min(quz_reag_answer_points), max(quz_reag_answer_points)
        quz_reag_answer_span = (quz_reag_answer_hi - quz_reag_answer_lo) or 1.0
        quz_reag_answer_hist = [0] * bins
        for quz_reag_answer_p in quz_reag_answer_points:
            quz_reag_answer_bi = min(bins - 1, int(((quz_reag_answer_p - quz_reag_answer_lo) / quz_reag_answer_span) * bins))
            quz_reag_answer_hist[quz_reag_answer_bi] += 1
        quz_reag_answer_tot = float(len(quz_reag_answer_points))
        quz_reag_answer_ent = -sum((c / quz_reag_answer_tot) * math.log2(c / quz_reag_answer_tot) for c in quz_reag_answer_hist if c > 0)
        return {
            "entity": "AnswerSheet",
            "bins": quz_reag_answer_hist,
            "entropy": round(quz_reag_answer_ent, 4),
        }

    def filter_answer_sheet_above_reag(self, min_item_entropy: float = 13.5) -> List[QuizzesReportAggregatorAnswerSheetRecord]:
        """Return AnswerSheet records in report_aggregator where item_entropy_reag >= threshold."""
        return [r for r in self._quz_reag_answer_registry.values() if r.item_entropy_reag >= min_item_entropy]

    def export_answer_sheet_snapshot_reag(self) -> str:
        """Serialize AnswerSheet report_aggregator registry state as JSON snapshot."""
        quz_reag_answer_rows = [
            {
                "id": r.answer_sheet_id,
                "stage": r.quizzes_reag_stage,
                "item_entropy": r.item_entropy_reag,
                "score": r.compute_answer_sheet_score_reag(),
            }
            for r in self._quz_reag_answer_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "report_aggregator", "entity": "AnswerSheet", "rows": quz_reag_answer_rows}, indent=2)

@dataclass
class QuizzesReportAggregatorGraceBufferRecord:
    """Analytical Report Aggregator record for GraceBuffer in Quizzes (QUZ)."""
    grace_buffer_id: str
    quizzes_reag_stage: str = "STARTED"
    theta_est_reag: float = 16.4
    quz_reag_grace__tags: List[str] = field(default_factory=lambda: ["QUZ", "reag", "grace_buffer"])
    quz_reag_grace__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grace_buffer_score_reag(self, weight: float = 1.47) -> float:
        """Evaluate reag weighted theta_est score for GraceBuffer."""
        quz_reag_grace__raw = (self.theta_est_reag * weight) + 2.4
        quz_reag_grace__clamped = max(14.0, min(185.0, quz_reag_grace__raw))
        return round(quz_reag_grace__clamped, 4)

    def validate_grace_buffer_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GraceBuffer report_aggregator invariants and theta_est bounds [14.0, 185.0]."""
        quz_reag_grace__issues: List[str] = []
        if not self.grace_buffer_id:
            quz_reag_grace__issues.append("QUZ-reag-05: missing grace_buffer_id")
        if self.theta_est_reag < 14.0 or self.theta_est_reag > 185.0:
            quz_reag_grace__issues.append(f"QUZ-reag-05: theta_est={self.theta_est_reag} outside [14.0, 185.0]")
        if self.quizzes_reag_stage not in QUZ_REPORT_AGGREGATOR_STATES:
            quz_reag_grace__issues.append(f"QUZ-reag-05: invalid stage {self.quizzes_reag_stage}")
        return len(quz_reag_grace__issues) == 0, quz_reag_grace__issues


class QuizzesReportAggregatorGraceBufferProcessor:
    """Analytical Report Aggregator processor for GraceBuffer within Quizzes (QUZ)."""

    QUZ_GRACE_BUFFER_LIMIT = 185
    QUZ_GRACE_BUFFER_FACTOR = 1.47

    def __init__(self):
        self._quz_reag_grace__registry: Dict[str, QuizzesReportAggregatorGraceBufferRecord] = {}
        self._quz_reag_grace__audit: List[str] = []

    def upsert_grace_buffer_reag(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesReportAggregatorGraceBufferRecord:
        """Create or update GraceBuffer record with theta_est in report_aggregator."""
        quz_reag_grace__rec = QuizzesReportAggregatorGraceBufferRecord(
            grace_buffer_id=rec_id,
            quizzes_reag_stage=stage,
            theta_est_reag=float(value),
        )
        self._quz_reag_grace__registry[rec_id] = quz_reag_grace__rec
        self._quz_reag_grace__audit.append(f"QUZ:reag:GraceBuffer:{rec_id}={value:.2f}")
        return quz_reag_grace__rec

    def evaluate_grace_buffer_cohort(self, quz_reag_grace__samples: List[float]) -> Dict[str, Any]:
        """Compute GraceBuffer cohort dispersion and z-score outlier count."""
        if not quz_reag_grace__samples:
            return {"entity": "GraceBuffer", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        quz_reag_grace__scaled = [round((v * self.QUZ_GRACE_BUFFER_FACTOR) + 2.4, 4) for v in quz_reag_grace__samples]
        quz_reag_grace__n = len(quz_reag_grace__scaled)
        quz_reag_grace__mean = sum(quz_reag_grace__scaled) / float(quz_reag_grace__n)
        quz_reag_grace__var = sum((x - quz_reag_grace__mean) ** 2 for x in quz_reag_grace__scaled) / float(quz_reag_grace__n)
        quz_reag_grace__std = math.sqrt(quz_reag_grace__var) or 1e-6
        quz_reag_grace__outliers = sum(1 for x in quz_reag_grace__scaled if abs(x - quz_reag_grace__mean) > 2.0 * quz_reag_grace__std)
        return {
            "entity": "GraceBuffer",
            "metric": "theta_est",
            "count": quz_reag_grace__n,
            "mean": round(quz_reag_grace__mean, 4),
            "std_dev": round(quz_reag_grace__std, 4),
            "outliers": quz_reag_grace__outliers,
        }

    def filter_grace_buffer_above_reag(self, min_theta_est: float = 28.0) -> List[QuizzesReportAggregatorGraceBufferRecord]:
        """Return GraceBuffer records in report_aggregator where theta_est_reag >= threshold."""
        return [r for r in self._quz_reag_grace__registry.values() if r.theta_est_reag >= min_theta_est]

    def export_grace_buffer_snapshot_reag(self) -> str:
        """Serialize GraceBuffer report_aggregator registry state as JSON snapshot."""
        quz_reag_grace__rows = [
            {
                "id": r.grace_buffer_id,
                "stage": r.quizzes_reag_stage,
                "theta_est": r.theta_est_reag,
                "score": r.compute_grace_buffer_score_reag(),
            }
            for r in self._quz_reag_grace__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "report_aggregator", "entity": "GraceBuffer", "rows": quz_reag_grace__rows}, indent=2)

@dataclass
class QuizzesReportAggregatorScoreSummaryRecord:
    """Analytical Report Aggregator record for ScoreSummary in Quizzes (QUZ)."""
    score_summary_id: str
    quizzes_reag_stage: str = "PAUSED"
    elapsed_sec_reag: float = 26.4
    quz_reag_score__tags: List[str] = field(default_factory=lambda: ["QUZ", "reag", "score_summary"])
    quz_reag_score__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_score_summary_score_reag(self, weight: float = 1.64) -> float:
        """Evaluate reag weighted elapsed_sec score for ScoreSummary."""
        quz_reag_score__raw = (self.elapsed_sec_reag * weight) + 1.4
        quz_reag_score__clamped = max(25.0, min(64.0, quz_reag_score__raw))
        return round(quz_reag_score__clamped, 4)

    def validate_score_summary_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ScoreSummary report_aggregator invariants and elapsed_sec bounds [25.0, 64.0]."""
        quz_reag_score__issues: List[str] = []
        if not self.score_summary_id:
            quz_reag_score__issues.append("QUZ-reag-06: missing score_summary_id")
        if self.elapsed_sec_reag < 25.0 or self.elapsed_sec_reag > 64.0:
            quz_reag_score__issues.append(f"QUZ-reag-06: elapsed_sec={self.elapsed_sec_reag} outside [25.0, 64.0]")
        if self.quizzes_reag_stage not in QUZ_REPORT_AGGREGATOR_STATES:
            quz_reag_score__issues.append(f"QUZ-reag-06: invalid stage {self.quizzes_reag_stage}")
        return len(quz_reag_score__issues) == 0, quz_reag_score__issues


class QuizzesReportAggregatorScoreSummaryProcessor:
    """Analytical Report Aggregator processor for ScoreSummary within Quizzes (QUZ)."""

    QUZ_SCORE_SUMMARY_LIMIT = 64
    QUZ_SCORE_SUMMARY_FACTOR = 1.64

    def __init__(self):
        self._quz_reag_score__registry: Dict[str, QuizzesReportAggregatorScoreSummaryRecord] = {}
        self._quz_reag_score__audit: List[str] = []

    def upsert_score_summary_reag(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesReportAggregatorScoreSummaryRecord:
        """Create or update ScoreSummary record with elapsed_sec in report_aggregator."""
        quz_reag_score__rec = QuizzesReportAggregatorScoreSummaryRecord(
            score_summary_id=rec_id,
            quizzes_reag_stage=stage,
            elapsed_sec_reag=float(value),
        )
        self._quz_reag_score__registry[rec_id] = quz_reag_score__rec
        self._quz_reag_score__audit.append(f"QUZ:reag:ScoreSummary:{rec_id}={value:.2f}")
        return quz_reag_score__rec

    def smooth_score_summary_series(self, quz_reag_score__series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over ScoreSummary elapsed_sec time series."""
        if not quz_reag_score__series:
            return {"entity": "ScoreSummary", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        quz_reag_score__ema = quz_reag_score__series[0] * self.QUZ_SCORE_SUMMARY_FACTOR
        quz_reag_score__prev = quz_reag_score__ema
        for quz_reag_score__pt in quz_reag_score__series[1:]:
            quz_reag_score__prev = quz_reag_score__ema
            quz_reag_score__adj = (quz_reag_score__pt * self.QUZ_SCORE_SUMMARY_FACTOR) + 1.4
            quz_reag_score__ema = (alpha * quz_reag_score__adj) + ((1.0 - alpha) * quz_reag_score__ema)
        return {
            "entity": "ScoreSummary",
            "metric": "elapsed_sec",
            "ema": round(quz_reag_score__ema, 4),
            "slope": round(quz_reag_score__ema - quz_reag_score__prev, 4),
        }

    def filter_score_summary_above_reag(self, min_elapsed_sec: float = 42.5) -> List[QuizzesReportAggregatorScoreSummaryRecord]:
        """Return ScoreSummary records in report_aggregator where elapsed_sec_reag >= threshold."""
        return [r for r in self._quz_reag_score__registry.values() if r.elapsed_sec_reag >= min_elapsed_sec]

    def export_score_summary_snapshot_reag(self) -> str:
        """Serialize ScoreSummary report_aggregator registry state as JSON snapshot."""
        quz_reag_score__rows = [
            {
                "id": r.score_summary_id,
                "stage": r.quizzes_reag_stage,
                "elapsed_sec": r.elapsed_sec_reag,
                "score": r.compute_score_summary_score_reag(),
            }
            for r in self._quz_reag_score__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "report_aggregator", "entity": "ScoreSummary", "rows": quz_reag_score__rows}, indent=2)
