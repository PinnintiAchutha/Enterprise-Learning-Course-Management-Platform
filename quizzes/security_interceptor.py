"""Enterprise LMS Quizzes: Security Boundary Interceptor.

Domain Code: QUZ | Module: quizzes.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for TimedAttempt, AdaptiveStep, and ShuffleSeed.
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

QUZ_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
QUZ_SECURITY_INTERCEPTOR_SEED = 375
QUZ_SECURITY_INTERCEPTOR_STATES = ('STARTED', 'PAUSED', 'SUBMITTED', 'GRADED')
QUZ_SECURITY_INTERCEPTOR_METRICS = ('theta_est', 'elapsed_sec', 'accuracy_pct', 'item_entropy')


@dataclass
class QuizzesSecurityInterceptorDescriptor:
    """Typed descriptor for Quizzes TimedAttempt (QUZ)."""
    quizzes_uid: str = field(default_factory=lambda: f"QUZ-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TimedAttempt"
    lifecycle_state: str = "STARTED"
    theta_est: float = 0.5
    elapsed_sec: float = 1.75
    accuracy_pct: float = 25.0
    item_entropy: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["quizzes", "quz", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_quz(self) -> str:
        """Generate deterministic SHA-256 signature for TimedAttempt."""
        raw_str = f"{self.quizzes_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.theta_est:.4f}|quz_security_interceptor_375"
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

class QuizzesSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Quizzes (QUZ)."""

    def __init__(self, capacity: float = 35.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._quizzes_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_timed_attempt_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for TimedAttempt actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._quizzes_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._quizzes_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._quizzes_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_adaptive_step_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from AdaptiveStep input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class QuizzesSecurityInterceptorTimedAttemptRecord:
    """Security Boundary Interceptor record for TimedAttempt in Quizzes (QUZ)."""
    timed_attempt_id: str
    quizzes_sein_stage: str = "STARTED"
    theta_est_sein: float = 5.4
    quz_sein_timed__tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "timed_attempt"])
    quz_sein_timed__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timed_attempt_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted theta_est score for TimedAttempt."""
        quz_sein_timed__raw = (self.theta_est_sein * weight) + 4.4
        quz_sein_timed__clamped = max(1.0, min(125.0, quz_sein_timed__raw))
        return round(quz_sein_timed__clamped, 4)

    def validate_timed_attempt_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TimedAttempt security_interceptor invariants and theta_est bounds [1.0, 125.0]."""
        quz_sein_timed__issues: List[str] = []
        if not self.timed_attempt_id:
            quz_sein_timed__issues.append("QUZ-sein-01: missing timed_attempt_id")
        if self.theta_est_sein < 1.0 or self.theta_est_sein > 125.0:
            quz_sein_timed__issues.append(f"QUZ-sein-01: theta_est={self.theta_est_sein} outside [1.0, 125.0]")
        if self.quizzes_sein_stage not in QUZ_SECURITY_INTERCEPTOR_STATES:
            quz_sein_timed__issues.append(f"QUZ-sein-01: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_timed__issues) == 0, quz_sein_timed__issues


class QuizzesSecurityInterceptorTimedAttemptProcessor:
    """Security Boundary Interceptor processor for TimedAttempt within Quizzes (QUZ)."""

    QUZ_TIMED_ATTEMPT_LIMIT = 125
    QUZ_TIMED_ATTEMPT_FACTOR = 1.35

    def __init__(self):
        self._quz_sein_timed__registry: Dict[str, QuizzesSecurityInterceptorTimedAttemptRecord] = {}
        self._quz_sein_timed__audit: List[str] = []

    def upsert_timed_attempt_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesSecurityInterceptorTimedAttemptRecord:
        """Create or update TimedAttempt record with theta_est in security_interceptor."""
        quz_sein_timed__rec = QuizzesSecurityInterceptorTimedAttemptRecord(
            timed_attempt_id=rec_id,
            quizzes_sein_stage=stage,
            theta_est_sein=float(value),
        )
        self._quz_sein_timed__registry[rec_id] = quz_sein_timed__rec
        self._quz_sein_timed__audit.append(f"QUZ:sein:TimedAttempt:{rec_id}={value:.2f}")
        return quz_sein_timed__rec

    def entropy_timed_attempt_buckets(self, quz_sein_timed__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TimedAttempt."""
        if not quz_sein_timed__points:
            return {"entity": "TimedAttempt", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        quz_sein_timed__lo, quz_sein_timed__hi = min(quz_sein_timed__points), max(quz_sein_timed__points)
        quz_sein_timed__span = (quz_sein_timed__hi - quz_sein_timed__lo) or 1.0
        quz_sein_timed__hist = [0] * bins
        for quz_sein_timed__p in quz_sein_timed__points:
            quz_sein_timed__bi = min(bins - 1, int(((quz_sein_timed__p - quz_sein_timed__lo) / quz_sein_timed__span) * bins))
            quz_sein_timed__hist[quz_sein_timed__bi] += 1
        quz_sein_timed__tot = float(len(quz_sein_timed__points))
        quz_sein_timed__ent = -sum((c / quz_sein_timed__tot) * math.log2(c / quz_sein_timed__tot) for c in quz_sein_timed__hist if c > 0)
        return {
            "entity": "TimedAttempt",
            "bins": quz_sein_timed__hist,
            "entropy": round(quz_sein_timed__ent, 4),
        }

    def filter_timed_attempt_above_sein(self, min_theta_est: float = 1.0) -> List[QuizzesSecurityInterceptorTimedAttemptRecord]:
        """Return TimedAttempt records in security_interceptor where theta_est_sein >= threshold."""
        return [r for r in self._quz_sein_timed__registry.values() if r.theta_est_sein >= min_theta_est]

    def export_timed_attempt_snapshot_sein(self) -> str:
        """Serialize TimedAttempt security_interceptor registry state as JSON snapshot."""
        quz_sein_timed__rows = [
            {
                "id": r.timed_attempt_id,
                "stage": r.quizzes_sein_stage,
                "theta_est": r.theta_est_sein,
                "score": r.compute_timed_attempt_score_sein(),
            }
            for r in self._quz_sein_timed__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "security_interceptor", "entity": "TimedAttempt", "rows": quz_sein_timed__rows}, indent=2)

@dataclass
class QuizzesSecurityInterceptorAdaptiveStepRecord:
    """Security Boundary Interceptor record for AdaptiveStep in Quizzes (QUZ)."""
    adaptive_step_id: str
    quizzes_sein_stage: str = "PAUSED"
    elapsed_sec_sein: float = 16.3
    quz_sein_adapti_tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "adaptive_step"])
    quz_sein_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_step_score_sein(self, weight: float = 1.52) -> float:
        """Evaluate sein weighted elapsed_sec score for AdaptiveStep."""
        quz_sein_adapti_raw = (self.elapsed_sec_sein * weight) + 4.3
        quz_sein_adapti_clamped = max(12.0, min(154.0, quz_sein_adapti_raw))
        return round(quz_sein_adapti_clamped, 4)

    def validate_adaptive_step_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveStep security_interceptor invariants and elapsed_sec bounds [12.0, 154.0]."""
        quz_sein_adapti_issues: List[str] = []
        if not self.adaptive_step_id:
            quz_sein_adapti_issues.append("QUZ-sein-02: missing adaptive_step_id")
        if self.elapsed_sec_sein < 12.0 or self.elapsed_sec_sein > 154.0:
            quz_sein_adapti_issues.append(f"QUZ-sein-02: elapsed_sec={self.elapsed_sec_sein} outside [12.0, 154.0]")
        if self.quizzes_sein_stage not in QUZ_SECURITY_INTERCEPTOR_STATES:
            quz_sein_adapti_issues.append(f"QUZ-sein-02: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_adapti_issues) == 0, quz_sein_adapti_issues


class QuizzesSecurityInterceptorAdaptiveStepProcessor:
    """Security Boundary Interceptor processor for AdaptiveStep within Quizzes (QUZ)."""

    QUZ_ADAPTIVE_STEP_LIMIT = 154
    QUZ_ADAPTIVE_STEP_FACTOR = 1.52

    def __init__(self):
        self._quz_sein_adapti_registry: Dict[str, QuizzesSecurityInterceptorAdaptiveStepRecord] = {}
        self._quz_sein_adapti_audit: List[str] = []

    def upsert_adaptive_step_sein(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesSecurityInterceptorAdaptiveStepRecord:
        """Create or update AdaptiveStep record with elapsed_sec in security_interceptor."""
        quz_sein_adapti_rec = QuizzesSecurityInterceptorAdaptiveStepRecord(
            adaptive_step_id=rec_id,
            quizzes_sein_stage=stage,
            elapsed_sec_sein=float(value),
        )
        self._quz_sein_adapti_registry[rec_id] = quz_sein_adapti_rec
        self._quz_sein_adapti_audit.append(f"QUZ:sein:AdaptiveStep:{rec_id}={value:.2f}")
        return quz_sein_adapti_rec

    def evaluate_adaptive_step_cohort(self, quz_sein_adapti_samples: List[float]) -> Dict[str, Any]:
        """Compute AdaptiveStep cohort dispersion and z-score outlier count."""
        if not quz_sein_adapti_samples:
            return {"entity": "AdaptiveStep", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        quz_sein_adapti_scaled = [round((v * self.QUZ_ADAPTIVE_STEP_FACTOR) + 4.3, 4) for v in quz_sein_adapti_samples]
        quz_sein_adapti_n = len(quz_sein_adapti_scaled)
        quz_sein_adapti_mean = sum(quz_sein_adapti_scaled) / float(quz_sein_adapti_n)
        quz_sein_adapti_var = sum((x - quz_sein_adapti_mean) ** 2 for x in quz_sein_adapti_scaled) / float(quz_sein_adapti_n)
        quz_sein_adapti_std = math.sqrt(quz_sein_adapti_var) or 1e-6
        quz_sein_adapti_outliers = sum(1 for x in quz_sein_adapti_scaled if abs(x - quz_sein_adapti_mean) > 2.0 * quz_sein_adapti_std)
        return {
            "entity": "AdaptiveStep",
            "metric": "elapsed_sec",
            "count": quz_sein_adapti_n,
            "mean": round(quz_sein_adapti_mean, 4),
            "std_dev": round(quz_sein_adapti_std, 4),
            "outliers": quz_sein_adapti_outliers,
        }

    def filter_adaptive_step_above_sein(self, min_elapsed_sec: float = 15.5) -> List[QuizzesSecurityInterceptorAdaptiveStepRecord]:
        """Return AdaptiveStep records in security_interceptor where elapsed_sec_sein >= threshold."""
        return [r for r in self._quz_sein_adapti_registry.values() if r.elapsed_sec_sein >= min_elapsed_sec]

    def export_adaptive_step_snapshot_sein(self) -> str:
        """Serialize AdaptiveStep security_interceptor registry state as JSON snapshot."""
        quz_sein_adapti_rows = [
            {
                "id": r.adaptive_step_id,
                "stage": r.quizzes_sein_stage,
                "elapsed_sec": r.elapsed_sec_sein,
                "score": r.compute_adaptive_step_score_sein(),
            }
            for r in self._quz_sein_adapti_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "security_interceptor", "entity": "AdaptiveStep", "rows": quz_sein_adapti_rows}, indent=2)

@dataclass
class QuizzesSecurityInterceptorShuffleSeedRecord:
    """Security Boundary Interceptor record for ShuffleSeed in Quizzes (QUZ)."""
    shuffle_seed_id: str
    quizzes_sein_stage: str = "SUBMITTED"
    accuracy_pct_sein: float = 27.2
    quz_sein_shuffl_tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "shuffle_seed"])
    quz_sein_shuffl_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_shuffle_seed_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted accuracy_pct score for ShuffleSeed."""
        quz_sein_shuffl_raw = (self.accuracy_pct_sein * weight) + 4.2
        quz_sein_shuffl_clamped = max(23.0, min(183.0, quz_sein_shuffl_raw))
        return round(quz_sein_shuffl_clamped, 4)

    def validate_shuffle_seed_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ShuffleSeed security_interceptor invariants and accuracy_pct bounds [23.0, 183.0]."""
        quz_sein_shuffl_issues: List[str] = []
        if not self.shuffle_seed_id:
            quz_sein_shuffl_issues.append("QUZ-sein-03: missing shuffle_seed_id")
        if self.accuracy_pct_sein < 23.0 or self.accuracy_pct_sein > 183.0:
            quz_sein_shuffl_issues.append(f"QUZ-sein-03: accuracy_pct={self.accuracy_pct_sein} outside [23.0, 183.0]")
        if self.quizzes_sein_stage not in QUZ_SECURITY_INTERCEPTOR_STATES:
            quz_sein_shuffl_issues.append(f"QUZ-sein-03: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_shuffl_issues) == 0, quz_sein_shuffl_issues


class QuizzesSecurityInterceptorShuffleSeedProcessor:
    """Security Boundary Interceptor processor for ShuffleSeed within Quizzes (QUZ)."""

    QUZ_SHUFFLE_SEED_LIMIT = 183
    QUZ_SHUFFLE_SEED_FACTOR = 1.69

    def __init__(self):
        self._quz_sein_shuffl_registry: Dict[str, QuizzesSecurityInterceptorShuffleSeedRecord] = {}
        self._quz_sein_shuffl_audit: List[str] = []

    def upsert_shuffle_seed_sein(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> QuizzesSecurityInterceptorShuffleSeedRecord:
        """Create or update ShuffleSeed record with accuracy_pct in security_interceptor."""
        quz_sein_shuffl_rec = QuizzesSecurityInterceptorShuffleSeedRecord(
            shuffle_seed_id=rec_id,
            quizzes_sein_stage=stage,
            accuracy_pct_sein=float(value),
        )
        self._quz_sein_shuffl_registry[rec_id] = quz_sein_shuffl_rec
        self._quz_sein_shuffl_audit.append(f"QUZ:sein:ShuffleSeed:{rec_id}={value:.2f}")
        return quz_sein_shuffl_rec

    def smooth_shuffle_seed_series(self, quz_sein_shuffl_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over ShuffleSeed accuracy_pct time series."""
        if not quz_sein_shuffl_series:
            return {"entity": "ShuffleSeed", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        quz_sein_shuffl_ema = quz_sein_shuffl_series[0] * self.QUZ_SHUFFLE_SEED_FACTOR
        quz_sein_shuffl_prev = quz_sein_shuffl_ema
        for quz_sein_shuffl_pt in quz_sein_shuffl_series[1:]:
            quz_sein_shuffl_prev = quz_sein_shuffl_ema
            quz_sein_shuffl_adj = (quz_sein_shuffl_pt * self.QUZ_SHUFFLE_SEED_FACTOR) + 4.2
            quz_sein_shuffl_ema = (alpha * quz_sein_shuffl_adj) + ((1.0 - alpha) * quz_sein_shuffl_ema)
        return {
            "entity": "ShuffleSeed",
            "metric": "accuracy_pct",
            "ema": round(quz_sein_shuffl_ema, 4),
            "slope": round(quz_sein_shuffl_ema - quz_sein_shuffl_prev, 4),
        }

    def filter_shuffle_seed_above_sein(self, min_accuracy_pct: float = 30.0) -> List[QuizzesSecurityInterceptorShuffleSeedRecord]:
        """Return ShuffleSeed records in security_interceptor where accuracy_pct_sein >= threshold."""
        return [r for r in self._quz_sein_shuffl_registry.values() if r.accuracy_pct_sein >= min_accuracy_pct]

    def export_shuffle_seed_snapshot_sein(self) -> str:
        """Serialize ShuffleSeed security_interceptor registry state as JSON snapshot."""
        quz_sein_shuffl_rows = [
            {
                "id": r.shuffle_seed_id,
                "stage": r.quizzes_sein_stage,
                "accuracy_pct": r.accuracy_pct_sein,
                "score": r.compute_shuffle_seed_score_sein(),
            }
            for r in self._quz_sein_shuffl_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "security_interceptor", "entity": "ShuffleSeed", "rows": quz_sein_shuffl_rows}, indent=2)

@dataclass
class QuizzesSecurityInterceptorAnswerSheetRecord:
    """Security Boundary Interceptor record for AnswerSheet in Quizzes (QUZ)."""
    answer_sheet_id: str
    quizzes_sein_stage: str = "GRADED"
    item_entropy_sein: float = 13.1
    quz_sein_answer_tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "answer_sheet"])
    quz_sein_answer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_answer_sheet_score_sein(self, weight: float = 1.01) -> float:
        """Evaluate sein weighted item_entropy score for AnswerSheet."""
        quz_sein_answer_raw = (self.item_entropy_sein * weight) + 4.1
        quz_sein_answer_clamped = max(9.0, min(62.0, quz_sein_answer_raw))
        return round(quz_sein_answer_clamped, 4)

    def validate_answer_sheet_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AnswerSheet security_interceptor invariants and item_entropy bounds [9.0, 62.0]."""
        quz_sein_answer_issues: List[str] = []
        if not self.answer_sheet_id:
            quz_sein_answer_issues.append("QUZ-sein-04: missing answer_sheet_id")
        if self.item_entropy_sein < 9.0 or self.item_entropy_sein > 62.0:
            quz_sein_answer_issues.append(f"QUZ-sein-04: item_entropy={self.item_entropy_sein} outside [9.0, 62.0]")
        if self.quizzes_sein_stage not in QUZ_SECURITY_INTERCEPTOR_STATES:
            quz_sein_answer_issues.append(f"QUZ-sein-04: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_answer_issues) == 0, quz_sein_answer_issues


class QuizzesSecurityInterceptorAnswerSheetProcessor:
    """Security Boundary Interceptor processor for AnswerSheet within Quizzes (QUZ)."""

    QUZ_ANSWER_SHEET_LIMIT = 62
    QUZ_ANSWER_SHEET_FACTOR = 1.01

    def __init__(self):
        self._quz_sein_answer_registry: Dict[str, QuizzesSecurityInterceptorAnswerSheetRecord] = {}
        self._quz_sein_answer_audit: List[str] = []

    def upsert_answer_sheet_sein(self, rec_id: str, value: float, stage: str = "GRADED") -> QuizzesSecurityInterceptorAnswerSheetRecord:
        """Create or update AnswerSheet record with item_entropy in security_interceptor."""
        quz_sein_answer_rec = QuizzesSecurityInterceptorAnswerSheetRecord(
            answer_sheet_id=rec_id,
            quizzes_sein_stage=stage,
            item_entropy_sein=float(value),
        )
        self._quz_sein_answer_registry[rec_id] = quz_sein_answer_rec
        self._quz_sein_answer_audit.append(f"QUZ:sein:AnswerSheet:{rec_id}={value:.2f}")
        return quz_sein_answer_rec

    def quantiles_answer_sheet_band(self, quz_sein_answer_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AnswerSheet item_entropy."""
        if not quz_sein_answer_values:
            return {"entity": "AnswerSheet", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        quz_sein_answer_sorted = sorted(round(v * self.QUZ_ANSWER_SHEET_FACTOR + 4.1, 4) for v in quz_sein_answer_values)
        quz_sein_answer_k = len(quz_sein_answer_sorted) - 1
        quz_sein_answer_p25 = quz_sein_answer_sorted[int(0.25 * quz_sein_answer_k)]
        quz_sein_answer_p50 = quz_sein_answer_sorted[int(0.50 * quz_sein_answer_k)]
        quz_sein_answer_p90 = quz_sein_answer_sorted[int(0.90 * quz_sein_answer_k)]
        return {
            "entity": "AnswerSheet",
            "metric": "item_entropy",
            "p25": quz_sein_answer_p25,
            "p50": quz_sein_answer_p50,
            "p90": quz_sein_answer_p90,
        }

    def filter_answer_sheet_above_sein(self, min_item_entropy: float = 19.5) -> List[QuizzesSecurityInterceptorAnswerSheetRecord]:
        """Return AnswerSheet records in security_interceptor where item_entropy_sein >= threshold."""
        return [r for r in self._quz_sein_answer_registry.values() if r.item_entropy_sein >= min_item_entropy]

    def export_answer_sheet_snapshot_sein(self) -> str:
        """Serialize AnswerSheet security_interceptor registry state as JSON snapshot."""
        quz_sein_answer_rows = [
            {
                "id": r.answer_sheet_id,
                "stage": r.quizzes_sein_stage,
                "item_entropy": r.item_entropy_sein,
                "score": r.compute_answer_sheet_score_sein(),
            }
            for r in self._quz_sein_answer_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "security_interceptor", "entity": "AnswerSheet", "rows": quz_sein_answer_rows}, indent=2)

@dataclass
class QuizzesSecurityInterceptorGraceBufferRecord:
    """Security Boundary Interceptor record for GraceBuffer in Quizzes (QUZ)."""
    grace_buffer_id: str
    quizzes_sein_stage: str = "STARTED"
    theta_est_sein: float = 24.0
    quz_sein_grace__tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "grace_buffer"])
    quz_sein_grace__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grace_buffer_score_sein(self, weight: float = 1.18) -> float:
        """Evaluate sein weighted theta_est score for GraceBuffer."""
        quz_sein_grace__raw = (self.theta_est_sein * weight) + 4.0
        quz_sein_grace__clamped = max(20.0, min(91.0, quz_sein_grace__raw))
        return round(quz_sein_grace__clamped, 4)

    def validate_grace_buffer_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GraceBuffer security_interceptor invariants and theta_est bounds [20.0, 91.0]."""
        quz_sein_grace__issues: List[str] = []
        if not self.grace_buffer_id:
            quz_sein_grace__issues.append("QUZ-sein-05: missing grace_buffer_id")
        if self.theta_est_sein < 20.0 or self.theta_est_sein > 91.0:
            quz_sein_grace__issues.append(f"QUZ-sein-05: theta_est={self.theta_est_sein} outside [20.0, 91.0]")
        if self.quizzes_sein_stage not in QUZ_SECURITY_INTERCEPTOR_STATES:
            quz_sein_grace__issues.append(f"QUZ-sein-05: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_grace__issues) == 0, quz_sein_grace__issues


class QuizzesSecurityInterceptorGraceBufferProcessor:
    """Security Boundary Interceptor processor for GraceBuffer within Quizzes (QUZ)."""

    QUZ_GRACE_BUFFER_LIMIT = 91
    QUZ_GRACE_BUFFER_FACTOR = 1.18

    def __init__(self):
        self._quz_sein_grace__registry: Dict[str, QuizzesSecurityInterceptorGraceBufferRecord] = {}
        self._quz_sein_grace__audit: List[str] = []

    def upsert_grace_buffer_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesSecurityInterceptorGraceBufferRecord:
        """Create or update GraceBuffer record with theta_est in security_interceptor."""
        quz_sein_grace__rec = QuizzesSecurityInterceptorGraceBufferRecord(
            grace_buffer_id=rec_id,
            quizzes_sein_stage=stage,
            theta_est_sein=float(value),
        )
        self._quz_sein_grace__registry[rec_id] = quz_sein_grace__rec
        self._quz_sein_grace__audit.append(f"QUZ:sein:GraceBuffer:{rec_id}={value:.2f}")
        return quz_sein_grace__rec

    def audit_grace_buffer_drift(self, quz_sein_grace__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GraceBuffer threshold drift and integrity digest."""
        quz_sein_grace__breaches = [x for x in quz_sein_grace__obs if x < 20.0 or x > 91.0]
        quz_sein_grace__digest_src = f"QUZ:sein:GraceBuffer:{len(quz_sein_grace__obs)}:{len(quz_sein_grace__breaches)}"
        quz_sein_grace__digest = hashlib.sha256(quz_sein_grace__digest_src.encode("utf-8")).hexdigest()[:16]
        quz_sein_grace__ratio = round(len(quz_sein_grace__breaches) / float(len(quz_sein_grace__obs)), 4) if quz_sein_grace__obs else 0.0
        return {
            "entity": "GraceBuffer",
            "total": len(quz_sein_grace__obs),
            "breaches": len(quz_sein_grace__breaches),
            "breach_ratio": quz_sein_grace__ratio,
            "digest": quz_sein_grace__digest,
        }

    def filter_grace_buffer_above_sein(self, min_theta_est: float = 34.0) -> List[QuizzesSecurityInterceptorGraceBufferRecord]:
        """Return GraceBuffer records in security_interceptor where theta_est_sein >= threshold."""
        return [r for r in self._quz_sein_grace__registry.values() if r.theta_est_sein >= min_theta_est]

    def export_grace_buffer_snapshot_sein(self) -> str:
        """Serialize GraceBuffer security_interceptor registry state as JSON snapshot."""
        quz_sein_grace__rows = [
            {
                "id": r.grace_buffer_id,
                "stage": r.quizzes_sein_stage,
                "theta_est": r.theta_est_sein,
                "score": r.compute_grace_buffer_score_sein(),
            }
            for r in self._quz_sein_grace__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "security_interceptor", "entity": "GraceBuffer", "rows": quz_sein_grace__rows}, indent=2)

@dataclass
class QuizzesSecurityInterceptorScoreSummaryRecord:
    """Security Boundary Interceptor record for ScoreSummary in Quizzes (QUZ)."""
    score_summary_id: str
    quizzes_sein_stage: str = "PAUSED"
    elapsed_sec_sein: float = 9.9
    quz_sein_score__tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "score_summary"])
    quz_sein_score__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_score_summary_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted elapsed_sec score for ScoreSummary."""
        quz_sein_score__raw = (self.elapsed_sec_sein * weight) + 3.9
        quz_sein_score__clamped = max(6.0, min(120.0, quz_sein_score__raw))
        return round(quz_sein_score__clamped, 4)

    def validate_score_summary_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScoreSummary security_interceptor invariants and elapsed_sec bounds [6.0, 120.0]."""
        quz_sein_score__issues: List[str] = []
        if not self.score_summary_id:
            quz_sein_score__issues.append("QUZ-sein-06: missing score_summary_id")
        if self.elapsed_sec_sein < 6.0 or self.elapsed_sec_sein > 120.0:
            quz_sein_score__issues.append(f"QUZ-sein-06: elapsed_sec={self.elapsed_sec_sein} outside [6.0, 120.0]")
        if self.quizzes_sein_stage not in QUZ_SECURITY_INTERCEPTOR_STATES:
            quz_sein_score__issues.append(f"QUZ-sein-06: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_score__issues) == 0, quz_sein_score__issues


class QuizzesSecurityInterceptorScoreSummaryProcessor:
    """Security Boundary Interceptor processor for ScoreSummary within Quizzes (QUZ)."""

    QUZ_SCORE_SUMMARY_LIMIT = 120
    QUZ_SCORE_SUMMARY_FACTOR = 1.35

    def __init__(self):
        self._quz_sein_score__registry: Dict[str, QuizzesSecurityInterceptorScoreSummaryRecord] = {}
        self._quz_sein_score__audit: List[str] = []

    def upsert_score_summary_sein(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesSecurityInterceptorScoreSummaryRecord:
        """Create or update ScoreSummary record with elapsed_sec in security_interceptor."""
        quz_sein_score__rec = QuizzesSecurityInterceptorScoreSummaryRecord(
            score_summary_id=rec_id,
            quizzes_sein_stage=stage,
            elapsed_sec_sein=float(value),
        )
        self._quz_sein_score__registry[rec_id] = quz_sein_score__rec
        self._quz_sein_score__audit.append(f"QUZ:sein:ScoreSummary:{rec_id}={value:.2f}")
        return quz_sein_score__rec

    def entropy_score_summary_buckets(self, quz_sein_score__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ScoreSummary."""
        if not quz_sein_score__points:
            return {"entity": "ScoreSummary", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        quz_sein_score__lo, quz_sein_score__hi = min(quz_sein_score__points), max(quz_sein_score__points)
        quz_sein_score__span = (quz_sein_score__hi - quz_sein_score__lo) or 1.0
        quz_sein_score__hist = [0] * bins
        for quz_sein_score__p in quz_sein_score__points:
            quz_sein_score__bi = min(bins - 1, int(((quz_sein_score__p - quz_sein_score__lo) / quz_sein_score__span) * bins))
            quz_sein_score__hist[quz_sein_score__bi] += 1
        quz_sein_score__tot = float(len(quz_sein_score__points))
        quz_sein_score__ent = -sum((c / quz_sein_score__tot) * math.log2(c / quz_sein_score__tot) for c in quz_sein_score__hist if c > 0)
        return {
            "entity": "ScoreSummary",
            "bins": quz_sein_score__hist,
            "entropy": round(quz_sein_score__ent, 4),
        }

    def filter_score_summary_above_sein(self, min_elapsed_sec: float = 23.5) -> List[QuizzesSecurityInterceptorScoreSummaryRecord]:
        """Return ScoreSummary records in security_interceptor where elapsed_sec_sein >= threshold."""
        return [r for r in self._quz_sein_score__registry.values() if r.elapsed_sec_sein >= min_elapsed_sec]

    def export_score_summary_snapshot_sein(self) -> str:
        """Serialize ScoreSummary security_interceptor registry state as JSON snapshot."""
        quz_sein_score__rows = [
            {
                "id": r.score_summary_id,
                "stage": r.quizzes_sein_stage,
                "elapsed_sec": r.elapsed_sec_sein,
                "score": r.compute_score_summary_score_sein(),
            }
            for r in self._quz_sein_score__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "security_interceptor", "entity": "ScoreSummary", "rows": quz_sein_score__rows}, indent=2)
