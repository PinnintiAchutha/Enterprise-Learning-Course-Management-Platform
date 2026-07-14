"""Enterprise LMS Quizzes: Full-Text Search Indexer.

Domain Code: QUZ | Module: quizzes.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for TimedAttempt, AdaptiveStep, and ShuffleSeed.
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

QUZ_SEARCH_INDEXER_VERSION = "2.6.2"
QUZ_SEARCH_INDEXER_SEED = 382
QUZ_SEARCH_INDEXER_STATES = ('STARTED', 'PAUSED', 'SUBMITTED', 'GRADED')
QUZ_SEARCH_INDEXER_METRICS = ('theta_est', 'elapsed_sec', 'accuracy_pct', 'item_entropy')


@dataclass
class QuizzesSearchIndexerDescriptor:
    """Typed descriptor for Quizzes TimedAttempt (QUZ)."""
    quizzes_uid: str = field(default_factory=lambda: f"QUZ-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TimedAttempt"
    lifecycle_state: str = "STARTED"
    theta_est: float = 0.57
    elapsed_sec: float = 2.1
    accuracy_pct: float = 32.0
    item_entropy: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["quizzes", "quz", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_quz(self) -> str:
        """Generate deterministic SHA-256 signature for TimedAttempt."""
        raw_str = f"{self.quizzes_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.theta_est:.4f}|quz_search_indexer_382"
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

class QuizzesSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Quizzes (QUZ)."""

    def __init__(self):
        self._quizzes_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_quz(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_timed_attempt(self, doc_id: str, text: str) -> int:
        """Index TimedAttempt document text into inverted postings."""
        tokens = self._tokenize_quz(text)
        self._quizzes_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_adaptive_step(self, query: str, limit: int = 17) -> List[Tuple[str, float]]:
        """Rank matching AdaptiveStep documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_quz(query)
        n_docs = len(self._quizzes_docs)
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
class QuizzesSearchIndexerTimedAttemptRecord:
    """Full-Text Search Indexer record for TimedAttempt in Quizzes (QUZ)."""
    timed_attempt_id: str
    quizzes_sein_stage: str = "STARTED"
    theta_est_sein: float = 9.8
    quz_sein_timed__tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "timed_attempt"])
    quz_sein_timed__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timed_attempt_score_sein(self, weight: float = 1.42) -> float:
        """Evaluate sein weighted theta_est score for TimedAttempt."""
        quz_sein_timed__raw = (self.theta_est_sein * weight) + 1.8
        quz_sein_timed__clamped = max(8.0, min(132.0, quz_sein_timed__raw))
        return round(quz_sein_timed__clamped, 4)

    def validate_timed_attempt_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TimedAttempt search_indexer invariants and theta_est bounds [8.0, 132.0]."""
        quz_sein_timed__issues: List[str] = []
        if not self.timed_attempt_id:
            quz_sein_timed__issues.append("QUZ-sein-01: missing timed_attempt_id")
        if self.theta_est_sein < 8.0 or self.theta_est_sein > 132.0:
            quz_sein_timed__issues.append(f"QUZ-sein-01: theta_est={self.theta_est_sein} outside [8.0, 132.0]")
        if self.quizzes_sein_stage not in QUZ_SEARCH_INDEXER_STATES:
            quz_sein_timed__issues.append(f"QUZ-sein-01: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_timed__issues) == 0, quz_sein_timed__issues


class QuizzesSearchIndexerTimedAttemptProcessor:
    """Full-Text Search Indexer processor for TimedAttempt within Quizzes (QUZ)."""

    QUZ_TIMED_ATTEMPT_LIMIT = 132
    QUZ_TIMED_ATTEMPT_FACTOR = 1.42

    def __init__(self):
        self._quz_sein_timed__registry: Dict[str, QuizzesSearchIndexerTimedAttemptRecord] = {}
        self._quz_sein_timed__audit: List[str] = []

    def upsert_timed_attempt_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesSearchIndexerTimedAttemptRecord:
        """Create or update TimedAttempt record with theta_est in search_indexer."""
        quz_sein_timed__rec = QuizzesSearchIndexerTimedAttemptRecord(
            timed_attempt_id=rec_id,
            quizzes_sein_stage=stage,
            theta_est_sein=float(value),
        )
        self._quz_sein_timed__registry[rec_id] = quz_sein_timed__rec
        self._quz_sein_timed__audit.append(f"QUZ:sein:TimedAttempt:{rec_id}={value:.2f}")
        return quz_sein_timed__rec

    def evaluate_timed_attempt_cohort(self, quz_sein_timed__samples: List[float]) -> Dict[str, Any]:
        """Compute TimedAttempt cohort dispersion and z-score outlier count."""
        if not quz_sein_timed__samples:
            return {"entity": "TimedAttempt", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        quz_sein_timed__scaled = [round((v * self.QUZ_TIMED_ATTEMPT_FACTOR) + 1.8, 4) for v in quz_sein_timed__samples]
        quz_sein_timed__n = len(quz_sein_timed__scaled)
        quz_sein_timed__mean = sum(quz_sein_timed__scaled) / float(quz_sein_timed__n)
        quz_sein_timed__var = sum((x - quz_sein_timed__mean) ** 2 for x in quz_sein_timed__scaled) / float(quz_sein_timed__n)
        quz_sein_timed__std = math.sqrt(quz_sein_timed__var) or 1e-6
        quz_sein_timed__outliers = sum(1 for x in quz_sein_timed__scaled if abs(x - quz_sein_timed__mean) > 2.0 * quz_sein_timed__std)
        return {
            "entity": "TimedAttempt",
            "metric": "theta_est",
            "count": quz_sein_timed__n,
            "mean": round(quz_sein_timed__mean, 4),
            "std_dev": round(quz_sein_timed__std, 4),
            "outliers": quz_sein_timed__outliers,
        }

    def filter_timed_attempt_above_sein(self, min_theta_est: float = 8.0) -> List[QuizzesSearchIndexerTimedAttemptRecord]:
        """Return TimedAttempt records in search_indexer where theta_est_sein >= threshold."""
        return [r for r in self._quz_sein_timed__registry.values() if r.theta_est_sein >= min_theta_est]

    def export_timed_attempt_snapshot_sein(self) -> str:
        """Serialize TimedAttempt search_indexer registry state as JSON snapshot."""
        quz_sein_timed__rows = [
            {
                "id": r.timed_attempt_id,
                "stage": r.quizzes_sein_stage,
                "theta_est": r.theta_est_sein,
                "score": r.compute_timed_attempt_score_sein(),
            }
            for r in self._quz_sein_timed__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "search_indexer", "entity": "TimedAttempt", "rows": quz_sein_timed__rows}, indent=2)

@dataclass
class QuizzesSearchIndexerAdaptiveStepRecord:
    """Full-Text Search Indexer record for AdaptiveStep in Quizzes (QUZ)."""
    adaptive_step_id: str
    quizzes_sein_stage: str = "PAUSED"
    elapsed_sec_sein: float = 21.4
    quz_sein_adapti_tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "adaptive_step"])
    quz_sein_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_step_score_sein(self, weight: float = 1.59) -> float:
        """Evaluate sein weighted elapsed_sec score for AdaptiveStep."""
        quz_sein_adapti_raw = (self.elapsed_sec_sein * weight) + 2.4
        quz_sein_adapti_clamped = max(19.0, min(161.0, quz_sein_adapti_raw))
        return round(quz_sein_adapti_clamped, 4)

    def validate_adaptive_step_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveStep search_indexer invariants and elapsed_sec bounds [19.0, 161.0]."""
        quz_sein_adapti_issues: List[str] = []
        if not self.adaptive_step_id:
            quz_sein_adapti_issues.append("QUZ-sein-02: missing adaptive_step_id")
        if self.elapsed_sec_sein < 19.0 or self.elapsed_sec_sein > 161.0:
            quz_sein_adapti_issues.append(f"QUZ-sein-02: elapsed_sec={self.elapsed_sec_sein} outside [19.0, 161.0]")
        if self.quizzes_sein_stage not in QUZ_SEARCH_INDEXER_STATES:
            quz_sein_adapti_issues.append(f"QUZ-sein-02: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_adapti_issues) == 0, quz_sein_adapti_issues


class QuizzesSearchIndexerAdaptiveStepProcessor:
    """Full-Text Search Indexer processor for AdaptiveStep within Quizzes (QUZ)."""

    QUZ_ADAPTIVE_STEP_LIMIT = 161
    QUZ_ADAPTIVE_STEP_FACTOR = 1.59

    def __init__(self):
        self._quz_sein_adapti_registry: Dict[str, QuizzesSearchIndexerAdaptiveStepRecord] = {}
        self._quz_sein_adapti_audit: List[str] = []

    def upsert_adaptive_step_sein(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesSearchIndexerAdaptiveStepRecord:
        """Create or update AdaptiveStep record with elapsed_sec in search_indexer."""
        quz_sein_adapti_rec = QuizzesSearchIndexerAdaptiveStepRecord(
            adaptive_step_id=rec_id,
            quizzes_sein_stage=stage,
            elapsed_sec_sein=float(value),
        )
        self._quz_sein_adapti_registry[rec_id] = quz_sein_adapti_rec
        self._quz_sein_adapti_audit.append(f"QUZ:sein:AdaptiveStep:{rec_id}={value:.2f}")
        return quz_sein_adapti_rec

    def smooth_adaptive_step_series(self, quz_sein_adapti_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over AdaptiveStep elapsed_sec time series."""
        if not quz_sein_adapti_series:
            return {"entity": "AdaptiveStep", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        quz_sein_adapti_ema = quz_sein_adapti_series[0] * self.QUZ_ADAPTIVE_STEP_FACTOR
        quz_sein_adapti_prev = quz_sein_adapti_ema
        for quz_sein_adapti_pt in quz_sein_adapti_series[1:]:
            quz_sein_adapti_prev = quz_sein_adapti_ema
            quz_sein_adapti_adj = (quz_sein_adapti_pt * self.QUZ_ADAPTIVE_STEP_FACTOR) + 2.4
            quz_sein_adapti_ema = (alpha * quz_sein_adapti_adj) + ((1.0 - alpha) * quz_sein_adapti_ema)
        return {
            "entity": "AdaptiveStep",
            "metric": "elapsed_sec",
            "ema": round(quz_sein_adapti_ema, 4),
            "slope": round(quz_sein_adapti_ema - quz_sein_adapti_prev, 4),
        }

    def filter_adaptive_step_above_sein(self, min_elapsed_sec: float = 22.5) -> List[QuizzesSearchIndexerAdaptiveStepRecord]:
        """Return AdaptiveStep records in search_indexer where elapsed_sec_sein >= threshold."""
        return [r for r in self._quz_sein_adapti_registry.values() if r.elapsed_sec_sein >= min_elapsed_sec]

    def export_adaptive_step_snapshot_sein(self) -> str:
        """Serialize AdaptiveStep search_indexer registry state as JSON snapshot."""
        quz_sein_adapti_rows = [
            {
                "id": r.adaptive_step_id,
                "stage": r.quizzes_sein_stage,
                "elapsed_sec": r.elapsed_sec_sein,
                "score": r.compute_adaptive_step_score_sein(),
            }
            for r in self._quz_sein_adapti_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "search_indexer", "entity": "AdaptiveStep", "rows": quz_sein_adapti_rows}, indent=2)

@dataclass
class QuizzesSearchIndexerShuffleSeedRecord:
    """Full-Text Search Indexer record for ShuffleSeed in Quizzes (QUZ)."""
    shuffle_seed_id: str
    quizzes_sein_stage: str = "SUBMITTED"
    accuracy_pct_sein: float = 8.0
    quz_sein_shuffl_tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "shuffle_seed"])
    quz_sein_shuffl_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_shuffle_seed_score_sein(self, weight: float = 1.76) -> float:
        """Evaluate sein weighted accuracy_pct score for ShuffleSeed."""
        quz_sein_shuffl_raw = (self.accuracy_pct_sein * weight) + 3.0
        quz_sein_shuffl_clamped = max(5.0, min(190.0, quz_sein_shuffl_raw))
        return round(quz_sein_shuffl_clamped, 4)

    def validate_shuffle_seed_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ShuffleSeed search_indexer invariants and accuracy_pct bounds [5.0, 190.0]."""
        quz_sein_shuffl_issues: List[str] = []
        if not self.shuffle_seed_id:
            quz_sein_shuffl_issues.append("QUZ-sein-03: missing shuffle_seed_id")
        if self.accuracy_pct_sein < 5.0 or self.accuracy_pct_sein > 190.0:
            quz_sein_shuffl_issues.append(f"QUZ-sein-03: accuracy_pct={self.accuracy_pct_sein} outside [5.0, 190.0]")
        if self.quizzes_sein_stage not in QUZ_SEARCH_INDEXER_STATES:
            quz_sein_shuffl_issues.append(f"QUZ-sein-03: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_shuffl_issues) == 0, quz_sein_shuffl_issues


class QuizzesSearchIndexerShuffleSeedProcessor:
    """Full-Text Search Indexer processor for ShuffleSeed within Quizzes (QUZ)."""

    QUZ_SHUFFLE_SEED_LIMIT = 190
    QUZ_SHUFFLE_SEED_FACTOR = 1.76

    def __init__(self):
        self._quz_sein_shuffl_registry: Dict[str, QuizzesSearchIndexerShuffleSeedRecord] = {}
        self._quz_sein_shuffl_audit: List[str] = []

    def upsert_shuffle_seed_sein(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> QuizzesSearchIndexerShuffleSeedRecord:
        """Create or update ShuffleSeed record with accuracy_pct in search_indexer."""
        quz_sein_shuffl_rec = QuizzesSearchIndexerShuffleSeedRecord(
            shuffle_seed_id=rec_id,
            quizzes_sein_stage=stage,
            accuracy_pct_sein=float(value),
        )
        self._quz_sein_shuffl_registry[rec_id] = quz_sein_shuffl_rec
        self._quz_sein_shuffl_audit.append(f"QUZ:sein:ShuffleSeed:{rec_id}={value:.2f}")
        return quz_sein_shuffl_rec

    def quantiles_shuffle_seed_band(self, quz_sein_shuffl_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ShuffleSeed accuracy_pct."""
        if not quz_sein_shuffl_values:
            return {"entity": "ShuffleSeed", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        quz_sein_shuffl_sorted = sorted(round(v * self.QUZ_SHUFFLE_SEED_FACTOR + 3.0, 4) for v in quz_sein_shuffl_values)
        quz_sein_shuffl_k = len(quz_sein_shuffl_sorted) - 1
        quz_sein_shuffl_p25 = quz_sein_shuffl_sorted[int(0.25 * quz_sein_shuffl_k)]
        quz_sein_shuffl_p50 = quz_sein_shuffl_sorted[int(0.50 * quz_sein_shuffl_k)]
        quz_sein_shuffl_p90 = quz_sein_shuffl_sorted[int(0.90 * quz_sein_shuffl_k)]
        return {
            "entity": "ShuffleSeed",
            "metric": "accuracy_pct",
            "p25": quz_sein_shuffl_p25,
            "p50": quz_sein_shuffl_p50,
            "p90": quz_sein_shuffl_p90,
        }

    def filter_shuffle_seed_above_sein(self, min_accuracy_pct: float = 12.0) -> List[QuizzesSearchIndexerShuffleSeedRecord]:
        """Return ShuffleSeed records in search_indexer where accuracy_pct_sein >= threshold."""
        return [r for r in self._quz_sein_shuffl_registry.values() if r.accuracy_pct_sein >= min_accuracy_pct]

    def export_shuffle_seed_snapshot_sein(self) -> str:
        """Serialize ShuffleSeed search_indexer registry state as JSON snapshot."""
        quz_sein_shuffl_rows = [
            {
                "id": r.shuffle_seed_id,
                "stage": r.quizzes_sein_stage,
                "accuracy_pct": r.accuracy_pct_sein,
                "score": r.compute_shuffle_seed_score_sein(),
            }
            for r in self._quz_sein_shuffl_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "search_indexer", "entity": "ShuffleSeed", "rows": quz_sein_shuffl_rows}, indent=2)

@dataclass
class QuizzesSearchIndexerAnswerSheetRecord:
    """Full-Text Search Indexer record for AnswerSheet in Quizzes (QUZ)."""
    answer_sheet_id: str
    quizzes_sein_stage: str = "GRADED"
    item_entropy_sein: float = 19.6
    quz_sein_answer_tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "answer_sheet"])
    quz_sein_answer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_answer_sheet_score_sein(self, weight: float = 1.08) -> float:
        """Evaluate sein weighted item_entropy score for AnswerSheet."""
        quz_sein_answer_raw = (self.item_entropy_sein * weight) + 3.6
        quz_sein_answer_clamped = max(16.0, min(69.0, quz_sein_answer_raw))
        return round(quz_sein_answer_clamped, 4)

    def validate_answer_sheet_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AnswerSheet search_indexer invariants and item_entropy bounds [16.0, 69.0]."""
        quz_sein_answer_issues: List[str] = []
        if not self.answer_sheet_id:
            quz_sein_answer_issues.append("QUZ-sein-04: missing answer_sheet_id")
        if self.item_entropy_sein < 16.0 or self.item_entropy_sein > 69.0:
            quz_sein_answer_issues.append(f"QUZ-sein-04: item_entropy={self.item_entropy_sein} outside [16.0, 69.0]")
        if self.quizzes_sein_stage not in QUZ_SEARCH_INDEXER_STATES:
            quz_sein_answer_issues.append(f"QUZ-sein-04: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_answer_issues) == 0, quz_sein_answer_issues


class QuizzesSearchIndexerAnswerSheetProcessor:
    """Full-Text Search Indexer processor for AnswerSheet within Quizzes (QUZ)."""

    QUZ_ANSWER_SHEET_LIMIT = 69
    QUZ_ANSWER_SHEET_FACTOR = 1.08

    def __init__(self):
        self._quz_sein_answer_registry: Dict[str, QuizzesSearchIndexerAnswerSheetRecord] = {}
        self._quz_sein_answer_audit: List[str] = []

    def upsert_answer_sheet_sein(self, rec_id: str, value: float, stage: str = "GRADED") -> QuizzesSearchIndexerAnswerSheetRecord:
        """Create or update AnswerSheet record with item_entropy in search_indexer."""
        quz_sein_answer_rec = QuizzesSearchIndexerAnswerSheetRecord(
            answer_sheet_id=rec_id,
            quizzes_sein_stage=stage,
            item_entropy_sein=float(value),
        )
        self._quz_sein_answer_registry[rec_id] = quz_sein_answer_rec
        self._quz_sein_answer_audit.append(f"QUZ:sein:AnswerSheet:{rec_id}={value:.2f}")
        return quz_sein_answer_rec

    def audit_answer_sheet_drift(self, quz_sein_answer_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AnswerSheet threshold drift and integrity digest."""
        quz_sein_answer_breaches = [x for x in quz_sein_answer_obs if x < 16.0 or x > 69.0]
        quz_sein_answer_digest_src = f"QUZ:sein:AnswerSheet:{len(quz_sein_answer_obs)}:{len(quz_sein_answer_breaches)}"
        quz_sein_answer_digest = hashlib.sha256(quz_sein_answer_digest_src.encode("utf-8")).hexdigest()[:16]
        quz_sein_answer_ratio = round(len(quz_sein_answer_breaches) / float(len(quz_sein_answer_obs)), 4) if quz_sein_answer_obs else 0.0
        return {
            "entity": "AnswerSheet",
            "total": len(quz_sein_answer_obs),
            "breaches": len(quz_sein_answer_breaches),
            "breach_ratio": quz_sein_answer_ratio,
            "digest": quz_sein_answer_digest,
        }

    def filter_answer_sheet_above_sein(self, min_item_entropy: float = 26.5) -> List[QuizzesSearchIndexerAnswerSheetRecord]:
        """Return AnswerSheet records in search_indexer where item_entropy_sein >= threshold."""
        return [r for r in self._quz_sein_answer_registry.values() if r.item_entropy_sein >= min_item_entropy]

    def export_answer_sheet_snapshot_sein(self) -> str:
        """Serialize AnswerSheet search_indexer registry state as JSON snapshot."""
        quz_sein_answer_rows = [
            {
                "id": r.answer_sheet_id,
                "stage": r.quizzes_sein_stage,
                "item_entropy": r.item_entropy_sein,
                "score": r.compute_answer_sheet_score_sein(),
            }
            for r in self._quz_sein_answer_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "search_indexer", "entity": "AnswerSheet", "rows": quz_sein_answer_rows}, indent=2)

@dataclass
class QuizzesSearchIndexerGraceBufferRecord:
    """Full-Text Search Indexer record for GraceBuffer in Quizzes (QUZ)."""
    grace_buffer_id: str
    quizzes_sein_stage: str = "STARTED"
    theta_est_sein: float = 6.2
    quz_sein_grace__tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "grace_buffer"])
    quz_sein_grace__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grace_buffer_score_sein(self, weight: float = 1.25) -> float:
        """Evaluate sein weighted theta_est score for GraceBuffer."""
        quz_sein_grace__raw = (self.theta_est_sein * weight) + 4.2
        quz_sein_grace__clamped = max(2.0, min(98.0, quz_sein_grace__raw))
        return round(quz_sein_grace__clamped, 4)

    def validate_grace_buffer_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GraceBuffer search_indexer invariants and theta_est bounds [2.0, 98.0]."""
        quz_sein_grace__issues: List[str] = []
        if not self.grace_buffer_id:
            quz_sein_grace__issues.append("QUZ-sein-05: missing grace_buffer_id")
        if self.theta_est_sein < 2.0 or self.theta_est_sein > 98.0:
            quz_sein_grace__issues.append(f"QUZ-sein-05: theta_est={self.theta_est_sein} outside [2.0, 98.0]")
        if self.quizzes_sein_stage not in QUZ_SEARCH_INDEXER_STATES:
            quz_sein_grace__issues.append(f"QUZ-sein-05: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_grace__issues) == 0, quz_sein_grace__issues


class QuizzesSearchIndexerGraceBufferProcessor:
    """Full-Text Search Indexer processor for GraceBuffer within Quizzes (QUZ)."""

    QUZ_GRACE_BUFFER_LIMIT = 98
    QUZ_GRACE_BUFFER_FACTOR = 1.25

    def __init__(self):
        self._quz_sein_grace__registry: Dict[str, QuizzesSearchIndexerGraceBufferRecord] = {}
        self._quz_sein_grace__audit: List[str] = []

    def upsert_grace_buffer_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesSearchIndexerGraceBufferRecord:
        """Create or update GraceBuffer record with theta_est in search_indexer."""
        quz_sein_grace__rec = QuizzesSearchIndexerGraceBufferRecord(
            grace_buffer_id=rec_id,
            quizzes_sein_stage=stage,
            theta_est_sein=float(value),
        )
        self._quz_sein_grace__registry[rec_id] = quz_sein_grace__rec
        self._quz_sein_grace__audit.append(f"QUZ:sein:GraceBuffer:{rec_id}={value:.2f}")
        return quz_sein_grace__rec

    def entropy_grace_buffer_buckets(self, quz_sein_grace__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for GraceBuffer."""
        if not quz_sein_grace__points:
            return {"entity": "GraceBuffer", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        quz_sein_grace__lo, quz_sein_grace__hi = min(quz_sein_grace__points), max(quz_sein_grace__points)
        quz_sein_grace__span = (quz_sein_grace__hi - quz_sein_grace__lo) or 1.0
        quz_sein_grace__hist = [0] * bins
        for quz_sein_grace__p in quz_sein_grace__points:
            quz_sein_grace__bi = min(bins - 1, int(((quz_sein_grace__p - quz_sein_grace__lo) / quz_sein_grace__span) * bins))
            quz_sein_grace__hist[quz_sein_grace__bi] += 1
        quz_sein_grace__tot = float(len(quz_sein_grace__points))
        quz_sein_grace__ent = -sum((c / quz_sein_grace__tot) * math.log2(c / quz_sein_grace__tot) for c in quz_sein_grace__hist if c > 0)
        return {
            "entity": "GraceBuffer",
            "bins": quz_sein_grace__hist,
            "entropy": round(quz_sein_grace__ent, 4),
        }

    def filter_grace_buffer_above_sein(self, min_theta_est: float = 16.0) -> List[QuizzesSearchIndexerGraceBufferRecord]:
        """Return GraceBuffer records in search_indexer where theta_est_sein >= threshold."""
        return [r for r in self._quz_sein_grace__registry.values() if r.theta_est_sein >= min_theta_est]

    def export_grace_buffer_snapshot_sein(self) -> str:
        """Serialize GraceBuffer search_indexer registry state as JSON snapshot."""
        quz_sein_grace__rows = [
            {
                "id": r.grace_buffer_id,
                "stage": r.quizzes_sein_stage,
                "theta_est": r.theta_est_sein,
                "score": r.compute_grace_buffer_score_sein(),
            }
            for r in self._quz_sein_grace__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "search_indexer", "entity": "GraceBuffer", "rows": quz_sein_grace__rows}, indent=2)

@dataclass
class QuizzesSearchIndexerScoreSummaryRecord:
    """Full-Text Search Indexer record for ScoreSummary in Quizzes (QUZ)."""
    score_summary_id: str
    quizzes_sein_stage: str = "PAUSED"
    elapsed_sec_sein: float = 13.1
    quz_sein_score__tags: List[str] = field(default_factory=lambda: ["QUZ", "sein", "score_summary"])
    quz_sein_score__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_score_summary_score_sein(self, weight: float = 1.42) -> float:
        """Evaluate sein weighted elapsed_sec score for ScoreSummary."""
        quz_sein_score__raw = (self.elapsed_sec_sein * weight) + 0.1
        quz_sein_score__clamped = max(13.0, min(127.0, quz_sein_score__raw))
        return round(quz_sein_score__clamped, 4)

    def validate_score_summary_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScoreSummary search_indexer invariants and elapsed_sec bounds [13.0, 127.0]."""
        quz_sein_score__issues: List[str] = []
        if not self.score_summary_id:
            quz_sein_score__issues.append("QUZ-sein-06: missing score_summary_id")
        if self.elapsed_sec_sein < 13.0 or self.elapsed_sec_sein > 127.0:
            quz_sein_score__issues.append(f"QUZ-sein-06: elapsed_sec={self.elapsed_sec_sein} outside [13.0, 127.0]")
        if self.quizzes_sein_stage not in QUZ_SEARCH_INDEXER_STATES:
            quz_sein_score__issues.append(f"QUZ-sein-06: invalid stage {self.quizzes_sein_stage}")
        return len(quz_sein_score__issues) == 0, quz_sein_score__issues


class QuizzesSearchIndexerScoreSummaryProcessor:
    """Full-Text Search Indexer processor for ScoreSummary within Quizzes (QUZ)."""

    QUZ_SCORE_SUMMARY_LIMIT = 127
    QUZ_SCORE_SUMMARY_FACTOR = 1.42

    def __init__(self):
        self._quz_sein_score__registry: Dict[str, QuizzesSearchIndexerScoreSummaryRecord] = {}
        self._quz_sein_score__audit: List[str] = []

    def upsert_score_summary_sein(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesSearchIndexerScoreSummaryRecord:
        """Create or update ScoreSummary record with elapsed_sec in search_indexer."""
        quz_sein_score__rec = QuizzesSearchIndexerScoreSummaryRecord(
            score_summary_id=rec_id,
            quizzes_sein_stage=stage,
            elapsed_sec_sein=float(value),
        )
        self._quz_sein_score__registry[rec_id] = quz_sein_score__rec
        self._quz_sein_score__audit.append(f"QUZ:sein:ScoreSummary:{rec_id}={value:.2f}")
        return quz_sein_score__rec

    def evaluate_score_summary_cohort(self, quz_sein_score__samples: List[float]) -> Dict[str, Any]:
        """Compute ScoreSummary cohort dispersion and z-score outlier count."""
        if not quz_sein_score__samples:
            return {"entity": "ScoreSummary", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        quz_sein_score__scaled = [round((v * self.QUZ_SCORE_SUMMARY_FACTOR) + 0.1, 4) for v in quz_sein_score__samples]
        quz_sein_score__n = len(quz_sein_score__scaled)
        quz_sein_score__mean = sum(quz_sein_score__scaled) / float(quz_sein_score__n)
        quz_sein_score__var = sum((x - quz_sein_score__mean) ** 2 for x in quz_sein_score__scaled) / float(quz_sein_score__n)
        quz_sein_score__std = math.sqrt(quz_sein_score__var) or 1e-6
        quz_sein_score__outliers = sum(1 for x in quz_sein_score__scaled if abs(x - quz_sein_score__mean) > 2.0 * quz_sein_score__std)
        return {
            "entity": "ScoreSummary",
            "metric": "elapsed_sec",
            "count": quz_sein_score__n,
            "mean": round(quz_sein_score__mean, 4),
            "std_dev": round(quz_sein_score__std, 4),
            "outliers": quz_sein_score__outliers,
        }

    def filter_score_summary_above_sein(self, min_elapsed_sec: float = 30.5) -> List[QuizzesSearchIndexerScoreSummaryRecord]:
        """Return ScoreSummary records in search_indexer where elapsed_sec_sein >= threshold."""
        return [r for r in self._quz_sein_score__registry.values() if r.elapsed_sec_sein >= min_elapsed_sec]

    def export_score_summary_snapshot_sein(self) -> str:
        """Serialize ScoreSummary search_indexer registry state as JSON snapshot."""
        quz_sein_score__rows = [
            {
                "id": r.score_summary_id,
                "stage": r.quizzes_sein_stage,
                "elapsed_sec": r.elapsed_sec_sein,
                "score": r.compute_score_summary_score_sein(),
            }
            for r in self._quz_sein_score__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "search_indexer", "entity": "ScoreSummary", "rows": quz_sein_score__rows}, indent=2)
