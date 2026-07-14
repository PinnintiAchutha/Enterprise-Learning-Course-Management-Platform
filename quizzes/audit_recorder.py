"""Enterprise LMS Quizzes: Cryptographic Audit Recorder.

Domain Code: QUZ | Module: quizzes.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for TimedAttempt, AdaptiveStep, and ShuffleSeed.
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

QUZ_AUDIT_RECORDER_VERSION = "2.6.3"
QUZ_AUDIT_RECORDER_SEED = 333
QUZ_AUDIT_RECORDER_STATES = ('STARTED', 'PAUSED', 'SUBMITTED', 'GRADED')
QUZ_AUDIT_RECORDER_METRICS = ('theta_est', 'elapsed_sec', 'accuracy_pct', 'item_entropy')


@dataclass
class QuizzesAuditRecorderDescriptor:
    """Typed descriptor for Quizzes TimedAttempt (QUZ)."""
    quizzes_uid: str = field(default_factory=lambda: f"QUZ-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TimedAttempt"
    lifecycle_state: str = "STARTED"
    theta_est: float = 0.58
    elapsed_sec: float = 1.15
    accuracy_pct: float = 73.0
    item_entropy: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["quizzes", "quz", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_quz(self) -> str:
        """Generate deterministic SHA-256 signature for TimedAttempt."""
        raw_str = f"{self.quizzes_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.theta_est:.4f}|quz_audit_recorder_333"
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

class QuizzesAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Quizzes (QUZ)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"quz_audit_recorder_333_genesis").hexdigest()
        self._quizzes_blocks: List[Dict[str, Any]] = []

    def append_timed_attempt_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable TimedAttempt audit block linked to previous SHA-256 digest."""
        prev = self._quizzes_blocks[-1]["block_hash"] if self._quizzes_blocks else self._genesis
        seq = len(self._quizzes_blocks) + 1
        body = {
            "seq": seq,
            "domain": "quizzes",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._quizzes_blocks.append(body)
        return body

    def verify_adaptive_step_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full AdaptiveStep ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._quizzes_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class QuizzesAuditRecorderTimedAttemptRecord:
    """Cryptographic Audit Recorder record for TimedAttempt in Quizzes (QUZ)."""
    timed_attempt_id: str
    quizzes_aure_stage: str = "STARTED"
    theta_est_aure: float = 10.2
    quz_aure_timed__tags: List[str] = field(default_factory=lambda: ["QUZ", "aure", "timed_attempt"])
    quz_aure_timed__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timed_attempt_score_aure(self, weight: float = 1.78) -> float:
        """Evaluate aure weighted theta_est score for TimedAttempt."""
        quz_aure_timed__raw = (self.theta_est_aure * weight) + 1.2
        quz_aure_timed__clamped = max(9.0, min(83.0, quz_aure_timed__raw))
        return round(quz_aure_timed__clamped, 4)

    def validate_timed_attempt_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TimedAttempt audit_recorder invariants and theta_est bounds [9.0, 83.0]."""
        quz_aure_timed__issues: List[str] = []
        if not self.timed_attempt_id:
            quz_aure_timed__issues.append("QUZ-aure-01: missing timed_attempt_id")
        if self.theta_est_aure < 9.0 or self.theta_est_aure > 83.0:
            quz_aure_timed__issues.append(f"QUZ-aure-01: theta_est={self.theta_est_aure} outside [9.0, 83.0]")
        if self.quizzes_aure_stage not in QUZ_AUDIT_RECORDER_STATES:
            quz_aure_timed__issues.append(f"QUZ-aure-01: invalid stage {self.quizzes_aure_stage}")
        return len(quz_aure_timed__issues) == 0, quz_aure_timed__issues


class QuizzesAuditRecorderTimedAttemptProcessor:
    """Cryptographic Audit Recorder processor for TimedAttempt within Quizzes (QUZ)."""

    QUZ_TIMED_ATTEMPT_LIMIT = 83
    QUZ_TIMED_ATTEMPT_FACTOR = 1.78

    def __init__(self):
        self._quz_aure_timed__registry: Dict[str, QuizzesAuditRecorderTimedAttemptRecord] = {}
        self._quz_aure_timed__audit: List[str] = []

    def upsert_timed_attempt_aure(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesAuditRecorderTimedAttemptRecord:
        """Create or update TimedAttempt record with theta_est in audit_recorder."""
        quz_aure_timed__rec = QuizzesAuditRecorderTimedAttemptRecord(
            timed_attempt_id=rec_id,
            quizzes_aure_stage=stage,
            theta_est_aure=float(value),
        )
        self._quz_aure_timed__registry[rec_id] = quz_aure_timed__rec
        self._quz_aure_timed__audit.append(f"QUZ:aure:TimedAttempt:{rec_id}={value:.2f}")
        return quz_aure_timed__rec

    def audit_timed_attempt_drift(self, quz_aure_timed__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TimedAttempt threshold drift and integrity digest."""
        quz_aure_timed__breaches = [x for x in quz_aure_timed__obs if x < 9.0 or x > 83.0]
        quz_aure_timed__digest_src = f"QUZ:aure:TimedAttempt:{len(quz_aure_timed__obs)}:{len(quz_aure_timed__breaches)}"
        quz_aure_timed__digest = hashlib.sha256(quz_aure_timed__digest_src.encode("utf-8")).hexdigest()[:16]
        quz_aure_timed__ratio = round(len(quz_aure_timed__breaches) / float(len(quz_aure_timed__obs)), 4) if quz_aure_timed__obs else 0.0
        return {
            "entity": "TimedAttempt",
            "total": len(quz_aure_timed__obs),
            "breaches": len(quz_aure_timed__breaches),
            "breach_ratio": quz_aure_timed__ratio,
            "digest": quz_aure_timed__digest,
        }

    def filter_timed_attempt_above_aure(self, min_theta_est: float = 9.0) -> List[QuizzesAuditRecorderTimedAttemptRecord]:
        """Return TimedAttempt records in audit_recorder where theta_est_aure >= threshold."""
        return [r for r in self._quz_aure_timed__registry.values() if r.theta_est_aure >= min_theta_est]

    def export_timed_attempt_snapshot_aure(self) -> str:
        """Serialize TimedAttempt audit_recorder registry state as JSON snapshot."""
        quz_aure_timed__rows = [
            {
                "id": r.timed_attempt_id,
                "stage": r.quizzes_aure_stage,
                "theta_est": r.theta_est_aure,
                "score": r.compute_timed_attempt_score_aure(),
            }
            for r in self._quz_aure_timed__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "audit_recorder", "entity": "TimedAttempt", "rows": quz_aure_timed__rows}, indent=2)

@dataclass
class QuizzesAuditRecorderAdaptiveStepRecord:
    """Cryptographic Audit Recorder record for AdaptiveStep in Quizzes (QUZ)."""
    adaptive_step_id: str
    quizzes_aure_stage: str = "PAUSED"
    elapsed_sec_aure: float = 21.6
    quz_aure_adapti_tags: List[str] = field(default_factory=lambda: ["QUZ", "aure", "adaptive_step"])
    quz_aure_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_step_score_aure(self, weight: float = 1.1) -> float:
        """Evaluate aure weighted elapsed_sec score for AdaptiveStep."""
        quz_aure_adapti_raw = (self.elapsed_sec_aure * weight) + 1.6
        quz_aure_adapti_clamped = max(20.0, min(112.0, quz_aure_adapti_raw))
        return round(quz_aure_adapti_clamped, 4)

    def validate_adaptive_step_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveStep audit_recorder invariants and elapsed_sec bounds [20.0, 112.0]."""
        quz_aure_adapti_issues: List[str] = []
        if not self.adaptive_step_id:
            quz_aure_adapti_issues.append("QUZ-aure-02: missing adaptive_step_id")
        if self.elapsed_sec_aure < 20.0 or self.elapsed_sec_aure > 112.0:
            quz_aure_adapti_issues.append(f"QUZ-aure-02: elapsed_sec={self.elapsed_sec_aure} outside [20.0, 112.0]")
        if self.quizzes_aure_stage not in QUZ_AUDIT_RECORDER_STATES:
            quz_aure_adapti_issues.append(f"QUZ-aure-02: invalid stage {self.quizzes_aure_stage}")
        return len(quz_aure_adapti_issues) == 0, quz_aure_adapti_issues


class QuizzesAuditRecorderAdaptiveStepProcessor:
    """Cryptographic Audit Recorder processor for AdaptiveStep within Quizzes (QUZ)."""

    QUZ_ADAPTIVE_STEP_LIMIT = 112
    QUZ_ADAPTIVE_STEP_FACTOR = 1.1

    def __init__(self):
        self._quz_aure_adapti_registry: Dict[str, QuizzesAuditRecorderAdaptiveStepRecord] = {}
        self._quz_aure_adapti_audit: List[str] = []

    def upsert_adaptive_step_aure(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesAuditRecorderAdaptiveStepRecord:
        """Create or update AdaptiveStep record with elapsed_sec in audit_recorder."""
        quz_aure_adapti_rec = QuizzesAuditRecorderAdaptiveStepRecord(
            adaptive_step_id=rec_id,
            quizzes_aure_stage=stage,
            elapsed_sec_aure=float(value),
        )
        self._quz_aure_adapti_registry[rec_id] = quz_aure_adapti_rec
        self._quz_aure_adapti_audit.append(f"QUZ:aure:AdaptiveStep:{rec_id}={value:.2f}")
        return quz_aure_adapti_rec

    def entropy_adaptive_step_buckets(self, quz_aure_adapti_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AdaptiveStep."""
        if not quz_aure_adapti_points:
            return {"entity": "AdaptiveStep", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        quz_aure_adapti_lo, quz_aure_adapti_hi = min(quz_aure_adapti_points), max(quz_aure_adapti_points)
        quz_aure_adapti_span = (quz_aure_adapti_hi - quz_aure_adapti_lo) or 1.0
        quz_aure_adapti_hist = [0] * bins
        for quz_aure_adapti_p in quz_aure_adapti_points:
            quz_aure_adapti_bi = min(bins - 1, int(((quz_aure_adapti_p - quz_aure_adapti_lo) / quz_aure_adapti_span) * bins))
            quz_aure_adapti_hist[quz_aure_adapti_bi] += 1
        quz_aure_adapti_tot = float(len(quz_aure_adapti_points))
        quz_aure_adapti_ent = -sum((c / quz_aure_adapti_tot) * math.log2(c / quz_aure_adapti_tot) for c in quz_aure_adapti_hist if c > 0)
        return {
            "entity": "AdaptiveStep",
            "bins": quz_aure_adapti_hist,
            "entropy": round(quz_aure_adapti_ent, 4),
        }

    def filter_adaptive_step_above_aure(self, min_elapsed_sec: float = 23.5) -> List[QuizzesAuditRecorderAdaptiveStepRecord]:
        """Return AdaptiveStep records in audit_recorder where elapsed_sec_aure >= threshold."""
        return [r for r in self._quz_aure_adapti_registry.values() if r.elapsed_sec_aure >= min_elapsed_sec]

    def export_adaptive_step_snapshot_aure(self) -> str:
        """Serialize AdaptiveStep audit_recorder registry state as JSON snapshot."""
        quz_aure_adapti_rows = [
            {
                "id": r.adaptive_step_id,
                "stage": r.quizzes_aure_stage,
                "elapsed_sec": r.elapsed_sec_aure,
                "score": r.compute_adaptive_step_score_aure(),
            }
            for r in self._quz_aure_adapti_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "audit_recorder", "entity": "AdaptiveStep", "rows": quz_aure_adapti_rows}, indent=2)

@dataclass
class QuizzesAuditRecorderShuffleSeedRecord:
    """Cryptographic Audit Recorder record for ShuffleSeed in Quizzes (QUZ)."""
    shuffle_seed_id: str
    quizzes_aure_stage: str = "SUBMITTED"
    accuracy_pct_aure: float = 8.0
    quz_aure_shuffl_tags: List[str] = field(default_factory=lambda: ["QUZ", "aure", "shuffle_seed"])
    quz_aure_shuffl_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_shuffle_seed_score_aure(self, weight: float = 1.27) -> float:
        """Evaluate aure weighted accuracy_pct score for ShuffleSeed."""
        quz_aure_shuffl_raw = (self.accuracy_pct_aure * weight) + 2.0
        quz_aure_shuffl_clamped = max(6.0, min(141.0, quz_aure_shuffl_raw))
        return round(quz_aure_shuffl_clamped, 4)

    def validate_shuffle_seed_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ShuffleSeed audit_recorder invariants and accuracy_pct bounds [6.0, 141.0]."""
        quz_aure_shuffl_issues: List[str] = []
        if not self.shuffle_seed_id:
            quz_aure_shuffl_issues.append("QUZ-aure-03: missing shuffle_seed_id")
        if self.accuracy_pct_aure < 6.0 or self.accuracy_pct_aure > 141.0:
            quz_aure_shuffl_issues.append(f"QUZ-aure-03: accuracy_pct={self.accuracy_pct_aure} outside [6.0, 141.0]")
        if self.quizzes_aure_stage not in QUZ_AUDIT_RECORDER_STATES:
            quz_aure_shuffl_issues.append(f"QUZ-aure-03: invalid stage {self.quizzes_aure_stage}")
        return len(quz_aure_shuffl_issues) == 0, quz_aure_shuffl_issues


class QuizzesAuditRecorderShuffleSeedProcessor:
    """Cryptographic Audit Recorder processor for ShuffleSeed within Quizzes (QUZ)."""

    QUZ_SHUFFLE_SEED_LIMIT = 141
    QUZ_SHUFFLE_SEED_FACTOR = 1.27

    def __init__(self):
        self._quz_aure_shuffl_registry: Dict[str, QuizzesAuditRecorderShuffleSeedRecord] = {}
        self._quz_aure_shuffl_audit: List[str] = []

    def upsert_shuffle_seed_aure(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> QuizzesAuditRecorderShuffleSeedRecord:
        """Create or update ShuffleSeed record with accuracy_pct in audit_recorder."""
        quz_aure_shuffl_rec = QuizzesAuditRecorderShuffleSeedRecord(
            shuffle_seed_id=rec_id,
            quizzes_aure_stage=stage,
            accuracy_pct_aure=float(value),
        )
        self._quz_aure_shuffl_registry[rec_id] = quz_aure_shuffl_rec
        self._quz_aure_shuffl_audit.append(f"QUZ:aure:ShuffleSeed:{rec_id}={value:.2f}")
        return quz_aure_shuffl_rec

    def evaluate_shuffle_seed_cohort(self, quz_aure_shuffl_samples: List[float]) -> Dict[str, Any]:
        """Compute ShuffleSeed cohort dispersion and z-score outlier count."""
        if not quz_aure_shuffl_samples:
            return {"entity": "ShuffleSeed", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        quz_aure_shuffl_scaled = [round((v * self.QUZ_SHUFFLE_SEED_FACTOR) + 2.0, 4) for v in quz_aure_shuffl_samples]
        quz_aure_shuffl_n = len(quz_aure_shuffl_scaled)
        quz_aure_shuffl_mean = sum(quz_aure_shuffl_scaled) / float(quz_aure_shuffl_n)
        quz_aure_shuffl_var = sum((x - quz_aure_shuffl_mean) ** 2 for x in quz_aure_shuffl_scaled) / float(quz_aure_shuffl_n)
        quz_aure_shuffl_std = math.sqrt(quz_aure_shuffl_var) or 1e-6
        quz_aure_shuffl_outliers = sum(1 for x in quz_aure_shuffl_scaled if abs(x - quz_aure_shuffl_mean) > 2.0 * quz_aure_shuffl_std)
        return {
            "entity": "ShuffleSeed",
            "metric": "accuracy_pct",
            "count": quz_aure_shuffl_n,
            "mean": round(quz_aure_shuffl_mean, 4),
            "std_dev": round(quz_aure_shuffl_std, 4),
            "outliers": quz_aure_shuffl_outliers,
        }

    def filter_shuffle_seed_above_aure(self, min_accuracy_pct: float = 13.0) -> List[QuizzesAuditRecorderShuffleSeedRecord]:
        """Return ShuffleSeed records in audit_recorder where accuracy_pct_aure >= threshold."""
        return [r for r in self._quz_aure_shuffl_registry.values() if r.accuracy_pct_aure >= min_accuracy_pct]

    def export_shuffle_seed_snapshot_aure(self) -> str:
        """Serialize ShuffleSeed audit_recorder registry state as JSON snapshot."""
        quz_aure_shuffl_rows = [
            {
                "id": r.shuffle_seed_id,
                "stage": r.quizzes_aure_stage,
                "accuracy_pct": r.accuracy_pct_aure,
                "score": r.compute_shuffle_seed_score_aure(),
            }
            for r in self._quz_aure_shuffl_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "audit_recorder", "entity": "ShuffleSeed", "rows": quz_aure_shuffl_rows}, indent=2)

@dataclass
class QuizzesAuditRecorderAnswerSheetRecord:
    """Cryptographic Audit Recorder record for AnswerSheet in Quizzes (QUZ)."""
    answer_sheet_id: str
    quizzes_aure_stage: str = "GRADED"
    item_entropy_aure: float = 19.4
    quz_aure_answer_tags: List[str] = field(default_factory=lambda: ["QUZ", "aure", "answer_sheet"])
    quz_aure_answer_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_answer_sheet_score_aure(self, weight: float = 1.44) -> float:
        """Evaluate aure weighted item_entropy score for AnswerSheet."""
        quz_aure_answer_raw = (self.item_entropy_aure * weight) + 2.4
        quz_aure_answer_clamped = max(17.0, min(170.0, quz_aure_answer_raw))
        return round(quz_aure_answer_clamped, 4)

    def validate_answer_sheet_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AnswerSheet audit_recorder invariants and item_entropy bounds [17.0, 170.0]."""
        quz_aure_answer_issues: List[str] = []
        if not self.answer_sheet_id:
            quz_aure_answer_issues.append("QUZ-aure-04: missing answer_sheet_id")
        if self.item_entropy_aure < 17.0 or self.item_entropy_aure > 170.0:
            quz_aure_answer_issues.append(f"QUZ-aure-04: item_entropy={self.item_entropy_aure} outside [17.0, 170.0]")
        if self.quizzes_aure_stage not in QUZ_AUDIT_RECORDER_STATES:
            quz_aure_answer_issues.append(f"QUZ-aure-04: invalid stage {self.quizzes_aure_stage}")
        return len(quz_aure_answer_issues) == 0, quz_aure_answer_issues


class QuizzesAuditRecorderAnswerSheetProcessor:
    """Cryptographic Audit Recorder processor for AnswerSheet within Quizzes (QUZ)."""

    QUZ_ANSWER_SHEET_LIMIT = 170
    QUZ_ANSWER_SHEET_FACTOR = 1.44

    def __init__(self):
        self._quz_aure_answer_registry: Dict[str, QuizzesAuditRecorderAnswerSheetRecord] = {}
        self._quz_aure_answer_audit: List[str] = []

    def upsert_answer_sheet_aure(self, rec_id: str, value: float, stage: str = "GRADED") -> QuizzesAuditRecorderAnswerSheetRecord:
        """Create or update AnswerSheet record with item_entropy in audit_recorder."""
        quz_aure_answer_rec = QuizzesAuditRecorderAnswerSheetRecord(
            answer_sheet_id=rec_id,
            quizzes_aure_stage=stage,
            item_entropy_aure=float(value),
        )
        self._quz_aure_answer_registry[rec_id] = quz_aure_answer_rec
        self._quz_aure_answer_audit.append(f"QUZ:aure:AnswerSheet:{rec_id}={value:.2f}")
        return quz_aure_answer_rec

    def smooth_answer_sheet_series(self, quz_aure_answer_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over AnswerSheet item_entropy time series."""
        if not quz_aure_answer_series:
            return {"entity": "AnswerSheet", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        quz_aure_answer_ema = quz_aure_answer_series[0] * self.QUZ_ANSWER_SHEET_FACTOR
        quz_aure_answer_prev = quz_aure_answer_ema
        for quz_aure_answer_pt in quz_aure_answer_series[1:]:
            quz_aure_answer_prev = quz_aure_answer_ema
            quz_aure_answer_adj = (quz_aure_answer_pt * self.QUZ_ANSWER_SHEET_FACTOR) + 2.4
            quz_aure_answer_ema = (alpha * quz_aure_answer_adj) + ((1.0 - alpha) * quz_aure_answer_ema)
        return {
            "entity": "AnswerSheet",
            "metric": "item_entropy",
            "ema": round(quz_aure_answer_ema, 4),
            "slope": round(quz_aure_answer_ema - quz_aure_answer_prev, 4),
        }

    def filter_answer_sheet_above_aure(self, min_item_entropy: float = 27.5) -> List[QuizzesAuditRecorderAnswerSheetRecord]:
        """Return AnswerSheet records in audit_recorder where item_entropy_aure >= threshold."""
        return [r for r in self._quz_aure_answer_registry.values() if r.item_entropy_aure >= min_item_entropy]

    def export_answer_sheet_snapshot_aure(self) -> str:
        """Serialize AnswerSheet audit_recorder registry state as JSON snapshot."""
        quz_aure_answer_rows = [
            {
                "id": r.answer_sheet_id,
                "stage": r.quizzes_aure_stage,
                "item_entropy": r.item_entropy_aure,
                "score": r.compute_answer_sheet_score_aure(),
            }
            for r in self._quz_aure_answer_registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "audit_recorder", "entity": "AnswerSheet", "rows": quz_aure_answer_rows}, indent=2)

@dataclass
class QuizzesAuditRecorderGraceBufferRecord:
    """Cryptographic Audit Recorder record for GraceBuffer in Quizzes (QUZ)."""
    grace_buffer_id: str
    quizzes_aure_stage: str = "STARTED"
    theta_est_aure: float = 5.8
    quz_aure_grace__tags: List[str] = field(default_factory=lambda: ["QUZ", "aure", "grace_buffer"])
    quz_aure_grace__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grace_buffer_score_aure(self, weight: float = 1.61) -> float:
        """Evaluate aure weighted theta_est score for GraceBuffer."""
        quz_aure_grace__raw = (self.theta_est_aure * weight) + 2.8
        quz_aure_grace__clamped = max(3.0, min(199.0, quz_aure_grace__raw))
        return round(quz_aure_grace__clamped, 4)

    def validate_grace_buffer_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify GraceBuffer audit_recorder invariants and theta_est bounds [3.0, 199.0]."""
        quz_aure_grace__issues: List[str] = []
        if not self.grace_buffer_id:
            quz_aure_grace__issues.append("QUZ-aure-05: missing grace_buffer_id")
        if self.theta_est_aure < 3.0 or self.theta_est_aure > 199.0:
            quz_aure_grace__issues.append(f"QUZ-aure-05: theta_est={self.theta_est_aure} outside [3.0, 199.0]")
        if self.quizzes_aure_stage not in QUZ_AUDIT_RECORDER_STATES:
            quz_aure_grace__issues.append(f"QUZ-aure-05: invalid stage {self.quizzes_aure_stage}")
        return len(quz_aure_grace__issues) == 0, quz_aure_grace__issues


class QuizzesAuditRecorderGraceBufferProcessor:
    """Cryptographic Audit Recorder processor for GraceBuffer within Quizzes (QUZ)."""

    QUZ_GRACE_BUFFER_LIMIT = 199
    QUZ_GRACE_BUFFER_FACTOR = 1.61

    def __init__(self):
        self._quz_aure_grace__registry: Dict[str, QuizzesAuditRecorderGraceBufferRecord] = {}
        self._quz_aure_grace__audit: List[str] = []

    def upsert_grace_buffer_aure(self, rec_id: str, value: float, stage: str = "STARTED") -> QuizzesAuditRecorderGraceBufferRecord:
        """Create or update GraceBuffer record with theta_est in audit_recorder."""
        quz_aure_grace__rec = QuizzesAuditRecorderGraceBufferRecord(
            grace_buffer_id=rec_id,
            quizzes_aure_stage=stage,
            theta_est_aure=float(value),
        )
        self._quz_aure_grace__registry[rec_id] = quz_aure_grace__rec
        self._quz_aure_grace__audit.append(f"QUZ:aure:GraceBuffer:{rec_id}={value:.2f}")
        return quz_aure_grace__rec

    def quantiles_grace_buffer_band(self, quz_aure_grace__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GraceBuffer theta_est."""
        if not quz_aure_grace__values:
            return {"entity": "GraceBuffer", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        quz_aure_grace__sorted = sorted(round(v * self.QUZ_GRACE_BUFFER_FACTOR + 2.8, 4) for v in quz_aure_grace__values)
        quz_aure_grace__k = len(quz_aure_grace__sorted) - 1
        quz_aure_grace__p25 = quz_aure_grace__sorted[int(0.25 * quz_aure_grace__k)]
        quz_aure_grace__p50 = quz_aure_grace__sorted[int(0.50 * quz_aure_grace__k)]
        quz_aure_grace__p90 = quz_aure_grace__sorted[int(0.90 * quz_aure_grace__k)]
        return {
            "entity": "GraceBuffer",
            "metric": "theta_est",
            "p25": quz_aure_grace__p25,
            "p50": quz_aure_grace__p50,
            "p90": quz_aure_grace__p90,
        }

    def filter_grace_buffer_above_aure(self, min_theta_est: float = 17.0) -> List[QuizzesAuditRecorderGraceBufferRecord]:
        """Return GraceBuffer records in audit_recorder where theta_est_aure >= threshold."""
        return [r for r in self._quz_aure_grace__registry.values() if r.theta_est_aure >= min_theta_est]

    def export_grace_buffer_snapshot_aure(self) -> str:
        """Serialize GraceBuffer audit_recorder registry state as JSON snapshot."""
        quz_aure_grace__rows = [
            {
                "id": r.grace_buffer_id,
                "stage": r.quizzes_aure_stage,
                "theta_est": r.theta_est_aure,
                "score": r.compute_grace_buffer_score_aure(),
            }
            for r in self._quz_aure_grace__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "audit_recorder", "entity": "GraceBuffer", "rows": quz_aure_grace__rows}, indent=2)

@dataclass
class QuizzesAuditRecorderScoreSummaryRecord:
    """Cryptographic Audit Recorder record for ScoreSummary in Quizzes (QUZ)."""
    score_summary_id: str
    quizzes_aure_stage: str = "PAUSED"
    elapsed_sec_aure: float = 17.2
    quz_aure_score__tags: List[str] = field(default_factory=lambda: ["QUZ", "aure", "score_summary"])
    quz_aure_score__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_score_summary_score_aure(self, weight: float = 1.78) -> float:
        """Evaluate aure weighted elapsed_sec score for ScoreSummary."""
        quz_aure_score__raw = (self.elapsed_sec_aure * weight) + 3.2
        quz_aure_score__clamped = max(14.0, min(78.0, quz_aure_score__raw))
        return round(quz_aure_score__clamped, 4)

    def validate_score_summary_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ScoreSummary audit_recorder invariants and elapsed_sec bounds [14.0, 78.0]."""
        quz_aure_score__issues: List[str] = []
        if not self.score_summary_id:
            quz_aure_score__issues.append("QUZ-aure-06: missing score_summary_id")
        if self.elapsed_sec_aure < 14.0 or self.elapsed_sec_aure > 78.0:
            quz_aure_score__issues.append(f"QUZ-aure-06: elapsed_sec={self.elapsed_sec_aure} outside [14.0, 78.0]")
        if self.quizzes_aure_stage not in QUZ_AUDIT_RECORDER_STATES:
            quz_aure_score__issues.append(f"QUZ-aure-06: invalid stage {self.quizzes_aure_stage}")
        return len(quz_aure_score__issues) == 0, quz_aure_score__issues


class QuizzesAuditRecorderScoreSummaryProcessor:
    """Cryptographic Audit Recorder processor for ScoreSummary within Quizzes (QUZ)."""

    QUZ_SCORE_SUMMARY_LIMIT = 78
    QUZ_SCORE_SUMMARY_FACTOR = 1.78

    def __init__(self):
        self._quz_aure_score__registry: Dict[str, QuizzesAuditRecorderScoreSummaryRecord] = {}
        self._quz_aure_score__audit: List[str] = []

    def upsert_score_summary_aure(self, rec_id: str, value: float, stage: str = "PAUSED") -> QuizzesAuditRecorderScoreSummaryRecord:
        """Create or update ScoreSummary record with elapsed_sec in audit_recorder."""
        quz_aure_score__rec = QuizzesAuditRecorderScoreSummaryRecord(
            score_summary_id=rec_id,
            quizzes_aure_stage=stage,
            elapsed_sec_aure=float(value),
        )
        self._quz_aure_score__registry[rec_id] = quz_aure_score__rec
        self._quz_aure_score__audit.append(f"QUZ:aure:ScoreSummary:{rec_id}={value:.2f}")
        return quz_aure_score__rec

    def audit_score_summary_drift(self, quz_aure_score__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScoreSummary threshold drift and integrity digest."""
        quz_aure_score__breaches = [x for x in quz_aure_score__obs if x < 14.0 or x > 78.0]
        quz_aure_score__digest_src = f"QUZ:aure:ScoreSummary:{len(quz_aure_score__obs)}:{len(quz_aure_score__breaches)}"
        quz_aure_score__digest = hashlib.sha256(quz_aure_score__digest_src.encode("utf-8")).hexdigest()[:16]
        quz_aure_score__ratio = round(len(quz_aure_score__breaches) / float(len(quz_aure_score__obs)), 4) if quz_aure_score__obs else 0.0
        return {
            "entity": "ScoreSummary",
            "total": len(quz_aure_score__obs),
            "breaches": len(quz_aure_score__breaches),
            "breach_ratio": quz_aure_score__ratio,
            "digest": quz_aure_score__digest,
        }

    def filter_score_summary_above_aure(self, min_elapsed_sec: float = 31.5) -> List[QuizzesAuditRecorderScoreSummaryRecord]:
        """Return ScoreSummary records in audit_recorder where elapsed_sec_aure >= threshold."""
        return [r for r in self._quz_aure_score__registry.values() if r.elapsed_sec_aure >= min_elapsed_sec]

    def export_score_summary_snapshot_aure(self) -> str:
        """Serialize ScoreSummary audit_recorder registry state as JSON snapshot."""
        quz_aure_score__rows = [
            {
                "id": r.score_summary_id,
                "stage": r.quizzes_aure_stage,
                "elapsed_sec": r.elapsed_sec_aure,
                "score": r.compute_score_summary_score_aure(),
            }
            for r in self._quz_aure_score__registry.values()
        ]
        return json.dumps({"domain": "quizzes", "module": "audit_recorder", "entity": "ScoreSummary", "rows": quz_aure_score__rows}, indent=2)
