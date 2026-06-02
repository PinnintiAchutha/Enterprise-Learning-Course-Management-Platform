"""Enterprise LMS Discussions: Transaction & Rollback Manager.

Domain Code: DSC | Module: discussions.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_TRANSACTION_MANAGER_VERSION = "2.6.5"
DSC_TRANSACTION_MANAGER_SEED = 195
DSC_TRANSACTION_MANAGER_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_TRANSACTION_MANAGER_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsTransactionManagerDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.7
    reply_velocity: float = 1.75
    endorse_ratio: float = 25.0
    thread_depth: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_transaction_manager_195"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_dsc_map(self) -> Dict[str, Any]:
        """Convert ThreadTopic descriptor to canonical dictionary."""
        return {
            "discussions_uid": self.discussions_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "toxicity_score": self.toxicity_score,
            "reply_velocity": self.reply_velocity,
            "endorse_ratio": self.endorse_ratio,
            "thread_depth": self.thread_depth,
            "signature": self.signature_dsc(),
        }

class DiscussionsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Discussions (DSC)."""

    def __init__(self):
        self._discussions_locks: Dict[str, str] = {}
        self._discussions_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_thread_topic_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on ThreadTopic resource_key for tx_id."""
        holder = self._discussions_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._discussions_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._discussions_journal)
        return True

    def record_reply_branch_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._discussions_journal.append((tx_id, key, dict(previous_state)))

    def rollback_reply_branch(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo ReplyBranch mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._discussions_journal) > mark:
            j_tx, j_key, prev = self._discussions_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._discussions_locks.items() if v == tx_id]:
            del self._discussions_locks[rk]
        return reverted

@dataclass
class DiscussionsTransactionManagerThreadTopicRecord:
    """Transaction & Rollback Manager record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_trma_stage: str = "POSTED"
    toxicity_score_trma: float = 23.1
    dsc_trma_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "trma", "thread_topic"])
    dsc_trma_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_trma(self, weight: float = 1.25) -> float:
        """Evaluate trma weighted toxicity_score score for ThreadTopic."""
        dsc_trma_thread_raw = (self.toxicity_score_trma * weight) + 2.1
        dsc_trma_thread_clamped = max(21.0, min(95.0, dsc_trma_thread_raw))
        return round(dsc_trma_thread_clamped, 4)

    def validate_thread_topic_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic transaction_manager invariants and toxicity_score bounds [21.0, 95.0]."""
        dsc_trma_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_trma_thread_issues.append("DSC-trma-01: missing thread_topic_id")
        if self.toxicity_score_trma < 21.0 or self.toxicity_score_trma > 95.0:
            dsc_trma_thread_issues.append(f"DSC-trma-01: toxicity_score={self.toxicity_score_trma} outside [21.0, 95.0]")
        if self.discussions_trma_stage not in DSC_TRANSACTION_MANAGER_STATES:
            dsc_trma_thread_issues.append(f"DSC-trma-01: invalid stage {self.discussions_trma_stage}")
        return len(dsc_trma_thread_issues) == 0, dsc_trma_thread_issues


class DiscussionsTransactionManagerThreadTopicProcessor:
    """Transaction & Rollback Manager processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 95
    DSC_THREAD_TOPIC_FACTOR = 1.25

    def __init__(self):
        self._dsc_trma_thread_registry: Dict[str, DiscussionsTransactionManagerThreadTopicRecord] = {}
        self._dsc_trma_thread_audit: List[str] = []

    def upsert_thread_topic_trma(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsTransactionManagerThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in transaction_manager."""
        dsc_trma_thread_rec = DiscussionsTransactionManagerThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_trma_stage=stage,
            toxicity_score_trma=float(value),
        )
        self._dsc_trma_thread_registry[rec_id] = dsc_trma_thread_rec
        self._dsc_trma_thread_audit.append(f"DSC:trma:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_trma_thread_rec

    def quantiles_thread_topic_band(self, dsc_trma_thread_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ThreadTopic toxicity_score."""
        if not dsc_trma_thread_values:
            return {"entity": "ThreadTopic", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_trma_thread_sorted = sorted(round(v * self.DSC_THREAD_TOPIC_FACTOR + 2.1, 4) for v in dsc_trma_thread_values)
        dsc_trma_thread_k = len(dsc_trma_thread_sorted) - 1
        dsc_trma_thread_p25 = dsc_trma_thread_sorted[int(0.25 * dsc_trma_thread_k)]
        dsc_trma_thread_p50 = dsc_trma_thread_sorted[int(0.50 * dsc_trma_thread_k)]
        dsc_trma_thread_p90 = dsc_trma_thread_sorted[int(0.90 * dsc_trma_thread_k)]
        return {
            "entity": "ThreadTopic",
            "metric": "toxicity_score",
            "p25": dsc_trma_thread_p25,
            "p50": dsc_trma_thread_p50,
            "p90": dsc_trma_thread_p90,
        }

    def filter_thread_topic_above_trma(self, min_toxicity_score: float = 21.0) -> List[DiscussionsTransactionManagerThreadTopicRecord]:
        """Return ThreadTopic records in transaction_manager where toxicity_score_trma >= threshold."""
        return [r for r in self._dsc_trma_thread_registry.values() if r.toxicity_score_trma >= min_toxicity_score]

    def export_thread_topic_snapshot_trma(self) -> str:
        """Serialize ThreadTopic transaction_manager registry state as JSON snapshot."""
        dsc_trma_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_trma_stage,
                "toxicity_score": r.toxicity_score_trma,
                "score": r.compute_thread_topic_score_trma(),
            }
            for r in self._dsc_trma_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "transaction_manager", "entity": "ThreadTopic", "rows": dsc_trma_thread_rows}, indent=2)

@dataclass
class DiscussionsTransactionManagerReplyBranchRecord:
    """Transaction & Rollback Manager record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_trma_stage: str = "ENDORSED"
    reply_velocity_trma: float = 9.8
    dsc_trma_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "trma", "reply_branch"])
    dsc_trma_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_trma(self, weight: float = 1.42) -> float:
        """Evaluate trma weighted reply_velocity score for ReplyBranch."""
        dsc_trma_reply__raw = (self.reply_velocity_trma * weight) + 2.8
        dsc_trma_reply__clamped = max(7.0, min(124.0, dsc_trma_reply__raw))
        return round(dsc_trma_reply__clamped, 4)

    def validate_reply_branch_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch transaction_manager invariants and reply_velocity bounds [7.0, 124.0]."""
        dsc_trma_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_trma_reply__issues.append("DSC-trma-02: missing reply_branch_id")
        if self.reply_velocity_trma < 7.0 or self.reply_velocity_trma > 124.0:
            dsc_trma_reply__issues.append(f"DSC-trma-02: reply_velocity={self.reply_velocity_trma} outside [7.0, 124.0]")
        if self.discussions_trma_stage not in DSC_TRANSACTION_MANAGER_STATES:
            dsc_trma_reply__issues.append(f"DSC-trma-02: invalid stage {self.discussions_trma_stage}")
        return len(dsc_trma_reply__issues) == 0, dsc_trma_reply__issues


class DiscussionsTransactionManagerReplyBranchProcessor:
    """Transaction & Rollback Manager processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 124
    DSC_REPLY_BRANCH_FACTOR = 1.42

    def __init__(self):
        self._dsc_trma_reply__registry: Dict[str, DiscussionsTransactionManagerReplyBranchRecord] = {}
        self._dsc_trma_reply__audit: List[str] = []

    def upsert_reply_branch_trma(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsTransactionManagerReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in transaction_manager."""
        dsc_trma_reply__rec = DiscussionsTransactionManagerReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_trma_stage=stage,
            reply_velocity_trma=float(value),
        )
        self._dsc_trma_reply__registry[rec_id] = dsc_trma_reply__rec
        self._dsc_trma_reply__audit.append(f"DSC:trma:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_trma_reply__rec

    def audit_reply_branch_drift(self, dsc_trma_reply__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReplyBranch threshold drift and integrity digest."""
        dsc_trma_reply__breaches = [x for x in dsc_trma_reply__obs if x < 7.0 or x > 124.0]
        dsc_trma_reply__digest_src = f"DSC:trma:ReplyBranch:{len(dsc_trma_reply__obs)}:{len(dsc_trma_reply__breaches)}"
        dsc_trma_reply__digest = hashlib.sha256(dsc_trma_reply__digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_trma_reply__ratio = round(len(dsc_trma_reply__breaches) / float(len(dsc_trma_reply__obs)), 4) if dsc_trma_reply__obs else 0.0
        return {
            "entity": "ReplyBranch",
            "total": len(dsc_trma_reply__obs),
            "breaches": len(dsc_trma_reply__breaches),
            "breach_ratio": dsc_trma_reply__ratio,
            "digest": dsc_trma_reply__digest,
        }

    def filter_reply_branch_above_trma(self, min_reply_velocity: float = 10.5) -> List[DiscussionsTransactionManagerReplyBranchRecord]:
        """Return ReplyBranch records in transaction_manager where reply_velocity_trma >= threshold."""
        return [r for r in self._dsc_trma_reply__registry.values() if r.reply_velocity_trma >= min_reply_velocity]

    def export_reply_branch_snapshot_trma(self) -> str:
        """Serialize ReplyBranch transaction_manager registry state as JSON snapshot."""
        dsc_trma_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_trma_stage,
                "reply_velocity": r.reply_velocity_trma,
                "score": r.compute_reply_branch_score_trma(),
            }
            for r in self._dsc_trma_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "transaction_manager", "entity": "ReplyBranch", "rows": dsc_trma_reply__rows}, indent=2)

@dataclass
class DiscussionsTransactionManagerSentimentFlagRecord:
    """Transaction & Rollback Manager record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_trma_stage: str = "FLAGGED"
    endorse_ratio_trma: float = 21.5
    dsc_trma_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "trma", "sentiment_flag"])
    dsc_trma_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_trma(self, weight: float = 1.59) -> float:
        """Evaluate trma weighted endorse_ratio score for SentimentFlag."""
        dsc_trma_sentim_raw = (self.endorse_ratio_trma * weight) + 3.5
        dsc_trma_sentim_clamped = max(18.0, min(153.0, dsc_trma_sentim_raw))
        return round(dsc_trma_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag transaction_manager invariants and endorse_ratio bounds [18.0, 153.0]."""
        dsc_trma_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_trma_sentim_issues.append("DSC-trma-03: missing sentiment_flag_id")
        if self.endorse_ratio_trma < 18.0 or self.endorse_ratio_trma > 153.0:
            dsc_trma_sentim_issues.append(f"DSC-trma-03: endorse_ratio={self.endorse_ratio_trma} outside [18.0, 153.0]")
        if self.discussions_trma_stage not in DSC_TRANSACTION_MANAGER_STATES:
            dsc_trma_sentim_issues.append(f"DSC-trma-03: invalid stage {self.discussions_trma_stage}")
        return len(dsc_trma_sentim_issues) == 0, dsc_trma_sentim_issues


class DiscussionsTransactionManagerSentimentFlagProcessor:
    """Transaction & Rollback Manager processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 153
    DSC_SENTIMENT_FLAG_FACTOR = 1.59

    def __init__(self):
        self._dsc_trma_sentim_registry: Dict[str, DiscussionsTransactionManagerSentimentFlagRecord] = {}
        self._dsc_trma_sentim_audit: List[str] = []

    def upsert_sentiment_flag_trma(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsTransactionManagerSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in transaction_manager."""
        dsc_trma_sentim_rec = DiscussionsTransactionManagerSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_trma_stage=stage,
            endorse_ratio_trma=float(value),
        )
        self._dsc_trma_sentim_registry[rec_id] = dsc_trma_sentim_rec
        self._dsc_trma_sentim_audit.append(f"DSC:trma:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_trma_sentim_rec

    def entropy_sentiment_flag_buckets(self, dsc_trma_sentim_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SentimentFlag."""
        if not dsc_trma_sentim_points:
            return {"entity": "SentimentFlag", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        dsc_trma_sentim_lo, dsc_trma_sentim_hi = min(dsc_trma_sentim_points), max(dsc_trma_sentim_points)
        dsc_trma_sentim_span = (dsc_trma_sentim_hi - dsc_trma_sentim_lo) or 1.0
        dsc_trma_sentim_hist = [0] * bins
        for dsc_trma_sentim_p in dsc_trma_sentim_points:
            dsc_trma_sentim_bi = min(bins - 1, int(((dsc_trma_sentim_p - dsc_trma_sentim_lo) / dsc_trma_sentim_span) * bins))
            dsc_trma_sentim_hist[dsc_trma_sentim_bi] += 1
        dsc_trma_sentim_tot = float(len(dsc_trma_sentim_points))
        dsc_trma_sentim_ent = -sum((c / dsc_trma_sentim_tot) * math.log2(c / dsc_trma_sentim_tot) for c in dsc_trma_sentim_hist if c > 0)
        return {
            "entity": "SentimentFlag",
            "bins": dsc_trma_sentim_hist,
            "entropy": round(dsc_trma_sentim_ent, 4),
        }

    def filter_sentiment_flag_above_trma(self, min_endorse_ratio: float = 25.0) -> List[DiscussionsTransactionManagerSentimentFlagRecord]:
        """Return SentimentFlag records in transaction_manager where endorse_ratio_trma >= threshold."""
        return [r for r in self._dsc_trma_sentim_registry.values() if r.endorse_ratio_trma >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_trma(self) -> str:
        """Serialize SentimentFlag transaction_manager registry state as JSON snapshot."""
        dsc_trma_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_trma_stage,
                "endorse_ratio": r.endorse_ratio_trma,
                "score": r.compute_sentiment_flag_score_trma(),
            }
            for r in self._dsc_trma_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "transaction_manager", "entity": "SentimentFlag", "rows": dsc_trma_sentim_rows}, indent=2)

@dataclass
class DiscussionsTransactionManagerEndorseBadgeRecord:
    """Transaction & Rollback Manager record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_trma_stage: str = "ARCHIVED"
    thread_depth_trma: float = 8.2
    dsc_trma_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "trma", "endorse_badge"])
    dsc_trma_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_trma(self, weight: float = 1.76) -> float:
        """Evaluate trma weighted thread_depth score for EndorseBadge."""
        dsc_trma_endors_raw = (self.thread_depth_trma * weight) + 4.2
        dsc_trma_endors_clamped = max(4.0, min(182.0, dsc_trma_endors_raw))
        return round(dsc_trma_endors_clamped, 4)

    def validate_endorse_badge_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge transaction_manager invariants and thread_depth bounds [4.0, 182.0]."""
        dsc_trma_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_trma_endors_issues.append("DSC-trma-04: missing endorse_badge_id")
        if self.thread_depth_trma < 4.0 or self.thread_depth_trma > 182.0:
            dsc_trma_endors_issues.append(f"DSC-trma-04: thread_depth={self.thread_depth_trma} outside [4.0, 182.0]")
        if self.discussions_trma_stage not in DSC_TRANSACTION_MANAGER_STATES:
            dsc_trma_endors_issues.append(f"DSC-trma-04: invalid stage {self.discussions_trma_stage}")
        return len(dsc_trma_endors_issues) == 0, dsc_trma_endors_issues


class DiscussionsTransactionManagerEndorseBadgeProcessor:
    """Transaction & Rollback Manager processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 182
    DSC_ENDORSE_BADGE_FACTOR = 1.76

    def __init__(self):
        self._dsc_trma_endors_registry: Dict[str, DiscussionsTransactionManagerEndorseBadgeRecord] = {}
        self._dsc_trma_endors_audit: List[str] = []

    def upsert_endorse_badge_trma(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsTransactionManagerEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in transaction_manager."""
        dsc_trma_endors_rec = DiscussionsTransactionManagerEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_trma_stage=stage,
            thread_depth_trma=float(value),
        )
        self._dsc_trma_endors_registry[rec_id] = dsc_trma_endors_rec
        self._dsc_trma_endors_audit.append(f"DSC:trma:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_trma_endors_rec

    def evaluate_endorse_badge_cohort(self, dsc_trma_endors_samples: List[float]) -> Dict[str, Any]:
        """Compute EndorseBadge cohort dispersion and z-score outlier count."""
        if not dsc_trma_endors_samples:
            return {"entity": "EndorseBadge", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_trma_endors_scaled = [round((v * self.DSC_ENDORSE_BADGE_FACTOR) + 4.2, 4) for v in dsc_trma_endors_samples]
        dsc_trma_endors_n = len(dsc_trma_endors_scaled)
        dsc_trma_endors_mean = sum(dsc_trma_endors_scaled) / float(dsc_trma_endors_n)
        dsc_trma_endors_var = sum((x - dsc_trma_endors_mean) ** 2 for x in dsc_trma_endors_scaled) / float(dsc_trma_endors_n)
        dsc_trma_endors_std = math.sqrt(dsc_trma_endors_var) or 1e-6
        dsc_trma_endors_outliers = sum(1 for x in dsc_trma_endors_scaled if abs(x - dsc_trma_endors_mean) > 2.0 * dsc_trma_endors_std)
        return {
            "entity": "EndorseBadge",
            "metric": "thread_depth",
            "count": dsc_trma_endors_n,
            "mean": round(dsc_trma_endors_mean, 4),
            "std_dev": round(dsc_trma_endors_std, 4),
            "outliers": dsc_trma_endors_outliers,
        }

    def filter_endorse_badge_above_trma(self, min_thread_depth: float = 14.5) -> List[DiscussionsTransactionManagerEndorseBadgeRecord]:
        """Return EndorseBadge records in transaction_manager where thread_depth_trma >= threshold."""
        return [r for r in self._dsc_trma_endors_registry.values() if r.thread_depth_trma >= min_thread_depth]

    def export_endorse_badge_snapshot_trma(self) -> str:
        """Serialize EndorseBadge transaction_manager registry state as JSON snapshot."""
        dsc_trma_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_trma_stage,
                "thread_depth": r.thread_depth_trma,
                "score": r.compute_endorse_badge_score_trma(),
            }
            for r in self._dsc_trma_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "transaction_manager", "entity": "EndorseBadge", "rows": dsc_trma_endors_rows}, indent=2)

@dataclass
class DiscussionsTransactionManagerModerationHoldRecord:
    """Transaction & Rollback Manager record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_trma_stage: str = "POSTED"
    toxicity_score_trma: float = 15.2
    dsc_trma_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "trma", "moderation_hold"])
    dsc_trma_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_trma(self, weight: float = 1.08) -> float:
        """Evaluate trma weighted toxicity_score score for ModerationHold."""
        dsc_trma_modera_raw = (self.toxicity_score_trma * weight) + 0.2
        dsc_trma_modera_clamped = max(15.0, min(61.0, dsc_trma_modera_raw))
        return round(dsc_trma_modera_clamped, 4)

    def validate_moderation_hold_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold transaction_manager invariants and toxicity_score bounds [15.0, 61.0]."""
        dsc_trma_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_trma_modera_issues.append("DSC-trma-05: missing moderation_hold_id")
        if self.toxicity_score_trma < 15.0 or self.toxicity_score_trma > 61.0:
            dsc_trma_modera_issues.append(f"DSC-trma-05: toxicity_score={self.toxicity_score_trma} outside [15.0, 61.0]")
        if self.discussions_trma_stage not in DSC_TRANSACTION_MANAGER_STATES:
            dsc_trma_modera_issues.append(f"DSC-trma-05: invalid stage {self.discussions_trma_stage}")
        return len(dsc_trma_modera_issues) == 0, dsc_trma_modera_issues


class DiscussionsTransactionManagerModerationHoldProcessor:
    """Transaction & Rollback Manager processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 61
    DSC_MODERATION_HOLD_FACTOR = 1.08

    def __init__(self):
        self._dsc_trma_modera_registry: Dict[str, DiscussionsTransactionManagerModerationHoldRecord] = {}
        self._dsc_trma_modera_audit: List[str] = []

    def upsert_moderation_hold_trma(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsTransactionManagerModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in transaction_manager."""
        dsc_trma_modera_rec = DiscussionsTransactionManagerModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_trma_stage=stage,
            toxicity_score_trma=float(value),
        )
        self._dsc_trma_modera_registry[rec_id] = dsc_trma_modera_rec
        self._dsc_trma_modera_audit.append(f"DSC:trma:ModerationHold:{rec_id}={value:.2f}")
        return dsc_trma_modera_rec

    def smooth_moderation_hold_series(self, dsc_trma_modera_series: List[float], alpha: float = 0.34) -> Dict[str, Any]:
        """Apply exponential smoothing over ModerationHold toxicity_score time series."""
        if not dsc_trma_modera_series:
            return {"entity": "ModerationHold", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        dsc_trma_modera_ema = dsc_trma_modera_series[0] * self.DSC_MODERATION_HOLD_FACTOR
        dsc_trma_modera_prev = dsc_trma_modera_ema
        for dsc_trma_modera_pt in dsc_trma_modera_series[1:]:
            dsc_trma_modera_prev = dsc_trma_modera_ema
            dsc_trma_modera_adj = (dsc_trma_modera_pt * self.DSC_MODERATION_HOLD_FACTOR) + 0.2
            dsc_trma_modera_ema = (alpha * dsc_trma_modera_adj) + ((1.0 - alpha) * dsc_trma_modera_ema)
        return {
            "entity": "ModerationHold",
            "metric": "toxicity_score",
            "ema": round(dsc_trma_modera_ema, 4),
            "slope": round(dsc_trma_modera_ema - dsc_trma_modera_prev, 4),
        }

    def filter_moderation_hold_above_trma(self, min_toxicity_score: float = 29.0) -> List[DiscussionsTransactionManagerModerationHoldRecord]:
        """Return ModerationHold records in transaction_manager where toxicity_score_trma >= threshold."""
        return [r for r in self._dsc_trma_modera_registry.values() if r.toxicity_score_trma >= min_toxicity_score]

    def export_moderation_hold_snapshot_trma(self) -> str:
        """Serialize ModerationHold transaction_manager registry state as JSON snapshot."""
        dsc_trma_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_trma_stage,
                "toxicity_score": r.toxicity_score_trma,
                "score": r.compute_moderation_hold_score_trma(),
            }
            for r in self._dsc_trma_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "transaction_manager", "entity": "ModerationHold", "rows": dsc_trma_modera_rows}, indent=2)

@dataclass
class DiscussionsTransactionManagerMentionTagRecord:
    """Transaction & Rollback Manager record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_trma_stage: str = "ENDORSED"
    reply_velocity_trma: float = 1.9
    dsc_trma_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "trma", "mention_tag"])
    dsc_trma_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_trma(self, weight: float = 1.25) -> float:
        """Evaluate trma weighted reply_velocity score for MentionTag."""
        dsc_trma_mentio_raw = (self.reply_velocity_trma * weight) + 0.9
        dsc_trma_mentio_clamped = max(1.0, min(90.0, dsc_trma_mentio_raw))
        return round(dsc_trma_mentio_clamped, 4)

    def validate_mention_tag_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag transaction_manager invariants and reply_velocity bounds [1.0, 90.0]."""
        dsc_trma_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_trma_mentio_issues.append("DSC-trma-06: missing mention_tag_id")
        if self.reply_velocity_trma < 1.0 or self.reply_velocity_trma > 90.0:
            dsc_trma_mentio_issues.append(f"DSC-trma-06: reply_velocity={self.reply_velocity_trma} outside [1.0, 90.0]")
        if self.discussions_trma_stage not in DSC_TRANSACTION_MANAGER_STATES:
            dsc_trma_mentio_issues.append(f"DSC-trma-06: invalid stage {self.discussions_trma_stage}")
        return len(dsc_trma_mentio_issues) == 0, dsc_trma_mentio_issues


class DiscussionsTransactionManagerMentionTagProcessor:
    """Transaction & Rollback Manager processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 90
    DSC_MENTION_TAG_FACTOR = 1.25

    def __init__(self):
        self._dsc_trma_mentio_registry: Dict[str, DiscussionsTransactionManagerMentionTagRecord] = {}
        self._dsc_trma_mentio_audit: List[str] = []

    def upsert_mention_tag_trma(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsTransactionManagerMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in transaction_manager."""
        dsc_trma_mentio_rec = DiscussionsTransactionManagerMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_trma_stage=stage,
            reply_velocity_trma=float(value),
        )
        self._dsc_trma_mentio_registry[rec_id] = dsc_trma_mentio_rec
        self._dsc_trma_mentio_audit.append(f"DSC:trma:MentionTag:{rec_id}={value:.2f}")
        return dsc_trma_mentio_rec

    def quantiles_mention_tag_band(self, dsc_trma_mentio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MentionTag reply_velocity."""
        if not dsc_trma_mentio_values:
            return {"entity": "MentionTag", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_trma_mentio_sorted = sorted(round(v * self.DSC_MENTION_TAG_FACTOR + 0.9, 4) for v in dsc_trma_mentio_values)
        dsc_trma_mentio_k = len(dsc_trma_mentio_sorted) - 1
        dsc_trma_mentio_p25 = dsc_trma_mentio_sorted[int(0.25 * dsc_trma_mentio_k)]
        dsc_trma_mentio_p50 = dsc_trma_mentio_sorted[int(0.50 * dsc_trma_mentio_k)]
        dsc_trma_mentio_p90 = dsc_trma_mentio_sorted[int(0.90 * dsc_trma_mentio_k)]
        return {
            "entity": "MentionTag",
            "metric": "reply_velocity",
            "p25": dsc_trma_mentio_p25,
            "p50": dsc_trma_mentio_p50,
            "p90": dsc_trma_mentio_p90,
        }

    def filter_mention_tag_above_trma(self, min_reply_velocity: float = 18.5) -> List[DiscussionsTransactionManagerMentionTagRecord]:
        """Return MentionTag records in transaction_manager where reply_velocity_trma >= threshold."""
        return [r for r in self._dsc_trma_mentio_registry.values() if r.reply_velocity_trma >= min_reply_velocity]

    def export_mention_tag_snapshot_trma(self) -> str:
        """Serialize MentionTag transaction_manager registry state as JSON snapshot."""
        dsc_trma_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_trma_stage,
                "reply_velocity": r.reply_velocity_trma,
                "score": r.compute_mention_tag_score_trma(),
            }
            for r in self._dsc_trma_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "transaction_manager", "entity": "MentionTag", "rows": dsc_trma_mentio_rows}, indent=2)
