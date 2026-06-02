"""Enterprise LMS Discussions: Alert & Notification Dispatcher.

Domain Code: DSC | Module: discussions.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
DSC_NOTIFICATION_DISPATCHER_SEED = 300
DSC_NOTIFICATION_DISPATCHER_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_NOTIFICATION_DISPATCHER_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsNotificationDispatcherDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.25
    reply_velocity: float = 1.0
    endorse_ratio: float = 40.0
    thread_depth: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_notification_dispatcher_300"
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

class DiscussionsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Discussions (DSC)."""

    def __init__(self, capacity: int = 400):
        self.capacity = capacity
        self._discussions_notification_dispatcher_items: Dict[str, DiscussionsNotificationDispatcherDescriptor] = {}
        self._discussions_notification_dispatcher_events: List[str] = []

    def register_thread_topic_dsc(self, item: DiscussionsNotificationDispatcherDescriptor) -> DiscussionsNotificationDispatcherDescriptor:
        """Register ThreadTopic descriptor inside Discussions notification_dispatcher."""
        uid = item.discussions_uid
        self._discussions_notification_dispatcher_items[uid] = item
        self._discussions_notification_dispatcher_events.append(f"DSC:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_reply_branch_dsc(self) -> Dict[str, Any]:
        """Summarize toxicity_score and reply_velocity across registered ReplyBranch records."""
        items = list(self._discussions_notification_dispatcher_items.values())
        if not items:
            return {"domain": "discussions", "archetype": "notification_dispatcher", "count": 0, "toxicity_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "toxicity_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "reply_velocity", 0.0) for it in items) / len(items)
        return {
            "domain": "discussions",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "toxicity_score_avg": round(avg_m0, 4),
            "reply_velocity_avg": round(avg_m1, 4),
        }

@dataclass
class DiscussionsNotificationDispatcherThreadTopicRecord:
    """Alert & Notification Dispatcher record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_nodi_stage: str = "POSTED"
    toxicity_score_nodi: float = 1.7
    dsc_nodi_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "nodi", "thread_topic"])
    dsc_nodi_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_nodi(self, weight: float = 1.45) -> float:
        """Evaluate nodi weighted toxicity_score score for ThreadTopic."""
        dsc_nodi_thread_raw = (self.toxicity_score_nodi * weight) + 0.7
        dsc_nodi_thread_clamped = max(1.0, min(50.0, dsc_nodi_thread_raw))
        return round(dsc_nodi_thread_clamped, 4)

    def validate_thread_topic_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic notification_dispatcher invariants and toxicity_score bounds [1.0, 50.0]."""
        dsc_nodi_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_nodi_thread_issues.append("DSC-nodi-01: missing thread_topic_id")
        if self.toxicity_score_nodi < 1.0 or self.toxicity_score_nodi > 50.0:
            dsc_nodi_thread_issues.append(f"DSC-nodi-01: toxicity_score={self.toxicity_score_nodi} outside [1.0, 50.0]")
        if self.discussions_nodi_stage not in DSC_NOTIFICATION_DISPATCHER_STATES:
            dsc_nodi_thread_issues.append(f"DSC-nodi-01: invalid stage {self.discussions_nodi_stage}")
        return len(dsc_nodi_thread_issues) == 0, dsc_nodi_thread_issues


class DiscussionsNotificationDispatcherThreadTopicProcessor:
    """Alert & Notification Dispatcher processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 50
    DSC_THREAD_TOPIC_FACTOR = 1.45

    def __init__(self):
        self._dsc_nodi_thread_registry: Dict[str, DiscussionsNotificationDispatcherThreadTopicRecord] = {}
        self._dsc_nodi_thread_audit: List[str] = []

    def upsert_thread_topic_nodi(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsNotificationDispatcherThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in notification_dispatcher."""
        dsc_nodi_thread_rec = DiscussionsNotificationDispatcherThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_nodi_stage=stage,
            toxicity_score_nodi=float(value),
        )
        self._dsc_nodi_thread_registry[rec_id] = dsc_nodi_thread_rec
        self._dsc_nodi_thread_audit.append(f"DSC:nodi:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_nodi_thread_rec

    def quantiles_thread_topic_band(self, dsc_nodi_thread_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ThreadTopic toxicity_score."""
        if not dsc_nodi_thread_values:
            return {"entity": "ThreadTopic", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_nodi_thread_sorted = sorted(round(v * self.DSC_THREAD_TOPIC_FACTOR + 0.7, 4) for v in dsc_nodi_thread_values)
        dsc_nodi_thread_k = len(dsc_nodi_thread_sorted) - 1
        dsc_nodi_thread_p25 = dsc_nodi_thread_sorted[int(0.25 * dsc_nodi_thread_k)]
        dsc_nodi_thread_p50 = dsc_nodi_thread_sorted[int(0.50 * dsc_nodi_thread_k)]
        dsc_nodi_thread_p90 = dsc_nodi_thread_sorted[int(0.90 * dsc_nodi_thread_k)]
        return {
            "entity": "ThreadTopic",
            "metric": "toxicity_score",
            "p25": dsc_nodi_thread_p25,
            "p50": dsc_nodi_thread_p50,
            "p90": dsc_nodi_thread_p90,
        }

    def filter_thread_topic_above_nodi(self, min_toxicity_score: float = 1.0) -> List[DiscussionsNotificationDispatcherThreadTopicRecord]:
        """Return ThreadTopic records in notification_dispatcher where toxicity_score_nodi >= threshold."""
        return [r for r in self._dsc_nodi_thread_registry.values() if r.toxicity_score_nodi >= min_toxicity_score]

    def export_thread_topic_snapshot_nodi(self) -> str:
        """Serialize ThreadTopic notification_dispatcher registry state as JSON snapshot."""
        dsc_nodi_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_nodi_stage,
                "toxicity_score": r.toxicity_score_nodi,
                "score": r.compute_thread_topic_score_nodi(),
            }
            for r in self._dsc_nodi_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "notification_dispatcher", "entity": "ThreadTopic", "rows": dsc_nodi_thread_rows}, indent=2)

@dataclass
class DiscussionsNotificationDispatcherReplyBranchRecord:
    """Alert & Notification Dispatcher record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_nodi_stage: str = "ENDORSED"
    reply_velocity_nodi: float = 14.5
    dsc_nodi_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "nodi", "reply_branch"])
    dsc_nodi_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_nodi(self, weight: float = 1.62) -> float:
        """Evaluate nodi weighted reply_velocity score for ReplyBranch."""
        dsc_nodi_reply__raw = (self.reply_velocity_nodi * weight) + 2.5
        dsc_nodi_reply__clamped = max(12.0, min(79.0, dsc_nodi_reply__raw))
        return round(dsc_nodi_reply__clamped, 4)

    def validate_reply_branch_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch notification_dispatcher invariants and reply_velocity bounds [12.0, 79.0]."""
        dsc_nodi_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_nodi_reply__issues.append("DSC-nodi-02: missing reply_branch_id")
        if self.reply_velocity_nodi < 12.0 or self.reply_velocity_nodi > 79.0:
            dsc_nodi_reply__issues.append(f"DSC-nodi-02: reply_velocity={self.reply_velocity_nodi} outside [12.0, 79.0]")
        if self.discussions_nodi_stage not in DSC_NOTIFICATION_DISPATCHER_STATES:
            dsc_nodi_reply__issues.append(f"DSC-nodi-02: invalid stage {self.discussions_nodi_stage}")
        return len(dsc_nodi_reply__issues) == 0, dsc_nodi_reply__issues


class DiscussionsNotificationDispatcherReplyBranchProcessor:
    """Alert & Notification Dispatcher processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 79
    DSC_REPLY_BRANCH_FACTOR = 1.62

    def __init__(self):
        self._dsc_nodi_reply__registry: Dict[str, DiscussionsNotificationDispatcherReplyBranchRecord] = {}
        self._dsc_nodi_reply__audit: List[str] = []

    def upsert_reply_branch_nodi(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsNotificationDispatcherReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in notification_dispatcher."""
        dsc_nodi_reply__rec = DiscussionsNotificationDispatcherReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_nodi_stage=stage,
            reply_velocity_nodi=float(value),
        )
        self._dsc_nodi_reply__registry[rec_id] = dsc_nodi_reply__rec
        self._dsc_nodi_reply__audit.append(f"DSC:nodi:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_nodi_reply__rec

    def audit_reply_branch_drift(self, dsc_nodi_reply__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReplyBranch threshold drift and integrity digest."""
        dsc_nodi_reply__breaches = [x for x in dsc_nodi_reply__obs if x < 12.0 or x > 79.0]
        dsc_nodi_reply__digest_src = f"DSC:nodi:ReplyBranch:{len(dsc_nodi_reply__obs)}:{len(dsc_nodi_reply__breaches)}"
        dsc_nodi_reply__digest = hashlib.sha256(dsc_nodi_reply__digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_nodi_reply__ratio = round(len(dsc_nodi_reply__breaches) / float(len(dsc_nodi_reply__obs)), 4) if dsc_nodi_reply__obs else 0.0
        return {
            "entity": "ReplyBranch",
            "total": len(dsc_nodi_reply__obs),
            "breaches": len(dsc_nodi_reply__breaches),
            "breach_ratio": dsc_nodi_reply__ratio,
            "digest": dsc_nodi_reply__digest,
        }

    def filter_reply_branch_above_nodi(self, min_reply_velocity: float = 15.5) -> List[DiscussionsNotificationDispatcherReplyBranchRecord]:
        """Return ReplyBranch records in notification_dispatcher where reply_velocity_nodi >= threshold."""
        return [r for r in self._dsc_nodi_reply__registry.values() if r.reply_velocity_nodi >= min_reply_velocity]

    def export_reply_branch_snapshot_nodi(self) -> str:
        """Serialize ReplyBranch notification_dispatcher registry state as JSON snapshot."""
        dsc_nodi_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_nodi_stage,
                "reply_velocity": r.reply_velocity_nodi,
                "score": r.compute_reply_branch_score_nodi(),
            }
            for r in self._dsc_nodi_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "notification_dispatcher", "entity": "ReplyBranch", "rows": dsc_nodi_reply__rows}, indent=2)

@dataclass
class DiscussionsNotificationDispatcherSentimentFlagRecord:
    """Alert & Notification Dispatcher record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_nodi_stage: str = "FLAGGED"
    endorse_ratio_nodi: float = 27.3
    dsc_nodi_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "nodi", "sentiment_flag"])
    dsc_nodi_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_nodi(self, weight: float = 1.79) -> float:
        """Evaluate nodi weighted endorse_ratio score for SentimentFlag."""
        dsc_nodi_sentim_raw = (self.endorse_ratio_nodi * weight) + 4.3
        dsc_nodi_sentim_clamped = max(23.0, min(108.0, dsc_nodi_sentim_raw))
        return round(dsc_nodi_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag notification_dispatcher invariants and endorse_ratio bounds [23.0, 108.0]."""
        dsc_nodi_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_nodi_sentim_issues.append("DSC-nodi-03: missing sentiment_flag_id")
        if self.endorse_ratio_nodi < 23.0 or self.endorse_ratio_nodi > 108.0:
            dsc_nodi_sentim_issues.append(f"DSC-nodi-03: endorse_ratio={self.endorse_ratio_nodi} outside [23.0, 108.0]")
        if self.discussions_nodi_stage not in DSC_NOTIFICATION_DISPATCHER_STATES:
            dsc_nodi_sentim_issues.append(f"DSC-nodi-03: invalid stage {self.discussions_nodi_stage}")
        return len(dsc_nodi_sentim_issues) == 0, dsc_nodi_sentim_issues


class DiscussionsNotificationDispatcherSentimentFlagProcessor:
    """Alert & Notification Dispatcher processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 108
    DSC_SENTIMENT_FLAG_FACTOR = 1.79

    def __init__(self):
        self._dsc_nodi_sentim_registry: Dict[str, DiscussionsNotificationDispatcherSentimentFlagRecord] = {}
        self._dsc_nodi_sentim_audit: List[str] = []

    def upsert_sentiment_flag_nodi(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsNotificationDispatcherSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in notification_dispatcher."""
        dsc_nodi_sentim_rec = DiscussionsNotificationDispatcherSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_nodi_stage=stage,
            endorse_ratio_nodi=float(value),
        )
        self._dsc_nodi_sentim_registry[rec_id] = dsc_nodi_sentim_rec
        self._dsc_nodi_sentim_audit.append(f"DSC:nodi:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_nodi_sentim_rec

    def entropy_sentiment_flag_buckets(self, dsc_nodi_sentim_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SentimentFlag."""
        if not dsc_nodi_sentim_points:
            return {"entity": "SentimentFlag", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        dsc_nodi_sentim_lo, dsc_nodi_sentim_hi = min(dsc_nodi_sentim_points), max(dsc_nodi_sentim_points)
        dsc_nodi_sentim_span = (dsc_nodi_sentim_hi - dsc_nodi_sentim_lo) or 1.0
        dsc_nodi_sentim_hist = [0] * bins
        for dsc_nodi_sentim_p in dsc_nodi_sentim_points:
            dsc_nodi_sentim_bi = min(bins - 1, int(((dsc_nodi_sentim_p - dsc_nodi_sentim_lo) / dsc_nodi_sentim_span) * bins))
            dsc_nodi_sentim_hist[dsc_nodi_sentim_bi] += 1
        dsc_nodi_sentim_tot = float(len(dsc_nodi_sentim_points))
        dsc_nodi_sentim_ent = -sum((c / dsc_nodi_sentim_tot) * math.log2(c / dsc_nodi_sentim_tot) for c in dsc_nodi_sentim_hist if c > 0)
        return {
            "entity": "SentimentFlag",
            "bins": dsc_nodi_sentim_hist,
            "entropy": round(dsc_nodi_sentim_ent, 4),
        }

    def filter_sentiment_flag_above_nodi(self, min_endorse_ratio: float = 30.0) -> List[DiscussionsNotificationDispatcherSentimentFlagRecord]:
        """Return SentimentFlag records in notification_dispatcher where endorse_ratio_nodi >= threshold."""
        return [r for r in self._dsc_nodi_sentim_registry.values() if r.endorse_ratio_nodi >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_nodi(self) -> str:
        """Serialize SentimentFlag notification_dispatcher registry state as JSON snapshot."""
        dsc_nodi_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_nodi_stage,
                "endorse_ratio": r.endorse_ratio_nodi,
                "score": r.compute_sentiment_flag_score_nodi(),
            }
            for r in self._dsc_nodi_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "notification_dispatcher", "entity": "SentimentFlag", "rows": dsc_nodi_sentim_rows}, indent=2)

@dataclass
class DiscussionsNotificationDispatcherEndorseBadgeRecord:
    """Alert & Notification Dispatcher record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_nodi_stage: str = "ARCHIVED"
    thread_depth_nodi: float = 10.4
    dsc_nodi_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "nodi", "endorse_badge"])
    dsc_nodi_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_nodi(self, weight: float = 1.11) -> float:
        """Evaluate nodi weighted thread_depth score for EndorseBadge."""
        dsc_nodi_endors_raw = (self.thread_depth_nodi * weight) + 1.4
        dsc_nodi_endors_clamped = max(9.0, min(137.0, dsc_nodi_endors_raw))
        return round(dsc_nodi_endors_clamped, 4)

    def validate_endorse_badge_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge notification_dispatcher invariants and thread_depth bounds [9.0, 137.0]."""
        dsc_nodi_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_nodi_endors_issues.append("DSC-nodi-04: missing endorse_badge_id")
        if self.thread_depth_nodi < 9.0 or self.thread_depth_nodi > 137.0:
            dsc_nodi_endors_issues.append(f"DSC-nodi-04: thread_depth={self.thread_depth_nodi} outside [9.0, 137.0]")
        if self.discussions_nodi_stage not in DSC_NOTIFICATION_DISPATCHER_STATES:
            dsc_nodi_endors_issues.append(f"DSC-nodi-04: invalid stage {self.discussions_nodi_stage}")
        return len(dsc_nodi_endors_issues) == 0, dsc_nodi_endors_issues


class DiscussionsNotificationDispatcherEndorseBadgeProcessor:
    """Alert & Notification Dispatcher processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 137
    DSC_ENDORSE_BADGE_FACTOR = 1.11

    def __init__(self):
        self._dsc_nodi_endors_registry: Dict[str, DiscussionsNotificationDispatcherEndorseBadgeRecord] = {}
        self._dsc_nodi_endors_audit: List[str] = []

    def upsert_endorse_badge_nodi(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsNotificationDispatcherEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in notification_dispatcher."""
        dsc_nodi_endors_rec = DiscussionsNotificationDispatcherEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_nodi_stage=stage,
            thread_depth_nodi=float(value),
        )
        self._dsc_nodi_endors_registry[rec_id] = dsc_nodi_endors_rec
        self._dsc_nodi_endors_audit.append(f"DSC:nodi:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_nodi_endors_rec

    def evaluate_endorse_badge_cohort(self, dsc_nodi_endors_samples: List[float]) -> Dict[str, Any]:
        """Compute EndorseBadge cohort dispersion and z-score outlier count."""
        if not dsc_nodi_endors_samples:
            return {"entity": "EndorseBadge", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_nodi_endors_scaled = [round((v * self.DSC_ENDORSE_BADGE_FACTOR) + 1.4, 4) for v in dsc_nodi_endors_samples]
        dsc_nodi_endors_n = len(dsc_nodi_endors_scaled)
        dsc_nodi_endors_mean = sum(dsc_nodi_endors_scaled) / float(dsc_nodi_endors_n)
        dsc_nodi_endors_var = sum((x - dsc_nodi_endors_mean) ** 2 for x in dsc_nodi_endors_scaled) / float(dsc_nodi_endors_n)
        dsc_nodi_endors_std = math.sqrt(dsc_nodi_endors_var) or 1e-6
        dsc_nodi_endors_outliers = sum(1 for x in dsc_nodi_endors_scaled if abs(x - dsc_nodi_endors_mean) > 2.0 * dsc_nodi_endors_std)
        return {
            "entity": "EndorseBadge",
            "metric": "thread_depth",
            "count": dsc_nodi_endors_n,
            "mean": round(dsc_nodi_endors_mean, 4),
            "std_dev": round(dsc_nodi_endors_std, 4),
            "outliers": dsc_nodi_endors_outliers,
        }

    def filter_endorse_badge_above_nodi(self, min_thread_depth: float = 19.5) -> List[DiscussionsNotificationDispatcherEndorseBadgeRecord]:
        """Return EndorseBadge records in notification_dispatcher where thread_depth_nodi >= threshold."""
        return [r for r in self._dsc_nodi_endors_registry.values() if r.thread_depth_nodi >= min_thread_depth]

    def export_endorse_badge_snapshot_nodi(self) -> str:
        """Serialize EndorseBadge notification_dispatcher registry state as JSON snapshot."""
        dsc_nodi_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_nodi_stage,
                "thread_depth": r.thread_depth_nodi,
                "score": r.compute_endorse_badge_score_nodi(),
            }
            for r in self._dsc_nodi_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "notification_dispatcher", "entity": "EndorseBadge", "rows": dsc_nodi_endors_rows}, indent=2)

@dataclass
class DiscussionsNotificationDispatcherModerationHoldRecord:
    """Alert & Notification Dispatcher record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_nodi_stage: str = "POSTED"
    toxicity_score_nodi: float = 23.2
    dsc_nodi_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "nodi", "moderation_hold"])
    dsc_nodi_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_nodi(self, weight: float = 1.28) -> float:
        """Evaluate nodi weighted toxicity_score score for ModerationHold."""
        dsc_nodi_modera_raw = (self.toxicity_score_nodi * weight) + 3.2
        dsc_nodi_modera_clamped = max(20.0, min(166.0, dsc_nodi_modera_raw))
        return round(dsc_nodi_modera_clamped, 4)

    def validate_moderation_hold_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold notification_dispatcher invariants and toxicity_score bounds [20.0, 166.0]."""
        dsc_nodi_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_nodi_modera_issues.append("DSC-nodi-05: missing moderation_hold_id")
        if self.toxicity_score_nodi < 20.0 or self.toxicity_score_nodi > 166.0:
            dsc_nodi_modera_issues.append(f"DSC-nodi-05: toxicity_score={self.toxicity_score_nodi} outside [20.0, 166.0]")
        if self.discussions_nodi_stage not in DSC_NOTIFICATION_DISPATCHER_STATES:
            dsc_nodi_modera_issues.append(f"DSC-nodi-05: invalid stage {self.discussions_nodi_stage}")
        return len(dsc_nodi_modera_issues) == 0, dsc_nodi_modera_issues


class DiscussionsNotificationDispatcherModerationHoldProcessor:
    """Alert & Notification Dispatcher processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 166
    DSC_MODERATION_HOLD_FACTOR = 1.28

    def __init__(self):
        self._dsc_nodi_modera_registry: Dict[str, DiscussionsNotificationDispatcherModerationHoldRecord] = {}
        self._dsc_nodi_modera_audit: List[str] = []

    def upsert_moderation_hold_nodi(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsNotificationDispatcherModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in notification_dispatcher."""
        dsc_nodi_modera_rec = DiscussionsNotificationDispatcherModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_nodi_stage=stage,
            toxicity_score_nodi=float(value),
        )
        self._dsc_nodi_modera_registry[rec_id] = dsc_nodi_modera_rec
        self._dsc_nodi_modera_audit.append(f"DSC:nodi:ModerationHold:{rec_id}={value:.2f}")
        return dsc_nodi_modera_rec

    def smooth_moderation_hold_series(self, dsc_nodi_modera_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over ModerationHold toxicity_score time series."""
        if not dsc_nodi_modera_series:
            return {"entity": "ModerationHold", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        dsc_nodi_modera_ema = dsc_nodi_modera_series[0] * self.DSC_MODERATION_HOLD_FACTOR
        dsc_nodi_modera_prev = dsc_nodi_modera_ema
        for dsc_nodi_modera_pt in dsc_nodi_modera_series[1:]:
            dsc_nodi_modera_prev = dsc_nodi_modera_ema
            dsc_nodi_modera_adj = (dsc_nodi_modera_pt * self.DSC_MODERATION_HOLD_FACTOR) + 3.2
            dsc_nodi_modera_ema = (alpha * dsc_nodi_modera_adj) + ((1.0 - alpha) * dsc_nodi_modera_ema)
        return {
            "entity": "ModerationHold",
            "metric": "toxicity_score",
            "ema": round(dsc_nodi_modera_ema, 4),
            "slope": round(dsc_nodi_modera_ema - dsc_nodi_modera_prev, 4),
        }

    def filter_moderation_hold_above_nodi(self, min_toxicity_score: float = 34.0) -> List[DiscussionsNotificationDispatcherModerationHoldRecord]:
        """Return ModerationHold records in notification_dispatcher where toxicity_score_nodi >= threshold."""
        return [r for r in self._dsc_nodi_modera_registry.values() if r.toxicity_score_nodi >= min_toxicity_score]

    def export_moderation_hold_snapshot_nodi(self) -> str:
        """Serialize ModerationHold notification_dispatcher registry state as JSON snapshot."""
        dsc_nodi_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_nodi_stage,
                "toxicity_score": r.toxicity_score_nodi,
                "score": r.compute_moderation_hold_score_nodi(),
            }
            for r in self._dsc_nodi_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "notification_dispatcher", "entity": "ModerationHold", "rows": dsc_nodi_modera_rows}, indent=2)

@dataclass
class DiscussionsNotificationDispatcherMentionTagRecord:
    """Alert & Notification Dispatcher record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_nodi_stage: str = "ENDORSED"
    reply_velocity_nodi: float = 6.3
    dsc_nodi_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "nodi", "mention_tag"])
    dsc_nodi_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_nodi(self, weight: float = 1.45) -> float:
        """Evaluate nodi weighted reply_velocity score for MentionTag."""
        dsc_nodi_mentio_raw = (self.reply_velocity_nodi * weight) + 0.3
        dsc_nodi_mentio_clamped = max(6.0, min(195.0, dsc_nodi_mentio_raw))
        return round(dsc_nodi_mentio_clamped, 4)

    def validate_mention_tag_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag notification_dispatcher invariants and reply_velocity bounds [6.0, 195.0]."""
        dsc_nodi_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_nodi_mentio_issues.append("DSC-nodi-06: missing mention_tag_id")
        if self.reply_velocity_nodi < 6.0 or self.reply_velocity_nodi > 195.0:
            dsc_nodi_mentio_issues.append(f"DSC-nodi-06: reply_velocity={self.reply_velocity_nodi} outside [6.0, 195.0]")
        if self.discussions_nodi_stage not in DSC_NOTIFICATION_DISPATCHER_STATES:
            dsc_nodi_mentio_issues.append(f"DSC-nodi-06: invalid stage {self.discussions_nodi_stage}")
        return len(dsc_nodi_mentio_issues) == 0, dsc_nodi_mentio_issues


class DiscussionsNotificationDispatcherMentionTagProcessor:
    """Alert & Notification Dispatcher processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 195
    DSC_MENTION_TAG_FACTOR = 1.45

    def __init__(self):
        self._dsc_nodi_mentio_registry: Dict[str, DiscussionsNotificationDispatcherMentionTagRecord] = {}
        self._dsc_nodi_mentio_audit: List[str] = []

    def upsert_mention_tag_nodi(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsNotificationDispatcherMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in notification_dispatcher."""
        dsc_nodi_mentio_rec = DiscussionsNotificationDispatcherMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_nodi_stage=stage,
            reply_velocity_nodi=float(value),
        )
        self._dsc_nodi_mentio_registry[rec_id] = dsc_nodi_mentio_rec
        self._dsc_nodi_mentio_audit.append(f"DSC:nodi:MentionTag:{rec_id}={value:.2f}")
        return dsc_nodi_mentio_rec

    def quantiles_mention_tag_band(self, dsc_nodi_mentio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MentionTag reply_velocity."""
        if not dsc_nodi_mentio_values:
            return {"entity": "MentionTag", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_nodi_mentio_sorted = sorted(round(v * self.DSC_MENTION_TAG_FACTOR + 0.3, 4) for v in dsc_nodi_mentio_values)
        dsc_nodi_mentio_k = len(dsc_nodi_mentio_sorted) - 1
        dsc_nodi_mentio_p25 = dsc_nodi_mentio_sorted[int(0.25 * dsc_nodi_mentio_k)]
        dsc_nodi_mentio_p50 = dsc_nodi_mentio_sorted[int(0.50 * dsc_nodi_mentio_k)]
        dsc_nodi_mentio_p90 = dsc_nodi_mentio_sorted[int(0.90 * dsc_nodi_mentio_k)]
        return {
            "entity": "MentionTag",
            "metric": "reply_velocity",
            "p25": dsc_nodi_mentio_p25,
            "p50": dsc_nodi_mentio_p50,
            "p90": dsc_nodi_mentio_p90,
        }

    def filter_mention_tag_above_nodi(self, min_reply_velocity: float = 23.5) -> List[DiscussionsNotificationDispatcherMentionTagRecord]:
        """Return MentionTag records in notification_dispatcher where reply_velocity_nodi >= threshold."""
        return [r for r in self._dsc_nodi_mentio_registry.values() if r.reply_velocity_nodi >= min_reply_velocity]

    def export_mention_tag_snapshot_nodi(self) -> str:
        """Serialize MentionTag notification_dispatcher registry state as JSON snapshot."""
        dsc_nodi_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_nodi_stage,
                "reply_velocity": r.reply_velocity_nodi,
                "score": r.compute_mention_tag_score_nodi(),
            }
            for r in self._dsc_nodi_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "notification_dispatcher", "entity": "MentionTag", "rows": dsc_nodi_mentio_rows}, indent=2)
