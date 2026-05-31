"""Enterprise LMS Discussions: Business Intelligence Data Connector.

Domain Code: DSC | Module: discussions.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_BI_CONNECTOR_VERSION = "2.6.7"
DSC_BI_CONNECTOR_SEED = 307
DSC_BI_CONNECTOR_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_BI_CONNECTOR_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsBiConnectorDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.32
    reply_velocity: float = 1.35
    endorse_ratio: float = 47.0
    thread_depth: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_bi_connector_307"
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

class DiscussionsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Discussions (DSC)."""

    def __init__(self, capacity: int = 407):
        self.capacity = capacity
        self._discussions_bi_connector_items: Dict[str, DiscussionsBiConnectorDescriptor] = {}
        self._discussions_bi_connector_events: List[str] = []

    def register_thread_topic_dsc(self, item: DiscussionsBiConnectorDescriptor) -> DiscussionsBiConnectorDescriptor:
        """Register ThreadTopic descriptor inside Discussions bi_connector."""
        uid = item.discussions_uid
        self._discussions_bi_connector_items[uid] = item
        self._discussions_bi_connector_events.append(f"DSC:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_reply_branch_dsc(self) -> Dict[str, Any]:
        """Summarize toxicity_score and reply_velocity across registered ReplyBranch records."""
        items = list(self._discussions_bi_connector_items.values())
        if not items:
            return {"domain": "discussions", "archetype": "bi_connector", "count": 0, "toxicity_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "toxicity_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "reply_velocity", 0.0) for it in items) / len(items)
        return {
            "domain": "discussions",
            "archetype": "bi_connector",
            "count": len(items),
            "toxicity_score_avg": round(avg_m0, 4),
            "reply_velocity_avg": round(avg_m1, 4),
        }

@dataclass
class DiscussionsBiConnectorThreadTopicRecord:
    """Business Intelligence Data Connector record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_bico_stage: str = "POSTED"
    toxicity_score_bico: float = 10.8
    dsc_bico_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "bico", "thread_topic"])
    dsc_bico_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_bico(self, weight: float = 1.52) -> float:
        """Evaluate bico weighted toxicity_score score for ThreadTopic."""
        dsc_bico_thread_raw = (self.toxicity_score_bico * weight) + 2.8
        dsc_bico_thread_clamped = max(8.0, min(57.0, dsc_bico_thread_raw))
        return round(dsc_bico_thread_clamped, 4)

    def validate_thread_topic_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic bi_connector invariants and toxicity_score bounds [8.0, 57.0]."""
        dsc_bico_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_bico_thread_issues.append("DSC-bico-01: missing thread_topic_id")
        if self.toxicity_score_bico < 8.0 or self.toxicity_score_bico > 57.0:
            dsc_bico_thread_issues.append(f"DSC-bico-01: toxicity_score={self.toxicity_score_bico} outside [8.0, 57.0]")
        if self.discussions_bico_stage not in DSC_BI_CONNECTOR_STATES:
            dsc_bico_thread_issues.append(f"DSC-bico-01: invalid stage {self.discussions_bico_stage}")
        return len(dsc_bico_thread_issues) == 0, dsc_bico_thread_issues


class DiscussionsBiConnectorThreadTopicProcessor:
    """Business Intelligence Data Connector processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 57
    DSC_THREAD_TOPIC_FACTOR = 1.52

    def __init__(self):
        self._dsc_bico_thread_registry: Dict[str, DiscussionsBiConnectorThreadTopicRecord] = {}
        self._dsc_bico_thread_audit: List[str] = []

    def upsert_thread_topic_bico(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsBiConnectorThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in bi_connector."""
        dsc_bico_thread_rec = DiscussionsBiConnectorThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_bico_stage=stage,
            toxicity_score_bico=float(value),
        )
        self._dsc_bico_thread_registry[rec_id] = dsc_bico_thread_rec
        self._dsc_bico_thread_audit.append(f"DSC:bico:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_bico_thread_rec

    def audit_thread_topic_drift(self, dsc_bico_thread_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ThreadTopic threshold drift and integrity digest."""
        dsc_bico_thread_breaches = [x for x in dsc_bico_thread_obs if x < 8.0 or x > 57.0]
        dsc_bico_thread_digest_src = f"DSC:bico:ThreadTopic:{len(dsc_bico_thread_obs)}:{len(dsc_bico_thread_breaches)}"
        dsc_bico_thread_digest = hashlib.sha256(dsc_bico_thread_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_bico_thread_ratio = round(len(dsc_bico_thread_breaches) / float(len(dsc_bico_thread_obs)), 4) if dsc_bico_thread_obs else 0.0
        return {
            "entity": "ThreadTopic",
            "total": len(dsc_bico_thread_obs),
            "breaches": len(dsc_bico_thread_breaches),
            "breach_ratio": dsc_bico_thread_ratio,
            "digest": dsc_bico_thread_digest,
        }

    def filter_thread_topic_above_bico(self, min_toxicity_score: float = 8.0) -> List[DiscussionsBiConnectorThreadTopicRecord]:
        """Return ThreadTopic records in bi_connector where toxicity_score_bico >= threshold."""
        return [r for r in self._dsc_bico_thread_registry.values() if r.toxicity_score_bico >= min_toxicity_score]

    def export_thread_topic_snapshot_bico(self) -> str:
        """Serialize ThreadTopic bi_connector registry state as JSON snapshot."""
        dsc_bico_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_bico_stage,
                "toxicity_score": r.toxicity_score_bico,
                "score": r.compute_thread_topic_score_bico(),
            }
            for r in self._dsc_bico_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "bi_connector", "entity": "ThreadTopic", "rows": dsc_bico_thread_rows}, indent=2)

@dataclass
class DiscussionsBiConnectorReplyBranchRecord:
    """Business Intelligence Data Connector record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_bico_stage: str = "ENDORSED"
    reply_velocity_bico: float = 19.6
    dsc_bico_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "bico", "reply_branch"])
    dsc_bico_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_bico(self, weight: float = 1.69) -> float:
        """Evaluate bico weighted reply_velocity score for ReplyBranch."""
        dsc_bico_reply__raw = (self.reply_velocity_bico * weight) + 0.6
        dsc_bico_reply__clamped = max(19.0, min(86.0, dsc_bico_reply__raw))
        return round(dsc_bico_reply__clamped, 4)

    def validate_reply_branch_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch bi_connector invariants and reply_velocity bounds [19.0, 86.0]."""
        dsc_bico_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_bico_reply__issues.append("DSC-bico-02: missing reply_branch_id")
        if self.reply_velocity_bico < 19.0 or self.reply_velocity_bico > 86.0:
            dsc_bico_reply__issues.append(f"DSC-bico-02: reply_velocity={self.reply_velocity_bico} outside [19.0, 86.0]")
        if self.discussions_bico_stage not in DSC_BI_CONNECTOR_STATES:
            dsc_bico_reply__issues.append(f"DSC-bico-02: invalid stage {self.discussions_bico_stage}")
        return len(dsc_bico_reply__issues) == 0, dsc_bico_reply__issues


class DiscussionsBiConnectorReplyBranchProcessor:
    """Business Intelligence Data Connector processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 86
    DSC_REPLY_BRANCH_FACTOR = 1.69

    def __init__(self):
        self._dsc_bico_reply__registry: Dict[str, DiscussionsBiConnectorReplyBranchRecord] = {}
        self._dsc_bico_reply__audit: List[str] = []

    def upsert_reply_branch_bico(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsBiConnectorReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in bi_connector."""
        dsc_bico_reply__rec = DiscussionsBiConnectorReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_bico_stage=stage,
            reply_velocity_bico=float(value),
        )
        self._dsc_bico_reply__registry[rec_id] = dsc_bico_reply__rec
        self._dsc_bico_reply__audit.append(f"DSC:bico:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_bico_reply__rec

    def entropy_reply_branch_buckets(self, dsc_bico_reply__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReplyBranch."""
        if not dsc_bico_reply__points:
            return {"entity": "ReplyBranch", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        dsc_bico_reply__lo, dsc_bico_reply__hi = min(dsc_bico_reply__points), max(dsc_bico_reply__points)
        dsc_bico_reply__span = (dsc_bico_reply__hi - dsc_bico_reply__lo) or 1.0
        dsc_bico_reply__hist = [0] * bins
        for dsc_bico_reply__p in dsc_bico_reply__points:
            dsc_bico_reply__bi = min(bins - 1, int(((dsc_bico_reply__p - dsc_bico_reply__lo) / dsc_bico_reply__span) * bins))
            dsc_bico_reply__hist[dsc_bico_reply__bi] += 1
        dsc_bico_reply__tot = float(len(dsc_bico_reply__points))
        dsc_bico_reply__ent = -sum((c / dsc_bico_reply__tot) * math.log2(c / dsc_bico_reply__tot) for c in dsc_bico_reply__hist if c > 0)
        return {
            "entity": "ReplyBranch",
            "bins": dsc_bico_reply__hist,
            "entropy": round(dsc_bico_reply__ent, 4),
        }

    def filter_reply_branch_above_bico(self, min_reply_velocity: float = 22.5) -> List[DiscussionsBiConnectorReplyBranchRecord]:
        """Return ReplyBranch records in bi_connector where reply_velocity_bico >= threshold."""
        return [r for r in self._dsc_bico_reply__registry.values() if r.reply_velocity_bico >= min_reply_velocity]

    def export_reply_branch_snapshot_bico(self) -> str:
        """Serialize ReplyBranch bi_connector registry state as JSON snapshot."""
        dsc_bico_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_bico_stage,
                "reply_velocity": r.reply_velocity_bico,
                "score": r.compute_reply_branch_score_bico(),
            }
            for r in self._dsc_bico_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "bi_connector", "entity": "ReplyBranch", "rows": dsc_bico_reply__rows}, indent=2)

@dataclass
class DiscussionsBiConnectorSentimentFlagRecord:
    """Business Intelligence Data Connector record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_bico_stage: str = "FLAGGED"
    endorse_ratio_bico: float = 8.1
    dsc_bico_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "bico", "sentiment_flag"])
    dsc_bico_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_bico(self, weight: float = 1.01) -> float:
        """Evaluate bico weighted endorse_ratio score for SentimentFlag."""
        dsc_bico_sentim_raw = (self.endorse_ratio_bico * weight) + 3.1
        dsc_bico_sentim_clamped = max(5.0, min(115.0, dsc_bico_sentim_raw))
        return round(dsc_bico_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag bi_connector invariants and endorse_ratio bounds [5.0, 115.0]."""
        dsc_bico_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_bico_sentim_issues.append("DSC-bico-03: missing sentiment_flag_id")
        if self.endorse_ratio_bico < 5.0 or self.endorse_ratio_bico > 115.0:
            dsc_bico_sentim_issues.append(f"DSC-bico-03: endorse_ratio={self.endorse_ratio_bico} outside [5.0, 115.0]")
        if self.discussions_bico_stage not in DSC_BI_CONNECTOR_STATES:
            dsc_bico_sentim_issues.append(f"DSC-bico-03: invalid stage {self.discussions_bico_stage}")
        return len(dsc_bico_sentim_issues) == 0, dsc_bico_sentim_issues


class DiscussionsBiConnectorSentimentFlagProcessor:
    """Business Intelligence Data Connector processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 115
    DSC_SENTIMENT_FLAG_FACTOR = 1.01

    def __init__(self):
        self._dsc_bico_sentim_registry: Dict[str, DiscussionsBiConnectorSentimentFlagRecord] = {}
        self._dsc_bico_sentim_audit: List[str] = []

    def upsert_sentiment_flag_bico(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsBiConnectorSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in bi_connector."""
        dsc_bico_sentim_rec = DiscussionsBiConnectorSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_bico_stage=stage,
            endorse_ratio_bico=float(value),
        )
        self._dsc_bico_sentim_registry[rec_id] = dsc_bico_sentim_rec
        self._dsc_bico_sentim_audit.append(f"DSC:bico:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_bico_sentim_rec

    def evaluate_sentiment_flag_cohort(self, dsc_bico_sentim_samples: List[float]) -> Dict[str, Any]:
        """Compute SentimentFlag cohort dispersion and z-score outlier count."""
        if not dsc_bico_sentim_samples:
            return {"entity": "SentimentFlag", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_bico_sentim_scaled = [round((v * self.DSC_SENTIMENT_FLAG_FACTOR) + 3.1, 4) for v in dsc_bico_sentim_samples]
        dsc_bico_sentim_n = len(dsc_bico_sentim_scaled)
        dsc_bico_sentim_mean = sum(dsc_bico_sentim_scaled) / float(dsc_bico_sentim_n)
        dsc_bico_sentim_var = sum((x - dsc_bico_sentim_mean) ** 2 for x in dsc_bico_sentim_scaled) / float(dsc_bico_sentim_n)
        dsc_bico_sentim_std = math.sqrt(dsc_bico_sentim_var) or 1e-6
        dsc_bico_sentim_outliers = sum(1 for x in dsc_bico_sentim_scaled if abs(x - dsc_bico_sentim_mean) > 2.0 * dsc_bico_sentim_std)
        return {
            "entity": "SentimentFlag",
            "metric": "endorse_ratio",
            "count": dsc_bico_sentim_n,
            "mean": round(dsc_bico_sentim_mean, 4),
            "std_dev": round(dsc_bico_sentim_std, 4),
            "outliers": dsc_bico_sentim_outliers,
        }

    def filter_sentiment_flag_above_bico(self, min_endorse_ratio: float = 12.0) -> List[DiscussionsBiConnectorSentimentFlagRecord]:
        """Return SentimentFlag records in bi_connector where endorse_ratio_bico >= threshold."""
        return [r for r in self._dsc_bico_sentim_registry.values() if r.endorse_ratio_bico >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_bico(self) -> str:
        """Serialize SentimentFlag bi_connector registry state as JSON snapshot."""
        dsc_bico_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_bico_stage,
                "endorse_ratio": r.endorse_ratio_bico,
                "score": r.compute_sentiment_flag_score_bico(),
            }
            for r in self._dsc_bico_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "bi_connector", "entity": "SentimentFlag", "rows": dsc_bico_sentim_rows}, indent=2)

@dataclass
class DiscussionsBiConnectorEndorseBadgeRecord:
    """Business Intelligence Data Connector record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_bico_stage: str = "ARCHIVED"
    thread_depth_bico: float = 16.9
    dsc_bico_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "bico", "endorse_badge"])
    dsc_bico_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_bico(self, weight: float = 1.18) -> float:
        """Evaluate bico weighted thread_depth score for EndorseBadge."""
        dsc_bico_endors_raw = (self.thread_depth_bico * weight) + 0.9
        dsc_bico_endors_clamped = max(16.0, min(144.0, dsc_bico_endors_raw))
        return round(dsc_bico_endors_clamped, 4)

    def validate_endorse_badge_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge bi_connector invariants and thread_depth bounds [16.0, 144.0]."""
        dsc_bico_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_bico_endors_issues.append("DSC-bico-04: missing endorse_badge_id")
        if self.thread_depth_bico < 16.0 or self.thread_depth_bico > 144.0:
            dsc_bico_endors_issues.append(f"DSC-bico-04: thread_depth={self.thread_depth_bico} outside [16.0, 144.0]")
        if self.discussions_bico_stage not in DSC_BI_CONNECTOR_STATES:
            dsc_bico_endors_issues.append(f"DSC-bico-04: invalid stage {self.discussions_bico_stage}")
        return len(dsc_bico_endors_issues) == 0, dsc_bico_endors_issues


class DiscussionsBiConnectorEndorseBadgeProcessor:
    """Business Intelligence Data Connector processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 144
    DSC_ENDORSE_BADGE_FACTOR = 1.18

    def __init__(self):
        self._dsc_bico_endors_registry: Dict[str, DiscussionsBiConnectorEndorseBadgeRecord] = {}
        self._dsc_bico_endors_audit: List[str] = []

    def upsert_endorse_badge_bico(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsBiConnectorEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in bi_connector."""
        dsc_bico_endors_rec = DiscussionsBiConnectorEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_bico_stage=stage,
            thread_depth_bico=float(value),
        )
        self._dsc_bico_endors_registry[rec_id] = dsc_bico_endors_rec
        self._dsc_bico_endors_audit.append(f"DSC:bico:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_bico_endors_rec

    def smooth_endorse_badge_series(self, dsc_bico_endors_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over EndorseBadge thread_depth time series."""
        if not dsc_bico_endors_series:
            return {"entity": "EndorseBadge", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        dsc_bico_endors_ema = dsc_bico_endors_series[0] * self.DSC_ENDORSE_BADGE_FACTOR
        dsc_bico_endors_prev = dsc_bico_endors_ema
        for dsc_bico_endors_pt in dsc_bico_endors_series[1:]:
            dsc_bico_endors_prev = dsc_bico_endors_ema
            dsc_bico_endors_adj = (dsc_bico_endors_pt * self.DSC_ENDORSE_BADGE_FACTOR) + 0.9
            dsc_bico_endors_ema = (alpha * dsc_bico_endors_adj) + ((1.0 - alpha) * dsc_bico_endors_ema)
        return {
            "entity": "EndorseBadge",
            "metric": "thread_depth",
            "ema": round(dsc_bico_endors_ema, 4),
            "slope": round(dsc_bico_endors_ema - dsc_bico_endors_prev, 4),
        }

    def filter_endorse_badge_above_bico(self, min_thread_depth: float = 26.5) -> List[DiscussionsBiConnectorEndorseBadgeRecord]:
        """Return EndorseBadge records in bi_connector where thread_depth_bico >= threshold."""
        return [r for r in self._dsc_bico_endors_registry.values() if r.thread_depth_bico >= min_thread_depth]

    def export_endorse_badge_snapshot_bico(self) -> str:
        """Serialize EndorseBadge bi_connector registry state as JSON snapshot."""
        dsc_bico_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_bico_stage,
                "thread_depth": r.thread_depth_bico,
                "score": r.compute_endorse_badge_score_bico(),
            }
            for r in self._dsc_bico_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "bi_connector", "entity": "EndorseBadge", "rows": dsc_bico_endors_rows}, indent=2)

@dataclass
class DiscussionsBiConnectorModerationHoldRecord:
    """Business Intelligence Data Connector record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_bico_stage: str = "POSTED"
    toxicity_score_bico: float = 5.4
    dsc_bico_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "bico", "moderation_hold"])
    dsc_bico_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_bico(self, weight: float = 1.35) -> float:
        """Evaluate bico weighted toxicity_score score for ModerationHold."""
        dsc_bico_modera_raw = (self.toxicity_score_bico * weight) + 3.4
        dsc_bico_modera_clamped = max(2.0, min(173.0, dsc_bico_modera_raw))
        return round(dsc_bico_modera_clamped, 4)

    def validate_moderation_hold_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold bi_connector invariants and toxicity_score bounds [2.0, 173.0]."""
        dsc_bico_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_bico_modera_issues.append("DSC-bico-05: missing moderation_hold_id")
        if self.toxicity_score_bico < 2.0 or self.toxicity_score_bico > 173.0:
            dsc_bico_modera_issues.append(f"DSC-bico-05: toxicity_score={self.toxicity_score_bico} outside [2.0, 173.0]")
        if self.discussions_bico_stage not in DSC_BI_CONNECTOR_STATES:
            dsc_bico_modera_issues.append(f"DSC-bico-05: invalid stage {self.discussions_bico_stage}")
        return len(dsc_bico_modera_issues) == 0, dsc_bico_modera_issues


class DiscussionsBiConnectorModerationHoldProcessor:
    """Business Intelligence Data Connector processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 173
    DSC_MODERATION_HOLD_FACTOR = 1.35

    def __init__(self):
        self._dsc_bico_modera_registry: Dict[str, DiscussionsBiConnectorModerationHoldRecord] = {}
        self._dsc_bico_modera_audit: List[str] = []

    def upsert_moderation_hold_bico(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsBiConnectorModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in bi_connector."""
        dsc_bico_modera_rec = DiscussionsBiConnectorModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_bico_stage=stage,
            toxicity_score_bico=float(value),
        )
        self._dsc_bico_modera_registry[rec_id] = dsc_bico_modera_rec
        self._dsc_bico_modera_audit.append(f"DSC:bico:ModerationHold:{rec_id}={value:.2f}")
        return dsc_bico_modera_rec

    def quantiles_moderation_hold_band(self, dsc_bico_modera_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ModerationHold toxicity_score."""
        if not dsc_bico_modera_values:
            return {"entity": "ModerationHold", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_bico_modera_sorted = sorted(round(v * self.DSC_MODERATION_HOLD_FACTOR + 3.4, 4) for v in dsc_bico_modera_values)
        dsc_bico_modera_k = len(dsc_bico_modera_sorted) - 1
        dsc_bico_modera_p25 = dsc_bico_modera_sorted[int(0.25 * dsc_bico_modera_k)]
        dsc_bico_modera_p50 = dsc_bico_modera_sorted[int(0.50 * dsc_bico_modera_k)]
        dsc_bico_modera_p90 = dsc_bico_modera_sorted[int(0.90 * dsc_bico_modera_k)]
        return {
            "entity": "ModerationHold",
            "metric": "toxicity_score",
            "p25": dsc_bico_modera_p25,
            "p50": dsc_bico_modera_p50,
            "p90": dsc_bico_modera_p90,
        }

    def filter_moderation_hold_above_bico(self, min_toxicity_score: float = 16.0) -> List[DiscussionsBiConnectorModerationHoldRecord]:
        """Return ModerationHold records in bi_connector where toxicity_score_bico >= threshold."""
        return [r for r in self._dsc_bico_modera_registry.values() if r.toxicity_score_bico >= min_toxicity_score]

    def export_moderation_hold_snapshot_bico(self) -> str:
        """Serialize ModerationHold bi_connector registry state as JSON snapshot."""
        dsc_bico_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_bico_stage,
                "toxicity_score": r.toxicity_score_bico,
                "score": r.compute_moderation_hold_score_bico(),
            }
            for r in self._dsc_bico_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "bi_connector", "entity": "ModerationHold", "rows": dsc_bico_modera_rows}, indent=2)

@dataclass
class DiscussionsBiConnectorMentionTagRecord:
    """Business Intelligence Data Connector record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_bico_stage: str = "ENDORSED"
    reply_velocity_bico: float = 14.2
    dsc_bico_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "bico", "mention_tag"])
    dsc_bico_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_bico(self, weight: float = 1.52) -> float:
        """Evaluate bico weighted reply_velocity score for MentionTag."""
        dsc_bico_mentio_raw = (self.reply_velocity_bico * weight) + 1.2
        dsc_bico_mentio_clamped = max(13.0, min(52.0, dsc_bico_mentio_raw))
        return round(dsc_bico_mentio_clamped, 4)

    def validate_mention_tag_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag bi_connector invariants and reply_velocity bounds [13.0, 52.0]."""
        dsc_bico_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_bico_mentio_issues.append("DSC-bico-06: missing mention_tag_id")
        if self.reply_velocity_bico < 13.0 or self.reply_velocity_bico > 52.0:
            dsc_bico_mentio_issues.append(f"DSC-bico-06: reply_velocity={self.reply_velocity_bico} outside [13.0, 52.0]")
        if self.discussions_bico_stage not in DSC_BI_CONNECTOR_STATES:
            dsc_bico_mentio_issues.append(f"DSC-bico-06: invalid stage {self.discussions_bico_stage}")
        return len(dsc_bico_mentio_issues) == 0, dsc_bico_mentio_issues


class DiscussionsBiConnectorMentionTagProcessor:
    """Business Intelligence Data Connector processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 52
    DSC_MENTION_TAG_FACTOR = 1.52

    def __init__(self):
        self._dsc_bico_mentio_registry: Dict[str, DiscussionsBiConnectorMentionTagRecord] = {}
        self._dsc_bico_mentio_audit: List[str] = []

    def upsert_mention_tag_bico(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsBiConnectorMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in bi_connector."""
        dsc_bico_mentio_rec = DiscussionsBiConnectorMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_bico_stage=stage,
            reply_velocity_bico=float(value),
        )
        self._dsc_bico_mentio_registry[rec_id] = dsc_bico_mentio_rec
        self._dsc_bico_mentio_audit.append(f"DSC:bico:MentionTag:{rec_id}={value:.2f}")
        return dsc_bico_mentio_rec

    def audit_mention_tag_drift(self, dsc_bico_mentio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MentionTag threshold drift and integrity digest."""
        dsc_bico_mentio_breaches = [x for x in dsc_bico_mentio_obs if x < 13.0 or x > 52.0]
        dsc_bico_mentio_digest_src = f"DSC:bico:MentionTag:{len(dsc_bico_mentio_obs)}:{len(dsc_bico_mentio_breaches)}"
        dsc_bico_mentio_digest = hashlib.sha256(dsc_bico_mentio_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_bico_mentio_ratio = round(len(dsc_bico_mentio_breaches) / float(len(dsc_bico_mentio_obs)), 4) if dsc_bico_mentio_obs else 0.0
        return {
            "entity": "MentionTag",
            "total": len(dsc_bico_mentio_obs),
            "breaches": len(dsc_bico_mentio_breaches),
            "breach_ratio": dsc_bico_mentio_ratio,
            "digest": dsc_bico_mentio_digest,
        }

    def filter_mention_tag_above_bico(self, min_reply_velocity: float = 30.5) -> List[DiscussionsBiConnectorMentionTagRecord]:
        """Return MentionTag records in bi_connector where reply_velocity_bico >= threshold."""
        return [r for r in self._dsc_bico_mentio_registry.values() if r.reply_velocity_bico >= min_reply_velocity]

    def export_mention_tag_snapshot_bico(self) -> str:
        """Serialize MentionTag bi_connector registry state as JSON snapshot."""
        dsc_bico_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_bico_stage,
                "reply_velocity": r.reply_velocity_bico,
                "score": r.compute_mention_tag_score_bico(),
            }
            for r in self._dsc_bico_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "bi_connector", "entity": "MentionTag", "rows": dsc_bico_mentio_rows}, indent=2)
