"""Enterprise LMS Discussions: Analytical Report Aggregator.

Domain Code: DSC | Module: discussions.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_REPORT_AGGREGATOR_VERSION = "2.6.3"
DSC_REPORT_AGGREGATOR_SEED = 223
DSC_REPORT_AGGREGATOR_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_REPORT_AGGREGATOR_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsReportAggregatorDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.48
    reply_velocity: float = 1.65
    endorse_ratio: float = 53.0
    thread_depth: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_report_aggregator_223"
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

class DiscussionsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Discussions (DSC)."""

    def __init__(self, capacity: int = 323):
        self.capacity = capacity
        self._discussions_report_aggregator_items: Dict[str, DiscussionsReportAggregatorDescriptor] = {}
        self._discussions_report_aggregator_events: List[str] = []

    def register_thread_topic_dsc(self, item: DiscussionsReportAggregatorDescriptor) -> DiscussionsReportAggregatorDescriptor:
        """Register ThreadTopic descriptor inside Discussions report_aggregator."""
        uid = item.discussions_uid
        self._discussions_report_aggregator_items[uid] = item
        self._discussions_report_aggregator_events.append(f"DSC:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_reply_branch_dsc(self) -> Dict[str, Any]:
        """Summarize toxicity_score and reply_velocity across registered ReplyBranch records."""
        items = list(self._discussions_report_aggregator_items.values())
        if not items:
            return {"domain": "discussions", "archetype": "report_aggregator", "count": 0, "toxicity_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "toxicity_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "reply_velocity", 0.0) for it in items) / len(items)
        return {
            "domain": "discussions",
            "archetype": "report_aggregator",
            "count": len(items),
            "toxicity_score_avg": round(avg_m0, 4),
            "reply_velocity_avg": round(avg_m1, 4),
        }

@dataclass
class DiscussionsReportAggregatorThreadTopicRecord:
    """Analytical Report Aggregator record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_reag_stage: str = "POSTED"
    toxicity_score_reag: float = 25.1
    dsc_reag_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "reag", "thread_topic"])
    dsc_reag_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_reag(self, weight: float = 1.53) -> float:
        """Evaluate reag weighted toxicity_score score for ThreadTopic."""
        dsc_reag_thread_raw = (self.toxicity_score_reag * weight) + 1.1
        dsc_reag_thread_clamped = max(24.0, min(123.0, dsc_reag_thread_raw))
        return round(dsc_reag_thread_clamped, 4)

    def validate_thread_topic_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic report_aggregator invariants and toxicity_score bounds [24.0, 123.0]."""
        dsc_reag_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_reag_thread_issues.append("DSC-reag-01: missing thread_topic_id")
        if self.toxicity_score_reag < 24.0 or self.toxicity_score_reag > 123.0:
            dsc_reag_thread_issues.append(f"DSC-reag-01: toxicity_score={self.toxicity_score_reag} outside [24.0, 123.0]")
        if self.discussions_reag_stage not in DSC_REPORT_AGGREGATOR_STATES:
            dsc_reag_thread_issues.append(f"DSC-reag-01: invalid stage {self.discussions_reag_stage}")
        return len(dsc_reag_thread_issues) == 0, dsc_reag_thread_issues


class DiscussionsReportAggregatorThreadTopicProcessor:
    """Analytical Report Aggregator processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 123
    DSC_THREAD_TOPIC_FACTOR = 1.53

    def __init__(self):
        self._dsc_reag_thread_registry: Dict[str, DiscussionsReportAggregatorThreadTopicRecord] = {}
        self._dsc_reag_thread_audit: List[str] = []

    def upsert_thread_topic_reag(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsReportAggregatorThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in report_aggregator."""
        dsc_reag_thread_rec = DiscussionsReportAggregatorThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_reag_stage=stage,
            toxicity_score_reag=float(value),
        )
        self._dsc_reag_thread_registry[rec_id] = dsc_reag_thread_rec
        self._dsc_reag_thread_audit.append(f"DSC:reag:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_reag_thread_rec

    def smooth_thread_topic_series(self, dsc_reag_thread_series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over ThreadTopic toxicity_score time series."""
        if not dsc_reag_thread_series:
            return {"entity": "ThreadTopic", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        dsc_reag_thread_ema = dsc_reag_thread_series[0] * self.DSC_THREAD_TOPIC_FACTOR
        dsc_reag_thread_prev = dsc_reag_thread_ema
        for dsc_reag_thread_pt in dsc_reag_thread_series[1:]:
            dsc_reag_thread_prev = dsc_reag_thread_ema
            dsc_reag_thread_adj = (dsc_reag_thread_pt * self.DSC_THREAD_TOPIC_FACTOR) + 1.1
            dsc_reag_thread_ema = (alpha * dsc_reag_thread_adj) + ((1.0 - alpha) * dsc_reag_thread_ema)
        return {
            "entity": "ThreadTopic",
            "metric": "toxicity_score",
            "ema": round(dsc_reag_thread_ema, 4),
            "slope": round(dsc_reag_thread_ema - dsc_reag_thread_prev, 4),
        }

    def filter_thread_topic_above_reag(self, min_toxicity_score: float = 24.0) -> List[DiscussionsReportAggregatorThreadTopicRecord]:
        """Return ThreadTopic records in report_aggregator where toxicity_score_reag >= threshold."""
        return [r for r in self._dsc_reag_thread_registry.values() if r.toxicity_score_reag >= min_toxicity_score]

    def export_thread_topic_snapshot_reag(self) -> str:
        """Serialize ThreadTopic report_aggregator registry state as JSON snapshot."""
        dsc_reag_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_reag_stage,
                "toxicity_score": r.toxicity_score_reag,
                "score": r.compute_thread_topic_score_reag(),
            }
            for r in self._dsc_reag_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "report_aggregator", "entity": "ThreadTopic", "rows": dsc_reag_thread_rows}, indent=2)

@dataclass
class DiscussionsReportAggregatorReplyBranchRecord:
    """Analytical Report Aggregator record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_reag_stage: str = "ENDORSED"
    reply_velocity_reag: float = 14.6
    dsc_reag_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "reag", "reply_branch"])
    dsc_reag_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_reag(self, weight: float = 1.7) -> float:
        """Evaluate reag weighted reply_velocity score for ReplyBranch."""
        dsc_reag_reply__raw = (self.reply_velocity_reag * weight) + 4.6
        dsc_reag_reply__clamped = max(10.0, min(152.0, dsc_reag_reply__raw))
        return round(dsc_reag_reply__clamped, 4)

    def validate_reply_branch_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch report_aggregator invariants and reply_velocity bounds [10.0, 152.0]."""
        dsc_reag_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_reag_reply__issues.append("DSC-reag-02: missing reply_branch_id")
        if self.reply_velocity_reag < 10.0 or self.reply_velocity_reag > 152.0:
            dsc_reag_reply__issues.append(f"DSC-reag-02: reply_velocity={self.reply_velocity_reag} outside [10.0, 152.0]")
        if self.discussions_reag_stage not in DSC_REPORT_AGGREGATOR_STATES:
            dsc_reag_reply__issues.append(f"DSC-reag-02: invalid stage {self.discussions_reag_stage}")
        return len(dsc_reag_reply__issues) == 0, dsc_reag_reply__issues


class DiscussionsReportAggregatorReplyBranchProcessor:
    """Analytical Report Aggregator processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 152
    DSC_REPLY_BRANCH_FACTOR = 1.7

    def __init__(self):
        self._dsc_reag_reply__registry: Dict[str, DiscussionsReportAggregatorReplyBranchRecord] = {}
        self._dsc_reag_reply__audit: List[str] = []

    def upsert_reply_branch_reag(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsReportAggregatorReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in report_aggregator."""
        dsc_reag_reply__rec = DiscussionsReportAggregatorReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_reag_stage=stage,
            reply_velocity_reag=float(value),
        )
        self._dsc_reag_reply__registry[rec_id] = dsc_reag_reply__rec
        self._dsc_reag_reply__audit.append(f"DSC:reag:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_reag_reply__rec

    def quantiles_reply_branch_band(self, dsc_reag_reply__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReplyBranch reply_velocity."""
        if not dsc_reag_reply__values:
            return {"entity": "ReplyBranch", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_reag_reply__sorted = sorted(round(v * self.DSC_REPLY_BRANCH_FACTOR + 4.6, 4) for v in dsc_reag_reply__values)
        dsc_reag_reply__k = len(dsc_reag_reply__sorted) - 1
        dsc_reag_reply__p25 = dsc_reag_reply__sorted[int(0.25 * dsc_reag_reply__k)]
        dsc_reag_reply__p50 = dsc_reag_reply__sorted[int(0.50 * dsc_reag_reply__k)]
        dsc_reag_reply__p90 = dsc_reag_reply__sorted[int(0.90 * dsc_reag_reply__k)]
        return {
            "entity": "ReplyBranch",
            "metric": "reply_velocity",
            "p25": dsc_reag_reply__p25,
            "p50": dsc_reag_reply__p50,
            "p90": dsc_reag_reply__p90,
        }

    def filter_reply_branch_above_reag(self, min_reply_velocity: float = 13.5) -> List[DiscussionsReportAggregatorReplyBranchRecord]:
        """Return ReplyBranch records in report_aggregator where reply_velocity_reag >= threshold."""
        return [r for r in self._dsc_reag_reply__registry.values() if r.reply_velocity_reag >= min_reply_velocity]

    def export_reply_branch_snapshot_reag(self) -> str:
        """Serialize ReplyBranch report_aggregator registry state as JSON snapshot."""
        dsc_reag_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_reag_stage,
                "reply_velocity": r.reply_velocity_reag,
                "score": r.compute_reply_branch_score_reag(),
            }
            for r in self._dsc_reag_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "report_aggregator", "entity": "ReplyBranch", "rows": dsc_reag_reply__rows}, indent=2)

@dataclass
class DiscussionsReportAggregatorSentimentFlagRecord:
    """Analytical Report Aggregator record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_reag_stage: str = "FLAGGED"
    endorse_ratio_reag: float = 24.4
    dsc_reag_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "reag", "sentiment_flag"])
    dsc_reag_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_reag(self, weight: float = 1.02) -> float:
        """Evaluate reag weighted endorse_ratio score for SentimentFlag."""
        dsc_reag_sentim_raw = (self.endorse_ratio_reag * weight) + 3.4
        dsc_reag_sentim_clamped = max(21.0, min(181.0, dsc_reag_sentim_raw))
        return round(dsc_reag_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag report_aggregator invariants and endorse_ratio bounds [21.0, 181.0]."""
        dsc_reag_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_reag_sentim_issues.append("DSC-reag-03: missing sentiment_flag_id")
        if self.endorse_ratio_reag < 21.0 or self.endorse_ratio_reag > 181.0:
            dsc_reag_sentim_issues.append(f"DSC-reag-03: endorse_ratio={self.endorse_ratio_reag} outside [21.0, 181.0]")
        if self.discussions_reag_stage not in DSC_REPORT_AGGREGATOR_STATES:
            dsc_reag_sentim_issues.append(f"DSC-reag-03: invalid stage {self.discussions_reag_stage}")
        return len(dsc_reag_sentim_issues) == 0, dsc_reag_sentim_issues


class DiscussionsReportAggregatorSentimentFlagProcessor:
    """Analytical Report Aggregator processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 181
    DSC_SENTIMENT_FLAG_FACTOR = 1.02

    def __init__(self):
        self._dsc_reag_sentim_registry: Dict[str, DiscussionsReportAggregatorSentimentFlagRecord] = {}
        self._dsc_reag_sentim_audit: List[str] = []

    def upsert_sentiment_flag_reag(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsReportAggregatorSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in report_aggregator."""
        dsc_reag_sentim_rec = DiscussionsReportAggregatorSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_reag_stage=stage,
            endorse_ratio_reag=float(value),
        )
        self._dsc_reag_sentim_registry[rec_id] = dsc_reag_sentim_rec
        self._dsc_reag_sentim_audit.append(f"DSC:reag:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_reag_sentim_rec

    def audit_sentiment_flag_drift(self, dsc_reag_sentim_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SentimentFlag threshold drift and integrity digest."""
        dsc_reag_sentim_breaches = [x for x in dsc_reag_sentim_obs if x < 21.0 or x > 181.0]
        dsc_reag_sentim_digest_src = f"DSC:reag:SentimentFlag:{len(dsc_reag_sentim_obs)}:{len(dsc_reag_sentim_breaches)}"
        dsc_reag_sentim_digest = hashlib.sha256(dsc_reag_sentim_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_reag_sentim_ratio = round(len(dsc_reag_sentim_breaches) / float(len(dsc_reag_sentim_obs)), 4) if dsc_reag_sentim_obs else 0.0
        return {
            "entity": "SentimentFlag",
            "total": len(dsc_reag_sentim_obs),
            "breaches": len(dsc_reag_sentim_breaches),
            "breach_ratio": dsc_reag_sentim_ratio,
            "digest": dsc_reag_sentim_digest,
        }

    def filter_sentiment_flag_above_reag(self, min_endorse_ratio: float = 28.0) -> List[DiscussionsReportAggregatorSentimentFlagRecord]:
        """Return SentimentFlag records in report_aggregator where endorse_ratio_reag >= threshold."""
        return [r for r in self._dsc_reag_sentim_registry.values() if r.endorse_ratio_reag >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_reag(self) -> str:
        """Serialize SentimentFlag report_aggregator registry state as JSON snapshot."""
        dsc_reag_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_reag_stage,
                "endorse_ratio": r.endorse_ratio_reag,
                "score": r.compute_sentiment_flag_score_reag(),
            }
            for r in self._dsc_reag_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "report_aggregator", "entity": "SentimentFlag", "rows": dsc_reag_sentim_rows}, indent=2)

@dataclass
class DiscussionsReportAggregatorEndorseBadgeRecord:
    """Analytical Report Aggregator record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_reag_stage: str = "ARCHIVED"
    thread_depth_reag: float = 9.2
    dsc_reag_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "reag", "endorse_badge"])
    dsc_reag_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_reag(self, weight: float = 1.19) -> float:
        """Evaluate reag weighted thread_depth score for EndorseBadge."""
        dsc_reag_endors_raw = (self.thread_depth_reag * weight) + 2.2
        dsc_reag_endors_clamped = max(7.0, min(60.0, dsc_reag_endors_raw))
        return round(dsc_reag_endors_clamped, 4)

    def validate_endorse_badge_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge report_aggregator invariants and thread_depth bounds [7.0, 60.0]."""
        dsc_reag_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_reag_endors_issues.append("DSC-reag-04: missing endorse_badge_id")
        if self.thread_depth_reag < 7.0 or self.thread_depth_reag > 60.0:
            dsc_reag_endors_issues.append(f"DSC-reag-04: thread_depth={self.thread_depth_reag} outside [7.0, 60.0]")
        if self.discussions_reag_stage not in DSC_REPORT_AGGREGATOR_STATES:
            dsc_reag_endors_issues.append(f"DSC-reag-04: invalid stage {self.discussions_reag_stage}")
        return len(dsc_reag_endors_issues) == 0, dsc_reag_endors_issues


class DiscussionsReportAggregatorEndorseBadgeProcessor:
    """Analytical Report Aggregator processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 60
    DSC_ENDORSE_BADGE_FACTOR = 1.19

    def __init__(self):
        self._dsc_reag_endors_registry: Dict[str, DiscussionsReportAggregatorEndorseBadgeRecord] = {}
        self._dsc_reag_endors_audit: List[str] = []

    def upsert_endorse_badge_reag(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsReportAggregatorEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in report_aggregator."""
        dsc_reag_endors_rec = DiscussionsReportAggregatorEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_reag_stage=stage,
            thread_depth_reag=float(value),
        )
        self._dsc_reag_endors_registry[rec_id] = dsc_reag_endors_rec
        self._dsc_reag_endors_audit.append(f"DSC:reag:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_reag_endors_rec

    def entropy_endorse_badge_buckets(self, dsc_reag_endors_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for EndorseBadge."""
        if not dsc_reag_endors_points:
            return {"entity": "EndorseBadge", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        dsc_reag_endors_lo, dsc_reag_endors_hi = min(dsc_reag_endors_points), max(dsc_reag_endors_points)
        dsc_reag_endors_span = (dsc_reag_endors_hi - dsc_reag_endors_lo) or 1.0
        dsc_reag_endors_hist = [0] * bins
        for dsc_reag_endors_p in dsc_reag_endors_points:
            dsc_reag_endors_bi = min(bins - 1, int(((dsc_reag_endors_p - dsc_reag_endors_lo) / dsc_reag_endors_span) * bins))
            dsc_reag_endors_hist[dsc_reag_endors_bi] += 1
        dsc_reag_endors_tot = float(len(dsc_reag_endors_points))
        dsc_reag_endors_ent = -sum((c / dsc_reag_endors_tot) * math.log2(c / dsc_reag_endors_tot) for c in dsc_reag_endors_hist if c > 0)
        return {
            "entity": "EndorseBadge",
            "bins": dsc_reag_endors_hist,
            "entropy": round(dsc_reag_endors_ent, 4),
        }

    def filter_endorse_badge_above_reag(self, min_thread_depth: float = 17.5) -> List[DiscussionsReportAggregatorEndorseBadgeRecord]:
        """Return EndorseBadge records in report_aggregator where thread_depth_reag >= threshold."""
        return [r for r in self._dsc_reag_endors_registry.values() if r.thread_depth_reag >= min_thread_depth]

    def export_endorse_badge_snapshot_reag(self) -> str:
        """Serialize EndorseBadge report_aggregator registry state as JSON snapshot."""
        dsc_reag_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_reag_stage,
                "thread_depth": r.thread_depth_reag,
                "score": r.compute_endorse_badge_score_reag(),
            }
            for r in self._dsc_reag_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "report_aggregator", "entity": "EndorseBadge", "rows": dsc_reag_endors_rows}, indent=2)

@dataclass
class DiscussionsReportAggregatorModerationHoldRecord:
    """Analytical Report Aggregator record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_reag_stage: str = "POSTED"
    toxicity_score_reag: float = 19.0
    dsc_reag_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "reag", "moderation_hold"])
    dsc_reag_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_reag(self, weight: float = 1.36) -> float:
        """Evaluate reag weighted toxicity_score score for ModerationHold."""
        dsc_reag_modera_raw = (self.toxicity_score_reag * weight) + 1.0
        dsc_reag_modera_clamped = max(18.0, min(89.0, dsc_reag_modera_raw))
        return round(dsc_reag_modera_clamped, 4)

    def validate_moderation_hold_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold report_aggregator invariants and toxicity_score bounds [18.0, 89.0]."""
        dsc_reag_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_reag_modera_issues.append("DSC-reag-05: missing moderation_hold_id")
        if self.toxicity_score_reag < 18.0 or self.toxicity_score_reag > 89.0:
            dsc_reag_modera_issues.append(f"DSC-reag-05: toxicity_score={self.toxicity_score_reag} outside [18.0, 89.0]")
        if self.discussions_reag_stage not in DSC_REPORT_AGGREGATOR_STATES:
            dsc_reag_modera_issues.append(f"DSC-reag-05: invalid stage {self.discussions_reag_stage}")
        return len(dsc_reag_modera_issues) == 0, dsc_reag_modera_issues


class DiscussionsReportAggregatorModerationHoldProcessor:
    """Analytical Report Aggregator processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 89
    DSC_MODERATION_HOLD_FACTOR = 1.36

    def __init__(self):
        self._dsc_reag_modera_registry: Dict[str, DiscussionsReportAggregatorModerationHoldRecord] = {}
        self._dsc_reag_modera_audit: List[str] = []

    def upsert_moderation_hold_reag(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsReportAggregatorModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in report_aggregator."""
        dsc_reag_modera_rec = DiscussionsReportAggregatorModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_reag_stage=stage,
            toxicity_score_reag=float(value),
        )
        self._dsc_reag_modera_registry[rec_id] = dsc_reag_modera_rec
        self._dsc_reag_modera_audit.append(f"DSC:reag:ModerationHold:{rec_id}={value:.2f}")
        return dsc_reag_modera_rec

    def evaluate_moderation_hold_cohort(self, dsc_reag_modera_samples: List[float]) -> Dict[str, Any]:
        """Compute ModerationHold cohort dispersion and z-score outlier count."""
        if not dsc_reag_modera_samples:
            return {"entity": "ModerationHold", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_reag_modera_scaled = [round((v * self.DSC_MODERATION_HOLD_FACTOR) + 1.0, 4) for v in dsc_reag_modera_samples]
        dsc_reag_modera_n = len(dsc_reag_modera_scaled)
        dsc_reag_modera_mean = sum(dsc_reag_modera_scaled) / float(dsc_reag_modera_n)
        dsc_reag_modera_var = sum((x - dsc_reag_modera_mean) ** 2 for x in dsc_reag_modera_scaled) / float(dsc_reag_modera_n)
        dsc_reag_modera_std = math.sqrt(dsc_reag_modera_var) or 1e-6
        dsc_reag_modera_outliers = sum(1 for x in dsc_reag_modera_scaled if abs(x - dsc_reag_modera_mean) > 2.0 * dsc_reag_modera_std)
        return {
            "entity": "ModerationHold",
            "metric": "toxicity_score",
            "count": dsc_reag_modera_n,
            "mean": round(dsc_reag_modera_mean, 4),
            "std_dev": round(dsc_reag_modera_std, 4),
            "outliers": dsc_reag_modera_outliers,
        }

    def filter_moderation_hold_above_reag(self, min_toxicity_score: float = 32.0) -> List[DiscussionsReportAggregatorModerationHoldRecord]:
        """Return ModerationHold records in report_aggregator where toxicity_score_reag >= threshold."""
        return [r for r in self._dsc_reag_modera_registry.values() if r.toxicity_score_reag >= min_toxicity_score]

    def export_moderation_hold_snapshot_reag(self) -> str:
        """Serialize ModerationHold report_aggregator registry state as JSON snapshot."""
        dsc_reag_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_reag_stage,
                "toxicity_score": r.toxicity_score_reag,
                "score": r.compute_moderation_hold_score_reag(),
            }
            for r in self._dsc_reag_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "report_aggregator", "entity": "ModerationHold", "rows": dsc_reag_modera_rows}, indent=2)

@dataclass
class DiscussionsReportAggregatorMentionTagRecord:
    """Analytical Report Aggregator record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_reag_stage: str = "ENDORSED"
    reply_velocity_reag: float = 8.5
    dsc_reag_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "reag", "mention_tag"])
    dsc_reag_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_reag(self, weight: float = 1.53) -> float:
        """Evaluate reag weighted reply_velocity score for MentionTag."""
        dsc_reag_mentio_raw = (self.reply_velocity_reag * weight) + 4.5
        dsc_reag_mentio_clamped = max(4.0, min(118.0, dsc_reag_mentio_raw))
        return round(dsc_reag_mentio_clamped, 4)

    def validate_mention_tag_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag report_aggregator invariants and reply_velocity bounds [4.0, 118.0]."""
        dsc_reag_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_reag_mentio_issues.append("DSC-reag-06: missing mention_tag_id")
        if self.reply_velocity_reag < 4.0 or self.reply_velocity_reag > 118.0:
            dsc_reag_mentio_issues.append(f"DSC-reag-06: reply_velocity={self.reply_velocity_reag} outside [4.0, 118.0]")
        if self.discussions_reag_stage not in DSC_REPORT_AGGREGATOR_STATES:
            dsc_reag_mentio_issues.append(f"DSC-reag-06: invalid stage {self.discussions_reag_stage}")
        return len(dsc_reag_mentio_issues) == 0, dsc_reag_mentio_issues


class DiscussionsReportAggregatorMentionTagProcessor:
    """Analytical Report Aggregator processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 118
    DSC_MENTION_TAG_FACTOR = 1.53

    def __init__(self):
        self._dsc_reag_mentio_registry: Dict[str, DiscussionsReportAggregatorMentionTagRecord] = {}
        self._dsc_reag_mentio_audit: List[str] = []

    def upsert_mention_tag_reag(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsReportAggregatorMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in report_aggregator."""
        dsc_reag_mentio_rec = DiscussionsReportAggregatorMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_reag_stage=stage,
            reply_velocity_reag=float(value),
        )
        self._dsc_reag_mentio_registry[rec_id] = dsc_reag_mentio_rec
        self._dsc_reag_mentio_audit.append(f"DSC:reag:MentionTag:{rec_id}={value:.2f}")
        return dsc_reag_mentio_rec

    def smooth_mention_tag_series(self, dsc_reag_mentio_series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over MentionTag reply_velocity time series."""
        if not dsc_reag_mentio_series:
            return {"entity": "MentionTag", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        dsc_reag_mentio_ema = dsc_reag_mentio_series[0] * self.DSC_MENTION_TAG_FACTOR
        dsc_reag_mentio_prev = dsc_reag_mentio_ema
        for dsc_reag_mentio_pt in dsc_reag_mentio_series[1:]:
            dsc_reag_mentio_prev = dsc_reag_mentio_ema
            dsc_reag_mentio_adj = (dsc_reag_mentio_pt * self.DSC_MENTION_TAG_FACTOR) + 4.5
            dsc_reag_mentio_ema = (alpha * dsc_reag_mentio_adj) + ((1.0 - alpha) * dsc_reag_mentio_ema)
        return {
            "entity": "MentionTag",
            "metric": "reply_velocity",
            "ema": round(dsc_reag_mentio_ema, 4),
            "slope": round(dsc_reag_mentio_ema - dsc_reag_mentio_prev, 4),
        }

    def filter_mention_tag_above_reag(self, min_reply_velocity: float = 21.5) -> List[DiscussionsReportAggregatorMentionTagRecord]:
        """Return MentionTag records in report_aggregator where reply_velocity_reag >= threshold."""
        return [r for r in self._dsc_reag_mentio_registry.values() if r.reply_velocity_reag >= min_reply_velocity]

    def export_mention_tag_snapshot_reag(self) -> str:
        """Serialize MentionTag report_aggregator registry state as JSON snapshot."""
        dsc_reag_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_reag_stage,
                "reply_velocity": r.reply_velocity_reag,
                "score": r.compute_mention_tag_score_reag(),
            }
            for r in self._dsc_reag_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "report_aggregator", "entity": "MentionTag", "rows": dsc_reag_mentio_rows}, indent=2)
