"""Enterprise LMS Discussions: Performance Telemetry Collector.

Domain Code: DSC | Module: discussions.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
DSC_TELEMETRY_COLLECTOR_SEED = 265
DSC_TELEMETRY_COLLECTOR_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_TELEMETRY_COLLECTOR_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsTelemetryCollectorDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.4
    reply_velocity: float = 2.25
    endorse_ratio: float = 95.0
    thread_depth: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_telemetry_collector_265"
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

class DiscussionsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Discussions (DSC)."""

    def __init__(self, window_limit: int = 465):
        self.window_limit = window_limit
        self._discussions_samples: Dict[str, List[float]] = defaultdict(list)
        self._discussions_counters: Dict[str, int] = defaultdict(int)

    def record_thread_topic_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._discussions_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._discussions_counters[operation] += 1

    def percentiles_reply_branch(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for ReplyBranch."""
        vals = sorted(self._discussions_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class DiscussionsTelemetryCollectorThreadTopicRecord:
    """Performance Telemetry Collector record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_teco_stage: str = "POSTED"
    toxicity_score_teco: float = 20.3
    dsc_teco_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "teco", "thread_topic"])
    dsc_teco_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_teco(self, weight: float = 1.1) -> float:
        """Evaluate teco weighted toxicity_score score for ThreadTopic."""
        dsc_teco_thread_raw = (self.toxicity_score_teco * weight) + 4.3
        dsc_teco_thread_clamped = max(16.0, min(165.0, dsc_teco_thread_raw))
        return round(dsc_teco_thread_clamped, 4)

    def validate_thread_topic_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic telemetry_collector invariants and toxicity_score bounds [16.0, 165.0]."""
        dsc_teco_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_teco_thread_issues.append("DSC-teco-01: missing thread_topic_id")
        if self.toxicity_score_teco < 16.0 or self.toxicity_score_teco > 165.0:
            dsc_teco_thread_issues.append(f"DSC-teco-01: toxicity_score={self.toxicity_score_teco} outside [16.0, 165.0]")
        if self.discussions_teco_stage not in DSC_TELEMETRY_COLLECTOR_STATES:
            dsc_teco_thread_issues.append(f"DSC-teco-01: invalid stage {self.discussions_teco_stage}")
        return len(dsc_teco_thread_issues) == 0, dsc_teco_thread_issues


class DiscussionsTelemetryCollectorThreadTopicProcessor:
    """Performance Telemetry Collector processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 165
    DSC_THREAD_TOPIC_FACTOR = 1.1

    def __init__(self):
        self._dsc_teco_thread_registry: Dict[str, DiscussionsTelemetryCollectorThreadTopicRecord] = {}
        self._dsc_teco_thread_audit: List[str] = []

    def upsert_thread_topic_teco(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsTelemetryCollectorThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in telemetry_collector."""
        dsc_teco_thread_rec = DiscussionsTelemetryCollectorThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_teco_stage=stage,
            toxicity_score_teco=float(value),
        )
        self._dsc_teco_thread_registry[rec_id] = dsc_teco_thread_rec
        self._dsc_teco_thread_audit.append(f"DSC:teco:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_teco_thread_rec

    def quantiles_thread_topic_band(self, dsc_teco_thread_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ThreadTopic toxicity_score."""
        if not dsc_teco_thread_values:
            return {"entity": "ThreadTopic", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_teco_thread_sorted = sorted(round(v * self.DSC_THREAD_TOPIC_FACTOR + 4.3, 4) for v in dsc_teco_thread_values)
        dsc_teco_thread_k = len(dsc_teco_thread_sorted) - 1
        dsc_teco_thread_p25 = dsc_teco_thread_sorted[int(0.25 * dsc_teco_thread_k)]
        dsc_teco_thread_p50 = dsc_teco_thread_sorted[int(0.50 * dsc_teco_thread_k)]
        dsc_teco_thread_p90 = dsc_teco_thread_sorted[int(0.90 * dsc_teco_thread_k)]
        return {
            "entity": "ThreadTopic",
            "metric": "toxicity_score",
            "p25": dsc_teco_thread_p25,
            "p50": dsc_teco_thread_p50,
            "p90": dsc_teco_thread_p90,
        }

    def filter_thread_topic_above_teco(self, min_toxicity_score: float = 16.0) -> List[DiscussionsTelemetryCollectorThreadTopicRecord]:
        """Return ThreadTopic records in telemetry_collector where toxicity_score_teco >= threshold."""
        return [r for r in self._dsc_teco_thread_registry.values() if r.toxicity_score_teco >= min_toxicity_score]

    def export_thread_topic_snapshot_teco(self) -> str:
        """Serialize ThreadTopic telemetry_collector registry state as JSON snapshot."""
        dsc_teco_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_teco_stage,
                "toxicity_score": r.toxicity_score_teco,
                "score": r.compute_thread_topic_score_teco(),
            }
            for r in self._dsc_teco_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "telemetry_collector", "entity": "ThreadTopic", "rows": dsc_teco_thread_rows}, indent=2)

@dataclass
class DiscussionsTelemetryCollectorReplyBranchRecord:
    """Performance Telemetry Collector record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_teco_stage: str = "ENDORSED"
    reply_velocity_teco: float = 4.6
    dsc_teco_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "teco", "reply_branch"])
    dsc_teco_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_teco(self, weight: float = 1.27) -> float:
        """Evaluate teco weighted reply_velocity score for ReplyBranch."""
        dsc_teco_reply__raw = (self.reply_velocity_teco * weight) + 2.6
        dsc_teco_reply__clamped = max(2.0, min(194.0, dsc_teco_reply__raw))
        return round(dsc_teco_reply__clamped, 4)

    def validate_reply_branch_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch telemetry_collector invariants and reply_velocity bounds [2.0, 194.0]."""
        dsc_teco_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_teco_reply__issues.append("DSC-teco-02: missing reply_branch_id")
        if self.reply_velocity_teco < 2.0 or self.reply_velocity_teco > 194.0:
            dsc_teco_reply__issues.append(f"DSC-teco-02: reply_velocity={self.reply_velocity_teco} outside [2.0, 194.0]")
        if self.discussions_teco_stage not in DSC_TELEMETRY_COLLECTOR_STATES:
            dsc_teco_reply__issues.append(f"DSC-teco-02: invalid stage {self.discussions_teco_stage}")
        return len(dsc_teco_reply__issues) == 0, dsc_teco_reply__issues


class DiscussionsTelemetryCollectorReplyBranchProcessor:
    """Performance Telemetry Collector processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 194
    DSC_REPLY_BRANCH_FACTOR = 1.27

    def __init__(self):
        self._dsc_teco_reply__registry: Dict[str, DiscussionsTelemetryCollectorReplyBranchRecord] = {}
        self._dsc_teco_reply__audit: List[str] = []

    def upsert_reply_branch_teco(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsTelemetryCollectorReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in telemetry_collector."""
        dsc_teco_reply__rec = DiscussionsTelemetryCollectorReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_teco_stage=stage,
            reply_velocity_teco=float(value),
        )
        self._dsc_teco_reply__registry[rec_id] = dsc_teco_reply__rec
        self._dsc_teco_reply__audit.append(f"DSC:teco:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_teco_reply__rec

    def audit_reply_branch_drift(self, dsc_teco_reply__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ReplyBranch threshold drift and integrity digest."""
        dsc_teco_reply__breaches = [x for x in dsc_teco_reply__obs if x < 2.0 or x > 194.0]
        dsc_teco_reply__digest_src = f"DSC:teco:ReplyBranch:{len(dsc_teco_reply__obs)}:{len(dsc_teco_reply__breaches)}"
        dsc_teco_reply__digest = hashlib.sha256(dsc_teco_reply__digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_teco_reply__ratio = round(len(dsc_teco_reply__breaches) / float(len(dsc_teco_reply__obs)), 4) if dsc_teco_reply__obs else 0.0
        return {
            "entity": "ReplyBranch",
            "total": len(dsc_teco_reply__obs),
            "breaches": len(dsc_teco_reply__breaches),
            "breach_ratio": dsc_teco_reply__ratio,
            "digest": dsc_teco_reply__digest,
        }

    def filter_reply_branch_above_teco(self, min_reply_velocity: float = 5.5) -> List[DiscussionsTelemetryCollectorReplyBranchRecord]:
        """Return ReplyBranch records in telemetry_collector where reply_velocity_teco >= threshold."""
        return [r for r in self._dsc_teco_reply__registry.values() if r.reply_velocity_teco >= min_reply_velocity]

    def export_reply_branch_snapshot_teco(self) -> str:
        """Serialize ReplyBranch telemetry_collector registry state as JSON snapshot."""
        dsc_teco_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_teco_stage,
                "reply_velocity": r.reply_velocity_teco,
                "score": r.compute_reply_branch_score_teco(),
            }
            for r in self._dsc_teco_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "telemetry_collector", "entity": "ReplyBranch", "rows": dsc_teco_reply__rows}, indent=2)

@dataclass
class DiscussionsTelemetryCollectorSentimentFlagRecord:
    """Performance Telemetry Collector record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_teco_stage: str = "FLAGGED"
    endorse_ratio_teco: float = 13.9
    dsc_teco_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "teco", "sentiment_flag"])
    dsc_teco_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_teco(self, weight: float = 1.44) -> float:
        """Evaluate teco weighted endorse_ratio score for SentimentFlag."""
        dsc_teco_sentim_raw = (self.endorse_ratio_teco * weight) + 0.9
        dsc_teco_sentim_clamped = max(13.0, min(73.0, dsc_teco_sentim_raw))
        return round(dsc_teco_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag telemetry_collector invariants and endorse_ratio bounds [13.0, 73.0]."""
        dsc_teco_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_teco_sentim_issues.append("DSC-teco-03: missing sentiment_flag_id")
        if self.endorse_ratio_teco < 13.0 or self.endorse_ratio_teco > 73.0:
            dsc_teco_sentim_issues.append(f"DSC-teco-03: endorse_ratio={self.endorse_ratio_teco} outside [13.0, 73.0]")
        if self.discussions_teco_stage not in DSC_TELEMETRY_COLLECTOR_STATES:
            dsc_teco_sentim_issues.append(f"DSC-teco-03: invalid stage {self.discussions_teco_stage}")
        return len(dsc_teco_sentim_issues) == 0, dsc_teco_sentim_issues


class DiscussionsTelemetryCollectorSentimentFlagProcessor:
    """Performance Telemetry Collector processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 73
    DSC_SENTIMENT_FLAG_FACTOR = 1.44

    def __init__(self):
        self._dsc_teco_sentim_registry: Dict[str, DiscussionsTelemetryCollectorSentimentFlagRecord] = {}
        self._dsc_teco_sentim_audit: List[str] = []

    def upsert_sentiment_flag_teco(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsTelemetryCollectorSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in telemetry_collector."""
        dsc_teco_sentim_rec = DiscussionsTelemetryCollectorSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_teco_stage=stage,
            endorse_ratio_teco=float(value),
        )
        self._dsc_teco_sentim_registry[rec_id] = dsc_teco_sentim_rec
        self._dsc_teco_sentim_audit.append(f"DSC:teco:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_teco_sentim_rec

    def entropy_sentiment_flag_buckets(self, dsc_teco_sentim_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SentimentFlag."""
        if not dsc_teco_sentim_points:
            return {"entity": "SentimentFlag", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        dsc_teco_sentim_lo, dsc_teco_sentim_hi = min(dsc_teco_sentim_points), max(dsc_teco_sentim_points)
        dsc_teco_sentim_span = (dsc_teco_sentim_hi - dsc_teco_sentim_lo) or 1.0
        dsc_teco_sentim_hist = [0] * bins
        for dsc_teco_sentim_p in dsc_teco_sentim_points:
            dsc_teco_sentim_bi = min(bins - 1, int(((dsc_teco_sentim_p - dsc_teco_sentim_lo) / dsc_teco_sentim_span) * bins))
            dsc_teco_sentim_hist[dsc_teco_sentim_bi] += 1
        dsc_teco_sentim_tot = float(len(dsc_teco_sentim_points))
        dsc_teco_sentim_ent = -sum((c / dsc_teco_sentim_tot) * math.log2(c / dsc_teco_sentim_tot) for c in dsc_teco_sentim_hist if c > 0)
        return {
            "entity": "SentimentFlag",
            "bins": dsc_teco_sentim_hist,
            "entropy": round(dsc_teco_sentim_ent, 4),
        }

    def filter_sentiment_flag_above_teco(self, min_endorse_ratio: float = 20.0) -> List[DiscussionsTelemetryCollectorSentimentFlagRecord]:
        """Return SentimentFlag records in telemetry_collector where endorse_ratio_teco >= threshold."""
        return [r for r in self._dsc_teco_sentim_registry.values() if r.endorse_ratio_teco >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_teco(self) -> str:
        """Serialize SentimentFlag telemetry_collector registry state as JSON snapshot."""
        dsc_teco_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_teco_stage,
                "endorse_ratio": r.endorse_ratio_teco,
                "score": r.compute_sentiment_flag_score_teco(),
            }
            for r in self._dsc_teco_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "telemetry_collector", "entity": "SentimentFlag", "rows": dsc_teco_sentim_rows}, indent=2)

@dataclass
class DiscussionsTelemetryCollectorEndorseBadgeRecord:
    """Performance Telemetry Collector record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_teco_stage: str = "ARCHIVED"
    thread_depth_teco: float = 27.9
    dsc_teco_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "teco", "endorse_badge"])
    dsc_teco_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_teco(self, weight: float = 1.61) -> float:
        """Evaluate teco weighted thread_depth score for EndorseBadge."""
        dsc_teco_endors_raw = (self.thread_depth_teco * weight) + 3.9
        dsc_teco_endors_clamped = max(24.0, min(102.0, dsc_teco_endors_raw))
        return round(dsc_teco_endors_clamped, 4)

    def validate_endorse_badge_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge telemetry_collector invariants and thread_depth bounds [24.0, 102.0]."""
        dsc_teco_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_teco_endors_issues.append("DSC-teco-04: missing endorse_badge_id")
        if self.thread_depth_teco < 24.0 or self.thread_depth_teco > 102.0:
            dsc_teco_endors_issues.append(f"DSC-teco-04: thread_depth={self.thread_depth_teco} outside [24.0, 102.0]")
        if self.discussions_teco_stage not in DSC_TELEMETRY_COLLECTOR_STATES:
            dsc_teco_endors_issues.append(f"DSC-teco-04: invalid stage {self.discussions_teco_stage}")
        return len(dsc_teco_endors_issues) == 0, dsc_teco_endors_issues


class DiscussionsTelemetryCollectorEndorseBadgeProcessor:
    """Performance Telemetry Collector processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 102
    DSC_ENDORSE_BADGE_FACTOR = 1.61

    def __init__(self):
        self._dsc_teco_endors_registry: Dict[str, DiscussionsTelemetryCollectorEndorseBadgeRecord] = {}
        self._dsc_teco_endors_audit: List[str] = []

    def upsert_endorse_badge_teco(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsTelemetryCollectorEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in telemetry_collector."""
        dsc_teco_endors_rec = DiscussionsTelemetryCollectorEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_teco_stage=stage,
            thread_depth_teco=float(value),
        )
        self._dsc_teco_endors_registry[rec_id] = dsc_teco_endors_rec
        self._dsc_teco_endors_audit.append(f"DSC:teco:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_teco_endors_rec

    def evaluate_endorse_badge_cohort(self, dsc_teco_endors_samples: List[float]) -> Dict[str, Any]:
        """Compute EndorseBadge cohort dispersion and z-score outlier count."""
        if not dsc_teco_endors_samples:
            return {"entity": "EndorseBadge", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_teco_endors_scaled = [round((v * self.DSC_ENDORSE_BADGE_FACTOR) + 3.9, 4) for v in dsc_teco_endors_samples]
        dsc_teco_endors_n = len(dsc_teco_endors_scaled)
        dsc_teco_endors_mean = sum(dsc_teco_endors_scaled) / float(dsc_teco_endors_n)
        dsc_teco_endors_var = sum((x - dsc_teco_endors_mean) ** 2 for x in dsc_teco_endors_scaled) / float(dsc_teco_endors_n)
        dsc_teco_endors_std = math.sqrt(dsc_teco_endors_var) or 1e-6
        dsc_teco_endors_outliers = sum(1 for x in dsc_teco_endors_scaled if abs(x - dsc_teco_endors_mean) > 2.0 * dsc_teco_endors_std)
        return {
            "entity": "EndorseBadge",
            "metric": "thread_depth",
            "count": dsc_teco_endors_n,
            "mean": round(dsc_teco_endors_mean, 4),
            "std_dev": round(dsc_teco_endors_std, 4),
            "outliers": dsc_teco_endors_outliers,
        }

    def filter_endorse_badge_above_teco(self, min_thread_depth: float = 34.5) -> List[DiscussionsTelemetryCollectorEndorseBadgeRecord]:
        """Return EndorseBadge records in telemetry_collector where thread_depth_teco >= threshold."""
        return [r for r in self._dsc_teco_endors_registry.values() if r.thread_depth_teco >= min_thread_depth]

    def export_endorse_badge_snapshot_teco(self) -> str:
        """Serialize EndorseBadge telemetry_collector registry state as JSON snapshot."""
        dsc_teco_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_teco_stage,
                "thread_depth": r.thread_depth_teco,
                "score": r.compute_endorse_badge_score_teco(),
            }
            for r in self._dsc_teco_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "telemetry_collector", "entity": "EndorseBadge", "rows": dsc_teco_endors_rows}, indent=2)

@dataclass
class DiscussionsTelemetryCollectorModerationHoldRecord:
    """Performance Telemetry Collector record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_teco_stage: str = "POSTED"
    toxicity_score_teco: float = 12.2
    dsc_teco_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "teco", "moderation_hold"])
    dsc_teco_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_teco(self, weight: float = 1.78) -> float:
        """Evaluate teco weighted toxicity_score score for ModerationHold."""
        dsc_teco_modera_raw = (self.toxicity_score_teco * weight) + 2.2
        dsc_teco_modera_clamped = max(10.0, min(131.0, dsc_teco_modera_raw))
        return round(dsc_teco_modera_clamped, 4)

    def validate_moderation_hold_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold telemetry_collector invariants and toxicity_score bounds [10.0, 131.0]."""
        dsc_teco_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_teco_modera_issues.append("DSC-teco-05: missing moderation_hold_id")
        if self.toxicity_score_teco < 10.0 or self.toxicity_score_teco > 131.0:
            dsc_teco_modera_issues.append(f"DSC-teco-05: toxicity_score={self.toxicity_score_teco} outside [10.0, 131.0]")
        if self.discussions_teco_stage not in DSC_TELEMETRY_COLLECTOR_STATES:
            dsc_teco_modera_issues.append(f"DSC-teco-05: invalid stage {self.discussions_teco_stage}")
        return len(dsc_teco_modera_issues) == 0, dsc_teco_modera_issues


class DiscussionsTelemetryCollectorModerationHoldProcessor:
    """Performance Telemetry Collector processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 131
    DSC_MODERATION_HOLD_FACTOR = 1.78

    def __init__(self):
        self._dsc_teco_modera_registry: Dict[str, DiscussionsTelemetryCollectorModerationHoldRecord] = {}
        self._dsc_teco_modera_audit: List[str] = []

    def upsert_moderation_hold_teco(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsTelemetryCollectorModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in telemetry_collector."""
        dsc_teco_modera_rec = DiscussionsTelemetryCollectorModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_teco_stage=stage,
            toxicity_score_teco=float(value),
        )
        self._dsc_teco_modera_registry[rec_id] = dsc_teco_modera_rec
        self._dsc_teco_modera_audit.append(f"DSC:teco:ModerationHold:{rec_id}={value:.2f}")
        return dsc_teco_modera_rec

    def smooth_moderation_hold_series(self, dsc_teco_modera_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over ModerationHold toxicity_score time series."""
        if not dsc_teco_modera_series:
            return {"entity": "ModerationHold", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        dsc_teco_modera_ema = dsc_teco_modera_series[0] * self.DSC_MODERATION_HOLD_FACTOR
        dsc_teco_modera_prev = dsc_teco_modera_ema
        for dsc_teco_modera_pt in dsc_teco_modera_series[1:]:
            dsc_teco_modera_prev = dsc_teco_modera_ema
            dsc_teco_modera_adj = (dsc_teco_modera_pt * self.DSC_MODERATION_HOLD_FACTOR) + 2.2
            dsc_teco_modera_ema = (alpha * dsc_teco_modera_adj) + ((1.0 - alpha) * dsc_teco_modera_ema)
        return {
            "entity": "ModerationHold",
            "metric": "toxicity_score",
            "ema": round(dsc_teco_modera_ema, 4),
            "slope": round(dsc_teco_modera_ema - dsc_teco_modera_prev, 4),
        }

    def filter_moderation_hold_above_teco(self, min_toxicity_score: float = 24.0) -> List[DiscussionsTelemetryCollectorModerationHoldRecord]:
        """Return ModerationHold records in telemetry_collector where toxicity_score_teco >= threshold."""
        return [r for r in self._dsc_teco_modera_registry.values() if r.toxicity_score_teco >= min_toxicity_score]

    def export_moderation_hold_snapshot_teco(self) -> str:
        """Serialize ModerationHold telemetry_collector registry state as JSON snapshot."""
        dsc_teco_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_teco_stage,
                "toxicity_score": r.toxicity_score_teco,
                "score": r.compute_moderation_hold_score_teco(),
            }
            for r in self._dsc_teco_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "telemetry_collector", "entity": "ModerationHold", "rows": dsc_teco_modera_rows}, indent=2)

@dataclass
class DiscussionsTelemetryCollectorMentionTagRecord:
    """Performance Telemetry Collector record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_teco_stage: str = "ENDORSED"
    reply_velocity_teco: float = 21.5
    dsc_teco_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "teco", "mention_tag"])
    dsc_teco_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_teco(self, weight: float = 1.1) -> float:
        """Evaluate teco weighted reply_velocity score for MentionTag."""
        dsc_teco_mentio_raw = (self.reply_velocity_teco * weight) + 0.5
        dsc_teco_mentio_clamped = max(21.0, min(160.0, dsc_teco_mentio_raw))
        return round(dsc_teco_mentio_clamped, 4)

    def validate_mention_tag_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag telemetry_collector invariants and reply_velocity bounds [21.0, 160.0]."""
        dsc_teco_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_teco_mentio_issues.append("DSC-teco-06: missing mention_tag_id")
        if self.reply_velocity_teco < 21.0 or self.reply_velocity_teco > 160.0:
            dsc_teco_mentio_issues.append(f"DSC-teco-06: reply_velocity={self.reply_velocity_teco} outside [21.0, 160.0]")
        if self.discussions_teco_stage not in DSC_TELEMETRY_COLLECTOR_STATES:
            dsc_teco_mentio_issues.append(f"DSC-teco-06: invalid stage {self.discussions_teco_stage}")
        return len(dsc_teco_mentio_issues) == 0, dsc_teco_mentio_issues


class DiscussionsTelemetryCollectorMentionTagProcessor:
    """Performance Telemetry Collector processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 160
    DSC_MENTION_TAG_FACTOR = 1.1

    def __init__(self):
        self._dsc_teco_mentio_registry: Dict[str, DiscussionsTelemetryCollectorMentionTagRecord] = {}
        self._dsc_teco_mentio_audit: List[str] = []

    def upsert_mention_tag_teco(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsTelemetryCollectorMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in telemetry_collector."""
        dsc_teco_mentio_rec = DiscussionsTelemetryCollectorMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_teco_stage=stage,
            reply_velocity_teco=float(value),
        )
        self._dsc_teco_mentio_registry[rec_id] = dsc_teco_mentio_rec
        self._dsc_teco_mentio_audit.append(f"DSC:teco:MentionTag:{rec_id}={value:.2f}")
        return dsc_teco_mentio_rec

    def quantiles_mention_tag_band(self, dsc_teco_mentio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MentionTag reply_velocity."""
        if not dsc_teco_mentio_values:
            return {"entity": "MentionTag", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_teco_mentio_sorted = sorted(round(v * self.DSC_MENTION_TAG_FACTOR + 0.5, 4) for v in dsc_teco_mentio_values)
        dsc_teco_mentio_k = len(dsc_teco_mentio_sorted) - 1
        dsc_teco_mentio_p25 = dsc_teco_mentio_sorted[int(0.25 * dsc_teco_mentio_k)]
        dsc_teco_mentio_p50 = dsc_teco_mentio_sorted[int(0.50 * dsc_teco_mentio_k)]
        dsc_teco_mentio_p90 = dsc_teco_mentio_sorted[int(0.90 * dsc_teco_mentio_k)]
        return {
            "entity": "MentionTag",
            "metric": "reply_velocity",
            "p25": dsc_teco_mentio_p25,
            "p50": dsc_teco_mentio_p50,
            "p90": dsc_teco_mentio_p90,
        }

    def filter_mention_tag_above_teco(self, min_reply_velocity: float = 38.5) -> List[DiscussionsTelemetryCollectorMentionTagRecord]:
        """Return MentionTag records in telemetry_collector where reply_velocity_teco >= threshold."""
        return [r for r in self._dsc_teco_mentio_registry.values() if r.reply_velocity_teco >= min_reply_velocity]

    def export_mention_tag_snapshot_teco(self) -> str:
        """Serialize MentionTag telemetry_collector registry state as JSON snapshot."""
        dsc_teco_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_teco_stage,
                "reply_velocity": r.reply_velocity_teco,
                "score": r.compute_mention_tag_score_teco(),
            }
            for r in self._dsc_teco_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "telemetry_collector", "entity": "MentionTag", "rows": dsc_teco_mentio_rows}, indent=2)
