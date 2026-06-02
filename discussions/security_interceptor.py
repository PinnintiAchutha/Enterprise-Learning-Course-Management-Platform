"""Enterprise LMS Discussions: Security Boundary Interceptor.

Domain Code: DSC | Module: discussions.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
DSC_SECURITY_INTERCEPTOR_SEED = 279
DSC_SECURITY_INTERCEPTOR_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_SECURITY_INTERCEPTOR_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsSecurityInterceptorDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.54
    reply_velocity: float = 1.45
    endorse_ratio: float = 19.0
    thread_depth: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_security_interceptor_279"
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

class DiscussionsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Discussions (DSC)."""

    def __init__(self, capacity: float = 59.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._discussions_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_thread_topic_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ThreadTopic actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._discussions_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._discussions_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._discussions_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_reply_branch_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from ReplyBranch input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class DiscussionsSecurityInterceptorThreadTopicRecord:
    """Security Boundary Interceptor record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_sein_stage: str = "POSTED"
    toxicity_score_sein: float = 8.8
    dsc_sein_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "thread_topic"])
    dsc_sein_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_sein(self, weight: float = 1.24) -> float:
        """Evaluate sein weighted toxicity_score score for ThreadTopic."""
        dsc_sein_thread_raw = (self.toxicity_score_sein * weight) + 3.8
        dsc_sein_thread_clamped = max(5.0, min(179.0, dsc_sein_thread_raw))
        return round(dsc_sein_thread_clamped, 4)

    def validate_thread_topic_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic security_interceptor invariants and toxicity_score bounds [5.0, 179.0]."""
        dsc_sein_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_sein_thread_issues.append("DSC-sein-01: missing thread_topic_id")
        if self.toxicity_score_sein < 5.0 or self.toxicity_score_sein > 179.0:
            dsc_sein_thread_issues.append(f"DSC-sein-01: toxicity_score={self.toxicity_score_sein} outside [5.0, 179.0]")
        if self.discussions_sein_stage not in DSC_SECURITY_INTERCEPTOR_STATES:
            dsc_sein_thread_issues.append(f"DSC-sein-01: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_thread_issues) == 0, dsc_sein_thread_issues


class DiscussionsSecurityInterceptorThreadTopicProcessor:
    """Security Boundary Interceptor processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 179
    DSC_THREAD_TOPIC_FACTOR = 1.24

    def __init__(self):
        self._dsc_sein_thread_registry: Dict[str, DiscussionsSecurityInterceptorThreadTopicRecord] = {}
        self._dsc_sein_thread_audit: List[str] = []

    def upsert_thread_topic_sein(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsSecurityInterceptorThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in security_interceptor."""
        dsc_sein_thread_rec = DiscussionsSecurityInterceptorThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_sein_stage=stage,
            toxicity_score_sein=float(value),
        )
        self._dsc_sein_thread_registry[rec_id] = dsc_sein_thread_rec
        self._dsc_sein_thread_audit.append(f"DSC:sein:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_sein_thread_rec

    def entropy_thread_topic_buckets(self, dsc_sein_thread_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ThreadTopic."""
        if not dsc_sein_thread_points:
            return {"entity": "ThreadTopic", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        dsc_sein_thread_lo, dsc_sein_thread_hi = min(dsc_sein_thread_points), max(dsc_sein_thread_points)
        dsc_sein_thread_span = (dsc_sein_thread_hi - dsc_sein_thread_lo) or 1.0
        dsc_sein_thread_hist = [0] * bins
        for dsc_sein_thread_p in dsc_sein_thread_points:
            dsc_sein_thread_bi = min(bins - 1, int(((dsc_sein_thread_p - dsc_sein_thread_lo) / dsc_sein_thread_span) * bins))
            dsc_sein_thread_hist[dsc_sein_thread_bi] += 1
        dsc_sein_thread_tot = float(len(dsc_sein_thread_points))
        dsc_sein_thread_ent = -sum((c / dsc_sein_thread_tot) * math.log2(c / dsc_sein_thread_tot) for c in dsc_sein_thread_hist if c > 0)
        return {
            "entity": "ThreadTopic",
            "bins": dsc_sein_thread_hist,
            "entropy": round(dsc_sein_thread_ent, 4),
        }

    def filter_thread_topic_above_sein(self, min_toxicity_score: float = 5.0) -> List[DiscussionsSecurityInterceptorThreadTopicRecord]:
        """Return ThreadTopic records in security_interceptor where toxicity_score_sein >= threshold."""
        return [r for r in self._dsc_sein_thread_registry.values() if r.toxicity_score_sein >= min_toxicity_score]

    def export_thread_topic_snapshot_sein(self) -> str:
        """Serialize ThreadTopic security_interceptor registry state as JSON snapshot."""
        dsc_sein_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_sein_stage,
                "toxicity_score": r.toxicity_score_sein,
                "score": r.compute_thread_topic_score_sein(),
            }
            for r in self._dsc_sein_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "security_interceptor", "entity": "ThreadTopic", "rows": dsc_sein_thread_rows}, indent=2)

@dataclass
class DiscussionsSecurityInterceptorReplyBranchRecord:
    """Security Boundary Interceptor record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_sein_stage: str = "ENDORSED"
    reply_velocity_sein: float = 19.5
    dsc_sein_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "reply_branch"])
    dsc_sein_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted reply_velocity score for ReplyBranch."""
        dsc_sein_reply__raw = (self.reply_velocity_sein * weight) + 3.5
        dsc_sein_reply__clamped = max(16.0, min(58.0, dsc_sein_reply__raw))
        return round(dsc_sein_reply__clamped, 4)

    def validate_reply_branch_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch security_interceptor invariants and reply_velocity bounds [16.0, 58.0]."""
        dsc_sein_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_sein_reply__issues.append("DSC-sein-02: missing reply_branch_id")
        if self.reply_velocity_sein < 16.0 or self.reply_velocity_sein > 58.0:
            dsc_sein_reply__issues.append(f"DSC-sein-02: reply_velocity={self.reply_velocity_sein} outside [16.0, 58.0]")
        if self.discussions_sein_stage not in DSC_SECURITY_INTERCEPTOR_STATES:
            dsc_sein_reply__issues.append(f"DSC-sein-02: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_reply__issues) == 0, dsc_sein_reply__issues


class DiscussionsSecurityInterceptorReplyBranchProcessor:
    """Security Boundary Interceptor processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 58
    DSC_REPLY_BRANCH_FACTOR = 1.41

    def __init__(self):
        self._dsc_sein_reply__registry: Dict[str, DiscussionsSecurityInterceptorReplyBranchRecord] = {}
        self._dsc_sein_reply__audit: List[str] = []

    def upsert_reply_branch_sein(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsSecurityInterceptorReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in security_interceptor."""
        dsc_sein_reply__rec = DiscussionsSecurityInterceptorReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_sein_stage=stage,
            reply_velocity_sein=float(value),
        )
        self._dsc_sein_reply__registry[rec_id] = dsc_sein_reply__rec
        self._dsc_sein_reply__audit.append(f"DSC:sein:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_sein_reply__rec

    def evaluate_reply_branch_cohort(self, dsc_sein_reply__samples: List[float]) -> Dict[str, Any]:
        """Compute ReplyBranch cohort dispersion and z-score outlier count."""
        if not dsc_sein_reply__samples:
            return {"entity": "ReplyBranch", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_sein_reply__scaled = [round((v * self.DSC_REPLY_BRANCH_FACTOR) + 3.5, 4) for v in dsc_sein_reply__samples]
        dsc_sein_reply__n = len(dsc_sein_reply__scaled)
        dsc_sein_reply__mean = sum(dsc_sein_reply__scaled) / float(dsc_sein_reply__n)
        dsc_sein_reply__var = sum((x - dsc_sein_reply__mean) ** 2 for x in dsc_sein_reply__scaled) / float(dsc_sein_reply__n)
        dsc_sein_reply__std = math.sqrt(dsc_sein_reply__var) or 1e-6
        dsc_sein_reply__outliers = sum(1 for x in dsc_sein_reply__scaled if abs(x - dsc_sein_reply__mean) > 2.0 * dsc_sein_reply__std)
        return {
            "entity": "ReplyBranch",
            "metric": "reply_velocity",
            "count": dsc_sein_reply__n,
            "mean": round(dsc_sein_reply__mean, 4),
            "std_dev": round(dsc_sein_reply__std, 4),
            "outliers": dsc_sein_reply__outliers,
        }

    def filter_reply_branch_above_sein(self, min_reply_velocity: float = 19.5) -> List[DiscussionsSecurityInterceptorReplyBranchRecord]:
        """Return ReplyBranch records in security_interceptor where reply_velocity_sein >= threshold."""
        return [r for r in self._dsc_sein_reply__registry.values() if r.reply_velocity_sein >= min_reply_velocity]

    def export_reply_branch_snapshot_sein(self) -> str:
        """Serialize ReplyBranch security_interceptor registry state as JSON snapshot."""
        dsc_sein_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_sein_stage,
                "reply_velocity": r.reply_velocity_sein,
                "score": r.compute_reply_branch_score_sein(),
            }
            for r in self._dsc_sein_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "security_interceptor", "entity": "ReplyBranch", "rows": dsc_sein_reply__rows}, indent=2)

@dataclass
class DiscussionsSecurityInterceptorSentimentFlagRecord:
    """Security Boundary Interceptor record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_sein_stage: str = "FLAGGED"
    endorse_ratio_sein: float = 5.2
    dsc_sein_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "sentiment_flag"])
    dsc_sein_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_sein(self, weight: float = 1.58) -> float:
        """Evaluate sein weighted endorse_ratio score for SentimentFlag."""
        dsc_sein_sentim_raw = (self.endorse_ratio_sein * weight) + 3.2
        dsc_sein_sentim_clamped = max(2.0, min(87.0, dsc_sein_sentim_raw))
        return round(dsc_sein_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag security_interceptor invariants and endorse_ratio bounds [2.0, 87.0]."""
        dsc_sein_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_sein_sentim_issues.append("DSC-sein-03: missing sentiment_flag_id")
        if self.endorse_ratio_sein < 2.0 or self.endorse_ratio_sein > 87.0:
            dsc_sein_sentim_issues.append(f"DSC-sein-03: endorse_ratio={self.endorse_ratio_sein} outside [2.0, 87.0]")
        if self.discussions_sein_stage not in DSC_SECURITY_INTERCEPTOR_STATES:
            dsc_sein_sentim_issues.append(f"DSC-sein-03: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_sentim_issues) == 0, dsc_sein_sentim_issues


class DiscussionsSecurityInterceptorSentimentFlagProcessor:
    """Security Boundary Interceptor processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 87
    DSC_SENTIMENT_FLAG_FACTOR = 1.58

    def __init__(self):
        self._dsc_sein_sentim_registry: Dict[str, DiscussionsSecurityInterceptorSentimentFlagRecord] = {}
        self._dsc_sein_sentim_audit: List[str] = []

    def upsert_sentiment_flag_sein(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsSecurityInterceptorSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in security_interceptor."""
        dsc_sein_sentim_rec = DiscussionsSecurityInterceptorSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_sein_stage=stage,
            endorse_ratio_sein=float(value),
        )
        self._dsc_sein_sentim_registry[rec_id] = dsc_sein_sentim_rec
        self._dsc_sein_sentim_audit.append(f"DSC:sein:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_sein_sentim_rec

    def smooth_sentiment_flag_series(self, dsc_sein_sentim_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over SentimentFlag endorse_ratio time series."""
        if not dsc_sein_sentim_series:
            return {"entity": "SentimentFlag", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        dsc_sein_sentim_ema = dsc_sein_sentim_series[0] * self.DSC_SENTIMENT_FLAG_FACTOR
        dsc_sein_sentim_prev = dsc_sein_sentim_ema
        for dsc_sein_sentim_pt in dsc_sein_sentim_series[1:]:
            dsc_sein_sentim_prev = dsc_sein_sentim_ema
            dsc_sein_sentim_adj = (dsc_sein_sentim_pt * self.DSC_SENTIMENT_FLAG_FACTOR) + 3.2
            dsc_sein_sentim_ema = (alpha * dsc_sein_sentim_adj) + ((1.0 - alpha) * dsc_sein_sentim_ema)
        return {
            "entity": "SentimentFlag",
            "metric": "endorse_ratio",
            "ema": round(dsc_sein_sentim_ema, 4),
            "slope": round(dsc_sein_sentim_ema - dsc_sein_sentim_prev, 4),
        }

    def filter_sentiment_flag_above_sein(self, min_endorse_ratio: float = 9.0) -> List[DiscussionsSecurityInterceptorSentimentFlagRecord]:
        """Return SentimentFlag records in security_interceptor where endorse_ratio_sein >= threshold."""
        return [r for r in self._dsc_sein_sentim_registry.values() if r.endorse_ratio_sein >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_sein(self) -> str:
        """Serialize SentimentFlag security_interceptor registry state as JSON snapshot."""
        dsc_sein_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_sein_stage,
                "endorse_ratio": r.endorse_ratio_sein,
                "score": r.compute_sentiment_flag_score_sein(),
            }
            for r in self._dsc_sein_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "security_interceptor", "entity": "SentimentFlag", "rows": dsc_sein_sentim_rows}, indent=2)

@dataclass
class DiscussionsSecurityInterceptorEndorseBadgeRecord:
    """Security Boundary Interceptor record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_sein_stage: str = "ARCHIVED"
    thread_depth_sein: float = 15.9
    dsc_sein_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "endorse_badge"])
    dsc_sein_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_sein(self, weight: float = 1.75) -> float:
        """Evaluate sein weighted thread_depth score for EndorseBadge."""
        dsc_sein_endors_raw = (self.thread_depth_sein * weight) + 2.9
        dsc_sein_endors_clamped = max(13.0, min(116.0, dsc_sein_endors_raw))
        return round(dsc_sein_endors_clamped, 4)

    def validate_endorse_badge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge security_interceptor invariants and thread_depth bounds [13.0, 116.0]."""
        dsc_sein_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_sein_endors_issues.append("DSC-sein-04: missing endorse_badge_id")
        if self.thread_depth_sein < 13.0 or self.thread_depth_sein > 116.0:
            dsc_sein_endors_issues.append(f"DSC-sein-04: thread_depth={self.thread_depth_sein} outside [13.0, 116.0]")
        if self.discussions_sein_stage not in DSC_SECURITY_INTERCEPTOR_STATES:
            dsc_sein_endors_issues.append(f"DSC-sein-04: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_endors_issues) == 0, dsc_sein_endors_issues


class DiscussionsSecurityInterceptorEndorseBadgeProcessor:
    """Security Boundary Interceptor processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 116
    DSC_ENDORSE_BADGE_FACTOR = 1.75

    def __init__(self):
        self._dsc_sein_endors_registry: Dict[str, DiscussionsSecurityInterceptorEndorseBadgeRecord] = {}
        self._dsc_sein_endors_audit: List[str] = []

    def upsert_endorse_badge_sein(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsSecurityInterceptorEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in security_interceptor."""
        dsc_sein_endors_rec = DiscussionsSecurityInterceptorEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_sein_stage=stage,
            thread_depth_sein=float(value),
        )
        self._dsc_sein_endors_registry[rec_id] = dsc_sein_endors_rec
        self._dsc_sein_endors_audit.append(f"DSC:sein:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_sein_endors_rec

    def quantiles_endorse_badge_band(self, dsc_sein_endors_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EndorseBadge thread_depth."""
        if not dsc_sein_endors_values:
            return {"entity": "EndorseBadge", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_sein_endors_sorted = sorted(round(v * self.DSC_ENDORSE_BADGE_FACTOR + 2.9, 4) for v in dsc_sein_endors_values)
        dsc_sein_endors_k = len(dsc_sein_endors_sorted) - 1
        dsc_sein_endors_p25 = dsc_sein_endors_sorted[int(0.25 * dsc_sein_endors_k)]
        dsc_sein_endors_p50 = dsc_sein_endors_sorted[int(0.50 * dsc_sein_endors_k)]
        dsc_sein_endors_p90 = dsc_sein_endors_sorted[int(0.90 * dsc_sein_endors_k)]
        return {
            "entity": "EndorseBadge",
            "metric": "thread_depth",
            "p25": dsc_sein_endors_p25,
            "p50": dsc_sein_endors_p50,
            "p90": dsc_sein_endors_p90,
        }

    def filter_endorse_badge_above_sein(self, min_thread_depth: float = 23.5) -> List[DiscussionsSecurityInterceptorEndorseBadgeRecord]:
        """Return EndorseBadge records in security_interceptor where thread_depth_sein >= threshold."""
        return [r for r in self._dsc_sein_endors_registry.values() if r.thread_depth_sein >= min_thread_depth]

    def export_endorse_badge_snapshot_sein(self) -> str:
        """Serialize EndorseBadge security_interceptor registry state as JSON snapshot."""
        dsc_sein_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_sein_stage,
                "thread_depth": r.thread_depth_sein,
                "score": r.compute_endorse_badge_score_sein(),
            }
            for r in self._dsc_sein_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "security_interceptor", "entity": "EndorseBadge", "rows": dsc_sein_endors_rows}, indent=2)

@dataclass
class DiscussionsSecurityInterceptorModerationHoldRecord:
    """Security Boundary Interceptor record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_sein_stage: str = "POSTED"
    toxicity_score_sein: float = 26.6
    dsc_sein_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "moderation_hold"])
    dsc_sein_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_sein(self, weight: float = 1.07) -> float:
        """Evaluate sein weighted toxicity_score score for ModerationHold."""
        dsc_sein_modera_raw = (self.toxicity_score_sein * weight) + 2.6
        dsc_sein_modera_clamped = max(24.0, min(145.0, dsc_sein_modera_raw))
        return round(dsc_sein_modera_clamped, 4)

    def validate_moderation_hold_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold security_interceptor invariants and toxicity_score bounds [24.0, 145.0]."""
        dsc_sein_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_sein_modera_issues.append("DSC-sein-05: missing moderation_hold_id")
        if self.toxicity_score_sein < 24.0 or self.toxicity_score_sein > 145.0:
            dsc_sein_modera_issues.append(f"DSC-sein-05: toxicity_score={self.toxicity_score_sein} outside [24.0, 145.0]")
        if self.discussions_sein_stage not in DSC_SECURITY_INTERCEPTOR_STATES:
            dsc_sein_modera_issues.append(f"DSC-sein-05: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_modera_issues) == 0, dsc_sein_modera_issues


class DiscussionsSecurityInterceptorModerationHoldProcessor:
    """Security Boundary Interceptor processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 145
    DSC_MODERATION_HOLD_FACTOR = 1.07

    def __init__(self):
        self._dsc_sein_modera_registry: Dict[str, DiscussionsSecurityInterceptorModerationHoldRecord] = {}
        self._dsc_sein_modera_audit: List[str] = []

    def upsert_moderation_hold_sein(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsSecurityInterceptorModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in security_interceptor."""
        dsc_sein_modera_rec = DiscussionsSecurityInterceptorModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_sein_stage=stage,
            toxicity_score_sein=float(value),
        )
        self._dsc_sein_modera_registry[rec_id] = dsc_sein_modera_rec
        self._dsc_sein_modera_audit.append(f"DSC:sein:ModerationHold:{rec_id}={value:.2f}")
        return dsc_sein_modera_rec

    def audit_moderation_hold_drift(self, dsc_sein_modera_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ModerationHold threshold drift and integrity digest."""
        dsc_sein_modera_breaches = [x for x in dsc_sein_modera_obs if x < 24.0 or x > 145.0]
        dsc_sein_modera_digest_src = f"DSC:sein:ModerationHold:{len(dsc_sein_modera_obs)}:{len(dsc_sein_modera_breaches)}"
        dsc_sein_modera_digest = hashlib.sha256(dsc_sein_modera_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_sein_modera_ratio = round(len(dsc_sein_modera_breaches) / float(len(dsc_sein_modera_obs)), 4) if dsc_sein_modera_obs else 0.0
        return {
            "entity": "ModerationHold",
            "total": len(dsc_sein_modera_obs),
            "breaches": len(dsc_sein_modera_breaches),
            "breach_ratio": dsc_sein_modera_ratio,
            "digest": dsc_sein_modera_digest,
        }

    def filter_moderation_hold_above_sein(self, min_toxicity_score: float = 38.0) -> List[DiscussionsSecurityInterceptorModerationHoldRecord]:
        """Return ModerationHold records in security_interceptor where toxicity_score_sein >= threshold."""
        return [r for r in self._dsc_sein_modera_registry.values() if r.toxicity_score_sein >= min_toxicity_score]

    def export_moderation_hold_snapshot_sein(self) -> str:
        """Serialize ModerationHold security_interceptor registry state as JSON snapshot."""
        dsc_sein_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_sein_stage,
                "toxicity_score": r.toxicity_score_sein,
                "score": r.compute_moderation_hold_score_sein(),
            }
            for r in self._dsc_sein_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "security_interceptor", "entity": "ModerationHold", "rows": dsc_sein_modera_rows}, indent=2)

@dataclass
class DiscussionsSecurityInterceptorMentionTagRecord:
    """Security Boundary Interceptor record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_sein_stage: str = "ENDORSED"
    reply_velocity_sein: float = 12.3
    dsc_sein_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "mention_tag"])
    dsc_sein_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_sein(self, weight: float = 1.24) -> float:
        """Evaluate sein weighted reply_velocity score for MentionTag."""
        dsc_sein_mentio_raw = (self.reply_velocity_sein * weight) + 2.3
        dsc_sein_mentio_clamped = max(10.0, min(174.0, dsc_sein_mentio_raw))
        return round(dsc_sein_mentio_clamped, 4)

    def validate_mention_tag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag security_interceptor invariants and reply_velocity bounds [10.0, 174.0]."""
        dsc_sein_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_sein_mentio_issues.append("DSC-sein-06: missing mention_tag_id")
        if self.reply_velocity_sein < 10.0 or self.reply_velocity_sein > 174.0:
            dsc_sein_mentio_issues.append(f"DSC-sein-06: reply_velocity={self.reply_velocity_sein} outside [10.0, 174.0]")
        if self.discussions_sein_stage not in DSC_SECURITY_INTERCEPTOR_STATES:
            dsc_sein_mentio_issues.append(f"DSC-sein-06: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_mentio_issues) == 0, dsc_sein_mentio_issues


class DiscussionsSecurityInterceptorMentionTagProcessor:
    """Security Boundary Interceptor processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 174
    DSC_MENTION_TAG_FACTOR = 1.24

    def __init__(self):
        self._dsc_sein_mentio_registry: Dict[str, DiscussionsSecurityInterceptorMentionTagRecord] = {}
        self._dsc_sein_mentio_audit: List[str] = []

    def upsert_mention_tag_sein(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsSecurityInterceptorMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in security_interceptor."""
        dsc_sein_mentio_rec = DiscussionsSecurityInterceptorMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_sein_stage=stage,
            reply_velocity_sein=float(value),
        )
        self._dsc_sein_mentio_registry[rec_id] = dsc_sein_mentio_rec
        self._dsc_sein_mentio_audit.append(f"DSC:sein:MentionTag:{rec_id}={value:.2f}")
        return dsc_sein_mentio_rec

    def entropy_mention_tag_buckets(self, dsc_sein_mentio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MentionTag."""
        if not dsc_sein_mentio_points:
            return {"entity": "MentionTag", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        dsc_sein_mentio_lo, dsc_sein_mentio_hi = min(dsc_sein_mentio_points), max(dsc_sein_mentio_points)
        dsc_sein_mentio_span = (dsc_sein_mentio_hi - dsc_sein_mentio_lo) or 1.0
        dsc_sein_mentio_hist = [0] * bins
        for dsc_sein_mentio_p in dsc_sein_mentio_points:
            dsc_sein_mentio_bi = min(bins - 1, int(((dsc_sein_mentio_p - dsc_sein_mentio_lo) / dsc_sein_mentio_span) * bins))
            dsc_sein_mentio_hist[dsc_sein_mentio_bi] += 1
        dsc_sein_mentio_tot = float(len(dsc_sein_mentio_points))
        dsc_sein_mentio_ent = -sum((c / dsc_sein_mentio_tot) * math.log2(c / dsc_sein_mentio_tot) for c in dsc_sein_mentio_hist if c > 0)
        return {
            "entity": "MentionTag",
            "bins": dsc_sein_mentio_hist,
            "entropy": round(dsc_sein_mentio_ent, 4),
        }

    def filter_mention_tag_above_sein(self, min_reply_velocity: float = 27.5) -> List[DiscussionsSecurityInterceptorMentionTagRecord]:
        """Return MentionTag records in security_interceptor where reply_velocity_sein >= threshold."""
        return [r for r in self._dsc_sein_mentio_registry.values() if r.reply_velocity_sein >= min_reply_velocity]

    def export_mention_tag_snapshot_sein(self) -> str:
        """Serialize MentionTag security_interceptor registry state as JSON snapshot."""
        dsc_sein_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_sein_stage,
                "reply_velocity": r.reply_velocity_sein,
                "score": r.compute_mention_tag_score_sein(),
            }
            for r in self._dsc_sein_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "security_interceptor", "entity": "MentionTag", "rows": dsc_sein_mentio_rows}, indent=2)
