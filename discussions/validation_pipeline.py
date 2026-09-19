"""Enterprise LMS Discussions: Business Invariant Validator.

Domain Code: DSC | Module: discussions.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_VALIDATION_PIPELINE_VERSION = "2.6.9"
DSC_VALIDATION_PIPELINE_SEED = 209
DSC_VALIDATION_PIPELINE_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_VALIDATION_PIPELINE_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsValidationPipelineDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.34
    reply_velocity: float = 2.45
    endorse_ratio: float = 39.0
    thread_depth: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_validation_pipeline_209"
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

class DiscussionsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Discussions (DSC)."""

    def __init__(self, capacity: int = 309):
        self.capacity = capacity
        self._discussions_validation_pipeline_items: Dict[str, DiscussionsValidationPipelineDescriptor] = {}
        self._discussions_validation_pipeline_events: List[str] = []

    def register_thread_topic_dsc(self, item: DiscussionsValidationPipelineDescriptor) -> DiscussionsValidationPipelineDescriptor:
        """Register ThreadTopic descriptor inside Discussions validation_pipeline."""
        uid = item.discussions_uid
        self._discussions_validation_pipeline_items[uid] = item
        self._discussions_validation_pipeline_events.append(f"DSC:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_reply_branch_dsc(self) -> Dict[str, Any]:
        """Summarize toxicity_score and reply_velocity across registered ReplyBranch records."""
        items = list(self._discussions_validation_pipeline_items.values())
        if not items:
            return {"domain": "discussions", "archetype": "validation_pipeline", "count": 0, "toxicity_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "toxicity_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "reply_velocity", 0.0) for it in items) / len(items)
        return {
            "domain": "discussions",
            "archetype": "validation_pipeline",
            "count": len(items),
            "toxicity_score_avg": round(avg_m0, 4),
            "reply_velocity_avg": round(avg_m1, 4),
        }

@dataclass
class DiscussionsValidationPipelineThreadTopicRecord:
    """Business Invariant Validator record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_vapi_stage: str = "POSTED"
    toxicity_score_vapi: float = 11.6
    dsc_vapi_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "vapi", "thread_topic"])
    dsc_vapi_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_vapi(self, weight: float = 1.39) -> float:
        """Evaluate vapi weighted toxicity_score score for ThreadTopic."""
        dsc_vapi_thread_raw = (self.toxicity_score_vapi * weight) + 1.6
        dsc_vapi_thread_clamped = max(10.0, min(109.0, dsc_vapi_thread_raw))
        return round(dsc_vapi_thread_clamped, 4)

    def validate_thread_topic_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic validation_pipeline invariants and toxicity_score bounds [10.0, 109.0]."""
        dsc_vapi_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_vapi_thread_issues.append("DSC-vapi-01: missing thread_topic_id")
        if self.toxicity_score_vapi < 10.0 or self.toxicity_score_vapi > 109.0:
            dsc_vapi_thread_issues.append(f"DSC-vapi-01: toxicity_score={self.toxicity_score_vapi} outside [10.0, 109.0]")
        if self.discussions_vapi_stage not in DSC_VALIDATION_PIPELINE_STATES:
            dsc_vapi_thread_issues.append(f"DSC-vapi-01: invalid stage {self.discussions_vapi_stage}")
        return len(dsc_vapi_thread_issues) == 0, dsc_vapi_thread_issues


class DiscussionsValidationPipelineThreadTopicProcessor:
    """Business Invariant Validator processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 109
    DSC_THREAD_TOPIC_FACTOR = 1.39

    def __init__(self):
        self._dsc_vapi_thread_registry: Dict[str, DiscussionsValidationPipelineThreadTopicRecord] = {}
        self._dsc_vapi_thread_audit: List[str] = []

    def upsert_thread_topic_vapi(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsValidationPipelineThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in validation_pipeline."""
        dsc_vapi_thread_rec = DiscussionsValidationPipelineThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_vapi_stage=stage,
            toxicity_score_vapi=float(value),
        )
        self._dsc_vapi_thread_registry[rec_id] = dsc_vapi_thread_rec
        self._dsc_vapi_thread_audit.append(f"DSC:vapi:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_vapi_thread_rec

    def entropy_thread_topic_buckets(self, dsc_vapi_thread_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ThreadTopic."""
        if not dsc_vapi_thread_points:
            return {"entity": "ThreadTopic", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        dsc_vapi_thread_lo, dsc_vapi_thread_hi = min(dsc_vapi_thread_points), max(dsc_vapi_thread_points)
        dsc_vapi_thread_span = (dsc_vapi_thread_hi - dsc_vapi_thread_lo) or 1.0
        dsc_vapi_thread_hist = [0] * bins
        for dsc_vapi_thread_p in dsc_vapi_thread_points:
            dsc_vapi_thread_bi = min(bins - 1, int(((dsc_vapi_thread_p - dsc_vapi_thread_lo) / dsc_vapi_thread_span) * bins))
            dsc_vapi_thread_hist[dsc_vapi_thread_bi] += 1
        dsc_vapi_thread_tot = float(len(dsc_vapi_thread_points))
        dsc_vapi_thread_ent = -sum((c / dsc_vapi_thread_tot) * math.log2(c / dsc_vapi_thread_tot) for c in dsc_vapi_thread_hist if c > 0)
        return {
            "entity": "ThreadTopic",
            "bins": dsc_vapi_thread_hist,
            "entropy": round(dsc_vapi_thread_ent, 4),
        }

    def filter_thread_topic_above_vapi(self, min_toxicity_score: float = 10.0) -> List[DiscussionsValidationPipelineThreadTopicRecord]:
        """Return ThreadTopic records in validation_pipeline where toxicity_score_vapi >= threshold."""
        return [r for r in self._dsc_vapi_thread_registry.values() if r.toxicity_score_vapi >= min_toxicity_score]

    def export_thread_topic_snapshot_vapi(self) -> str:
        """Serialize ThreadTopic validation_pipeline registry state as JSON snapshot."""
        dsc_vapi_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_vapi_stage,
                "toxicity_score": r.toxicity_score_vapi,
                "score": r.compute_thread_topic_score_vapi(),
            }
            for r in self._dsc_vapi_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "validation_pipeline", "entity": "ThreadTopic", "rows": dsc_vapi_thread_rows}, indent=2)

@dataclass
class DiscussionsValidationPipelineReplyBranchRecord:
    """Business Invariant Validator record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_vapi_stage: str = "ENDORSED"
    reply_velocity_vapi: float = 24.7
    dsc_vapi_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "vapi", "reply_branch"])
    dsc_vapi_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_vapi(self, weight: float = 1.56) -> float:
        """Evaluate vapi weighted reply_velocity score for ReplyBranch."""
        dsc_vapi_reply__raw = (self.reply_velocity_vapi * weight) + 3.7
        dsc_vapi_reply__clamped = max(21.0, min(138.0, dsc_vapi_reply__raw))
        return round(dsc_vapi_reply__clamped, 4)

    def validate_reply_branch_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch validation_pipeline invariants and reply_velocity bounds [21.0, 138.0]."""
        dsc_vapi_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_vapi_reply__issues.append("DSC-vapi-02: missing reply_branch_id")
        if self.reply_velocity_vapi < 21.0 or self.reply_velocity_vapi > 138.0:
            dsc_vapi_reply__issues.append(f"DSC-vapi-02: reply_velocity={self.reply_velocity_vapi} outside [21.0, 138.0]")
        if self.discussions_vapi_stage not in DSC_VALIDATION_PIPELINE_STATES:
            dsc_vapi_reply__issues.append(f"DSC-vapi-02: invalid stage {self.discussions_vapi_stage}")
        return len(dsc_vapi_reply__issues) == 0, dsc_vapi_reply__issues


class DiscussionsValidationPipelineReplyBranchProcessor:
    """Business Invariant Validator processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 138
    DSC_REPLY_BRANCH_FACTOR = 1.56

    def __init__(self):
        self._dsc_vapi_reply__registry: Dict[str, DiscussionsValidationPipelineReplyBranchRecord] = {}
        self._dsc_vapi_reply__audit: List[str] = []

    def upsert_reply_branch_vapi(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsValidationPipelineReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in validation_pipeline."""
        dsc_vapi_reply__rec = DiscussionsValidationPipelineReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_vapi_stage=stage,
            reply_velocity_vapi=float(value),
        )
        self._dsc_vapi_reply__registry[rec_id] = dsc_vapi_reply__rec
        self._dsc_vapi_reply__audit.append(f"DSC:vapi:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_vapi_reply__rec

    def evaluate_reply_branch_cohort(self, dsc_vapi_reply__samples: List[float]) -> Dict[str, Any]:
        """Compute ReplyBranch cohort dispersion and z-score outlier count."""
        if not dsc_vapi_reply__samples:
            return {"entity": "ReplyBranch", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_vapi_reply__scaled = [round((v * self.DSC_REPLY_BRANCH_FACTOR) + 3.7, 4) for v in dsc_vapi_reply__samples]
        dsc_vapi_reply__n = len(dsc_vapi_reply__scaled)
        dsc_vapi_reply__mean = sum(dsc_vapi_reply__scaled) / float(dsc_vapi_reply__n)
        dsc_vapi_reply__var = sum((x - dsc_vapi_reply__mean) ** 2 for x in dsc_vapi_reply__scaled) / float(dsc_vapi_reply__n)
        dsc_vapi_reply__std = math.sqrt(dsc_vapi_reply__var) or 1e-6
        dsc_vapi_reply__outliers = sum(1 for x in dsc_vapi_reply__scaled if abs(x - dsc_vapi_reply__mean) > 2.0 * dsc_vapi_reply__std)
        return {
            "entity": "ReplyBranch",
            "metric": "reply_velocity",
            "count": dsc_vapi_reply__n,
            "mean": round(dsc_vapi_reply__mean, 4),
            "std_dev": round(dsc_vapi_reply__std, 4),
            "outliers": dsc_vapi_reply__outliers,
        }

    def filter_reply_branch_above_vapi(self, min_reply_velocity: float = 24.5) -> List[DiscussionsValidationPipelineReplyBranchRecord]:
        """Return ReplyBranch records in validation_pipeline where reply_velocity_vapi >= threshold."""
        return [r for r in self._dsc_vapi_reply__registry.values() if r.reply_velocity_vapi >= min_reply_velocity]

    def export_reply_branch_snapshot_vapi(self) -> str:
        """Serialize ReplyBranch validation_pipeline registry state as JSON snapshot."""
        dsc_vapi_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_vapi_stage,
                "reply_velocity": r.reply_velocity_vapi,
                "score": r.compute_reply_branch_score_vapi(),
            }
            for r in self._dsc_vapi_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "validation_pipeline", "entity": "ReplyBranch", "rows": dsc_vapi_reply__rows}, indent=2)

@dataclass
class DiscussionsValidationPipelineSentimentFlagRecord:
    """Business Invariant Validator record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_vapi_stage: str = "FLAGGED"
    endorse_ratio_vapi: float = 8.1
    dsc_vapi_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "vapi", "sentiment_flag"])
    dsc_vapi_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_vapi(self, weight: float = 1.73) -> float:
        """Evaluate vapi weighted endorse_ratio score for SentimentFlag."""
        dsc_vapi_sentim_raw = (self.endorse_ratio_vapi * weight) + 1.1
        dsc_vapi_sentim_clamped = max(7.0, min(167.0, dsc_vapi_sentim_raw))
        return round(dsc_vapi_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag validation_pipeline invariants and endorse_ratio bounds [7.0, 167.0]."""
        dsc_vapi_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_vapi_sentim_issues.append("DSC-vapi-03: missing sentiment_flag_id")
        if self.endorse_ratio_vapi < 7.0 or self.endorse_ratio_vapi > 167.0:
            dsc_vapi_sentim_issues.append(f"DSC-vapi-03: endorse_ratio={self.endorse_ratio_vapi} outside [7.0, 167.0]")
        if self.discussions_vapi_stage not in DSC_VALIDATION_PIPELINE_STATES:
            dsc_vapi_sentim_issues.append(f"DSC-vapi-03: invalid stage {self.discussions_vapi_stage}")
        return len(dsc_vapi_sentim_issues) == 0, dsc_vapi_sentim_issues


class DiscussionsValidationPipelineSentimentFlagProcessor:
    """Business Invariant Validator processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 167
    DSC_SENTIMENT_FLAG_FACTOR = 1.73

    def __init__(self):
        self._dsc_vapi_sentim_registry: Dict[str, DiscussionsValidationPipelineSentimentFlagRecord] = {}
        self._dsc_vapi_sentim_audit: List[str] = []

    def upsert_sentiment_flag_vapi(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsValidationPipelineSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in validation_pipeline."""
        dsc_vapi_sentim_rec = DiscussionsValidationPipelineSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_vapi_stage=stage,
            endorse_ratio_vapi=float(value),
        )
        self._dsc_vapi_sentim_registry[rec_id] = dsc_vapi_sentim_rec
        self._dsc_vapi_sentim_audit.append(f"DSC:vapi:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_vapi_sentim_rec

    def smooth_sentiment_flag_series(self, dsc_vapi_sentim_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over SentimentFlag endorse_ratio time series."""
        if not dsc_vapi_sentim_series:
            return {"entity": "SentimentFlag", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        dsc_vapi_sentim_ema = dsc_vapi_sentim_series[0] * self.DSC_SENTIMENT_FLAG_FACTOR
        dsc_vapi_sentim_prev = dsc_vapi_sentim_ema
        for dsc_vapi_sentim_pt in dsc_vapi_sentim_series[1:]:
            dsc_vapi_sentim_prev = dsc_vapi_sentim_ema
            dsc_vapi_sentim_adj = (dsc_vapi_sentim_pt * self.DSC_SENTIMENT_FLAG_FACTOR) + 1.1
            dsc_vapi_sentim_ema = (alpha * dsc_vapi_sentim_adj) + ((1.0 - alpha) * dsc_vapi_sentim_ema)
        return {
            "entity": "SentimentFlag",
            "metric": "endorse_ratio",
            "ema": round(dsc_vapi_sentim_ema, 4),
            "slope": round(dsc_vapi_sentim_ema - dsc_vapi_sentim_prev, 4),
        }

    def filter_sentiment_flag_above_vapi(self, min_endorse_ratio: float = 14.0) -> List[DiscussionsValidationPipelineSentimentFlagRecord]:
        """Return SentimentFlag records in validation_pipeline where endorse_ratio_vapi >= threshold."""
        return [r for r in self._dsc_vapi_sentim_registry.values() if r.endorse_ratio_vapi >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_vapi(self) -> str:
        """Serialize SentimentFlag validation_pipeline registry state as JSON snapshot."""
        dsc_vapi_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_vapi_stage,
                "endorse_ratio": r.endorse_ratio_vapi,
                "score": r.compute_sentiment_flag_score_vapi(),
            }
            for r in self._dsc_vapi_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "validation_pipeline", "entity": "SentimentFlag", "rows": dsc_vapi_sentim_rows}, indent=2)

@dataclass
class DiscussionsValidationPipelineEndorseBadgeRecord:
    """Business Invariant Validator record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_vapi_stage: str = "ARCHIVED"
    thread_depth_vapi: float = 21.2
    dsc_vapi_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "vapi", "endorse_badge"])
    dsc_vapi_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_vapi(self, weight: float = 1.05) -> float:
        """Evaluate vapi weighted thread_depth score for EndorseBadge."""
        dsc_vapi_endors_raw = (self.thread_depth_vapi * weight) + 3.2
        dsc_vapi_endors_clamped = max(18.0, min(196.0, dsc_vapi_endors_raw))
        return round(dsc_vapi_endors_clamped, 4)

    def validate_endorse_badge_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge validation_pipeline invariants and thread_depth bounds [18.0, 196.0]."""
        dsc_vapi_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_vapi_endors_issues.append("DSC-vapi-04: missing endorse_badge_id")
        if self.thread_depth_vapi < 18.0 or self.thread_depth_vapi > 196.0:
            dsc_vapi_endors_issues.append(f"DSC-vapi-04: thread_depth={self.thread_depth_vapi} outside [18.0, 196.0]")
        if self.discussions_vapi_stage not in DSC_VALIDATION_PIPELINE_STATES:
            dsc_vapi_endors_issues.append(f"DSC-vapi-04: invalid stage {self.discussions_vapi_stage}")
        return len(dsc_vapi_endors_issues) == 0, dsc_vapi_endors_issues


class DiscussionsValidationPipelineEndorseBadgeProcessor:
    """Business Invariant Validator processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 196
    DSC_ENDORSE_BADGE_FACTOR = 1.05

    def __init__(self):
        self._dsc_vapi_endors_registry: Dict[str, DiscussionsValidationPipelineEndorseBadgeRecord] = {}
        self._dsc_vapi_endors_audit: List[str] = []

    def upsert_endorse_badge_vapi(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsValidationPipelineEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in validation_pipeline."""
        dsc_vapi_endors_rec = DiscussionsValidationPipelineEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_vapi_stage=stage,
            thread_depth_vapi=float(value),
        )
        self._dsc_vapi_endors_registry[rec_id] = dsc_vapi_endors_rec
        self._dsc_vapi_endors_audit.append(f"DSC:vapi:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_vapi_endors_rec

    def quantiles_endorse_badge_band(self, dsc_vapi_endors_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EndorseBadge thread_depth."""
        if not dsc_vapi_endors_values:
            return {"entity": "EndorseBadge", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_vapi_endors_sorted = sorted(round(v * self.DSC_ENDORSE_BADGE_FACTOR + 3.2, 4) for v in dsc_vapi_endors_values)
        dsc_vapi_endors_k = len(dsc_vapi_endors_sorted) - 1
        dsc_vapi_endors_p25 = dsc_vapi_endors_sorted[int(0.25 * dsc_vapi_endors_k)]
        dsc_vapi_endors_p50 = dsc_vapi_endors_sorted[int(0.50 * dsc_vapi_endors_k)]
        dsc_vapi_endors_p90 = dsc_vapi_endors_sorted[int(0.90 * dsc_vapi_endors_k)]
        return {
            "entity": "EndorseBadge",
            "metric": "thread_depth",
            "p25": dsc_vapi_endors_p25,
            "p50": dsc_vapi_endors_p50,
            "p90": dsc_vapi_endors_p90,
        }

    def filter_endorse_badge_above_vapi(self, min_thread_depth: float = 28.5) -> List[DiscussionsValidationPipelineEndorseBadgeRecord]:
        """Return EndorseBadge records in validation_pipeline where thread_depth_vapi >= threshold."""
        return [r for r in self._dsc_vapi_endors_registry.values() if r.thread_depth_vapi >= min_thread_depth]

    def export_endorse_badge_snapshot_vapi(self) -> str:
        """Serialize EndorseBadge validation_pipeline registry state as JSON snapshot."""
        dsc_vapi_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_vapi_stage,
                "thread_depth": r.thread_depth_vapi,
                "score": r.compute_endorse_badge_score_vapi(),
            }
            for r in self._dsc_vapi_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "validation_pipeline", "entity": "EndorseBadge", "rows": dsc_vapi_endors_rows}, indent=2)

@dataclass
class DiscussionsValidationPipelineModerationHoldRecord:
    """Business Invariant Validator record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_vapi_stage: str = "POSTED"
    toxicity_score_vapi: float = 4.6
    dsc_vapi_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "vapi", "moderation_hold"])
    dsc_vapi_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_vapi(self, weight: float = 1.22) -> float:
        """Evaluate vapi weighted toxicity_score score for ModerationHold."""
        dsc_vapi_modera_raw = (self.toxicity_score_vapi * weight) + 0.6
        dsc_vapi_modera_clamped = max(4.0, min(75.0, dsc_vapi_modera_raw))
        return round(dsc_vapi_modera_clamped, 4)

    def validate_moderation_hold_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold validation_pipeline invariants and toxicity_score bounds [4.0, 75.0]."""
        dsc_vapi_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_vapi_modera_issues.append("DSC-vapi-05: missing moderation_hold_id")
        if self.toxicity_score_vapi < 4.0 or self.toxicity_score_vapi > 75.0:
            dsc_vapi_modera_issues.append(f"DSC-vapi-05: toxicity_score={self.toxicity_score_vapi} outside [4.0, 75.0]")
        if self.discussions_vapi_stage not in DSC_VALIDATION_PIPELINE_STATES:
            dsc_vapi_modera_issues.append(f"DSC-vapi-05: invalid stage {self.discussions_vapi_stage}")
        return len(dsc_vapi_modera_issues) == 0, dsc_vapi_modera_issues


class DiscussionsValidationPipelineModerationHoldProcessor:
    """Business Invariant Validator processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 75
    DSC_MODERATION_HOLD_FACTOR = 1.22

    def __init__(self):
        self._dsc_vapi_modera_registry: Dict[str, DiscussionsValidationPipelineModerationHoldRecord] = {}
        self._dsc_vapi_modera_audit: List[str] = []

    def upsert_moderation_hold_vapi(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsValidationPipelineModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in validation_pipeline."""
        dsc_vapi_modera_rec = DiscussionsValidationPipelineModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_vapi_stage=stage,
            toxicity_score_vapi=float(value),
        )
        self._dsc_vapi_modera_registry[rec_id] = dsc_vapi_modera_rec
        self._dsc_vapi_modera_audit.append(f"DSC:vapi:ModerationHold:{rec_id}={value:.2f}")
        return dsc_vapi_modera_rec

    def audit_moderation_hold_drift(self, dsc_vapi_modera_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ModerationHold threshold drift and integrity digest."""
        dsc_vapi_modera_breaches = [x for x in dsc_vapi_modera_obs if x < 4.0 or x > 75.0]
        dsc_vapi_modera_digest_src = f"DSC:vapi:ModerationHold:{len(dsc_vapi_modera_obs)}:{len(dsc_vapi_modera_breaches)}"
        dsc_vapi_modera_digest = hashlib.sha256(dsc_vapi_modera_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_vapi_modera_ratio = round(len(dsc_vapi_modera_breaches) / float(len(dsc_vapi_modera_obs)), 4) if dsc_vapi_modera_obs else 0.0
        return {
            "entity": "ModerationHold",
            "total": len(dsc_vapi_modera_obs),
            "breaches": len(dsc_vapi_modera_breaches),
            "breach_ratio": dsc_vapi_modera_ratio,
            "digest": dsc_vapi_modera_digest,
        }

    def filter_moderation_hold_above_vapi(self, min_toxicity_score: float = 18.0) -> List[DiscussionsValidationPipelineModerationHoldRecord]:
        """Return ModerationHold records in validation_pipeline where toxicity_score_vapi >= threshold."""
        return [r for r in self._dsc_vapi_modera_registry.values() if r.toxicity_score_vapi >= min_toxicity_score]

    def export_moderation_hold_snapshot_vapi(self) -> str:
        """Serialize ModerationHold validation_pipeline registry state as JSON snapshot."""
        dsc_vapi_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_vapi_stage,
                "toxicity_score": r.toxicity_score_vapi,
                "score": r.compute_moderation_hold_score_vapi(),
            }
            for r in self._dsc_vapi_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "validation_pipeline", "entity": "ModerationHold", "rows": dsc_vapi_modera_rows}, indent=2)

@dataclass
class DiscussionsValidationPipelineMentionTagRecord:
    """Business Invariant Validator record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_vapi_stage: str = "ENDORSED"
    reply_velocity_vapi: float = 17.7
    dsc_vapi_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "vapi", "mention_tag"])
    dsc_vapi_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_vapi(self, weight: float = 1.39) -> float:
        """Evaluate vapi weighted reply_velocity score for MentionTag."""
        dsc_vapi_mentio_raw = (self.reply_velocity_vapi * weight) + 2.7
        dsc_vapi_mentio_clamped = max(15.0, min(104.0, dsc_vapi_mentio_raw))
        return round(dsc_vapi_mentio_clamped, 4)

    def validate_mention_tag_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag validation_pipeline invariants and reply_velocity bounds [15.0, 104.0]."""
        dsc_vapi_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_vapi_mentio_issues.append("DSC-vapi-06: missing mention_tag_id")
        if self.reply_velocity_vapi < 15.0 or self.reply_velocity_vapi > 104.0:
            dsc_vapi_mentio_issues.append(f"DSC-vapi-06: reply_velocity={self.reply_velocity_vapi} outside [15.0, 104.0]")
        if self.discussions_vapi_stage not in DSC_VALIDATION_PIPELINE_STATES:
            dsc_vapi_mentio_issues.append(f"DSC-vapi-06: invalid stage {self.discussions_vapi_stage}")
        return len(dsc_vapi_mentio_issues) == 0, dsc_vapi_mentio_issues


class DiscussionsValidationPipelineMentionTagProcessor:
    """Business Invariant Validator processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 104
    DSC_MENTION_TAG_FACTOR = 1.39

    def __init__(self):
        self._dsc_vapi_mentio_registry: Dict[str, DiscussionsValidationPipelineMentionTagRecord] = {}
        self._dsc_vapi_mentio_audit: List[str] = []

    def upsert_mention_tag_vapi(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsValidationPipelineMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in validation_pipeline."""
        dsc_vapi_mentio_rec = DiscussionsValidationPipelineMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_vapi_stage=stage,
            reply_velocity_vapi=float(value),
        )
        self._dsc_vapi_mentio_registry[rec_id] = dsc_vapi_mentio_rec
        self._dsc_vapi_mentio_audit.append(f"DSC:vapi:MentionTag:{rec_id}={value:.2f}")
        return dsc_vapi_mentio_rec

    def entropy_mention_tag_buckets(self, dsc_vapi_mentio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MentionTag."""
        if not dsc_vapi_mentio_points:
            return {"entity": "MentionTag", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        dsc_vapi_mentio_lo, dsc_vapi_mentio_hi = min(dsc_vapi_mentio_points), max(dsc_vapi_mentio_points)
        dsc_vapi_mentio_span = (dsc_vapi_mentio_hi - dsc_vapi_mentio_lo) or 1.0
        dsc_vapi_mentio_hist = [0] * bins
        for dsc_vapi_mentio_p in dsc_vapi_mentio_points:
            dsc_vapi_mentio_bi = min(bins - 1, int(((dsc_vapi_mentio_p - dsc_vapi_mentio_lo) / dsc_vapi_mentio_span) * bins))
            dsc_vapi_mentio_hist[dsc_vapi_mentio_bi] += 1
        dsc_vapi_mentio_tot = float(len(dsc_vapi_mentio_points))
        dsc_vapi_mentio_ent = -sum((c / dsc_vapi_mentio_tot) * math.log2(c / dsc_vapi_mentio_tot) for c in dsc_vapi_mentio_hist if c > 0)
        return {
            "entity": "MentionTag",
            "bins": dsc_vapi_mentio_hist,
            "entropy": round(dsc_vapi_mentio_ent, 4),
        }

    def filter_mention_tag_above_vapi(self, min_reply_velocity: float = 32.5) -> List[DiscussionsValidationPipelineMentionTagRecord]:
        """Return MentionTag records in validation_pipeline where reply_velocity_vapi >= threshold."""
        return [r for r in self._dsc_vapi_mentio_registry.values() if r.reply_velocity_vapi >= min_reply_velocity]

    def export_mention_tag_snapshot_vapi(self) -> str:
        """Serialize MentionTag validation_pipeline registry state as JSON snapshot."""
        dsc_vapi_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_vapi_stage,
                "reply_velocity": r.reply_velocity_vapi,
                "score": r.compute_mention_tag_score_vapi(),
            }
            for r in self._dsc_vapi_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "validation_pipeline", "entity": "MentionTag", "rows": dsc_vapi_mentio_rows}, indent=2)
