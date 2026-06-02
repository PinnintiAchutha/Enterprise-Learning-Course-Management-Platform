"""Enterprise LMS Discussions: Full-Text Search Indexer.

Domain Code: DSC | Module: discussions.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_SEARCH_INDEXER_VERSION = "2.6.6"
DSC_SEARCH_INDEXER_SEED = 286
DSC_SEARCH_INDEXER_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_SEARCH_INDEXER_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsSearchIndexerDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.61
    reply_velocity: float = 1.8
    endorse_ratio: float = 26.0
    thread_depth: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_search_indexer_286"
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

class DiscussionsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Discussions (DSC)."""

    def __init__(self):
        self._discussions_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_dsc(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_thread_topic(self, doc_id: str, text: str) -> int:
        """Index ThreadTopic document text into inverted postings."""
        tokens = self._tokenize_dsc(text)
        self._discussions_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_reply_branch(self, query: str, limit: int = 11) -> List[Tuple[str, float]]:
        """Rank matching ReplyBranch documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_dsc(query)
        n_docs = len(self._discussions_docs)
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
class DiscussionsSearchIndexerThreadTopicRecord:
    """Full-Text Search Indexer record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_sein_stage: str = "POSTED"
    toxicity_score_sein: float = 13.2
    dsc_sein_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "thread_topic"])
    dsc_sein_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_sein(self, weight: float = 1.31) -> float:
        """Evaluate sein weighted toxicity_score score for ThreadTopic."""
        dsc_sein_thread_raw = (self.toxicity_score_sein * weight) + 1.2
        dsc_sein_thread_clamped = max(12.0, min(186.0, dsc_sein_thread_raw))
        return round(dsc_sein_thread_clamped, 4)

    def validate_thread_topic_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic search_indexer invariants and toxicity_score bounds [12.0, 186.0]."""
        dsc_sein_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_sein_thread_issues.append("DSC-sein-01: missing thread_topic_id")
        if self.toxicity_score_sein < 12.0 or self.toxicity_score_sein > 186.0:
            dsc_sein_thread_issues.append(f"DSC-sein-01: toxicity_score={self.toxicity_score_sein} outside [12.0, 186.0]")
        if self.discussions_sein_stage not in DSC_SEARCH_INDEXER_STATES:
            dsc_sein_thread_issues.append(f"DSC-sein-01: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_thread_issues) == 0, dsc_sein_thread_issues


class DiscussionsSearchIndexerThreadTopicProcessor:
    """Full-Text Search Indexer processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 186
    DSC_THREAD_TOPIC_FACTOR = 1.31

    def __init__(self):
        self._dsc_sein_thread_registry: Dict[str, DiscussionsSearchIndexerThreadTopicRecord] = {}
        self._dsc_sein_thread_audit: List[str] = []

    def upsert_thread_topic_sein(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsSearchIndexerThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in search_indexer."""
        dsc_sein_thread_rec = DiscussionsSearchIndexerThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_sein_stage=stage,
            toxicity_score_sein=float(value),
        )
        self._dsc_sein_thread_registry[rec_id] = dsc_sein_thread_rec
        self._dsc_sein_thread_audit.append(f"DSC:sein:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_sein_thread_rec

    def evaluate_thread_topic_cohort(self, dsc_sein_thread_samples: List[float]) -> Dict[str, Any]:
        """Compute ThreadTopic cohort dispersion and z-score outlier count."""
        if not dsc_sein_thread_samples:
            return {"entity": "ThreadTopic", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_sein_thread_scaled = [round((v * self.DSC_THREAD_TOPIC_FACTOR) + 1.2, 4) for v in dsc_sein_thread_samples]
        dsc_sein_thread_n = len(dsc_sein_thread_scaled)
        dsc_sein_thread_mean = sum(dsc_sein_thread_scaled) / float(dsc_sein_thread_n)
        dsc_sein_thread_var = sum((x - dsc_sein_thread_mean) ** 2 for x in dsc_sein_thread_scaled) / float(dsc_sein_thread_n)
        dsc_sein_thread_std = math.sqrt(dsc_sein_thread_var) or 1e-6
        dsc_sein_thread_outliers = sum(1 for x in dsc_sein_thread_scaled if abs(x - dsc_sein_thread_mean) > 2.0 * dsc_sein_thread_std)
        return {
            "entity": "ThreadTopic",
            "metric": "toxicity_score",
            "count": dsc_sein_thread_n,
            "mean": round(dsc_sein_thread_mean, 4),
            "std_dev": round(dsc_sein_thread_std, 4),
            "outliers": dsc_sein_thread_outliers,
        }

    def filter_thread_topic_above_sein(self, min_toxicity_score: float = 12.0) -> List[DiscussionsSearchIndexerThreadTopicRecord]:
        """Return ThreadTopic records in search_indexer where toxicity_score_sein >= threshold."""
        return [r for r in self._dsc_sein_thread_registry.values() if r.toxicity_score_sein >= min_toxicity_score]

    def export_thread_topic_snapshot_sein(self) -> str:
        """Serialize ThreadTopic search_indexer registry state as JSON snapshot."""
        dsc_sein_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_sein_stage,
                "toxicity_score": r.toxicity_score_sein,
                "score": r.compute_thread_topic_score_sein(),
            }
            for r in self._dsc_sein_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "search_indexer", "entity": "ThreadTopic", "rows": dsc_sein_thread_rows}, indent=2)

@dataclass
class DiscussionsSearchIndexerReplyBranchRecord:
    """Full-Text Search Indexer record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_sein_stage: str = "ENDORSED"
    reply_velocity_sein: float = 24.6
    dsc_sein_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "reply_branch"])
    dsc_sein_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_sein(self, weight: float = 1.48) -> float:
        """Evaluate sein weighted reply_velocity score for ReplyBranch."""
        dsc_sein_reply__raw = (self.reply_velocity_sein * weight) + 1.6
        dsc_sein_reply__clamped = max(23.0, min(65.0, dsc_sein_reply__raw))
        return round(dsc_sein_reply__clamped, 4)

    def validate_reply_branch_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch search_indexer invariants and reply_velocity bounds [23.0, 65.0]."""
        dsc_sein_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_sein_reply__issues.append("DSC-sein-02: missing reply_branch_id")
        if self.reply_velocity_sein < 23.0 or self.reply_velocity_sein > 65.0:
            dsc_sein_reply__issues.append(f"DSC-sein-02: reply_velocity={self.reply_velocity_sein} outside [23.0, 65.0]")
        if self.discussions_sein_stage not in DSC_SEARCH_INDEXER_STATES:
            dsc_sein_reply__issues.append(f"DSC-sein-02: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_reply__issues) == 0, dsc_sein_reply__issues


class DiscussionsSearchIndexerReplyBranchProcessor:
    """Full-Text Search Indexer processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 65
    DSC_REPLY_BRANCH_FACTOR = 1.48

    def __init__(self):
        self._dsc_sein_reply__registry: Dict[str, DiscussionsSearchIndexerReplyBranchRecord] = {}
        self._dsc_sein_reply__audit: List[str] = []

    def upsert_reply_branch_sein(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsSearchIndexerReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in search_indexer."""
        dsc_sein_reply__rec = DiscussionsSearchIndexerReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_sein_stage=stage,
            reply_velocity_sein=float(value),
        )
        self._dsc_sein_reply__registry[rec_id] = dsc_sein_reply__rec
        self._dsc_sein_reply__audit.append(f"DSC:sein:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_sein_reply__rec

    def smooth_reply_branch_series(self, dsc_sein_reply__series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over ReplyBranch reply_velocity time series."""
        if not dsc_sein_reply__series:
            return {"entity": "ReplyBranch", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        dsc_sein_reply__ema = dsc_sein_reply__series[0] * self.DSC_REPLY_BRANCH_FACTOR
        dsc_sein_reply__prev = dsc_sein_reply__ema
        for dsc_sein_reply__pt in dsc_sein_reply__series[1:]:
            dsc_sein_reply__prev = dsc_sein_reply__ema
            dsc_sein_reply__adj = (dsc_sein_reply__pt * self.DSC_REPLY_BRANCH_FACTOR) + 1.6
            dsc_sein_reply__ema = (alpha * dsc_sein_reply__adj) + ((1.0 - alpha) * dsc_sein_reply__ema)
        return {
            "entity": "ReplyBranch",
            "metric": "reply_velocity",
            "ema": round(dsc_sein_reply__ema, 4),
            "slope": round(dsc_sein_reply__ema - dsc_sein_reply__prev, 4),
        }

    def filter_reply_branch_above_sein(self, min_reply_velocity: float = 26.5) -> List[DiscussionsSearchIndexerReplyBranchRecord]:
        """Return ReplyBranch records in search_indexer where reply_velocity_sein >= threshold."""
        return [r for r in self._dsc_sein_reply__registry.values() if r.reply_velocity_sein >= min_reply_velocity]

    def export_reply_branch_snapshot_sein(self) -> str:
        """Serialize ReplyBranch search_indexer registry state as JSON snapshot."""
        dsc_sein_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_sein_stage,
                "reply_velocity": r.reply_velocity_sein,
                "score": r.compute_reply_branch_score_sein(),
            }
            for r in self._dsc_sein_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "search_indexer", "entity": "ReplyBranch", "rows": dsc_sein_reply__rows}, indent=2)

@dataclass
class DiscussionsSearchIndexerSentimentFlagRecord:
    """Full-Text Search Indexer record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_sein_stage: str = "FLAGGED"
    endorse_ratio_sein: float = 11.0
    dsc_sein_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "sentiment_flag"])
    dsc_sein_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_sein(self, weight: float = 1.65) -> float:
        """Evaluate sein weighted endorse_ratio score for SentimentFlag."""
        dsc_sein_sentim_raw = (self.endorse_ratio_sein * weight) + 2.0
        dsc_sein_sentim_clamped = max(9.0, min(94.0, dsc_sein_sentim_raw))
        return round(dsc_sein_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag search_indexer invariants and endorse_ratio bounds [9.0, 94.0]."""
        dsc_sein_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_sein_sentim_issues.append("DSC-sein-03: missing sentiment_flag_id")
        if self.endorse_ratio_sein < 9.0 or self.endorse_ratio_sein > 94.0:
            dsc_sein_sentim_issues.append(f"DSC-sein-03: endorse_ratio={self.endorse_ratio_sein} outside [9.0, 94.0]")
        if self.discussions_sein_stage not in DSC_SEARCH_INDEXER_STATES:
            dsc_sein_sentim_issues.append(f"DSC-sein-03: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_sentim_issues) == 0, dsc_sein_sentim_issues


class DiscussionsSearchIndexerSentimentFlagProcessor:
    """Full-Text Search Indexer processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 94
    DSC_SENTIMENT_FLAG_FACTOR = 1.65

    def __init__(self):
        self._dsc_sein_sentim_registry: Dict[str, DiscussionsSearchIndexerSentimentFlagRecord] = {}
        self._dsc_sein_sentim_audit: List[str] = []

    def upsert_sentiment_flag_sein(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsSearchIndexerSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in search_indexer."""
        dsc_sein_sentim_rec = DiscussionsSearchIndexerSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_sein_stage=stage,
            endorse_ratio_sein=float(value),
        )
        self._dsc_sein_sentim_registry[rec_id] = dsc_sein_sentim_rec
        self._dsc_sein_sentim_audit.append(f"DSC:sein:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_sein_sentim_rec

    def quantiles_sentiment_flag_band(self, dsc_sein_sentim_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SentimentFlag endorse_ratio."""
        if not dsc_sein_sentim_values:
            return {"entity": "SentimentFlag", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_sein_sentim_sorted = sorted(round(v * self.DSC_SENTIMENT_FLAG_FACTOR + 2.0, 4) for v in dsc_sein_sentim_values)
        dsc_sein_sentim_k = len(dsc_sein_sentim_sorted) - 1
        dsc_sein_sentim_p25 = dsc_sein_sentim_sorted[int(0.25 * dsc_sein_sentim_k)]
        dsc_sein_sentim_p50 = dsc_sein_sentim_sorted[int(0.50 * dsc_sein_sentim_k)]
        dsc_sein_sentim_p90 = dsc_sein_sentim_sorted[int(0.90 * dsc_sein_sentim_k)]
        return {
            "entity": "SentimentFlag",
            "metric": "endorse_ratio",
            "p25": dsc_sein_sentim_p25,
            "p50": dsc_sein_sentim_p50,
            "p90": dsc_sein_sentim_p90,
        }

    def filter_sentiment_flag_above_sein(self, min_endorse_ratio: float = 16.0) -> List[DiscussionsSearchIndexerSentimentFlagRecord]:
        """Return SentimentFlag records in search_indexer where endorse_ratio_sein >= threshold."""
        return [r for r in self._dsc_sein_sentim_registry.values() if r.endorse_ratio_sein >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_sein(self) -> str:
        """Serialize SentimentFlag search_indexer registry state as JSON snapshot."""
        dsc_sein_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_sein_stage,
                "endorse_ratio": r.endorse_ratio_sein,
                "score": r.compute_sentiment_flag_score_sein(),
            }
            for r in self._dsc_sein_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "search_indexer", "entity": "SentimentFlag", "rows": dsc_sein_sentim_rows}, indent=2)

@dataclass
class DiscussionsSearchIndexerEndorseBadgeRecord:
    """Full-Text Search Indexer record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_sein_stage: str = "ARCHIVED"
    thread_depth_sein: float = 22.4
    dsc_sein_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "endorse_badge"])
    dsc_sein_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_sein(self, weight: float = 1.82) -> float:
        """Evaluate sein weighted thread_depth score for EndorseBadge."""
        dsc_sein_endors_raw = (self.thread_depth_sein * weight) + 2.4
        dsc_sein_endors_clamped = max(20.0, min(123.0, dsc_sein_endors_raw))
        return round(dsc_sein_endors_clamped, 4)

    def validate_endorse_badge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge search_indexer invariants and thread_depth bounds [20.0, 123.0]."""
        dsc_sein_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_sein_endors_issues.append("DSC-sein-04: missing endorse_badge_id")
        if self.thread_depth_sein < 20.0 or self.thread_depth_sein > 123.0:
            dsc_sein_endors_issues.append(f"DSC-sein-04: thread_depth={self.thread_depth_sein} outside [20.0, 123.0]")
        if self.discussions_sein_stage not in DSC_SEARCH_INDEXER_STATES:
            dsc_sein_endors_issues.append(f"DSC-sein-04: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_endors_issues) == 0, dsc_sein_endors_issues


class DiscussionsSearchIndexerEndorseBadgeProcessor:
    """Full-Text Search Indexer processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 123
    DSC_ENDORSE_BADGE_FACTOR = 1.82

    def __init__(self):
        self._dsc_sein_endors_registry: Dict[str, DiscussionsSearchIndexerEndorseBadgeRecord] = {}
        self._dsc_sein_endors_audit: List[str] = []

    def upsert_endorse_badge_sein(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsSearchIndexerEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in search_indexer."""
        dsc_sein_endors_rec = DiscussionsSearchIndexerEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_sein_stage=stage,
            thread_depth_sein=float(value),
        )
        self._dsc_sein_endors_registry[rec_id] = dsc_sein_endors_rec
        self._dsc_sein_endors_audit.append(f"DSC:sein:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_sein_endors_rec

    def audit_endorse_badge_drift(self, dsc_sein_endors_obs: List[float]) -> Dict[str, Any]:
        """Evaluate EndorseBadge threshold drift and integrity digest."""
        dsc_sein_endors_breaches = [x for x in dsc_sein_endors_obs if x < 20.0 or x > 123.0]
        dsc_sein_endors_digest_src = f"DSC:sein:EndorseBadge:{len(dsc_sein_endors_obs)}:{len(dsc_sein_endors_breaches)}"
        dsc_sein_endors_digest = hashlib.sha256(dsc_sein_endors_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_sein_endors_ratio = round(len(dsc_sein_endors_breaches) / float(len(dsc_sein_endors_obs)), 4) if dsc_sein_endors_obs else 0.0
        return {
            "entity": "EndorseBadge",
            "total": len(dsc_sein_endors_obs),
            "breaches": len(dsc_sein_endors_breaches),
            "breach_ratio": dsc_sein_endors_ratio,
            "digest": dsc_sein_endors_digest,
        }

    def filter_endorse_badge_above_sein(self, min_thread_depth: float = 30.5) -> List[DiscussionsSearchIndexerEndorseBadgeRecord]:
        """Return EndorseBadge records in search_indexer where thread_depth_sein >= threshold."""
        return [r for r in self._dsc_sein_endors_registry.values() if r.thread_depth_sein >= min_thread_depth]

    def export_endorse_badge_snapshot_sein(self) -> str:
        """Serialize EndorseBadge search_indexer registry state as JSON snapshot."""
        dsc_sein_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_sein_stage,
                "thread_depth": r.thread_depth_sein,
                "score": r.compute_endorse_badge_score_sein(),
            }
            for r in self._dsc_sein_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "search_indexer", "entity": "EndorseBadge", "rows": dsc_sein_endors_rows}, indent=2)

@dataclass
class DiscussionsSearchIndexerModerationHoldRecord:
    """Full-Text Search Indexer record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_sein_stage: str = "POSTED"
    toxicity_score_sein: float = 8.8
    dsc_sein_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "moderation_hold"])
    dsc_sein_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_sein(self, weight: float = 1.14) -> float:
        """Evaluate sein weighted toxicity_score score for ModerationHold."""
        dsc_sein_modera_raw = (self.toxicity_score_sein * weight) + 2.8
        dsc_sein_modera_clamped = max(6.0, min(152.0, dsc_sein_modera_raw))
        return round(dsc_sein_modera_clamped, 4)

    def validate_moderation_hold_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold search_indexer invariants and toxicity_score bounds [6.0, 152.0]."""
        dsc_sein_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_sein_modera_issues.append("DSC-sein-05: missing moderation_hold_id")
        if self.toxicity_score_sein < 6.0 or self.toxicity_score_sein > 152.0:
            dsc_sein_modera_issues.append(f"DSC-sein-05: toxicity_score={self.toxicity_score_sein} outside [6.0, 152.0]")
        if self.discussions_sein_stage not in DSC_SEARCH_INDEXER_STATES:
            dsc_sein_modera_issues.append(f"DSC-sein-05: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_modera_issues) == 0, dsc_sein_modera_issues


class DiscussionsSearchIndexerModerationHoldProcessor:
    """Full-Text Search Indexer processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 152
    DSC_MODERATION_HOLD_FACTOR = 1.14

    def __init__(self):
        self._dsc_sein_modera_registry: Dict[str, DiscussionsSearchIndexerModerationHoldRecord] = {}
        self._dsc_sein_modera_audit: List[str] = []

    def upsert_moderation_hold_sein(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsSearchIndexerModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in search_indexer."""
        dsc_sein_modera_rec = DiscussionsSearchIndexerModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_sein_stage=stage,
            toxicity_score_sein=float(value),
        )
        self._dsc_sein_modera_registry[rec_id] = dsc_sein_modera_rec
        self._dsc_sein_modera_audit.append(f"DSC:sein:ModerationHold:{rec_id}={value:.2f}")
        return dsc_sein_modera_rec

    def entropy_moderation_hold_buckets(self, dsc_sein_modera_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ModerationHold."""
        if not dsc_sein_modera_points:
            return {"entity": "ModerationHold", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        dsc_sein_modera_lo, dsc_sein_modera_hi = min(dsc_sein_modera_points), max(dsc_sein_modera_points)
        dsc_sein_modera_span = (dsc_sein_modera_hi - dsc_sein_modera_lo) or 1.0
        dsc_sein_modera_hist = [0] * bins
        for dsc_sein_modera_p in dsc_sein_modera_points:
            dsc_sein_modera_bi = min(bins - 1, int(((dsc_sein_modera_p - dsc_sein_modera_lo) / dsc_sein_modera_span) * bins))
            dsc_sein_modera_hist[dsc_sein_modera_bi] += 1
        dsc_sein_modera_tot = float(len(dsc_sein_modera_points))
        dsc_sein_modera_ent = -sum((c / dsc_sein_modera_tot) * math.log2(c / dsc_sein_modera_tot) for c in dsc_sein_modera_hist if c > 0)
        return {
            "entity": "ModerationHold",
            "bins": dsc_sein_modera_hist,
            "entropy": round(dsc_sein_modera_ent, 4),
        }

    def filter_moderation_hold_above_sein(self, min_toxicity_score: float = 20.0) -> List[DiscussionsSearchIndexerModerationHoldRecord]:
        """Return ModerationHold records in search_indexer where toxicity_score_sein >= threshold."""
        return [r for r in self._dsc_sein_modera_registry.values() if r.toxicity_score_sein >= min_toxicity_score]

    def export_moderation_hold_snapshot_sein(self) -> str:
        """Serialize ModerationHold search_indexer registry state as JSON snapshot."""
        dsc_sein_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_sein_stage,
                "toxicity_score": r.toxicity_score_sein,
                "score": r.compute_moderation_hold_score_sein(),
            }
            for r in self._dsc_sein_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "search_indexer", "entity": "ModerationHold", "rows": dsc_sein_modera_rows}, indent=2)

@dataclass
class DiscussionsSearchIndexerMentionTagRecord:
    """Full-Text Search Indexer record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_sein_stage: str = "ENDORSED"
    reply_velocity_sein: float = 20.2
    dsc_sein_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "sein", "mention_tag"])
    dsc_sein_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_sein(self, weight: float = 1.31) -> float:
        """Evaluate sein weighted reply_velocity score for MentionTag."""
        dsc_sein_mentio_raw = (self.reply_velocity_sein * weight) + 3.2
        dsc_sein_mentio_clamped = max(17.0, min(181.0, dsc_sein_mentio_raw))
        return round(dsc_sein_mentio_clamped, 4)

    def validate_mention_tag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag search_indexer invariants and reply_velocity bounds [17.0, 181.0]."""
        dsc_sein_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_sein_mentio_issues.append("DSC-sein-06: missing mention_tag_id")
        if self.reply_velocity_sein < 17.0 or self.reply_velocity_sein > 181.0:
            dsc_sein_mentio_issues.append(f"DSC-sein-06: reply_velocity={self.reply_velocity_sein} outside [17.0, 181.0]")
        if self.discussions_sein_stage not in DSC_SEARCH_INDEXER_STATES:
            dsc_sein_mentio_issues.append(f"DSC-sein-06: invalid stage {self.discussions_sein_stage}")
        return len(dsc_sein_mentio_issues) == 0, dsc_sein_mentio_issues


class DiscussionsSearchIndexerMentionTagProcessor:
    """Full-Text Search Indexer processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 181
    DSC_MENTION_TAG_FACTOR = 1.31

    def __init__(self):
        self._dsc_sein_mentio_registry: Dict[str, DiscussionsSearchIndexerMentionTagRecord] = {}
        self._dsc_sein_mentio_audit: List[str] = []

    def upsert_mention_tag_sein(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsSearchIndexerMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in search_indexer."""
        dsc_sein_mentio_rec = DiscussionsSearchIndexerMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_sein_stage=stage,
            reply_velocity_sein=float(value),
        )
        self._dsc_sein_mentio_registry[rec_id] = dsc_sein_mentio_rec
        self._dsc_sein_mentio_audit.append(f"DSC:sein:MentionTag:{rec_id}={value:.2f}")
        return dsc_sein_mentio_rec

    def evaluate_mention_tag_cohort(self, dsc_sein_mentio_samples: List[float]) -> Dict[str, Any]:
        """Compute MentionTag cohort dispersion and z-score outlier count."""
        if not dsc_sein_mentio_samples:
            return {"entity": "MentionTag", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_sein_mentio_scaled = [round((v * self.DSC_MENTION_TAG_FACTOR) + 3.2, 4) for v in dsc_sein_mentio_samples]
        dsc_sein_mentio_n = len(dsc_sein_mentio_scaled)
        dsc_sein_mentio_mean = sum(dsc_sein_mentio_scaled) / float(dsc_sein_mentio_n)
        dsc_sein_mentio_var = sum((x - dsc_sein_mentio_mean) ** 2 for x in dsc_sein_mentio_scaled) / float(dsc_sein_mentio_n)
        dsc_sein_mentio_std = math.sqrt(dsc_sein_mentio_var) or 1e-6
        dsc_sein_mentio_outliers = sum(1 for x in dsc_sein_mentio_scaled if abs(x - dsc_sein_mentio_mean) > 2.0 * dsc_sein_mentio_std)
        return {
            "entity": "MentionTag",
            "metric": "reply_velocity",
            "count": dsc_sein_mentio_n,
            "mean": round(dsc_sein_mentio_mean, 4),
            "std_dev": round(dsc_sein_mentio_std, 4),
            "outliers": dsc_sein_mentio_outliers,
        }

    def filter_mention_tag_above_sein(self, min_reply_velocity: float = 34.5) -> List[DiscussionsSearchIndexerMentionTagRecord]:
        """Return MentionTag records in search_indexer where reply_velocity_sein >= threshold."""
        return [r for r in self._dsc_sein_mentio_registry.values() if r.reply_velocity_sein >= min_reply_velocity]

    def export_mention_tag_snapshot_sein(self) -> str:
        """Serialize MentionTag search_indexer registry state as JSON snapshot."""
        dsc_sein_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_sein_stage,
                "reply_velocity": r.reply_velocity_sein,
                "score": r.compute_mention_tag_score_sein(),
            }
            for r in self._dsc_sein_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "search_indexer", "entity": "MentionTag", "rows": dsc_sein_mentio_rows}, indent=2)
