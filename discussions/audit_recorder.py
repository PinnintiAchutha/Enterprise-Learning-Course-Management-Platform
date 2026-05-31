"""Enterprise LMS Discussions: Cryptographic Audit Recorder.

Domain Code: DSC | Module: discussions.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_AUDIT_RECORDER_VERSION = "2.6.7"
DSC_AUDIT_RECORDER_SEED = 237
DSC_AUDIT_RECORDER_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_AUDIT_RECORDER_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsAuditRecorderDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.62
    reply_velocity: float = 2.35
    endorse_ratio: float = 67.0
    thread_depth: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_audit_recorder_237"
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

class DiscussionsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Discussions (DSC)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"dsc_audit_recorder_237_genesis").hexdigest()
        self._discussions_blocks: List[Dict[str, Any]] = []

    def append_thread_topic_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable ThreadTopic audit block linked to previous SHA-256 digest."""
        prev = self._discussions_blocks[-1]["block_hash"] if self._discussions_blocks else self._genesis
        seq = len(self._discussions_blocks) + 1
        body = {
            "seq": seq,
            "domain": "discussions",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._discussions_blocks.append(body)
        return body

    def verify_reply_branch_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full ReplyBranch ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._discussions_blocks):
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
class DiscussionsAuditRecorderThreadTopicRecord:
    """Cryptographic Audit Recorder record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_aure_stage: str = "POSTED"
    toxicity_score_aure: float = 13.6
    dsc_aure_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "aure", "thread_topic"])
    dsc_aure_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_aure(self, weight: float = 1.67) -> float:
        """Evaluate aure weighted toxicity_score score for ThreadTopic."""
        dsc_aure_thread_raw = (self.toxicity_score_aure * weight) + 0.6
        dsc_aure_thread_clamped = max(13.0, min(137.0, dsc_aure_thread_raw))
        return round(dsc_aure_thread_clamped, 4)

    def validate_thread_topic_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic audit_recorder invariants and toxicity_score bounds [13.0, 137.0]."""
        dsc_aure_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_aure_thread_issues.append("DSC-aure-01: missing thread_topic_id")
        if self.toxicity_score_aure < 13.0 or self.toxicity_score_aure > 137.0:
            dsc_aure_thread_issues.append(f"DSC-aure-01: toxicity_score={self.toxicity_score_aure} outside [13.0, 137.0]")
        if self.discussions_aure_stage not in DSC_AUDIT_RECORDER_STATES:
            dsc_aure_thread_issues.append(f"DSC-aure-01: invalid stage {self.discussions_aure_stage}")
        return len(dsc_aure_thread_issues) == 0, dsc_aure_thread_issues


class DiscussionsAuditRecorderThreadTopicProcessor:
    """Cryptographic Audit Recorder processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 137
    DSC_THREAD_TOPIC_FACTOR = 1.67

    def __init__(self):
        self._dsc_aure_thread_registry: Dict[str, DiscussionsAuditRecorderThreadTopicRecord] = {}
        self._dsc_aure_thread_audit: List[str] = []

    def upsert_thread_topic_aure(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsAuditRecorderThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in audit_recorder."""
        dsc_aure_thread_rec = DiscussionsAuditRecorderThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_aure_stage=stage,
            toxicity_score_aure=float(value),
        )
        self._dsc_aure_thread_registry[rec_id] = dsc_aure_thread_rec
        self._dsc_aure_thread_audit.append(f"DSC:aure:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_aure_thread_rec

    def audit_thread_topic_drift(self, dsc_aure_thread_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ThreadTopic threshold drift and integrity digest."""
        dsc_aure_thread_breaches = [x for x in dsc_aure_thread_obs if x < 13.0 or x > 137.0]
        dsc_aure_thread_digest_src = f"DSC:aure:ThreadTopic:{len(dsc_aure_thread_obs)}:{len(dsc_aure_thread_breaches)}"
        dsc_aure_thread_digest = hashlib.sha256(dsc_aure_thread_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_aure_thread_ratio = round(len(dsc_aure_thread_breaches) / float(len(dsc_aure_thread_obs)), 4) if dsc_aure_thread_obs else 0.0
        return {
            "entity": "ThreadTopic",
            "total": len(dsc_aure_thread_obs),
            "breaches": len(dsc_aure_thread_breaches),
            "breach_ratio": dsc_aure_thread_ratio,
            "digest": dsc_aure_thread_digest,
        }

    def filter_thread_topic_above_aure(self, min_toxicity_score: float = 13.0) -> List[DiscussionsAuditRecorderThreadTopicRecord]:
        """Return ThreadTopic records in audit_recorder where toxicity_score_aure >= threshold."""
        return [r for r in self._dsc_aure_thread_registry.values() if r.toxicity_score_aure >= min_toxicity_score]

    def export_thread_topic_snapshot_aure(self) -> str:
        """Serialize ThreadTopic audit_recorder registry state as JSON snapshot."""
        dsc_aure_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_aure_stage,
                "toxicity_score": r.toxicity_score_aure,
                "score": r.compute_thread_topic_score_aure(),
            }
            for r in self._dsc_aure_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "audit_recorder", "entity": "ThreadTopic", "rows": dsc_aure_thread_rows}, indent=2)

@dataclass
class DiscussionsAuditRecorderReplyBranchRecord:
    """Cryptographic Audit Recorder record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_aure_stage: str = "ENDORSED"
    reply_velocity_aure: float = 24.8
    dsc_aure_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "aure", "reply_branch"])
    dsc_aure_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_aure(self, weight: float = 1.84) -> float:
        """Evaluate aure weighted reply_velocity score for ReplyBranch."""
        dsc_aure_reply__raw = (self.reply_velocity_aure * weight) + 0.8
        dsc_aure_reply__clamped = max(24.0, min(166.0, dsc_aure_reply__raw))
        return round(dsc_aure_reply__clamped, 4)

    def validate_reply_branch_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch audit_recorder invariants and reply_velocity bounds [24.0, 166.0]."""
        dsc_aure_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_aure_reply__issues.append("DSC-aure-02: missing reply_branch_id")
        if self.reply_velocity_aure < 24.0 or self.reply_velocity_aure > 166.0:
            dsc_aure_reply__issues.append(f"DSC-aure-02: reply_velocity={self.reply_velocity_aure} outside [24.0, 166.0]")
        if self.discussions_aure_stage not in DSC_AUDIT_RECORDER_STATES:
            dsc_aure_reply__issues.append(f"DSC-aure-02: invalid stage {self.discussions_aure_stage}")
        return len(dsc_aure_reply__issues) == 0, dsc_aure_reply__issues


class DiscussionsAuditRecorderReplyBranchProcessor:
    """Cryptographic Audit Recorder processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 166
    DSC_REPLY_BRANCH_FACTOR = 1.84

    def __init__(self):
        self._dsc_aure_reply__registry: Dict[str, DiscussionsAuditRecorderReplyBranchRecord] = {}
        self._dsc_aure_reply__audit: List[str] = []

    def upsert_reply_branch_aure(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsAuditRecorderReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in audit_recorder."""
        dsc_aure_reply__rec = DiscussionsAuditRecorderReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_aure_stage=stage,
            reply_velocity_aure=float(value),
        )
        self._dsc_aure_reply__registry[rec_id] = dsc_aure_reply__rec
        self._dsc_aure_reply__audit.append(f"DSC:aure:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_aure_reply__rec

    def entropy_reply_branch_buckets(self, dsc_aure_reply__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ReplyBranch."""
        if not dsc_aure_reply__points:
            return {"entity": "ReplyBranch", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        dsc_aure_reply__lo, dsc_aure_reply__hi = min(dsc_aure_reply__points), max(dsc_aure_reply__points)
        dsc_aure_reply__span = (dsc_aure_reply__hi - dsc_aure_reply__lo) or 1.0
        dsc_aure_reply__hist = [0] * bins
        for dsc_aure_reply__p in dsc_aure_reply__points:
            dsc_aure_reply__bi = min(bins - 1, int(((dsc_aure_reply__p - dsc_aure_reply__lo) / dsc_aure_reply__span) * bins))
            dsc_aure_reply__hist[dsc_aure_reply__bi] += 1
        dsc_aure_reply__tot = float(len(dsc_aure_reply__points))
        dsc_aure_reply__ent = -sum((c / dsc_aure_reply__tot) * math.log2(c / dsc_aure_reply__tot) for c in dsc_aure_reply__hist if c > 0)
        return {
            "entity": "ReplyBranch",
            "bins": dsc_aure_reply__hist,
            "entropy": round(dsc_aure_reply__ent, 4),
        }

    def filter_reply_branch_above_aure(self, min_reply_velocity: float = 27.5) -> List[DiscussionsAuditRecorderReplyBranchRecord]:
        """Return ReplyBranch records in audit_recorder where reply_velocity_aure >= threshold."""
        return [r for r in self._dsc_aure_reply__registry.values() if r.reply_velocity_aure >= min_reply_velocity]

    def export_reply_branch_snapshot_aure(self) -> str:
        """Serialize ReplyBranch audit_recorder registry state as JSON snapshot."""
        dsc_aure_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_aure_stage,
                "reply_velocity": r.reply_velocity_aure,
                "score": r.compute_reply_branch_score_aure(),
            }
            for r in self._dsc_aure_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "audit_recorder", "entity": "ReplyBranch", "rows": dsc_aure_reply__rows}, indent=2)

@dataclass
class DiscussionsAuditRecorderSentimentFlagRecord:
    """Cryptographic Audit Recorder record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_aure_stage: str = "FLAGGED"
    endorse_ratio_aure: float = 11.0
    dsc_aure_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "aure", "sentiment_flag"])
    dsc_aure_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_aure(self, weight: float = 1.16) -> float:
        """Evaluate aure weighted endorse_ratio score for SentimentFlag."""
        dsc_aure_sentim_raw = (self.endorse_ratio_aure * weight) + 1.0
        dsc_aure_sentim_clamped = max(10.0, min(195.0, dsc_aure_sentim_raw))
        return round(dsc_aure_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag audit_recorder invariants and endorse_ratio bounds [10.0, 195.0]."""
        dsc_aure_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_aure_sentim_issues.append("DSC-aure-03: missing sentiment_flag_id")
        if self.endorse_ratio_aure < 10.0 or self.endorse_ratio_aure > 195.0:
            dsc_aure_sentim_issues.append(f"DSC-aure-03: endorse_ratio={self.endorse_ratio_aure} outside [10.0, 195.0]")
        if self.discussions_aure_stage not in DSC_AUDIT_RECORDER_STATES:
            dsc_aure_sentim_issues.append(f"DSC-aure-03: invalid stage {self.discussions_aure_stage}")
        return len(dsc_aure_sentim_issues) == 0, dsc_aure_sentim_issues


class DiscussionsAuditRecorderSentimentFlagProcessor:
    """Cryptographic Audit Recorder processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 195
    DSC_SENTIMENT_FLAG_FACTOR = 1.16

    def __init__(self):
        self._dsc_aure_sentim_registry: Dict[str, DiscussionsAuditRecorderSentimentFlagRecord] = {}
        self._dsc_aure_sentim_audit: List[str] = []

    def upsert_sentiment_flag_aure(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsAuditRecorderSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in audit_recorder."""
        dsc_aure_sentim_rec = DiscussionsAuditRecorderSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_aure_stage=stage,
            endorse_ratio_aure=float(value),
        )
        self._dsc_aure_sentim_registry[rec_id] = dsc_aure_sentim_rec
        self._dsc_aure_sentim_audit.append(f"DSC:aure:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_aure_sentim_rec

    def evaluate_sentiment_flag_cohort(self, dsc_aure_sentim_samples: List[float]) -> Dict[str, Any]:
        """Compute SentimentFlag cohort dispersion and z-score outlier count."""
        if not dsc_aure_sentim_samples:
            return {"entity": "SentimentFlag", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_aure_sentim_scaled = [round((v * self.DSC_SENTIMENT_FLAG_FACTOR) + 1.0, 4) for v in dsc_aure_sentim_samples]
        dsc_aure_sentim_n = len(dsc_aure_sentim_scaled)
        dsc_aure_sentim_mean = sum(dsc_aure_sentim_scaled) / float(dsc_aure_sentim_n)
        dsc_aure_sentim_var = sum((x - dsc_aure_sentim_mean) ** 2 for x in dsc_aure_sentim_scaled) / float(dsc_aure_sentim_n)
        dsc_aure_sentim_std = math.sqrt(dsc_aure_sentim_var) or 1e-6
        dsc_aure_sentim_outliers = sum(1 for x in dsc_aure_sentim_scaled if abs(x - dsc_aure_sentim_mean) > 2.0 * dsc_aure_sentim_std)
        return {
            "entity": "SentimentFlag",
            "metric": "endorse_ratio",
            "count": dsc_aure_sentim_n,
            "mean": round(dsc_aure_sentim_mean, 4),
            "std_dev": round(dsc_aure_sentim_std, 4),
            "outliers": dsc_aure_sentim_outliers,
        }

    def filter_sentiment_flag_above_aure(self, min_endorse_ratio: float = 17.0) -> List[DiscussionsAuditRecorderSentimentFlagRecord]:
        """Return SentimentFlag records in audit_recorder where endorse_ratio_aure >= threshold."""
        return [r for r in self._dsc_aure_sentim_registry.values() if r.endorse_ratio_aure >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_aure(self) -> str:
        """Serialize SentimentFlag audit_recorder registry state as JSON snapshot."""
        dsc_aure_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_aure_stage,
                "endorse_ratio": r.endorse_ratio_aure,
                "score": r.compute_sentiment_flag_score_aure(),
            }
            for r in self._dsc_aure_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "audit_recorder", "entity": "SentimentFlag", "rows": dsc_aure_sentim_rows}, indent=2)

@dataclass
class DiscussionsAuditRecorderEndorseBadgeRecord:
    """Cryptographic Audit Recorder record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_aure_stage: str = "ARCHIVED"
    thread_depth_aure: float = 22.2
    dsc_aure_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "aure", "endorse_badge"])
    dsc_aure_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_aure(self, weight: float = 1.33) -> float:
        """Evaluate aure weighted thread_depth score for EndorseBadge."""
        dsc_aure_endors_raw = (self.thread_depth_aure * weight) + 1.2
        dsc_aure_endors_clamped = max(21.0, min(74.0, dsc_aure_endors_raw))
        return round(dsc_aure_endors_clamped, 4)

    def validate_endorse_badge_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge audit_recorder invariants and thread_depth bounds [21.0, 74.0]."""
        dsc_aure_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_aure_endors_issues.append("DSC-aure-04: missing endorse_badge_id")
        if self.thread_depth_aure < 21.0 or self.thread_depth_aure > 74.0:
            dsc_aure_endors_issues.append(f"DSC-aure-04: thread_depth={self.thread_depth_aure} outside [21.0, 74.0]")
        if self.discussions_aure_stage not in DSC_AUDIT_RECORDER_STATES:
            dsc_aure_endors_issues.append(f"DSC-aure-04: invalid stage {self.discussions_aure_stage}")
        return len(dsc_aure_endors_issues) == 0, dsc_aure_endors_issues


class DiscussionsAuditRecorderEndorseBadgeProcessor:
    """Cryptographic Audit Recorder processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 74
    DSC_ENDORSE_BADGE_FACTOR = 1.33

    def __init__(self):
        self._dsc_aure_endors_registry: Dict[str, DiscussionsAuditRecorderEndorseBadgeRecord] = {}
        self._dsc_aure_endors_audit: List[str] = []

    def upsert_endorse_badge_aure(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsAuditRecorderEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in audit_recorder."""
        dsc_aure_endors_rec = DiscussionsAuditRecorderEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_aure_stage=stage,
            thread_depth_aure=float(value),
        )
        self._dsc_aure_endors_registry[rec_id] = dsc_aure_endors_rec
        self._dsc_aure_endors_audit.append(f"DSC:aure:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_aure_endors_rec

    def smooth_endorse_badge_series(self, dsc_aure_endors_series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over EndorseBadge thread_depth time series."""
        if not dsc_aure_endors_series:
            return {"entity": "EndorseBadge", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        dsc_aure_endors_ema = dsc_aure_endors_series[0] * self.DSC_ENDORSE_BADGE_FACTOR
        dsc_aure_endors_prev = dsc_aure_endors_ema
        for dsc_aure_endors_pt in dsc_aure_endors_series[1:]:
            dsc_aure_endors_prev = dsc_aure_endors_ema
            dsc_aure_endors_adj = (dsc_aure_endors_pt * self.DSC_ENDORSE_BADGE_FACTOR) + 1.2
            dsc_aure_endors_ema = (alpha * dsc_aure_endors_adj) + ((1.0 - alpha) * dsc_aure_endors_ema)
        return {
            "entity": "EndorseBadge",
            "metric": "thread_depth",
            "ema": round(dsc_aure_endors_ema, 4),
            "slope": round(dsc_aure_endors_ema - dsc_aure_endors_prev, 4),
        }

    def filter_endorse_badge_above_aure(self, min_thread_depth: float = 31.5) -> List[DiscussionsAuditRecorderEndorseBadgeRecord]:
        """Return EndorseBadge records in audit_recorder where thread_depth_aure >= threshold."""
        return [r for r in self._dsc_aure_endors_registry.values() if r.thread_depth_aure >= min_thread_depth]

    def export_endorse_badge_snapshot_aure(self) -> str:
        """Serialize EndorseBadge audit_recorder registry state as JSON snapshot."""
        dsc_aure_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_aure_stage,
                "thread_depth": r.thread_depth_aure,
                "score": r.compute_endorse_badge_score_aure(),
            }
            for r in self._dsc_aure_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "audit_recorder", "entity": "EndorseBadge", "rows": dsc_aure_endors_rows}, indent=2)

@dataclass
class DiscussionsAuditRecorderModerationHoldRecord:
    """Cryptographic Audit Recorder record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_aure_stage: str = "POSTED"
    toxicity_score_aure: float = 8.4
    dsc_aure_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "aure", "moderation_hold"])
    dsc_aure_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_aure(self, weight: float = 1.5) -> float:
        """Evaluate aure weighted toxicity_score score for ModerationHold."""
        dsc_aure_modera_raw = (self.toxicity_score_aure * weight) + 1.4
        dsc_aure_modera_clamped = max(7.0, min(103.0, dsc_aure_modera_raw))
        return round(dsc_aure_modera_clamped, 4)

    def validate_moderation_hold_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold audit_recorder invariants and toxicity_score bounds [7.0, 103.0]."""
        dsc_aure_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_aure_modera_issues.append("DSC-aure-05: missing moderation_hold_id")
        if self.toxicity_score_aure < 7.0 or self.toxicity_score_aure > 103.0:
            dsc_aure_modera_issues.append(f"DSC-aure-05: toxicity_score={self.toxicity_score_aure} outside [7.0, 103.0]")
        if self.discussions_aure_stage not in DSC_AUDIT_RECORDER_STATES:
            dsc_aure_modera_issues.append(f"DSC-aure-05: invalid stage {self.discussions_aure_stage}")
        return len(dsc_aure_modera_issues) == 0, dsc_aure_modera_issues


class DiscussionsAuditRecorderModerationHoldProcessor:
    """Cryptographic Audit Recorder processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 103
    DSC_MODERATION_HOLD_FACTOR = 1.5

    def __init__(self):
        self._dsc_aure_modera_registry: Dict[str, DiscussionsAuditRecorderModerationHoldRecord] = {}
        self._dsc_aure_modera_audit: List[str] = []

    def upsert_moderation_hold_aure(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsAuditRecorderModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in audit_recorder."""
        dsc_aure_modera_rec = DiscussionsAuditRecorderModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_aure_stage=stage,
            toxicity_score_aure=float(value),
        )
        self._dsc_aure_modera_registry[rec_id] = dsc_aure_modera_rec
        self._dsc_aure_modera_audit.append(f"DSC:aure:ModerationHold:{rec_id}={value:.2f}")
        return dsc_aure_modera_rec

    def quantiles_moderation_hold_band(self, dsc_aure_modera_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ModerationHold toxicity_score."""
        if not dsc_aure_modera_values:
            return {"entity": "ModerationHold", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_aure_modera_sorted = sorted(round(v * self.DSC_MODERATION_HOLD_FACTOR + 1.4, 4) for v in dsc_aure_modera_values)
        dsc_aure_modera_k = len(dsc_aure_modera_sorted) - 1
        dsc_aure_modera_p25 = dsc_aure_modera_sorted[int(0.25 * dsc_aure_modera_k)]
        dsc_aure_modera_p50 = dsc_aure_modera_sorted[int(0.50 * dsc_aure_modera_k)]
        dsc_aure_modera_p90 = dsc_aure_modera_sorted[int(0.90 * dsc_aure_modera_k)]
        return {
            "entity": "ModerationHold",
            "metric": "toxicity_score",
            "p25": dsc_aure_modera_p25,
            "p50": dsc_aure_modera_p50,
            "p90": dsc_aure_modera_p90,
        }

    def filter_moderation_hold_above_aure(self, min_toxicity_score: float = 21.0) -> List[DiscussionsAuditRecorderModerationHoldRecord]:
        """Return ModerationHold records in audit_recorder where toxicity_score_aure >= threshold."""
        return [r for r in self._dsc_aure_modera_registry.values() if r.toxicity_score_aure >= min_toxicity_score]

    def export_moderation_hold_snapshot_aure(self) -> str:
        """Serialize ModerationHold audit_recorder registry state as JSON snapshot."""
        dsc_aure_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_aure_stage,
                "toxicity_score": r.toxicity_score_aure,
                "score": r.compute_moderation_hold_score_aure(),
            }
            for r in self._dsc_aure_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "audit_recorder", "entity": "ModerationHold", "rows": dsc_aure_modera_rows}, indent=2)

@dataclass
class DiscussionsAuditRecorderMentionTagRecord:
    """Cryptographic Audit Recorder record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_aure_stage: str = "ENDORSED"
    reply_velocity_aure: float = 19.6
    dsc_aure_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "aure", "mention_tag"])
    dsc_aure_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_aure(self, weight: float = 1.67) -> float:
        """Evaluate aure weighted reply_velocity score for MentionTag."""
        dsc_aure_mentio_raw = (self.reply_velocity_aure * weight) + 1.6
        dsc_aure_mentio_clamped = max(18.0, min(132.0, dsc_aure_mentio_raw))
        return round(dsc_aure_mentio_clamped, 4)

    def validate_mention_tag_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag audit_recorder invariants and reply_velocity bounds [18.0, 132.0]."""
        dsc_aure_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_aure_mentio_issues.append("DSC-aure-06: missing mention_tag_id")
        if self.reply_velocity_aure < 18.0 or self.reply_velocity_aure > 132.0:
            dsc_aure_mentio_issues.append(f"DSC-aure-06: reply_velocity={self.reply_velocity_aure} outside [18.0, 132.0]")
        if self.discussions_aure_stage not in DSC_AUDIT_RECORDER_STATES:
            dsc_aure_mentio_issues.append(f"DSC-aure-06: invalid stage {self.discussions_aure_stage}")
        return len(dsc_aure_mentio_issues) == 0, dsc_aure_mentio_issues


class DiscussionsAuditRecorderMentionTagProcessor:
    """Cryptographic Audit Recorder processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 132
    DSC_MENTION_TAG_FACTOR = 1.67

    def __init__(self):
        self._dsc_aure_mentio_registry: Dict[str, DiscussionsAuditRecorderMentionTagRecord] = {}
        self._dsc_aure_mentio_audit: List[str] = []

    def upsert_mention_tag_aure(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsAuditRecorderMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in audit_recorder."""
        dsc_aure_mentio_rec = DiscussionsAuditRecorderMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_aure_stage=stage,
            reply_velocity_aure=float(value),
        )
        self._dsc_aure_mentio_registry[rec_id] = dsc_aure_mentio_rec
        self._dsc_aure_mentio_audit.append(f"DSC:aure:MentionTag:{rec_id}={value:.2f}")
        return dsc_aure_mentio_rec

    def audit_mention_tag_drift(self, dsc_aure_mentio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MentionTag threshold drift and integrity digest."""
        dsc_aure_mentio_breaches = [x for x in dsc_aure_mentio_obs if x < 18.0 or x > 132.0]
        dsc_aure_mentio_digest_src = f"DSC:aure:MentionTag:{len(dsc_aure_mentio_obs)}:{len(dsc_aure_mentio_breaches)}"
        dsc_aure_mentio_digest = hashlib.sha256(dsc_aure_mentio_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_aure_mentio_ratio = round(len(dsc_aure_mentio_breaches) / float(len(dsc_aure_mentio_obs)), 4) if dsc_aure_mentio_obs else 0.0
        return {
            "entity": "MentionTag",
            "total": len(dsc_aure_mentio_obs),
            "breaches": len(dsc_aure_mentio_breaches),
            "breach_ratio": dsc_aure_mentio_ratio,
            "digest": dsc_aure_mentio_digest,
        }

    def filter_mention_tag_above_aure(self, min_reply_velocity: float = 35.5) -> List[DiscussionsAuditRecorderMentionTagRecord]:
        """Return MentionTag records in audit_recorder where reply_velocity_aure >= threshold."""
        return [r for r in self._dsc_aure_mentio_registry.values() if r.reply_velocity_aure >= min_reply_velocity]

    def export_mention_tag_snapshot_aure(self) -> str:
        """Serialize MentionTag audit_recorder registry state as JSON snapshot."""
        dsc_aure_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_aure_stage,
                "reply_velocity": r.reply_velocity_aure,
                "score": r.compute_mention_tag_score_aure(),
            }
            for r in self._dsc_aure_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "audit_recorder", "entity": "MentionTag", "rows": dsc_aure_mentio_rows}, indent=2)
