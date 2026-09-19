"""Enterprise LMS Discussions: Finite State Machine Engine.

Domain Code: DSC | Module: discussions.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ThreadTopic, ReplyBranch, and SentimentFlag.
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

DSC_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
DSC_WORKFLOW_STATE_MACHINE_SEED = 293
DSC_WORKFLOW_STATE_MACHINE_STATES = ('POSTED', 'ENDORSED', 'FLAGGED', 'ARCHIVED')
DSC_WORKFLOW_STATE_MACHINE_METRICS = ('toxicity_score', 'reply_velocity', 'endorse_ratio', 'thread_depth')


@dataclass
class DiscussionsWorkflowStateMachineDescriptor:
    """Typed descriptor for Discussions ThreadTopic (DSC)."""
    discussions_uid: str = field(default_factory=lambda: f"DSC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ThreadTopic"
    lifecycle_state: str = "POSTED"
    toxicity_score: float = 0.68
    reply_velocity: float = 2.15
    endorse_ratio: float = 33.0
    thread_depth: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["discussions", "dsc", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsc(self) -> str:
        """Generate deterministic SHA-256 signature for ThreadTopic."""
        raw_str = f"{self.discussions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.toxicity_score:.4f}|dsc_workflow_state_machine_293"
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

class DiscussionsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Discussions (DSC)."""

    TRANSITIONS_DSC: Dict[str, Set[str]] = {
        "POSTED": {"ENDORSED", "ARCHIVED"},
        "ENDORSED": {"FLAGGED", "ARCHIVED"},
        "FLAGGED": {"ARCHIVED", "ENDORSED"},
        "ARCHIVED": set(),
    }

    def __init__(self):
        self._discussions_states: Dict[str, str] = {}
        self._discussions_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_thread_topic_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_reply_branch(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for ReplyBranch to target_state."""
        current = self._discussions_states.get(entity_id, "POSTED")
        allowed = self.TRANSITIONS_DSC.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed discussions transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked discussions transition {current} -> {target_state}"
        self._discussions_states[entity_id] = target_state
        self._discussions_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class DiscussionsWorkflowStateMachineThreadTopicRecord:
    """Finite State Machine Engine record for ThreadTopic in Discussions (DSC)."""
    thread_topic_id: str
    discussions_wostma_stage: str = "POSTED"
    toxicity_score_wostma: float = 22.3
    dsc_wostma_thread_tags: List[str] = field(default_factory=lambda: ["DSC", "wostma", "thread_topic"])
    dsc_wostma_thread_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_thread_topic_score_wostma(self, weight: float = 1.38) -> float:
        """Evaluate wostma weighted toxicity_score score for ThreadTopic."""
        dsc_wostma_thread_raw = (self.toxicity_score_wostma * weight) + 3.3
        dsc_wostma_thread_clamped = max(19.0, min(193.0, dsc_wostma_thread_raw))
        return round(dsc_wostma_thread_clamped, 4)

    def validate_thread_topic_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ThreadTopic workflow_state_machine invariants and toxicity_score bounds [19.0, 193.0]."""
        dsc_wostma_thread_issues: List[str] = []
        if not self.thread_topic_id:
            dsc_wostma_thread_issues.append("DSC-wostma-01: missing thread_topic_id")
        if self.toxicity_score_wostma < 19.0 or self.toxicity_score_wostma > 193.0:
            dsc_wostma_thread_issues.append(f"DSC-wostma-01: toxicity_score={self.toxicity_score_wostma} outside [19.0, 193.0]")
        if self.discussions_wostma_stage not in DSC_WORKFLOW_STATE_MACHINE_STATES:
            dsc_wostma_thread_issues.append(f"DSC-wostma-01: invalid stage {self.discussions_wostma_stage}")
        return len(dsc_wostma_thread_issues) == 0, dsc_wostma_thread_issues


class DiscussionsWorkflowStateMachineThreadTopicProcessor:
    """Finite State Machine Engine processor for ThreadTopic within Discussions (DSC)."""

    DSC_THREAD_TOPIC_LIMIT = 193
    DSC_THREAD_TOPIC_FACTOR = 1.38

    def __init__(self):
        self._dsc_wostma_thread_registry: Dict[str, DiscussionsWorkflowStateMachineThreadTopicRecord] = {}
        self._dsc_wostma_thread_audit: List[str] = []

    def upsert_thread_topic_wostma(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsWorkflowStateMachineThreadTopicRecord:
        """Create or update ThreadTopic record with toxicity_score in workflow_state_machine."""
        dsc_wostma_thread_rec = DiscussionsWorkflowStateMachineThreadTopicRecord(
            thread_topic_id=rec_id,
            discussions_wostma_stage=stage,
            toxicity_score_wostma=float(value),
        )
        self._dsc_wostma_thread_registry[rec_id] = dsc_wostma_thread_rec
        self._dsc_wostma_thread_audit.append(f"DSC:wostma:ThreadTopic:{rec_id}={value:.2f}")
        return dsc_wostma_thread_rec

    def smooth_thread_topic_series(self, dsc_wostma_thread_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over ThreadTopic toxicity_score time series."""
        if not dsc_wostma_thread_series:
            return {"entity": "ThreadTopic", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        dsc_wostma_thread_ema = dsc_wostma_thread_series[0] * self.DSC_THREAD_TOPIC_FACTOR
        dsc_wostma_thread_prev = dsc_wostma_thread_ema
        for dsc_wostma_thread_pt in dsc_wostma_thread_series[1:]:
            dsc_wostma_thread_prev = dsc_wostma_thread_ema
            dsc_wostma_thread_adj = (dsc_wostma_thread_pt * self.DSC_THREAD_TOPIC_FACTOR) + 3.3
            dsc_wostma_thread_ema = (alpha * dsc_wostma_thread_adj) + ((1.0 - alpha) * dsc_wostma_thread_ema)
        return {
            "entity": "ThreadTopic",
            "metric": "toxicity_score",
            "ema": round(dsc_wostma_thread_ema, 4),
            "slope": round(dsc_wostma_thread_ema - dsc_wostma_thread_prev, 4),
        }

    def filter_thread_topic_above_wostma(self, min_toxicity_score: float = 19.0) -> List[DiscussionsWorkflowStateMachineThreadTopicRecord]:
        """Return ThreadTopic records in workflow_state_machine where toxicity_score_wostma >= threshold."""
        return [r for r in self._dsc_wostma_thread_registry.values() if r.toxicity_score_wostma >= min_toxicity_score]

    def export_thread_topic_snapshot_wostma(self) -> str:
        """Serialize ThreadTopic workflow_state_machine registry state as JSON snapshot."""
        dsc_wostma_thread_rows = [
            {
                "id": r.thread_topic_id,
                "stage": r.discussions_wostma_stage,
                "toxicity_score": r.toxicity_score_wostma,
                "score": r.compute_thread_topic_score_wostma(),
            }
            for r in self._dsc_wostma_thread_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "workflow_state_machine", "entity": "ThreadTopic", "rows": dsc_wostma_thread_rows}, indent=2)

@dataclass
class DiscussionsWorkflowStateMachineReplyBranchRecord:
    """Finite State Machine Engine record for ReplyBranch in Discussions (DSC)."""
    reply_branch_id: str
    discussions_wostma_stage: str = "ENDORSED"
    reply_velocity_wostma: float = 9.4
    dsc_wostma_reply__tags: List[str] = field(default_factory=lambda: ["DSC", "wostma", "reply_branch"])
    dsc_wostma_reply__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_reply_branch_score_wostma(self, weight: float = 1.55) -> float:
        """Evaluate wostma weighted reply_velocity score for ReplyBranch."""
        dsc_wostma_reply__raw = (self.reply_velocity_wostma * weight) + 4.4
        dsc_wostma_reply__clamped = max(5.0, min(72.0, dsc_wostma_reply__raw))
        return round(dsc_wostma_reply__clamped, 4)

    def validate_reply_branch_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ReplyBranch workflow_state_machine invariants and reply_velocity bounds [5.0, 72.0]."""
        dsc_wostma_reply__issues: List[str] = []
        if not self.reply_branch_id:
            dsc_wostma_reply__issues.append("DSC-wostma-02: missing reply_branch_id")
        if self.reply_velocity_wostma < 5.0 or self.reply_velocity_wostma > 72.0:
            dsc_wostma_reply__issues.append(f"DSC-wostma-02: reply_velocity={self.reply_velocity_wostma} outside [5.0, 72.0]")
        if self.discussions_wostma_stage not in DSC_WORKFLOW_STATE_MACHINE_STATES:
            dsc_wostma_reply__issues.append(f"DSC-wostma-02: invalid stage {self.discussions_wostma_stage}")
        return len(dsc_wostma_reply__issues) == 0, dsc_wostma_reply__issues


class DiscussionsWorkflowStateMachineReplyBranchProcessor:
    """Finite State Machine Engine processor for ReplyBranch within Discussions (DSC)."""

    DSC_REPLY_BRANCH_LIMIT = 72
    DSC_REPLY_BRANCH_FACTOR = 1.55

    def __init__(self):
        self._dsc_wostma_reply__registry: Dict[str, DiscussionsWorkflowStateMachineReplyBranchRecord] = {}
        self._dsc_wostma_reply__audit: List[str] = []

    def upsert_reply_branch_wostma(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsWorkflowStateMachineReplyBranchRecord:
        """Create or update ReplyBranch record with reply_velocity in workflow_state_machine."""
        dsc_wostma_reply__rec = DiscussionsWorkflowStateMachineReplyBranchRecord(
            reply_branch_id=rec_id,
            discussions_wostma_stage=stage,
            reply_velocity_wostma=float(value),
        )
        self._dsc_wostma_reply__registry[rec_id] = dsc_wostma_reply__rec
        self._dsc_wostma_reply__audit.append(f"DSC:wostma:ReplyBranch:{rec_id}={value:.2f}")
        return dsc_wostma_reply__rec

    def quantiles_reply_branch_band(self, dsc_wostma_reply__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ReplyBranch reply_velocity."""
        if not dsc_wostma_reply__values:
            return {"entity": "ReplyBranch", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsc_wostma_reply__sorted = sorted(round(v * self.DSC_REPLY_BRANCH_FACTOR + 4.4, 4) for v in dsc_wostma_reply__values)
        dsc_wostma_reply__k = len(dsc_wostma_reply__sorted) - 1
        dsc_wostma_reply__p25 = dsc_wostma_reply__sorted[int(0.25 * dsc_wostma_reply__k)]
        dsc_wostma_reply__p50 = dsc_wostma_reply__sorted[int(0.50 * dsc_wostma_reply__k)]
        dsc_wostma_reply__p90 = dsc_wostma_reply__sorted[int(0.90 * dsc_wostma_reply__k)]
        return {
            "entity": "ReplyBranch",
            "metric": "reply_velocity",
            "p25": dsc_wostma_reply__p25,
            "p50": dsc_wostma_reply__p50,
            "p90": dsc_wostma_reply__p90,
        }

    def filter_reply_branch_above_wostma(self, min_reply_velocity: float = 8.5) -> List[DiscussionsWorkflowStateMachineReplyBranchRecord]:
        """Return ReplyBranch records in workflow_state_machine where reply_velocity_wostma >= threshold."""
        return [r for r in self._dsc_wostma_reply__registry.values() if r.reply_velocity_wostma >= min_reply_velocity]

    def export_reply_branch_snapshot_wostma(self) -> str:
        """Serialize ReplyBranch workflow_state_machine registry state as JSON snapshot."""
        dsc_wostma_reply__rows = [
            {
                "id": r.reply_branch_id,
                "stage": r.discussions_wostma_stage,
                "reply_velocity": r.reply_velocity_wostma,
                "score": r.compute_reply_branch_score_wostma(),
            }
            for r in self._dsc_wostma_reply__registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "workflow_state_machine", "entity": "ReplyBranch", "rows": dsc_wostma_reply__rows}, indent=2)

@dataclass
class DiscussionsWorkflowStateMachineSentimentFlagRecord:
    """Finite State Machine Engine record for SentimentFlag in Discussions (DSC)."""
    sentiment_flag_id: str
    discussions_wostma_stage: str = "FLAGGED"
    endorse_ratio_wostma: float = 16.8
    dsc_wostma_sentim_tags: List[str] = field(default_factory=lambda: ["DSC", "wostma", "sentiment_flag"])
    dsc_wostma_sentim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sentiment_flag_score_wostma(self, weight: float = 1.72) -> float:
        """Evaluate wostma weighted endorse_ratio score for SentimentFlag."""
        dsc_wostma_sentim_raw = (self.endorse_ratio_wostma * weight) + 0.8
        dsc_wostma_sentim_clamped = max(16.0, min(101.0, dsc_wostma_sentim_raw))
        return round(dsc_wostma_sentim_clamped, 4)

    def validate_sentiment_flag_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SentimentFlag workflow_state_machine invariants and endorse_ratio bounds [16.0, 101.0]."""
        dsc_wostma_sentim_issues: List[str] = []
        if not self.sentiment_flag_id:
            dsc_wostma_sentim_issues.append("DSC-wostma-03: missing sentiment_flag_id")
        if self.endorse_ratio_wostma < 16.0 or self.endorse_ratio_wostma > 101.0:
            dsc_wostma_sentim_issues.append(f"DSC-wostma-03: endorse_ratio={self.endorse_ratio_wostma} outside [16.0, 101.0]")
        if self.discussions_wostma_stage not in DSC_WORKFLOW_STATE_MACHINE_STATES:
            dsc_wostma_sentim_issues.append(f"DSC-wostma-03: invalid stage {self.discussions_wostma_stage}")
        return len(dsc_wostma_sentim_issues) == 0, dsc_wostma_sentim_issues


class DiscussionsWorkflowStateMachineSentimentFlagProcessor:
    """Finite State Machine Engine processor for SentimentFlag within Discussions (DSC)."""

    DSC_SENTIMENT_FLAG_LIMIT = 101
    DSC_SENTIMENT_FLAG_FACTOR = 1.72

    def __init__(self):
        self._dsc_wostma_sentim_registry: Dict[str, DiscussionsWorkflowStateMachineSentimentFlagRecord] = {}
        self._dsc_wostma_sentim_audit: List[str] = []

    def upsert_sentiment_flag_wostma(self, rec_id: str, value: float, stage: str = "FLAGGED") -> DiscussionsWorkflowStateMachineSentimentFlagRecord:
        """Create or update SentimentFlag record with endorse_ratio in workflow_state_machine."""
        dsc_wostma_sentim_rec = DiscussionsWorkflowStateMachineSentimentFlagRecord(
            sentiment_flag_id=rec_id,
            discussions_wostma_stage=stage,
            endorse_ratio_wostma=float(value),
        )
        self._dsc_wostma_sentim_registry[rec_id] = dsc_wostma_sentim_rec
        self._dsc_wostma_sentim_audit.append(f"DSC:wostma:SentimentFlag:{rec_id}={value:.2f}")
        return dsc_wostma_sentim_rec

    def audit_sentiment_flag_drift(self, dsc_wostma_sentim_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SentimentFlag threshold drift and integrity digest."""
        dsc_wostma_sentim_breaches = [x for x in dsc_wostma_sentim_obs if x < 16.0 or x > 101.0]
        dsc_wostma_sentim_digest_src = f"DSC:wostma:SentimentFlag:{len(dsc_wostma_sentim_obs)}:{len(dsc_wostma_sentim_breaches)}"
        dsc_wostma_sentim_digest = hashlib.sha256(dsc_wostma_sentim_digest_src.encode("utf-8")).hexdigest()[:16]
        dsc_wostma_sentim_ratio = round(len(dsc_wostma_sentim_breaches) / float(len(dsc_wostma_sentim_obs)), 4) if dsc_wostma_sentim_obs else 0.0
        return {
            "entity": "SentimentFlag",
            "total": len(dsc_wostma_sentim_obs),
            "breaches": len(dsc_wostma_sentim_breaches),
            "breach_ratio": dsc_wostma_sentim_ratio,
            "digest": dsc_wostma_sentim_digest,
        }

    def filter_sentiment_flag_above_wostma(self, min_endorse_ratio: float = 23.0) -> List[DiscussionsWorkflowStateMachineSentimentFlagRecord]:
        """Return SentimentFlag records in workflow_state_machine where endorse_ratio_wostma >= threshold."""
        return [r for r in self._dsc_wostma_sentim_registry.values() if r.endorse_ratio_wostma >= min_endorse_ratio]

    def export_sentiment_flag_snapshot_wostma(self) -> str:
        """Serialize SentimentFlag workflow_state_machine registry state as JSON snapshot."""
        dsc_wostma_sentim_rows = [
            {
                "id": r.sentiment_flag_id,
                "stage": r.discussions_wostma_stage,
                "endorse_ratio": r.endorse_ratio_wostma,
                "score": r.compute_sentiment_flag_score_wostma(),
            }
            for r in self._dsc_wostma_sentim_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "workflow_state_machine", "entity": "SentimentFlag", "rows": dsc_wostma_sentim_rows}, indent=2)

@dataclass
class DiscussionsWorkflowStateMachineEndorseBadgeRecord:
    """Finite State Machine Engine record for EndorseBadge in Discussions (DSC)."""
    endorse_badge_id: str
    discussions_wostma_stage: str = "ARCHIVED"
    thread_depth_wostma: float = 3.9
    dsc_wostma_endors_tags: List[str] = field(default_factory=lambda: ["DSC", "wostma", "endorse_badge"])
    dsc_wostma_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_badge_score_wostma(self, weight: float = 1.04) -> float:
        """Evaluate wostma weighted thread_depth score for EndorseBadge."""
        dsc_wostma_endors_raw = (self.thread_depth_wostma * weight) + 1.9
        dsc_wostma_endors_clamped = max(2.0, min(130.0, dsc_wostma_endors_raw))
        return round(dsc_wostma_endors_clamped, 4)

    def validate_endorse_badge_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify EndorseBadge workflow_state_machine invariants and thread_depth bounds [2.0, 130.0]."""
        dsc_wostma_endors_issues: List[str] = []
        if not self.endorse_badge_id:
            dsc_wostma_endors_issues.append("DSC-wostma-04: missing endorse_badge_id")
        if self.thread_depth_wostma < 2.0 or self.thread_depth_wostma > 130.0:
            dsc_wostma_endors_issues.append(f"DSC-wostma-04: thread_depth={self.thread_depth_wostma} outside [2.0, 130.0]")
        if self.discussions_wostma_stage not in DSC_WORKFLOW_STATE_MACHINE_STATES:
            dsc_wostma_endors_issues.append(f"DSC-wostma-04: invalid stage {self.discussions_wostma_stage}")
        return len(dsc_wostma_endors_issues) == 0, dsc_wostma_endors_issues


class DiscussionsWorkflowStateMachineEndorseBadgeProcessor:
    """Finite State Machine Engine processor for EndorseBadge within Discussions (DSC)."""

    DSC_ENDORSE_BADGE_LIMIT = 130
    DSC_ENDORSE_BADGE_FACTOR = 1.04

    def __init__(self):
        self._dsc_wostma_endors_registry: Dict[str, DiscussionsWorkflowStateMachineEndorseBadgeRecord] = {}
        self._dsc_wostma_endors_audit: List[str] = []

    def upsert_endorse_badge_wostma(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> DiscussionsWorkflowStateMachineEndorseBadgeRecord:
        """Create or update EndorseBadge record with thread_depth in workflow_state_machine."""
        dsc_wostma_endors_rec = DiscussionsWorkflowStateMachineEndorseBadgeRecord(
            endorse_badge_id=rec_id,
            discussions_wostma_stage=stage,
            thread_depth_wostma=float(value),
        )
        self._dsc_wostma_endors_registry[rec_id] = dsc_wostma_endors_rec
        self._dsc_wostma_endors_audit.append(f"DSC:wostma:EndorseBadge:{rec_id}={value:.2f}")
        return dsc_wostma_endors_rec

    def entropy_endorse_badge_buckets(self, dsc_wostma_endors_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for EndorseBadge."""
        if not dsc_wostma_endors_points:
            return {"entity": "EndorseBadge", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        dsc_wostma_endors_lo, dsc_wostma_endors_hi = min(dsc_wostma_endors_points), max(dsc_wostma_endors_points)
        dsc_wostma_endors_span = (dsc_wostma_endors_hi - dsc_wostma_endors_lo) or 1.0
        dsc_wostma_endors_hist = [0] * bins
        for dsc_wostma_endors_p in dsc_wostma_endors_points:
            dsc_wostma_endors_bi = min(bins - 1, int(((dsc_wostma_endors_p - dsc_wostma_endors_lo) / dsc_wostma_endors_span) * bins))
            dsc_wostma_endors_hist[dsc_wostma_endors_bi] += 1
        dsc_wostma_endors_tot = float(len(dsc_wostma_endors_points))
        dsc_wostma_endors_ent = -sum((c / dsc_wostma_endors_tot) * math.log2(c / dsc_wostma_endors_tot) for c in dsc_wostma_endors_hist if c > 0)
        return {
            "entity": "EndorseBadge",
            "bins": dsc_wostma_endors_hist,
            "entropy": round(dsc_wostma_endors_ent, 4),
        }

    def filter_endorse_badge_above_wostma(self, min_thread_depth: float = 12.5) -> List[DiscussionsWorkflowStateMachineEndorseBadgeRecord]:
        """Return EndorseBadge records in workflow_state_machine where thread_depth_wostma >= threshold."""
        return [r for r in self._dsc_wostma_endors_registry.values() if r.thread_depth_wostma >= min_thread_depth]

    def export_endorse_badge_snapshot_wostma(self) -> str:
        """Serialize EndorseBadge workflow_state_machine registry state as JSON snapshot."""
        dsc_wostma_endors_rows = [
            {
                "id": r.endorse_badge_id,
                "stage": r.discussions_wostma_stage,
                "thread_depth": r.thread_depth_wostma,
                "score": r.compute_endorse_badge_score_wostma(),
            }
            for r in self._dsc_wostma_endors_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "workflow_state_machine", "entity": "EndorseBadge", "rows": dsc_wostma_endors_rows}, indent=2)

@dataclass
class DiscussionsWorkflowStateMachineModerationHoldRecord:
    """Finite State Machine Engine record for ModerationHold in Discussions (DSC)."""
    moderation_hold_id: str
    discussions_wostma_stage: str = "POSTED"
    toxicity_score_wostma: float = 16.0
    dsc_wostma_modera_tags: List[str] = field(default_factory=lambda: ["DSC", "wostma", "moderation_hold"])
    dsc_wostma_modera_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_moderation_hold_score_wostma(self, weight: float = 1.21) -> float:
        """Evaluate wostma weighted toxicity_score score for ModerationHold."""
        dsc_wostma_modera_raw = (self.toxicity_score_wostma * weight) + 3.0
        dsc_wostma_modera_clamped = max(13.0, min(159.0, dsc_wostma_modera_raw))
        return round(dsc_wostma_modera_clamped, 4)

    def validate_moderation_hold_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ModerationHold workflow_state_machine invariants and toxicity_score bounds [13.0, 159.0]."""
        dsc_wostma_modera_issues: List[str] = []
        if not self.moderation_hold_id:
            dsc_wostma_modera_issues.append("DSC-wostma-05: missing moderation_hold_id")
        if self.toxicity_score_wostma < 13.0 or self.toxicity_score_wostma > 159.0:
            dsc_wostma_modera_issues.append(f"DSC-wostma-05: toxicity_score={self.toxicity_score_wostma} outside [13.0, 159.0]")
        if self.discussions_wostma_stage not in DSC_WORKFLOW_STATE_MACHINE_STATES:
            dsc_wostma_modera_issues.append(f"DSC-wostma-05: invalid stage {self.discussions_wostma_stage}")
        return len(dsc_wostma_modera_issues) == 0, dsc_wostma_modera_issues


class DiscussionsWorkflowStateMachineModerationHoldProcessor:
    """Finite State Machine Engine processor for ModerationHold within Discussions (DSC)."""

    DSC_MODERATION_HOLD_LIMIT = 159
    DSC_MODERATION_HOLD_FACTOR = 1.21

    def __init__(self):
        self._dsc_wostma_modera_registry: Dict[str, DiscussionsWorkflowStateMachineModerationHoldRecord] = {}
        self._dsc_wostma_modera_audit: List[str] = []

    def upsert_moderation_hold_wostma(self, rec_id: str, value: float, stage: str = "POSTED") -> DiscussionsWorkflowStateMachineModerationHoldRecord:
        """Create or update ModerationHold record with toxicity_score in workflow_state_machine."""
        dsc_wostma_modera_rec = DiscussionsWorkflowStateMachineModerationHoldRecord(
            moderation_hold_id=rec_id,
            discussions_wostma_stage=stage,
            toxicity_score_wostma=float(value),
        )
        self._dsc_wostma_modera_registry[rec_id] = dsc_wostma_modera_rec
        self._dsc_wostma_modera_audit.append(f"DSC:wostma:ModerationHold:{rec_id}={value:.2f}")
        return dsc_wostma_modera_rec

    def evaluate_moderation_hold_cohort(self, dsc_wostma_modera_samples: List[float]) -> Dict[str, Any]:
        """Compute ModerationHold cohort dispersion and z-score outlier count."""
        if not dsc_wostma_modera_samples:
            return {"entity": "ModerationHold", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        dsc_wostma_modera_scaled = [round((v * self.DSC_MODERATION_HOLD_FACTOR) + 3.0, 4) for v in dsc_wostma_modera_samples]
        dsc_wostma_modera_n = len(dsc_wostma_modera_scaled)
        dsc_wostma_modera_mean = sum(dsc_wostma_modera_scaled) / float(dsc_wostma_modera_n)
        dsc_wostma_modera_var = sum((x - dsc_wostma_modera_mean) ** 2 for x in dsc_wostma_modera_scaled) / float(dsc_wostma_modera_n)
        dsc_wostma_modera_std = math.sqrt(dsc_wostma_modera_var) or 1e-6
        dsc_wostma_modera_outliers = sum(1 for x in dsc_wostma_modera_scaled if abs(x - dsc_wostma_modera_mean) > 2.0 * dsc_wostma_modera_std)
        return {
            "entity": "ModerationHold",
            "metric": "toxicity_score",
            "count": dsc_wostma_modera_n,
            "mean": round(dsc_wostma_modera_mean, 4),
            "std_dev": round(dsc_wostma_modera_std, 4),
            "outliers": dsc_wostma_modera_outliers,
        }

    def filter_moderation_hold_above_wostma(self, min_toxicity_score: float = 27.0) -> List[DiscussionsWorkflowStateMachineModerationHoldRecord]:
        """Return ModerationHold records in workflow_state_machine where toxicity_score_wostma >= threshold."""
        return [r for r in self._dsc_wostma_modera_registry.values() if r.toxicity_score_wostma >= min_toxicity_score]

    def export_moderation_hold_snapshot_wostma(self) -> str:
        """Serialize ModerationHold workflow_state_machine registry state as JSON snapshot."""
        dsc_wostma_modera_rows = [
            {
                "id": r.moderation_hold_id,
                "stage": r.discussions_wostma_stage,
                "toxicity_score": r.toxicity_score_wostma,
                "score": r.compute_moderation_hold_score_wostma(),
            }
            for r in self._dsc_wostma_modera_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "workflow_state_machine", "entity": "ModerationHold", "rows": dsc_wostma_modera_rows}, indent=2)

@dataclass
class DiscussionsWorkflowStateMachineMentionTagRecord:
    """Finite State Machine Engine record for MentionTag in Discussions (DSC)."""
    mention_tag_id: str
    discussions_wostma_stage: str = "ENDORSED"
    reply_velocity_wostma: float = 28.1
    dsc_wostma_mentio_tags: List[str] = field(default_factory=lambda: ["DSC", "wostma", "mention_tag"])
    dsc_wostma_mentio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mention_tag_score_wostma(self, weight: float = 1.38) -> float:
        """Evaluate wostma weighted reply_velocity score for MentionTag."""
        dsc_wostma_mentio_raw = (self.reply_velocity_wostma * weight) + 4.1
        dsc_wostma_mentio_clamped = max(24.0, min(188.0, dsc_wostma_mentio_raw))
        return round(dsc_wostma_mentio_clamped, 4)

    def validate_mention_tag_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MentionTag workflow_state_machine invariants and reply_velocity bounds [24.0, 188.0]."""
        dsc_wostma_mentio_issues: List[str] = []
        if not self.mention_tag_id:
            dsc_wostma_mentio_issues.append("DSC-wostma-06: missing mention_tag_id")
        if self.reply_velocity_wostma < 24.0 or self.reply_velocity_wostma > 188.0:
            dsc_wostma_mentio_issues.append(f"DSC-wostma-06: reply_velocity={self.reply_velocity_wostma} outside [24.0, 188.0]")
        if self.discussions_wostma_stage not in DSC_WORKFLOW_STATE_MACHINE_STATES:
            dsc_wostma_mentio_issues.append(f"DSC-wostma-06: invalid stage {self.discussions_wostma_stage}")
        return len(dsc_wostma_mentio_issues) == 0, dsc_wostma_mentio_issues


class DiscussionsWorkflowStateMachineMentionTagProcessor:
    """Finite State Machine Engine processor for MentionTag within Discussions (DSC)."""

    DSC_MENTION_TAG_LIMIT = 188
    DSC_MENTION_TAG_FACTOR = 1.38

    def __init__(self):
        self._dsc_wostma_mentio_registry: Dict[str, DiscussionsWorkflowStateMachineMentionTagRecord] = {}
        self._dsc_wostma_mentio_audit: List[str] = []

    def upsert_mention_tag_wostma(self, rec_id: str, value: float, stage: str = "ENDORSED") -> DiscussionsWorkflowStateMachineMentionTagRecord:
        """Create or update MentionTag record with reply_velocity in workflow_state_machine."""
        dsc_wostma_mentio_rec = DiscussionsWorkflowStateMachineMentionTagRecord(
            mention_tag_id=rec_id,
            discussions_wostma_stage=stage,
            reply_velocity_wostma=float(value),
        )
        self._dsc_wostma_mentio_registry[rec_id] = dsc_wostma_mentio_rec
        self._dsc_wostma_mentio_audit.append(f"DSC:wostma:MentionTag:{rec_id}={value:.2f}")
        return dsc_wostma_mentio_rec

    def smooth_mention_tag_series(self, dsc_wostma_mentio_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over MentionTag reply_velocity time series."""
        if not dsc_wostma_mentio_series:
            return {"entity": "MentionTag", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        dsc_wostma_mentio_ema = dsc_wostma_mentio_series[0] * self.DSC_MENTION_TAG_FACTOR
        dsc_wostma_mentio_prev = dsc_wostma_mentio_ema
        for dsc_wostma_mentio_pt in dsc_wostma_mentio_series[1:]:
            dsc_wostma_mentio_prev = dsc_wostma_mentio_ema
            dsc_wostma_mentio_adj = (dsc_wostma_mentio_pt * self.DSC_MENTION_TAG_FACTOR) + 4.1
            dsc_wostma_mentio_ema = (alpha * dsc_wostma_mentio_adj) + ((1.0 - alpha) * dsc_wostma_mentio_ema)
        return {
            "entity": "MentionTag",
            "metric": "reply_velocity",
            "ema": round(dsc_wostma_mentio_ema, 4),
            "slope": round(dsc_wostma_mentio_ema - dsc_wostma_mentio_prev, 4),
        }

    def filter_mention_tag_above_wostma(self, min_reply_velocity: float = 41.5) -> List[DiscussionsWorkflowStateMachineMentionTagRecord]:
        """Return MentionTag records in workflow_state_machine where reply_velocity_wostma >= threshold."""
        return [r for r in self._dsc_wostma_mentio_registry.values() if r.reply_velocity_wostma >= min_reply_velocity]

    def export_mention_tag_snapshot_wostma(self) -> str:
        """Serialize MentionTag workflow_state_machine registry state as JSON snapshot."""
        dsc_wostma_mentio_rows = [
            {
                "id": r.mention_tag_id,
                "stage": r.discussions_wostma_stage,
                "reply_velocity": r.reply_velocity_wostma,
                "score": r.compute_mention_tag_score_wostma(),
            }
            for r in self._dsc_wostma_mentio_registry.values()
        ]
        return json.dumps({"domain": "discussions", "module": "workflow_state_machine", "entity": "MentionTag", "rows": dsc_wostma_mentio_rows}, indent=2)
