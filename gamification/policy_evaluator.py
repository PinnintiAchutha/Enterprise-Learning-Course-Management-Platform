"""Enterprise LMS Gamification: Institutional Policy Evaluator.

Domain Code: GAM | Module: gamification.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for XpLedger, StreakTracker, and BadgeAward.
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

GAM_POLICY_EVALUATOR_VERSION = "2.6.4"
GAM_POLICY_EVALUATOR_SEED = 274
GAM_POLICY_EVALUATOR_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_POLICY_EVALUATOR_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationPolicyEvaluatorDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.49
    streak_days: float = 1.2
    tier_progress: float = 14.0
    badge_rarity: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_policy_evaluator_274"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_gam_map(self) -> Dict[str, Any]:
        """Convert XpLedger descriptor to canonical dictionary."""
        return {
            "gamification_uid": self.gamification_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "xp_velocity": self.xp_velocity,
            "streak_days": self.streak_days,
            "tier_progress": self.tier_progress,
            "badge_rarity": self.badge_rarity,
            "signature": self.signature_gam(),
        }

class GamificationPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Gamification (GAM)."""

    def __init__(self, capacity: int = 374):
        self.capacity = capacity
        self._gamification_policy_evaluator_items: Dict[str, GamificationPolicyEvaluatorDescriptor] = {}
        self._gamification_policy_evaluator_events: List[str] = []

    def register_xp_ledger_gam(self, item: GamificationPolicyEvaluatorDescriptor) -> GamificationPolicyEvaluatorDescriptor:
        """Register XpLedger descriptor inside Gamification policy_evaluator."""
        uid = item.gamification_uid
        self._gamification_policy_evaluator_items[uid] = item
        self._gamification_policy_evaluator_events.append(f"GAM:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_streak_tracker_gam(self) -> Dict[str, Any]:
        """Summarize xp_velocity and streak_days across registered StreakTracker records."""
        items = list(self._gamification_policy_evaluator_items.values())
        if not items:
            return {"domain": "gamification", "archetype": "policy_evaluator", "count": 0, "xp_velocity_avg": 0.0}
        avg_m0 = sum(getattr(it, "xp_velocity", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "streak_days", 0.0) for it in items) / len(items)
        return {
            "domain": "gamification",
            "archetype": "policy_evaluator",
            "count": len(items),
            "xp_velocity_avg": round(avg_m0, 4),
            "streak_days_avg": round(avg_m1, 4),
        }

@dataclass
class GamificationPolicyEvaluatorXpLedgerRecord:
    """Institutional Policy Evaluator record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_poev_stage: str = "EARNED"
    xp_velocity_poev: float = 27.3
    gam_poev_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "poev", "xp_ledger"])
    gam_poev_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_poev(self, weight: float = 1.19) -> float:
        """Evaluate poev weighted xp_velocity score for XpLedger."""
        gam_poev_xp_led_raw = (self.xp_velocity_poev * weight) + 2.3
        gam_poev_xp_led_clamped = max(25.0, min(174.0, gam_poev_xp_led_raw))
        return round(gam_poev_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger policy_evaluator invariants and xp_velocity bounds [25.0, 174.0]."""
        gam_poev_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_poev_xp_led_issues.append("GAM-poev-01: missing xp_ledger_id")
        if self.xp_velocity_poev < 25.0 or self.xp_velocity_poev > 174.0:
            gam_poev_xp_led_issues.append(f"GAM-poev-01: xp_velocity={self.xp_velocity_poev} outside [25.0, 174.0]")
        if self.gamification_poev_stage not in GAM_POLICY_EVALUATOR_STATES:
            gam_poev_xp_led_issues.append(f"GAM-poev-01: invalid stage {self.gamification_poev_stage}")
        return len(gam_poev_xp_led_issues) == 0, gam_poev_xp_led_issues


class GamificationPolicyEvaluatorXpLedgerProcessor:
    """Institutional Policy Evaluator processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 174
    GAM_XP_LEDGER_FACTOR = 1.19

    def __init__(self):
        self._gam_poev_xp_led_registry: Dict[str, GamificationPolicyEvaluatorXpLedgerRecord] = {}
        self._gam_poev_xp_led_audit: List[str] = []

    def upsert_xp_ledger_poev(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationPolicyEvaluatorXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in policy_evaluator."""
        gam_poev_xp_led_rec = GamificationPolicyEvaluatorXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_poev_stage=stage,
            xp_velocity_poev=float(value),
        )
        self._gam_poev_xp_led_registry[rec_id] = gam_poev_xp_led_rec
        self._gam_poev_xp_led_audit.append(f"GAM:poev:XpLedger:{rec_id}={value:.2f}")
        return gam_poev_xp_led_rec

    def smooth_xp_ledger_series(self, gam_poev_xp_led_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over XpLedger xp_velocity time series."""
        if not gam_poev_xp_led_series:
            return {"entity": "XpLedger", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        gam_poev_xp_led_ema = gam_poev_xp_led_series[0] * self.GAM_XP_LEDGER_FACTOR
        gam_poev_xp_led_prev = gam_poev_xp_led_ema
        for gam_poev_xp_led_pt in gam_poev_xp_led_series[1:]:
            gam_poev_xp_led_prev = gam_poev_xp_led_ema
            gam_poev_xp_led_adj = (gam_poev_xp_led_pt * self.GAM_XP_LEDGER_FACTOR) + 2.3
            gam_poev_xp_led_ema = (alpha * gam_poev_xp_led_adj) + ((1.0 - alpha) * gam_poev_xp_led_ema)
        return {
            "entity": "XpLedger",
            "metric": "xp_velocity",
            "ema": round(gam_poev_xp_led_ema, 4),
            "slope": round(gam_poev_xp_led_ema - gam_poev_xp_led_prev, 4),
        }

    def filter_xp_ledger_above_poev(self, min_xp_velocity: float = 25.0) -> List[GamificationPolicyEvaluatorXpLedgerRecord]:
        """Return XpLedger records in policy_evaluator where xp_velocity_poev >= threshold."""
        return [r for r in self._gam_poev_xp_led_registry.values() if r.xp_velocity_poev >= min_xp_velocity]

    def export_xp_ledger_snapshot_poev(self) -> str:
        """Serialize XpLedger policy_evaluator registry state as JSON snapshot."""
        gam_poev_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_poev_stage,
                "xp_velocity": r.xp_velocity_poev,
                "score": r.compute_xp_ledger_score_poev(),
            }
            for r in self._gam_poev_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "policy_evaluator", "entity": "XpLedger", "rows": gam_poev_xp_led_rows}, indent=2)

@dataclass
class GamificationPolicyEvaluatorStreakTrackerRecord:
    """Institutional Policy Evaluator record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_poev_stage: str = "STREAKING"
    streak_days_poev: float = 12.5
    gam_poev_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "poev", "streak_tracker"])
    gam_poev_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_poev(self, weight: float = 1.36) -> float:
        """Evaluate poev weighted streak_days score for StreakTracker."""
        gam_poev_streak_raw = (self.streak_days_poev * weight) + 1.5
        gam_poev_streak_clamped = max(11.0, min(53.0, gam_poev_streak_raw))
        return round(gam_poev_streak_clamped, 4)

    def validate_streak_tracker_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker policy_evaluator invariants and streak_days bounds [11.0, 53.0]."""
        gam_poev_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_poev_streak_issues.append("GAM-poev-02: missing streak_tracker_id")
        if self.streak_days_poev < 11.0 or self.streak_days_poev > 53.0:
            gam_poev_streak_issues.append(f"GAM-poev-02: streak_days={self.streak_days_poev} outside [11.0, 53.0]")
        if self.gamification_poev_stage not in GAM_POLICY_EVALUATOR_STATES:
            gam_poev_streak_issues.append(f"GAM-poev-02: invalid stage {self.gamification_poev_stage}")
        return len(gam_poev_streak_issues) == 0, gam_poev_streak_issues


class GamificationPolicyEvaluatorStreakTrackerProcessor:
    """Institutional Policy Evaluator processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 53
    GAM_STREAK_TRACKER_FACTOR = 1.36

    def __init__(self):
        self._gam_poev_streak_registry: Dict[str, GamificationPolicyEvaluatorStreakTrackerRecord] = {}
        self._gam_poev_streak_audit: List[str] = []

    def upsert_streak_tracker_poev(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationPolicyEvaluatorStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in policy_evaluator."""
        gam_poev_streak_rec = GamificationPolicyEvaluatorStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_poev_stage=stage,
            streak_days_poev=float(value),
        )
        self._gam_poev_streak_registry[rec_id] = gam_poev_streak_rec
        self._gam_poev_streak_audit.append(f"GAM:poev:StreakTracker:{rec_id}={value:.2f}")
        return gam_poev_streak_rec

    def quantiles_streak_tracker_band(self, gam_poev_streak_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StreakTracker streak_days."""
        if not gam_poev_streak_values:
            return {"entity": "StreakTracker", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_poev_streak_sorted = sorted(round(v * self.GAM_STREAK_TRACKER_FACTOR + 1.5, 4) for v in gam_poev_streak_values)
        gam_poev_streak_k = len(gam_poev_streak_sorted) - 1
        gam_poev_streak_p25 = gam_poev_streak_sorted[int(0.25 * gam_poev_streak_k)]
        gam_poev_streak_p50 = gam_poev_streak_sorted[int(0.50 * gam_poev_streak_k)]
        gam_poev_streak_p90 = gam_poev_streak_sorted[int(0.90 * gam_poev_streak_k)]
        return {
            "entity": "StreakTracker",
            "metric": "streak_days",
            "p25": gam_poev_streak_p25,
            "p50": gam_poev_streak_p50,
            "p90": gam_poev_streak_p90,
        }

    def filter_streak_tracker_above_poev(self, min_streak_days: float = 14.5) -> List[GamificationPolicyEvaluatorStreakTrackerRecord]:
        """Return StreakTracker records in policy_evaluator where streak_days_poev >= threshold."""
        return [r for r in self._gam_poev_streak_registry.values() if r.streak_days_poev >= min_streak_days]

    def export_streak_tracker_snapshot_poev(self) -> str:
        """Serialize StreakTracker policy_evaluator registry state as JSON snapshot."""
        gam_poev_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_poev_stage,
                "streak_days": r.streak_days_poev,
                "score": r.compute_streak_tracker_score_poev(),
            }
            for r in self._gam_poev_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "policy_evaluator", "entity": "StreakTracker", "rows": gam_poev_streak_rows}, indent=2)

@dataclass
class GamificationPolicyEvaluatorBadgeAwardRecord:
    """Institutional Policy Evaluator record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_poev_stage: str = "PROMOTED"
    tier_progress_poev: float = 22.7
    gam_poev_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "poev", "badge_award"])
    gam_poev_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_poev(self, weight: float = 1.53) -> float:
        """Evaluate poev weighted tier_progress score for BadgeAward."""
        gam_poev_badge__raw = (self.tier_progress_poev * weight) + 0.7
        gam_poev_badge__clamped = max(22.0, min(82.0, gam_poev_badge__raw))
        return round(gam_poev_badge__clamped, 4)

    def validate_badge_award_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward policy_evaluator invariants and tier_progress bounds [22.0, 82.0]."""
        gam_poev_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_poev_badge__issues.append("GAM-poev-03: missing badge_award_id")
        if self.tier_progress_poev < 22.0 or self.tier_progress_poev > 82.0:
            gam_poev_badge__issues.append(f"GAM-poev-03: tier_progress={self.tier_progress_poev} outside [22.0, 82.0]")
        if self.gamification_poev_stage not in GAM_POLICY_EVALUATOR_STATES:
            gam_poev_badge__issues.append(f"GAM-poev-03: invalid stage {self.gamification_poev_stage}")
        return len(gam_poev_badge__issues) == 0, gam_poev_badge__issues


class GamificationPolicyEvaluatorBadgeAwardProcessor:
    """Institutional Policy Evaluator processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 82
    GAM_BADGE_AWARD_FACTOR = 1.53

    def __init__(self):
        self._gam_poev_badge__registry: Dict[str, GamificationPolicyEvaluatorBadgeAwardRecord] = {}
        self._gam_poev_badge__audit: List[str] = []

    def upsert_badge_award_poev(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationPolicyEvaluatorBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in policy_evaluator."""
        gam_poev_badge__rec = GamificationPolicyEvaluatorBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_poev_stage=stage,
            tier_progress_poev=float(value),
        )
        self._gam_poev_badge__registry[rec_id] = gam_poev_badge__rec
        self._gam_poev_badge__audit.append(f"GAM:poev:BadgeAward:{rec_id}={value:.2f}")
        return gam_poev_badge__rec

    def audit_badge_award_drift(self, gam_poev_badge__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BadgeAward threshold drift and integrity digest."""
        gam_poev_badge__breaches = [x for x in gam_poev_badge__obs if x < 22.0 or x > 82.0]
        gam_poev_badge__digest_src = f"GAM:poev:BadgeAward:{len(gam_poev_badge__obs)}:{len(gam_poev_badge__breaches)}"
        gam_poev_badge__digest = hashlib.sha256(gam_poev_badge__digest_src.encode("utf-8")).hexdigest()[:16]
        gam_poev_badge__ratio = round(len(gam_poev_badge__breaches) / float(len(gam_poev_badge__obs)), 4) if gam_poev_badge__obs else 0.0
        return {
            "entity": "BadgeAward",
            "total": len(gam_poev_badge__obs),
            "breaches": len(gam_poev_badge__breaches),
            "breach_ratio": gam_poev_badge__ratio,
            "digest": gam_poev_badge__digest,
        }

    def filter_badge_award_above_poev(self, min_tier_progress: float = 29.0) -> List[GamificationPolicyEvaluatorBadgeAwardRecord]:
        """Return BadgeAward records in policy_evaluator where tier_progress_poev >= threshold."""
        return [r for r in self._gam_poev_badge__registry.values() if r.tier_progress_poev >= min_tier_progress]

    def export_badge_award_snapshot_poev(self) -> str:
        """Serialize BadgeAward policy_evaluator registry state as JSON snapshot."""
        gam_poev_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_poev_stage,
                "tier_progress": r.tier_progress_poev,
                "score": r.compute_badge_award_score_poev(),
            }
            for r in self._gam_poev_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "policy_evaluator", "entity": "BadgeAward", "rows": gam_poev_badge__rows}, indent=2)

@dataclass
class GamificationPolicyEvaluatorTierThresholdRecord:
    """Institutional Policy Evaluator record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_poev_stage: str = "CLAIMED"
    badge_rarity_poev: float = 12.6
    gam_poev_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "poev", "tier_threshold"])
    gam_poev_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_poev(self, weight: float = 1.7) -> float:
        """Evaluate poev weighted badge_rarity score for TierThreshold."""
        gam_poev_tier_t_raw = (self.badge_rarity_poev * weight) + 4.6
        gam_poev_tier_t_clamped = max(8.0, min(111.0, gam_poev_tier_t_raw))
        return round(gam_poev_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold policy_evaluator invariants and badge_rarity bounds [8.0, 111.0]."""
        gam_poev_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_poev_tier_t_issues.append("GAM-poev-04: missing tier_threshold_id")
        if self.badge_rarity_poev < 8.0 or self.badge_rarity_poev > 111.0:
            gam_poev_tier_t_issues.append(f"GAM-poev-04: badge_rarity={self.badge_rarity_poev} outside [8.0, 111.0]")
        if self.gamification_poev_stage not in GAM_POLICY_EVALUATOR_STATES:
            gam_poev_tier_t_issues.append(f"GAM-poev-04: invalid stage {self.gamification_poev_stage}")
        return len(gam_poev_tier_t_issues) == 0, gam_poev_tier_t_issues


class GamificationPolicyEvaluatorTierThresholdProcessor:
    """Institutional Policy Evaluator processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 111
    GAM_TIER_THRESHOLD_FACTOR = 1.7

    def __init__(self):
        self._gam_poev_tier_t_registry: Dict[str, GamificationPolicyEvaluatorTierThresholdRecord] = {}
        self._gam_poev_tier_t_audit: List[str] = []

    def upsert_tier_threshold_poev(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationPolicyEvaluatorTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in policy_evaluator."""
        gam_poev_tier_t_rec = GamificationPolicyEvaluatorTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_poev_stage=stage,
            badge_rarity_poev=float(value),
        )
        self._gam_poev_tier_t_registry[rec_id] = gam_poev_tier_t_rec
        self._gam_poev_tier_t_audit.append(f"GAM:poev:TierThreshold:{rec_id}={value:.2f}")
        return gam_poev_tier_t_rec

    def entropy_tier_threshold_buckets(self, gam_poev_tier_t_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TierThreshold."""
        if not gam_poev_tier_t_points:
            return {"entity": "TierThreshold", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        gam_poev_tier_t_lo, gam_poev_tier_t_hi = min(gam_poev_tier_t_points), max(gam_poev_tier_t_points)
        gam_poev_tier_t_span = (gam_poev_tier_t_hi - gam_poev_tier_t_lo) or 1.0
        gam_poev_tier_t_hist = [0] * bins
        for gam_poev_tier_t_p in gam_poev_tier_t_points:
            gam_poev_tier_t_bi = min(bins - 1, int(((gam_poev_tier_t_p - gam_poev_tier_t_lo) / gam_poev_tier_t_span) * bins))
            gam_poev_tier_t_hist[gam_poev_tier_t_bi] += 1
        gam_poev_tier_t_tot = float(len(gam_poev_tier_t_points))
        gam_poev_tier_t_ent = -sum((c / gam_poev_tier_t_tot) * math.log2(c / gam_poev_tier_t_tot) for c in gam_poev_tier_t_hist if c > 0)
        return {
            "entity": "TierThreshold",
            "bins": gam_poev_tier_t_hist,
            "entropy": round(gam_poev_tier_t_ent, 4),
        }

    def filter_tier_threshold_above_poev(self, min_badge_rarity: float = 18.5) -> List[GamificationPolicyEvaluatorTierThresholdRecord]:
        """Return TierThreshold records in policy_evaluator where badge_rarity_poev >= threshold."""
        return [r for r in self._gam_poev_tier_t_registry.values() if r.badge_rarity_poev >= min_badge_rarity]

    def export_tier_threshold_snapshot_poev(self) -> str:
        """Serialize TierThreshold policy_evaluator registry state as JSON snapshot."""
        gam_poev_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_poev_stage,
                "badge_rarity": r.badge_rarity_poev,
                "score": r.compute_tier_threshold_score_poev(),
            }
            for r in self._gam_poev_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "policy_evaluator", "entity": "TierThreshold", "rows": gam_poev_tier_t_rows}, indent=2)

@dataclass
class GamificationPolicyEvaluatorLeaderboardRowRecord:
    """Institutional Policy Evaluator record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_poev_stage: str = "EARNED"
    xp_velocity_poev: float = 22.8
    gam_poev_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "poev", "leaderboard_row"])
    gam_poev_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_poev(self, weight: float = 1.02) -> float:
        """Evaluate poev weighted xp_velocity score for LeaderboardRow."""
        gam_poev_leader_raw = (self.xp_velocity_poev * weight) + 3.8
        gam_poev_leader_clamped = max(19.0, min(140.0, gam_poev_leader_raw))
        return round(gam_poev_leader_clamped, 4)

    def validate_leaderboard_row_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow policy_evaluator invariants and xp_velocity bounds [19.0, 140.0]."""
        gam_poev_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_poev_leader_issues.append("GAM-poev-05: missing leaderboard_row_id")
        if self.xp_velocity_poev < 19.0 or self.xp_velocity_poev > 140.0:
            gam_poev_leader_issues.append(f"GAM-poev-05: xp_velocity={self.xp_velocity_poev} outside [19.0, 140.0]")
        if self.gamification_poev_stage not in GAM_POLICY_EVALUATOR_STATES:
            gam_poev_leader_issues.append(f"GAM-poev-05: invalid stage {self.gamification_poev_stage}")
        return len(gam_poev_leader_issues) == 0, gam_poev_leader_issues


class GamificationPolicyEvaluatorLeaderboardRowProcessor:
    """Institutional Policy Evaluator processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 140
    GAM_LEADERBOARD_ROW_FACTOR = 1.02

    def __init__(self):
        self._gam_poev_leader_registry: Dict[str, GamificationPolicyEvaluatorLeaderboardRowRecord] = {}
        self._gam_poev_leader_audit: List[str] = []

    def upsert_leaderboard_row_poev(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationPolicyEvaluatorLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in policy_evaluator."""
        gam_poev_leader_rec = GamificationPolicyEvaluatorLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_poev_stage=stage,
            xp_velocity_poev=float(value),
        )
        self._gam_poev_leader_registry[rec_id] = gam_poev_leader_rec
        self._gam_poev_leader_audit.append(f"GAM:poev:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_poev_leader_rec

    def evaluate_leaderboard_row_cohort(self, gam_poev_leader_samples: List[float]) -> Dict[str, Any]:
        """Compute LeaderboardRow cohort dispersion and z-score outlier count."""
        if not gam_poev_leader_samples:
            return {"entity": "LeaderboardRow", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        gam_poev_leader_scaled = [round((v * self.GAM_LEADERBOARD_ROW_FACTOR) + 3.8, 4) for v in gam_poev_leader_samples]
        gam_poev_leader_n = len(gam_poev_leader_scaled)
        gam_poev_leader_mean = sum(gam_poev_leader_scaled) / float(gam_poev_leader_n)
        gam_poev_leader_var = sum((x - gam_poev_leader_mean) ** 2 for x in gam_poev_leader_scaled) / float(gam_poev_leader_n)
        gam_poev_leader_std = math.sqrt(gam_poev_leader_var) or 1e-6
        gam_poev_leader_outliers = sum(1 for x in gam_poev_leader_scaled if abs(x - gam_poev_leader_mean) > 2.0 * gam_poev_leader_std)
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "count": gam_poev_leader_n,
            "mean": round(gam_poev_leader_mean, 4),
            "std_dev": round(gam_poev_leader_std, 4),
            "outliers": gam_poev_leader_outliers,
        }

    def filter_leaderboard_row_above_poev(self, min_xp_velocity: float = 33.0) -> List[GamificationPolicyEvaluatorLeaderboardRowRecord]:
        """Return LeaderboardRow records in policy_evaluator where xp_velocity_poev >= threshold."""
        return [r for r in self._gam_poev_leader_registry.values() if r.xp_velocity_poev >= min_xp_velocity]

    def export_leaderboard_row_snapshot_poev(self) -> str:
        """Serialize LeaderboardRow policy_evaluator registry state as JSON snapshot."""
        gam_poev_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_poev_stage,
                "xp_velocity": r.xp_velocity_poev,
                "score": r.compute_leaderboard_row_score_poev(),
            }
            for r in self._gam_poev_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "policy_evaluator", "entity": "LeaderboardRow", "rows": gam_poev_leader_rows}, indent=2)

@dataclass
class GamificationPolicyEvaluatorQuestMilestoneRecord:
    """Institutional Policy Evaluator record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_poev_stage: str = "STREAKING"
    streak_days_poev: float = 8.0
    gam_poev_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "poev", "quest_milestone"])
    gam_poev_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_poev(self, weight: float = 1.19) -> float:
        """Evaluate poev weighted streak_days score for QuestMilestone."""
        gam_poev_quest__raw = (self.streak_days_poev * weight) + 3.0
        gam_poev_quest__clamped = max(5.0, min(169.0, gam_poev_quest__raw))
        return round(gam_poev_quest__clamped, 4)

    def validate_quest_milestone_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone policy_evaluator invariants and streak_days bounds [5.0, 169.0]."""
        gam_poev_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_poev_quest__issues.append("GAM-poev-06: missing quest_milestone_id")
        if self.streak_days_poev < 5.0 or self.streak_days_poev > 169.0:
            gam_poev_quest__issues.append(f"GAM-poev-06: streak_days={self.streak_days_poev} outside [5.0, 169.0]")
        if self.gamification_poev_stage not in GAM_POLICY_EVALUATOR_STATES:
            gam_poev_quest__issues.append(f"GAM-poev-06: invalid stage {self.gamification_poev_stage}")
        return len(gam_poev_quest__issues) == 0, gam_poev_quest__issues


class GamificationPolicyEvaluatorQuestMilestoneProcessor:
    """Institutional Policy Evaluator processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 169
    GAM_QUEST_MILESTONE_FACTOR = 1.19

    def __init__(self):
        self._gam_poev_quest__registry: Dict[str, GamificationPolicyEvaluatorQuestMilestoneRecord] = {}
        self._gam_poev_quest__audit: List[str] = []

    def upsert_quest_milestone_poev(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationPolicyEvaluatorQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in policy_evaluator."""
        gam_poev_quest__rec = GamificationPolicyEvaluatorQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_poev_stage=stage,
            streak_days_poev=float(value),
        )
        self._gam_poev_quest__registry[rec_id] = gam_poev_quest__rec
        self._gam_poev_quest__audit.append(f"GAM:poev:QuestMilestone:{rec_id}={value:.2f}")
        return gam_poev_quest__rec

    def smooth_quest_milestone_series(self, gam_poev_quest__series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over QuestMilestone streak_days time series."""
        if not gam_poev_quest__series:
            return {"entity": "QuestMilestone", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        gam_poev_quest__ema = gam_poev_quest__series[0] * self.GAM_QUEST_MILESTONE_FACTOR
        gam_poev_quest__prev = gam_poev_quest__ema
        for gam_poev_quest__pt in gam_poev_quest__series[1:]:
            gam_poev_quest__prev = gam_poev_quest__ema
            gam_poev_quest__adj = (gam_poev_quest__pt * self.GAM_QUEST_MILESTONE_FACTOR) + 3.0
            gam_poev_quest__ema = (alpha * gam_poev_quest__adj) + ((1.0 - alpha) * gam_poev_quest__ema)
        return {
            "entity": "QuestMilestone",
            "metric": "streak_days",
            "ema": round(gam_poev_quest__ema, 4),
            "slope": round(gam_poev_quest__ema - gam_poev_quest__prev, 4),
        }

    def filter_quest_milestone_above_poev(self, min_streak_days: float = 22.5) -> List[GamificationPolicyEvaluatorQuestMilestoneRecord]:
        """Return QuestMilestone records in policy_evaluator where streak_days_poev >= threshold."""
        return [r for r in self._gam_poev_quest__registry.values() if r.streak_days_poev >= min_streak_days]

    def export_quest_milestone_snapshot_poev(self) -> str:
        """Serialize QuestMilestone policy_evaluator registry state as JSON snapshot."""
        gam_poev_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_poev_stage,
                "streak_days": r.streak_days_poev,
                "score": r.compute_quest_milestone_score_poev(),
            }
            for r in self._gam_poev_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "policy_evaluator", "entity": "QuestMilestone", "rows": gam_poev_quest__rows}, indent=2)
