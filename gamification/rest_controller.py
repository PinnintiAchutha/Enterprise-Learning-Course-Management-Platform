"""Enterprise LMS Gamification: REST API Endpoint Controller.

Domain Code: GAM | Module: gamification.rest_controller
Implements request validation, route dispatch, and structured response envelopes for XpLedger, StreakTracker, and BadgeAward.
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

GAM_REST_CONTROLLER_VERSION = "2.6.0"
GAM_REST_CONTROLLER_SEED = 260
GAM_REST_CONTROLLER_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_REST_CONTROLLER_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationRestControllerDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.35
    streak_days: float = 2.0
    tier_progress: float = 90.0
    badge_rarity: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_rest_controller_260"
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

class GamificationRestControllerService:
    """Specialized REST API Endpoint Controller controller for Gamification (GAM)."""

    def __init__(self, capacity: int = 360):
        self.capacity = capacity
        self._gamification_rest_controller_items: Dict[str, GamificationRestControllerDescriptor] = {}
        self._gamification_rest_controller_events: List[str] = []

    def register_xp_ledger_gam(self, item: GamificationRestControllerDescriptor) -> GamificationRestControllerDescriptor:
        """Register XpLedger descriptor inside Gamification rest_controller."""
        uid = item.gamification_uid
        self._gamification_rest_controller_items[uid] = item
        self._gamification_rest_controller_events.append(f"GAM:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_streak_tracker_gam(self) -> Dict[str, Any]:
        """Summarize xp_velocity and streak_days across registered StreakTracker records."""
        items = list(self._gamification_rest_controller_items.values())
        if not items:
            return {"domain": "gamification", "archetype": "rest_controller", "count": 0, "xp_velocity_avg": 0.0}
        avg_m0 = sum(getattr(it, "xp_velocity", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "streak_days", 0.0) for it in items) / len(items)
        return {
            "domain": "gamification",
            "archetype": "rest_controller",
            "count": len(items),
            "xp_velocity_avg": round(avg_m0, 4),
            "streak_days_avg": round(avg_m1, 4),
        }

@dataclass
class GamificationRestControllerXpLedgerRecord:
    """REST API Endpoint Controller record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_reco_stage: str = "EARNED"
    xp_velocity_reco: float = 13.8
    gam_reco_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "reco", "xp_ledger"])
    gam_reco_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_reco(self, weight: float = 1.05) -> float:
        """Evaluate reco weighted xp_velocity score for XpLedger."""
        gam_reco_xp_led_raw = (self.xp_velocity_reco * weight) + 2.8
        gam_reco_xp_led_clamped = max(11.0, min(160.0, gam_reco_xp_led_raw))
        return round(gam_reco_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger rest_controller invariants and xp_velocity bounds [11.0, 160.0]."""
        gam_reco_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_reco_xp_led_issues.append("GAM-reco-01: missing xp_ledger_id")
        if self.xp_velocity_reco < 11.0 or self.xp_velocity_reco > 160.0:
            gam_reco_xp_led_issues.append(f"GAM-reco-01: xp_velocity={self.xp_velocity_reco} outside [11.0, 160.0]")
        if self.gamification_reco_stage not in GAM_REST_CONTROLLER_STATES:
            gam_reco_xp_led_issues.append(f"GAM-reco-01: invalid stage {self.gamification_reco_stage}")
        return len(gam_reco_xp_led_issues) == 0, gam_reco_xp_led_issues


class GamificationRestControllerXpLedgerProcessor:
    """REST API Endpoint Controller processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 160
    GAM_XP_LEDGER_FACTOR = 1.05

    def __init__(self):
        self._gam_reco_xp_led_registry: Dict[str, GamificationRestControllerXpLedgerRecord] = {}
        self._gam_reco_xp_led_audit: List[str] = []

    def upsert_xp_ledger_reco(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationRestControllerXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in rest_controller."""
        gam_reco_xp_led_rec = GamificationRestControllerXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_reco_stage=stage,
            xp_velocity_reco=float(value),
        )
        self._gam_reco_xp_led_registry[rec_id] = gam_reco_xp_led_rec
        self._gam_reco_xp_led_audit.append(f"GAM:reco:XpLedger:{rec_id}={value:.2f}")
        return gam_reco_xp_led_rec

    def entropy_xp_ledger_buckets(self, gam_reco_xp_led_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for XpLedger."""
        if not gam_reco_xp_led_points:
            return {"entity": "XpLedger", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        gam_reco_xp_led_lo, gam_reco_xp_led_hi = min(gam_reco_xp_led_points), max(gam_reco_xp_led_points)
        gam_reco_xp_led_span = (gam_reco_xp_led_hi - gam_reco_xp_led_lo) or 1.0
        gam_reco_xp_led_hist = [0] * bins
        for gam_reco_xp_led_p in gam_reco_xp_led_points:
            gam_reco_xp_led_bi = min(bins - 1, int(((gam_reco_xp_led_p - gam_reco_xp_led_lo) / gam_reco_xp_led_span) * bins))
            gam_reco_xp_led_hist[gam_reco_xp_led_bi] += 1
        gam_reco_xp_led_tot = float(len(gam_reco_xp_led_points))
        gam_reco_xp_led_ent = -sum((c / gam_reco_xp_led_tot) * math.log2(c / gam_reco_xp_led_tot) for c in gam_reco_xp_led_hist if c > 0)
        return {
            "entity": "XpLedger",
            "bins": gam_reco_xp_led_hist,
            "entropy": round(gam_reco_xp_led_ent, 4),
        }

    def filter_xp_ledger_above_reco(self, min_xp_velocity: float = 11.0) -> List[GamificationRestControllerXpLedgerRecord]:
        """Return XpLedger records in rest_controller where xp_velocity_reco >= threshold."""
        return [r for r in self._gam_reco_xp_led_registry.values() if r.xp_velocity_reco >= min_xp_velocity]

    def export_xp_ledger_snapshot_reco(self) -> str:
        """Serialize XpLedger rest_controller registry state as JSON snapshot."""
        gam_reco_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_reco_stage,
                "xp_velocity": r.xp_velocity_reco,
                "score": r.compute_xp_ledger_score_reco(),
            }
            for r in self._gam_reco_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "rest_controller", "entity": "XpLedger", "rows": gam_reco_xp_led_rows}, indent=2)

@dataclass
class GamificationRestControllerStreakTrackerRecord:
    """REST API Endpoint Controller record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_reco_stage: str = "STREAKING"
    streak_days_reco: float = 22.6
    gam_reco_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "reco", "streak_tracker"])
    gam_reco_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_reco(self, weight: float = 1.22) -> float:
        """Evaluate reco weighted streak_days score for StreakTracker."""
        gam_reco_streak_raw = (self.streak_days_reco * weight) + 0.6
        gam_reco_streak_clamped = max(22.0, min(189.0, gam_reco_streak_raw))
        return round(gam_reco_streak_clamped, 4)

    def validate_streak_tracker_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker rest_controller invariants and streak_days bounds [22.0, 189.0]."""
        gam_reco_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_reco_streak_issues.append("GAM-reco-02: missing streak_tracker_id")
        if self.streak_days_reco < 22.0 or self.streak_days_reco > 189.0:
            gam_reco_streak_issues.append(f"GAM-reco-02: streak_days={self.streak_days_reco} outside [22.0, 189.0]")
        if self.gamification_reco_stage not in GAM_REST_CONTROLLER_STATES:
            gam_reco_streak_issues.append(f"GAM-reco-02: invalid stage {self.gamification_reco_stage}")
        return len(gam_reco_streak_issues) == 0, gam_reco_streak_issues


class GamificationRestControllerStreakTrackerProcessor:
    """REST API Endpoint Controller processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 189
    GAM_STREAK_TRACKER_FACTOR = 1.22

    def __init__(self):
        self._gam_reco_streak_registry: Dict[str, GamificationRestControllerStreakTrackerRecord] = {}
        self._gam_reco_streak_audit: List[str] = []

    def upsert_streak_tracker_reco(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationRestControllerStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in rest_controller."""
        gam_reco_streak_rec = GamificationRestControllerStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_reco_stage=stage,
            streak_days_reco=float(value),
        )
        self._gam_reco_streak_registry[rec_id] = gam_reco_streak_rec
        self._gam_reco_streak_audit.append(f"GAM:reco:StreakTracker:{rec_id}={value:.2f}")
        return gam_reco_streak_rec

    def evaluate_streak_tracker_cohort(self, gam_reco_streak_samples: List[float]) -> Dict[str, Any]:
        """Compute StreakTracker cohort dispersion and z-score outlier count."""
        if not gam_reco_streak_samples:
            return {"entity": "StreakTracker", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        gam_reco_streak_scaled = [round((v * self.GAM_STREAK_TRACKER_FACTOR) + 0.6, 4) for v in gam_reco_streak_samples]
        gam_reco_streak_n = len(gam_reco_streak_scaled)
        gam_reco_streak_mean = sum(gam_reco_streak_scaled) / float(gam_reco_streak_n)
        gam_reco_streak_var = sum((x - gam_reco_streak_mean) ** 2 for x in gam_reco_streak_scaled) / float(gam_reco_streak_n)
        gam_reco_streak_std = math.sqrt(gam_reco_streak_var) or 1e-6
        gam_reco_streak_outliers = sum(1 for x in gam_reco_streak_scaled if abs(x - gam_reco_streak_mean) > 2.0 * gam_reco_streak_std)
        return {
            "entity": "StreakTracker",
            "metric": "streak_days",
            "count": gam_reco_streak_n,
            "mean": round(gam_reco_streak_mean, 4),
            "std_dev": round(gam_reco_streak_std, 4),
            "outliers": gam_reco_streak_outliers,
        }

    def filter_streak_tracker_above_reco(self, min_streak_days: float = 25.5) -> List[GamificationRestControllerStreakTrackerRecord]:
        """Return StreakTracker records in rest_controller where streak_days_reco >= threshold."""
        return [r for r in self._gam_reco_streak_registry.values() if r.streak_days_reco >= min_streak_days]

    def export_streak_tracker_snapshot_reco(self) -> str:
        """Serialize StreakTracker rest_controller registry state as JSON snapshot."""
        gam_reco_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_reco_stage,
                "streak_days": r.streak_days_reco,
                "score": r.compute_streak_tracker_score_reco(),
            }
            for r in self._gam_reco_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "rest_controller", "entity": "StreakTracker", "rows": gam_reco_streak_rows}, indent=2)

@dataclass
class GamificationRestControllerBadgeAwardRecord:
    """REST API Endpoint Controller record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_reco_stage: str = "PROMOTED"
    tier_progress_reco: float = 11.1
    gam_reco_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "reco", "badge_award"])
    gam_reco_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_reco(self, weight: float = 1.39) -> float:
        """Evaluate reco weighted tier_progress score for BadgeAward."""
        gam_reco_badge__raw = (self.tier_progress_reco * weight) + 3.1
        gam_reco_badge__clamped = max(8.0, min(68.0, gam_reco_badge__raw))
        return round(gam_reco_badge__clamped, 4)

    def validate_badge_award_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward rest_controller invariants and tier_progress bounds [8.0, 68.0]."""
        gam_reco_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_reco_badge__issues.append("GAM-reco-03: missing badge_award_id")
        if self.tier_progress_reco < 8.0 or self.tier_progress_reco > 68.0:
            gam_reco_badge__issues.append(f"GAM-reco-03: tier_progress={self.tier_progress_reco} outside [8.0, 68.0]")
        if self.gamification_reco_stage not in GAM_REST_CONTROLLER_STATES:
            gam_reco_badge__issues.append(f"GAM-reco-03: invalid stage {self.gamification_reco_stage}")
        return len(gam_reco_badge__issues) == 0, gam_reco_badge__issues


class GamificationRestControllerBadgeAwardProcessor:
    """REST API Endpoint Controller processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 68
    GAM_BADGE_AWARD_FACTOR = 1.39

    def __init__(self):
        self._gam_reco_badge__registry: Dict[str, GamificationRestControllerBadgeAwardRecord] = {}
        self._gam_reco_badge__audit: List[str] = []

    def upsert_badge_award_reco(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationRestControllerBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in rest_controller."""
        gam_reco_badge__rec = GamificationRestControllerBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_reco_stage=stage,
            tier_progress_reco=float(value),
        )
        self._gam_reco_badge__registry[rec_id] = gam_reco_badge__rec
        self._gam_reco_badge__audit.append(f"GAM:reco:BadgeAward:{rec_id}={value:.2f}")
        return gam_reco_badge__rec

    def smooth_badge_award_series(self, gam_reco_badge__series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over BadgeAward tier_progress time series."""
        if not gam_reco_badge__series:
            return {"entity": "BadgeAward", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        gam_reco_badge__ema = gam_reco_badge__series[0] * self.GAM_BADGE_AWARD_FACTOR
        gam_reco_badge__prev = gam_reco_badge__ema
        for gam_reco_badge__pt in gam_reco_badge__series[1:]:
            gam_reco_badge__prev = gam_reco_badge__ema
            gam_reco_badge__adj = (gam_reco_badge__pt * self.GAM_BADGE_AWARD_FACTOR) + 3.1
            gam_reco_badge__ema = (alpha * gam_reco_badge__adj) + ((1.0 - alpha) * gam_reco_badge__ema)
        return {
            "entity": "BadgeAward",
            "metric": "tier_progress",
            "ema": round(gam_reco_badge__ema, 4),
            "slope": round(gam_reco_badge__ema - gam_reco_badge__prev, 4),
        }

    def filter_badge_award_above_reco(self, min_tier_progress: float = 15.0) -> List[GamificationRestControllerBadgeAwardRecord]:
        """Return BadgeAward records in rest_controller where tier_progress_reco >= threshold."""
        return [r for r in self._gam_reco_badge__registry.values() if r.tier_progress_reco >= min_tier_progress]

    def export_badge_award_snapshot_reco(self) -> str:
        """Serialize BadgeAward rest_controller registry state as JSON snapshot."""
        gam_reco_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_reco_stage,
                "tier_progress": r.tier_progress_reco,
                "score": r.compute_badge_award_score_reco(),
            }
            for r in self._gam_reco_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "rest_controller", "entity": "BadgeAward", "rows": gam_reco_badge__rows}, indent=2)

@dataclass
class GamificationRestControllerTierThresholdRecord:
    """REST API Endpoint Controller record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_reco_stage: str = "CLAIMED"
    badge_rarity_reco: float = 19.9
    gam_reco_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "reco", "tier_threshold"])
    gam_reco_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_reco(self, weight: float = 1.56) -> float:
        """Evaluate reco weighted badge_rarity score for TierThreshold."""
        gam_reco_tier_t_raw = (self.badge_rarity_reco * weight) + 0.9
        gam_reco_tier_t_clamped = max(19.0, min(97.0, gam_reco_tier_t_raw))
        return round(gam_reco_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold rest_controller invariants and badge_rarity bounds [19.0, 97.0]."""
        gam_reco_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_reco_tier_t_issues.append("GAM-reco-04: missing tier_threshold_id")
        if self.badge_rarity_reco < 19.0 or self.badge_rarity_reco > 97.0:
            gam_reco_tier_t_issues.append(f"GAM-reco-04: badge_rarity={self.badge_rarity_reco} outside [19.0, 97.0]")
        if self.gamification_reco_stage not in GAM_REST_CONTROLLER_STATES:
            gam_reco_tier_t_issues.append(f"GAM-reco-04: invalid stage {self.gamification_reco_stage}")
        return len(gam_reco_tier_t_issues) == 0, gam_reco_tier_t_issues


class GamificationRestControllerTierThresholdProcessor:
    """REST API Endpoint Controller processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 97
    GAM_TIER_THRESHOLD_FACTOR = 1.56

    def __init__(self):
        self._gam_reco_tier_t_registry: Dict[str, GamificationRestControllerTierThresholdRecord] = {}
        self._gam_reco_tier_t_audit: List[str] = []

    def upsert_tier_threshold_reco(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationRestControllerTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in rest_controller."""
        gam_reco_tier_t_rec = GamificationRestControllerTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_reco_stage=stage,
            badge_rarity_reco=float(value),
        )
        self._gam_reco_tier_t_registry[rec_id] = gam_reco_tier_t_rec
        self._gam_reco_tier_t_audit.append(f"GAM:reco:TierThreshold:{rec_id}={value:.2f}")
        return gam_reco_tier_t_rec

    def quantiles_tier_threshold_band(self, gam_reco_tier_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TierThreshold badge_rarity."""
        if not gam_reco_tier_t_values:
            return {"entity": "TierThreshold", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_reco_tier_t_sorted = sorted(round(v * self.GAM_TIER_THRESHOLD_FACTOR + 0.9, 4) for v in gam_reco_tier_t_values)
        gam_reco_tier_t_k = len(gam_reco_tier_t_sorted) - 1
        gam_reco_tier_t_p25 = gam_reco_tier_t_sorted[int(0.25 * gam_reco_tier_t_k)]
        gam_reco_tier_t_p50 = gam_reco_tier_t_sorted[int(0.50 * gam_reco_tier_t_k)]
        gam_reco_tier_t_p90 = gam_reco_tier_t_sorted[int(0.90 * gam_reco_tier_t_k)]
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "p25": gam_reco_tier_t_p25,
            "p50": gam_reco_tier_t_p50,
            "p90": gam_reco_tier_t_p90,
        }

    def filter_tier_threshold_above_reco(self, min_badge_rarity: float = 29.5) -> List[GamificationRestControllerTierThresholdRecord]:
        """Return TierThreshold records in rest_controller where badge_rarity_reco >= threshold."""
        return [r for r in self._gam_reco_tier_t_registry.values() if r.badge_rarity_reco >= min_badge_rarity]

    def export_tier_threshold_snapshot_reco(self) -> str:
        """Serialize TierThreshold rest_controller registry state as JSON snapshot."""
        gam_reco_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_reco_stage,
                "badge_rarity": r.badge_rarity_reco,
                "score": r.compute_tier_threshold_score_reco(),
            }
            for r in self._gam_reco_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "rest_controller", "entity": "TierThreshold", "rows": gam_reco_tier_t_rows}, indent=2)

@dataclass
class GamificationRestControllerLeaderboardRowRecord:
    """REST API Endpoint Controller record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_reco_stage: str = "EARNED"
    xp_velocity_reco: float = 8.4
    gam_reco_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "reco", "leaderboard_row"])
    gam_reco_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_reco(self, weight: float = 1.73) -> float:
        """Evaluate reco weighted xp_velocity score for LeaderboardRow."""
        gam_reco_leader_raw = (self.xp_velocity_reco * weight) + 3.4
        gam_reco_leader_clamped = max(5.0, min(126.0, gam_reco_leader_raw))
        return round(gam_reco_leader_clamped, 4)

    def validate_leaderboard_row_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow rest_controller invariants and xp_velocity bounds [5.0, 126.0]."""
        gam_reco_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_reco_leader_issues.append("GAM-reco-05: missing leaderboard_row_id")
        if self.xp_velocity_reco < 5.0 or self.xp_velocity_reco > 126.0:
            gam_reco_leader_issues.append(f"GAM-reco-05: xp_velocity={self.xp_velocity_reco} outside [5.0, 126.0]")
        if self.gamification_reco_stage not in GAM_REST_CONTROLLER_STATES:
            gam_reco_leader_issues.append(f"GAM-reco-05: invalid stage {self.gamification_reco_stage}")
        return len(gam_reco_leader_issues) == 0, gam_reco_leader_issues


class GamificationRestControllerLeaderboardRowProcessor:
    """REST API Endpoint Controller processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 126
    GAM_LEADERBOARD_ROW_FACTOR = 1.73

    def __init__(self):
        self._gam_reco_leader_registry: Dict[str, GamificationRestControllerLeaderboardRowRecord] = {}
        self._gam_reco_leader_audit: List[str] = []

    def upsert_leaderboard_row_reco(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationRestControllerLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in rest_controller."""
        gam_reco_leader_rec = GamificationRestControllerLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_reco_stage=stage,
            xp_velocity_reco=float(value),
        )
        self._gam_reco_leader_registry[rec_id] = gam_reco_leader_rec
        self._gam_reco_leader_audit.append(f"GAM:reco:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_reco_leader_rec

    def audit_leaderboard_row_drift(self, gam_reco_leader_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LeaderboardRow threshold drift and integrity digest."""
        gam_reco_leader_breaches = [x for x in gam_reco_leader_obs if x < 5.0 or x > 126.0]
        gam_reco_leader_digest_src = f"GAM:reco:LeaderboardRow:{len(gam_reco_leader_obs)}:{len(gam_reco_leader_breaches)}"
        gam_reco_leader_digest = hashlib.sha256(gam_reco_leader_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_reco_leader_ratio = round(len(gam_reco_leader_breaches) / float(len(gam_reco_leader_obs)), 4) if gam_reco_leader_obs else 0.0
        return {
            "entity": "LeaderboardRow",
            "total": len(gam_reco_leader_obs),
            "breaches": len(gam_reco_leader_breaches),
            "breach_ratio": gam_reco_leader_ratio,
            "digest": gam_reco_leader_digest,
        }

    def filter_leaderboard_row_above_reco(self, min_xp_velocity: float = 19.0) -> List[GamificationRestControllerLeaderboardRowRecord]:
        """Return LeaderboardRow records in rest_controller where xp_velocity_reco >= threshold."""
        return [r for r in self._gam_reco_leader_registry.values() if r.xp_velocity_reco >= min_xp_velocity]

    def export_leaderboard_row_snapshot_reco(self) -> str:
        """Serialize LeaderboardRow rest_controller registry state as JSON snapshot."""
        gam_reco_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_reco_stage,
                "xp_velocity": r.xp_velocity_reco,
                "score": r.compute_leaderboard_row_score_reco(),
            }
            for r in self._gam_reco_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "rest_controller", "entity": "LeaderboardRow", "rows": gam_reco_leader_rows}, indent=2)

@dataclass
class GamificationRestControllerQuestMilestoneRecord:
    """REST API Endpoint Controller record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_reco_stage: str = "STREAKING"
    streak_days_reco: float = 17.2
    gam_reco_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "reco", "quest_milestone"])
    gam_reco_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_reco(self, weight: float = 1.05) -> float:
        """Evaluate reco weighted streak_days score for QuestMilestone."""
        gam_reco_quest__raw = (self.streak_days_reco * weight) + 1.2
        gam_reco_quest__clamped = max(16.0, min(155.0, gam_reco_quest__raw))
        return round(gam_reco_quest__clamped, 4)

    def validate_quest_milestone_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone rest_controller invariants and streak_days bounds [16.0, 155.0]."""
        gam_reco_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_reco_quest__issues.append("GAM-reco-06: missing quest_milestone_id")
        if self.streak_days_reco < 16.0 or self.streak_days_reco > 155.0:
            gam_reco_quest__issues.append(f"GAM-reco-06: streak_days={self.streak_days_reco} outside [16.0, 155.0]")
        if self.gamification_reco_stage not in GAM_REST_CONTROLLER_STATES:
            gam_reco_quest__issues.append(f"GAM-reco-06: invalid stage {self.gamification_reco_stage}")
        return len(gam_reco_quest__issues) == 0, gam_reco_quest__issues


class GamificationRestControllerQuestMilestoneProcessor:
    """REST API Endpoint Controller processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 155
    GAM_QUEST_MILESTONE_FACTOR = 1.05

    def __init__(self):
        self._gam_reco_quest__registry: Dict[str, GamificationRestControllerQuestMilestoneRecord] = {}
        self._gam_reco_quest__audit: List[str] = []

    def upsert_quest_milestone_reco(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationRestControllerQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in rest_controller."""
        gam_reco_quest__rec = GamificationRestControllerQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_reco_stage=stage,
            streak_days_reco=float(value),
        )
        self._gam_reco_quest__registry[rec_id] = gam_reco_quest__rec
        self._gam_reco_quest__audit.append(f"GAM:reco:QuestMilestone:{rec_id}={value:.2f}")
        return gam_reco_quest__rec

    def entropy_quest_milestone_buckets(self, gam_reco_quest__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QuestMilestone."""
        if not gam_reco_quest__points:
            return {"entity": "QuestMilestone", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        gam_reco_quest__lo, gam_reco_quest__hi = min(gam_reco_quest__points), max(gam_reco_quest__points)
        gam_reco_quest__span = (gam_reco_quest__hi - gam_reco_quest__lo) or 1.0
        gam_reco_quest__hist = [0] * bins
        for gam_reco_quest__p in gam_reco_quest__points:
            gam_reco_quest__bi = min(bins - 1, int(((gam_reco_quest__p - gam_reco_quest__lo) / gam_reco_quest__span) * bins))
            gam_reco_quest__hist[gam_reco_quest__bi] += 1
        gam_reco_quest__tot = float(len(gam_reco_quest__points))
        gam_reco_quest__ent = -sum((c / gam_reco_quest__tot) * math.log2(c / gam_reco_quest__tot) for c in gam_reco_quest__hist if c > 0)
        return {
            "entity": "QuestMilestone",
            "bins": gam_reco_quest__hist,
            "entropy": round(gam_reco_quest__ent, 4),
        }

    def filter_quest_milestone_above_reco(self, min_streak_days: float = 33.5) -> List[GamificationRestControllerQuestMilestoneRecord]:
        """Return QuestMilestone records in rest_controller where streak_days_reco >= threshold."""
        return [r for r in self._gam_reco_quest__registry.values() if r.streak_days_reco >= min_streak_days]

    def export_quest_milestone_snapshot_reco(self) -> str:
        """Serialize QuestMilestone rest_controller registry state as JSON snapshot."""
        gam_reco_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_reco_stage,
                "streak_days": r.streak_days_reco,
                "score": r.compute_quest_milestone_score_reco(),
            }
            for r in self._gam_reco_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "rest_controller", "entity": "QuestMilestone", "rows": gam_reco_quest__rows}, indent=2)
