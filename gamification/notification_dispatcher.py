"""Enterprise LMS Gamification: Alert & Notification Dispatcher.

Domain Code: GAM | Module: gamification.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for XpLedger, StreakTracker, and BadgeAward.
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

GAM_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
GAM_NOTIFICATION_DISPATCHER_SEED = 316
GAM_NOTIFICATION_DISPATCHER_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_NOTIFICATION_DISPATCHER_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationNotificationDispatcherDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.41
    streak_days: float = 1.8
    tier_progress: float = 56.0
    badge_rarity: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_notification_dispatcher_316"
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

class GamificationNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Gamification (GAM)."""

    def __init__(self, capacity: int = 416):
        self.capacity = capacity
        self._gamification_notification_dispatcher_items: Dict[str, GamificationNotificationDispatcherDescriptor] = {}
        self._gamification_notification_dispatcher_events: List[str] = []

    def register_xp_ledger_gam(self, item: GamificationNotificationDispatcherDescriptor) -> GamificationNotificationDispatcherDescriptor:
        """Register XpLedger descriptor inside Gamification notification_dispatcher."""
        uid = item.gamification_uid
        self._gamification_notification_dispatcher_items[uid] = item
        self._gamification_notification_dispatcher_events.append(f"GAM:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_streak_tracker_gam(self) -> Dict[str, Any]:
        """Summarize xp_velocity and streak_days across registered StreakTracker records."""
        items = list(self._gamification_notification_dispatcher_items.values())
        if not items:
            return {"domain": "gamification", "archetype": "notification_dispatcher", "count": 0, "xp_velocity_avg": 0.0}
        avg_m0 = sum(getattr(it, "xp_velocity", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "streak_days", 0.0) for it in items) / len(items)
        return {
            "domain": "gamification",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "xp_velocity_avg": round(avg_m0, 4),
            "streak_days_avg": round(avg_m1, 4),
        }

@dataclass
class GamificationNotificationDispatcherXpLedgerRecord:
    """Alert & Notification Dispatcher record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_nodi_stage: str = "EARNED"
    xp_velocity_nodi: float = 17.8
    gam_nodi_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "nodi", "xp_ledger"])
    gam_nodi_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_nodi(self, weight: float = 1.61) -> float:
        """Evaluate nodi weighted xp_velocity score for XpLedger."""
        gam_nodi_xp_led_raw = (self.xp_velocity_nodi * weight) + 0.8
        gam_nodi_xp_led_clamped = max(17.0, min(66.0, gam_nodi_xp_led_raw))
        return round(gam_nodi_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger notification_dispatcher invariants and xp_velocity bounds [17.0, 66.0]."""
        gam_nodi_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_nodi_xp_led_issues.append("GAM-nodi-01: missing xp_ledger_id")
        if self.xp_velocity_nodi < 17.0 or self.xp_velocity_nodi > 66.0:
            gam_nodi_xp_led_issues.append(f"GAM-nodi-01: xp_velocity={self.xp_velocity_nodi} outside [17.0, 66.0]")
        if self.gamification_nodi_stage not in GAM_NOTIFICATION_DISPATCHER_STATES:
            gam_nodi_xp_led_issues.append(f"GAM-nodi-01: invalid stage {self.gamification_nodi_stage}")
        return len(gam_nodi_xp_led_issues) == 0, gam_nodi_xp_led_issues


class GamificationNotificationDispatcherXpLedgerProcessor:
    """Alert & Notification Dispatcher processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 66
    GAM_XP_LEDGER_FACTOR = 1.61

    def __init__(self):
        self._gam_nodi_xp_led_registry: Dict[str, GamificationNotificationDispatcherXpLedgerRecord] = {}
        self._gam_nodi_xp_led_audit: List[str] = []

    def upsert_xp_ledger_nodi(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationNotificationDispatcherXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in notification_dispatcher."""
        gam_nodi_xp_led_rec = GamificationNotificationDispatcherXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_nodi_stage=stage,
            xp_velocity_nodi=float(value),
        )
        self._gam_nodi_xp_led_registry[rec_id] = gam_nodi_xp_led_rec
        self._gam_nodi_xp_led_audit.append(f"GAM:nodi:XpLedger:{rec_id}={value:.2f}")
        return gam_nodi_xp_led_rec

    def quantiles_xp_ledger_band(self, gam_nodi_xp_led_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for XpLedger xp_velocity."""
        if not gam_nodi_xp_led_values:
            return {"entity": "XpLedger", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_nodi_xp_led_sorted = sorted(round(v * self.GAM_XP_LEDGER_FACTOR + 0.8, 4) for v in gam_nodi_xp_led_values)
        gam_nodi_xp_led_k = len(gam_nodi_xp_led_sorted) - 1
        gam_nodi_xp_led_p25 = gam_nodi_xp_led_sorted[int(0.25 * gam_nodi_xp_led_k)]
        gam_nodi_xp_led_p50 = gam_nodi_xp_led_sorted[int(0.50 * gam_nodi_xp_led_k)]
        gam_nodi_xp_led_p90 = gam_nodi_xp_led_sorted[int(0.90 * gam_nodi_xp_led_k)]
        return {
            "entity": "XpLedger",
            "metric": "xp_velocity",
            "p25": gam_nodi_xp_led_p25,
            "p50": gam_nodi_xp_led_p50,
            "p90": gam_nodi_xp_led_p90,
        }

    def filter_xp_ledger_above_nodi(self, min_xp_velocity: float = 17.0) -> List[GamificationNotificationDispatcherXpLedgerRecord]:
        """Return XpLedger records in notification_dispatcher where xp_velocity_nodi >= threshold."""
        return [r for r in self._gam_nodi_xp_led_registry.values() if r.xp_velocity_nodi >= min_xp_velocity]

    def export_xp_ledger_snapshot_nodi(self) -> str:
        """Serialize XpLedger notification_dispatcher registry state as JSON snapshot."""
        gam_nodi_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_nodi_stage,
                "xp_velocity": r.xp_velocity_nodi,
                "score": r.compute_xp_ledger_score_nodi(),
            }
            for r in self._gam_nodi_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "notification_dispatcher", "entity": "XpLedger", "rows": gam_nodi_xp_led_rows}, indent=2)

@dataclass
class GamificationNotificationDispatcherStreakTrackerRecord:
    """Alert & Notification Dispatcher record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_nodi_stage: str = "STREAKING"
    streak_days_nodi: float = 7.2
    gam_nodi_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "nodi", "streak_tracker"])
    gam_nodi_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_nodi(self, weight: float = 1.78) -> float:
        """Evaluate nodi weighted streak_days score for StreakTracker."""
        gam_nodi_streak_raw = (self.streak_days_nodi * weight) + 4.2
        gam_nodi_streak_clamped = max(3.0, min(95.0, gam_nodi_streak_raw))
        return round(gam_nodi_streak_clamped, 4)

    def validate_streak_tracker_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker notification_dispatcher invariants and streak_days bounds [3.0, 95.0]."""
        gam_nodi_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_nodi_streak_issues.append("GAM-nodi-02: missing streak_tracker_id")
        if self.streak_days_nodi < 3.0 or self.streak_days_nodi > 95.0:
            gam_nodi_streak_issues.append(f"GAM-nodi-02: streak_days={self.streak_days_nodi} outside [3.0, 95.0]")
        if self.gamification_nodi_stage not in GAM_NOTIFICATION_DISPATCHER_STATES:
            gam_nodi_streak_issues.append(f"GAM-nodi-02: invalid stage {self.gamification_nodi_stage}")
        return len(gam_nodi_streak_issues) == 0, gam_nodi_streak_issues


class GamificationNotificationDispatcherStreakTrackerProcessor:
    """Alert & Notification Dispatcher processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 95
    GAM_STREAK_TRACKER_FACTOR = 1.78

    def __init__(self):
        self._gam_nodi_streak_registry: Dict[str, GamificationNotificationDispatcherStreakTrackerRecord] = {}
        self._gam_nodi_streak_audit: List[str] = []

    def upsert_streak_tracker_nodi(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationNotificationDispatcherStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in notification_dispatcher."""
        gam_nodi_streak_rec = GamificationNotificationDispatcherStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_nodi_stage=stage,
            streak_days_nodi=float(value),
        )
        self._gam_nodi_streak_registry[rec_id] = gam_nodi_streak_rec
        self._gam_nodi_streak_audit.append(f"GAM:nodi:StreakTracker:{rec_id}={value:.2f}")
        return gam_nodi_streak_rec

    def audit_streak_tracker_drift(self, gam_nodi_streak_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StreakTracker threshold drift and integrity digest."""
        gam_nodi_streak_breaches = [x for x in gam_nodi_streak_obs if x < 3.0 or x > 95.0]
        gam_nodi_streak_digest_src = f"GAM:nodi:StreakTracker:{len(gam_nodi_streak_obs)}:{len(gam_nodi_streak_breaches)}"
        gam_nodi_streak_digest = hashlib.sha256(gam_nodi_streak_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_nodi_streak_ratio = round(len(gam_nodi_streak_breaches) / float(len(gam_nodi_streak_obs)), 4) if gam_nodi_streak_obs else 0.0
        return {
            "entity": "StreakTracker",
            "total": len(gam_nodi_streak_obs),
            "breaches": len(gam_nodi_streak_breaches),
            "breach_ratio": gam_nodi_streak_ratio,
            "digest": gam_nodi_streak_digest,
        }

    def filter_streak_tracker_above_nodi(self, min_streak_days: float = 6.5) -> List[GamificationNotificationDispatcherStreakTrackerRecord]:
        """Return StreakTracker records in notification_dispatcher where streak_days_nodi >= threshold."""
        return [r for r in self._gam_nodi_streak_registry.values() if r.streak_days_nodi >= min_streak_days]

    def export_streak_tracker_snapshot_nodi(self) -> str:
        """Serialize StreakTracker notification_dispatcher registry state as JSON snapshot."""
        gam_nodi_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_nodi_stage,
                "streak_days": r.streak_days_nodi,
                "score": r.compute_streak_tracker_score_nodi(),
            }
            for r in self._gam_nodi_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "notification_dispatcher", "entity": "StreakTracker", "rows": gam_nodi_streak_rows}, indent=2)

@dataclass
class GamificationNotificationDispatcherBadgeAwardRecord:
    """Alert & Notification Dispatcher record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_nodi_stage: str = "PROMOTED"
    tier_progress_nodi: float = 16.9
    gam_nodi_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "nodi", "badge_award"])
    gam_nodi_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_nodi(self, weight: float = 1.1) -> float:
        """Evaluate nodi weighted tier_progress score for BadgeAward."""
        gam_nodi_badge__raw = (self.tier_progress_nodi * weight) + 2.9
        gam_nodi_badge__clamped = max(14.0, min(124.0, gam_nodi_badge__raw))
        return round(gam_nodi_badge__clamped, 4)

    def validate_badge_award_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward notification_dispatcher invariants and tier_progress bounds [14.0, 124.0]."""
        gam_nodi_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_nodi_badge__issues.append("GAM-nodi-03: missing badge_award_id")
        if self.tier_progress_nodi < 14.0 or self.tier_progress_nodi > 124.0:
            gam_nodi_badge__issues.append(f"GAM-nodi-03: tier_progress={self.tier_progress_nodi} outside [14.0, 124.0]")
        if self.gamification_nodi_stage not in GAM_NOTIFICATION_DISPATCHER_STATES:
            gam_nodi_badge__issues.append(f"GAM-nodi-03: invalid stage {self.gamification_nodi_stage}")
        return len(gam_nodi_badge__issues) == 0, gam_nodi_badge__issues


class GamificationNotificationDispatcherBadgeAwardProcessor:
    """Alert & Notification Dispatcher processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 124
    GAM_BADGE_AWARD_FACTOR = 1.1

    def __init__(self):
        self._gam_nodi_badge__registry: Dict[str, GamificationNotificationDispatcherBadgeAwardRecord] = {}
        self._gam_nodi_badge__audit: List[str] = []

    def upsert_badge_award_nodi(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationNotificationDispatcherBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in notification_dispatcher."""
        gam_nodi_badge__rec = GamificationNotificationDispatcherBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_nodi_stage=stage,
            tier_progress_nodi=float(value),
        )
        self._gam_nodi_badge__registry[rec_id] = gam_nodi_badge__rec
        self._gam_nodi_badge__audit.append(f"GAM:nodi:BadgeAward:{rec_id}={value:.2f}")
        return gam_nodi_badge__rec

    def entropy_badge_award_buckets(self, gam_nodi_badge__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BadgeAward."""
        if not gam_nodi_badge__points:
            return {"entity": "BadgeAward", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        gam_nodi_badge__lo, gam_nodi_badge__hi = min(gam_nodi_badge__points), max(gam_nodi_badge__points)
        gam_nodi_badge__span = (gam_nodi_badge__hi - gam_nodi_badge__lo) or 1.0
        gam_nodi_badge__hist = [0] * bins
        for gam_nodi_badge__p in gam_nodi_badge__points:
            gam_nodi_badge__bi = min(bins - 1, int(((gam_nodi_badge__p - gam_nodi_badge__lo) / gam_nodi_badge__span) * bins))
            gam_nodi_badge__hist[gam_nodi_badge__bi] += 1
        gam_nodi_badge__tot = float(len(gam_nodi_badge__points))
        gam_nodi_badge__ent = -sum((c / gam_nodi_badge__tot) * math.log2(c / gam_nodi_badge__tot) for c in gam_nodi_badge__hist if c > 0)
        return {
            "entity": "BadgeAward",
            "bins": gam_nodi_badge__hist,
            "entropy": round(gam_nodi_badge__ent, 4),
        }

    def filter_badge_award_above_nodi(self, min_tier_progress: float = 21.0) -> List[GamificationNotificationDispatcherBadgeAwardRecord]:
        """Return BadgeAward records in notification_dispatcher where tier_progress_nodi >= threshold."""
        return [r for r in self._gam_nodi_badge__registry.values() if r.tier_progress_nodi >= min_tier_progress]

    def export_badge_award_snapshot_nodi(self) -> str:
        """Serialize BadgeAward notification_dispatcher registry state as JSON snapshot."""
        gam_nodi_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_nodi_stage,
                "tier_progress": r.tier_progress_nodi,
                "score": r.compute_badge_award_score_nodi(),
            }
            for r in self._gam_nodi_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "notification_dispatcher", "entity": "BadgeAward", "rows": gam_nodi_badge__rows}, indent=2)

@dataclass
class GamificationNotificationDispatcherTierThresholdRecord:
    """Alert & Notification Dispatcher record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_nodi_stage: str = "CLAIMED"
    badge_rarity_nodi: float = 26.6
    gam_nodi_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "nodi", "tier_threshold"])
    gam_nodi_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_nodi(self, weight: float = 1.27) -> float:
        """Evaluate nodi weighted badge_rarity score for TierThreshold."""
        gam_nodi_tier_t_raw = (self.badge_rarity_nodi * weight) + 1.6
        gam_nodi_tier_t_clamped = max(25.0, min(153.0, gam_nodi_tier_t_raw))
        return round(gam_nodi_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold notification_dispatcher invariants and badge_rarity bounds [25.0, 153.0]."""
        gam_nodi_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_nodi_tier_t_issues.append("GAM-nodi-04: missing tier_threshold_id")
        if self.badge_rarity_nodi < 25.0 or self.badge_rarity_nodi > 153.0:
            gam_nodi_tier_t_issues.append(f"GAM-nodi-04: badge_rarity={self.badge_rarity_nodi} outside [25.0, 153.0]")
        if self.gamification_nodi_stage not in GAM_NOTIFICATION_DISPATCHER_STATES:
            gam_nodi_tier_t_issues.append(f"GAM-nodi-04: invalid stage {self.gamification_nodi_stage}")
        return len(gam_nodi_tier_t_issues) == 0, gam_nodi_tier_t_issues


class GamificationNotificationDispatcherTierThresholdProcessor:
    """Alert & Notification Dispatcher processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 153
    GAM_TIER_THRESHOLD_FACTOR = 1.27

    def __init__(self):
        self._gam_nodi_tier_t_registry: Dict[str, GamificationNotificationDispatcherTierThresholdRecord] = {}
        self._gam_nodi_tier_t_audit: List[str] = []

    def upsert_tier_threshold_nodi(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationNotificationDispatcherTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in notification_dispatcher."""
        gam_nodi_tier_t_rec = GamificationNotificationDispatcherTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_nodi_stage=stage,
            badge_rarity_nodi=float(value),
        )
        self._gam_nodi_tier_t_registry[rec_id] = gam_nodi_tier_t_rec
        self._gam_nodi_tier_t_audit.append(f"GAM:nodi:TierThreshold:{rec_id}={value:.2f}")
        return gam_nodi_tier_t_rec

    def evaluate_tier_threshold_cohort(self, gam_nodi_tier_t_samples: List[float]) -> Dict[str, Any]:
        """Compute TierThreshold cohort dispersion and z-score outlier count."""
        if not gam_nodi_tier_t_samples:
            return {"entity": "TierThreshold", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        gam_nodi_tier_t_scaled = [round((v * self.GAM_TIER_THRESHOLD_FACTOR) + 1.6, 4) for v in gam_nodi_tier_t_samples]
        gam_nodi_tier_t_n = len(gam_nodi_tier_t_scaled)
        gam_nodi_tier_t_mean = sum(gam_nodi_tier_t_scaled) / float(gam_nodi_tier_t_n)
        gam_nodi_tier_t_var = sum((x - gam_nodi_tier_t_mean) ** 2 for x in gam_nodi_tier_t_scaled) / float(gam_nodi_tier_t_n)
        gam_nodi_tier_t_std = math.sqrt(gam_nodi_tier_t_var) or 1e-6
        gam_nodi_tier_t_outliers = sum(1 for x in gam_nodi_tier_t_scaled if abs(x - gam_nodi_tier_t_mean) > 2.0 * gam_nodi_tier_t_std)
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "count": gam_nodi_tier_t_n,
            "mean": round(gam_nodi_tier_t_mean, 4),
            "std_dev": round(gam_nodi_tier_t_std, 4),
            "outliers": gam_nodi_tier_t_outliers,
        }

    def filter_tier_threshold_above_nodi(self, min_badge_rarity: float = 35.5) -> List[GamificationNotificationDispatcherTierThresholdRecord]:
        """Return TierThreshold records in notification_dispatcher where badge_rarity_nodi >= threshold."""
        return [r for r in self._gam_nodi_tier_t_registry.values() if r.badge_rarity_nodi >= min_badge_rarity]

    def export_tier_threshold_snapshot_nodi(self) -> str:
        """Serialize TierThreshold notification_dispatcher registry state as JSON snapshot."""
        gam_nodi_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_nodi_stage,
                "badge_rarity": r.badge_rarity_nodi,
                "score": r.compute_tier_threshold_score_nodi(),
            }
            for r in self._gam_nodi_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "notification_dispatcher", "entity": "TierThreshold", "rows": gam_nodi_tier_t_rows}, indent=2)

@dataclass
class GamificationNotificationDispatcherLeaderboardRowRecord:
    """Alert & Notification Dispatcher record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_nodi_stage: str = "EARNED"
    xp_velocity_nodi: float = 11.3
    gam_nodi_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "nodi", "leaderboard_row"])
    gam_nodi_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_nodi(self, weight: float = 1.44) -> float:
        """Evaluate nodi weighted xp_velocity score for LeaderboardRow."""
        gam_nodi_leader_raw = (self.xp_velocity_nodi * weight) + 0.3
        gam_nodi_leader_clamped = max(11.0, min(182.0, gam_nodi_leader_raw))
        return round(gam_nodi_leader_clamped, 4)

    def validate_leaderboard_row_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow notification_dispatcher invariants and xp_velocity bounds [11.0, 182.0]."""
        gam_nodi_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_nodi_leader_issues.append("GAM-nodi-05: missing leaderboard_row_id")
        if self.xp_velocity_nodi < 11.0 or self.xp_velocity_nodi > 182.0:
            gam_nodi_leader_issues.append(f"GAM-nodi-05: xp_velocity={self.xp_velocity_nodi} outside [11.0, 182.0]")
        if self.gamification_nodi_stage not in GAM_NOTIFICATION_DISPATCHER_STATES:
            gam_nodi_leader_issues.append(f"GAM-nodi-05: invalid stage {self.gamification_nodi_stage}")
        return len(gam_nodi_leader_issues) == 0, gam_nodi_leader_issues


class GamificationNotificationDispatcherLeaderboardRowProcessor:
    """Alert & Notification Dispatcher processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 182
    GAM_LEADERBOARD_ROW_FACTOR = 1.44

    def __init__(self):
        self._gam_nodi_leader_registry: Dict[str, GamificationNotificationDispatcherLeaderboardRowRecord] = {}
        self._gam_nodi_leader_audit: List[str] = []

    def upsert_leaderboard_row_nodi(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationNotificationDispatcherLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in notification_dispatcher."""
        gam_nodi_leader_rec = GamificationNotificationDispatcherLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_nodi_stage=stage,
            xp_velocity_nodi=float(value),
        )
        self._gam_nodi_leader_registry[rec_id] = gam_nodi_leader_rec
        self._gam_nodi_leader_audit.append(f"GAM:nodi:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_nodi_leader_rec

    def smooth_leaderboard_row_series(self, gam_nodi_leader_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over LeaderboardRow xp_velocity time series."""
        if not gam_nodi_leader_series:
            return {"entity": "LeaderboardRow", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        gam_nodi_leader_ema = gam_nodi_leader_series[0] * self.GAM_LEADERBOARD_ROW_FACTOR
        gam_nodi_leader_prev = gam_nodi_leader_ema
        for gam_nodi_leader_pt in gam_nodi_leader_series[1:]:
            gam_nodi_leader_prev = gam_nodi_leader_ema
            gam_nodi_leader_adj = (gam_nodi_leader_pt * self.GAM_LEADERBOARD_ROW_FACTOR) + 0.3
            gam_nodi_leader_ema = (alpha * gam_nodi_leader_adj) + ((1.0 - alpha) * gam_nodi_leader_ema)
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "ema": round(gam_nodi_leader_ema, 4),
            "slope": round(gam_nodi_leader_ema - gam_nodi_leader_prev, 4),
        }

    def filter_leaderboard_row_above_nodi(self, min_xp_velocity: float = 25.0) -> List[GamificationNotificationDispatcherLeaderboardRowRecord]:
        """Return LeaderboardRow records in notification_dispatcher where xp_velocity_nodi >= threshold."""
        return [r for r in self._gam_nodi_leader_registry.values() if r.xp_velocity_nodi >= min_xp_velocity]

    def export_leaderboard_row_snapshot_nodi(self) -> str:
        """Serialize LeaderboardRow notification_dispatcher registry state as JSON snapshot."""
        gam_nodi_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_nodi_stage,
                "xp_velocity": r.xp_velocity_nodi,
                "score": r.compute_leaderboard_row_score_nodi(),
            }
            for r in self._gam_nodi_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "notification_dispatcher", "entity": "LeaderboardRow", "rows": gam_nodi_leader_rows}, indent=2)

@dataclass
class GamificationNotificationDispatcherQuestMilestoneRecord:
    """Alert & Notification Dispatcher record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_nodi_stage: str = "STREAKING"
    streak_days_nodi: float = 25.7
    gam_nodi_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "nodi", "quest_milestone"])
    gam_nodi_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_nodi(self, weight: float = 1.61) -> float:
        """Evaluate nodi weighted streak_days score for QuestMilestone."""
        gam_nodi_quest__raw = (self.streak_days_nodi * weight) + 3.7
        gam_nodi_quest__clamped = max(22.0, min(61.0, gam_nodi_quest__raw))
        return round(gam_nodi_quest__clamped, 4)

    def validate_quest_milestone_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone notification_dispatcher invariants and streak_days bounds [22.0, 61.0]."""
        gam_nodi_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_nodi_quest__issues.append("GAM-nodi-06: missing quest_milestone_id")
        if self.streak_days_nodi < 22.0 or self.streak_days_nodi > 61.0:
            gam_nodi_quest__issues.append(f"GAM-nodi-06: streak_days={self.streak_days_nodi} outside [22.0, 61.0]")
        if self.gamification_nodi_stage not in GAM_NOTIFICATION_DISPATCHER_STATES:
            gam_nodi_quest__issues.append(f"GAM-nodi-06: invalid stage {self.gamification_nodi_stage}")
        return len(gam_nodi_quest__issues) == 0, gam_nodi_quest__issues


class GamificationNotificationDispatcherQuestMilestoneProcessor:
    """Alert & Notification Dispatcher processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 61
    GAM_QUEST_MILESTONE_FACTOR = 1.61

    def __init__(self):
        self._gam_nodi_quest__registry: Dict[str, GamificationNotificationDispatcherQuestMilestoneRecord] = {}
        self._gam_nodi_quest__audit: List[str] = []

    def upsert_quest_milestone_nodi(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationNotificationDispatcherQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in notification_dispatcher."""
        gam_nodi_quest__rec = GamificationNotificationDispatcherQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_nodi_stage=stage,
            streak_days_nodi=float(value),
        )
        self._gam_nodi_quest__registry[rec_id] = gam_nodi_quest__rec
        self._gam_nodi_quest__audit.append(f"GAM:nodi:QuestMilestone:{rec_id}={value:.2f}")
        return gam_nodi_quest__rec

    def quantiles_quest_milestone_band(self, gam_nodi_quest__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QuestMilestone streak_days."""
        if not gam_nodi_quest__values:
            return {"entity": "QuestMilestone", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_nodi_quest__sorted = sorted(round(v * self.GAM_QUEST_MILESTONE_FACTOR + 3.7, 4) for v in gam_nodi_quest__values)
        gam_nodi_quest__k = len(gam_nodi_quest__sorted) - 1
        gam_nodi_quest__p25 = gam_nodi_quest__sorted[int(0.25 * gam_nodi_quest__k)]
        gam_nodi_quest__p50 = gam_nodi_quest__sorted[int(0.50 * gam_nodi_quest__k)]
        gam_nodi_quest__p90 = gam_nodi_quest__sorted[int(0.90 * gam_nodi_quest__k)]
        return {
            "entity": "QuestMilestone",
            "metric": "streak_days",
            "p25": gam_nodi_quest__p25,
            "p50": gam_nodi_quest__p50,
            "p90": gam_nodi_quest__p90,
        }

    def filter_quest_milestone_above_nodi(self, min_streak_days: float = 39.5) -> List[GamificationNotificationDispatcherQuestMilestoneRecord]:
        """Return QuestMilestone records in notification_dispatcher where streak_days_nodi >= threshold."""
        return [r for r in self._gam_nodi_quest__registry.values() if r.streak_days_nodi >= min_streak_days]

    def export_quest_milestone_snapshot_nodi(self) -> str:
        """Serialize QuestMilestone notification_dispatcher registry state as JSON snapshot."""
        gam_nodi_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_nodi_stage,
                "streak_days": r.streak_days_nodi,
                "score": r.compute_quest_milestone_score_nodi(),
            }
            for r in self._gam_nodi_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "notification_dispatcher", "entity": "QuestMilestone", "rows": gam_nodi_quest__rows}, indent=2)
