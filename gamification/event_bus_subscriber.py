"""Enterprise LMS Gamification: Domain Event Bus Subscriber.

Domain Code: GAM | Module: gamification.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for XpLedger, StreakTracker, and BadgeAward.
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

GAM_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
GAM_EVENT_BUS_SUBSCRIBER_SEED = 218
GAM_EVENT_BUS_SUBSCRIBER_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_EVENT_BUS_SUBSCRIBER_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationEventBusSubscriberDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.43
    streak_days: float = 1.4
    tier_progress: float = 48.0
    badge_rarity: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_event_bus_subscriber_218"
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

class GamificationEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Gamification (GAM)."""

    def __init__(self, capacity: int = 318):
        self.capacity = capacity
        self._gamification_event_bus_subscriber_items: Dict[str, GamificationEventBusSubscriberDescriptor] = {}
        self._gamification_event_bus_subscriber_events: List[str] = []

    def register_xp_ledger_gam(self, item: GamificationEventBusSubscriberDescriptor) -> GamificationEventBusSubscriberDescriptor:
        """Register XpLedger descriptor inside Gamification event_bus_subscriber."""
        uid = item.gamification_uid
        self._gamification_event_bus_subscriber_items[uid] = item
        self._gamification_event_bus_subscriber_events.append(f"GAM:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_streak_tracker_gam(self) -> Dict[str, Any]:
        """Summarize xp_velocity and streak_days across registered StreakTracker records."""
        items = list(self._gamification_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "gamification", "archetype": "event_bus_subscriber", "count": 0, "xp_velocity_avg": 0.0}
        avg_m0 = sum(getattr(it, "xp_velocity", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "streak_days", 0.0) for it in items) / len(items)
        return {
            "domain": "gamification",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "xp_velocity_avg": round(avg_m0, 4),
            "streak_days_avg": round(avg_m1, 4),
        }

@dataclass
class GamificationEventBusSubscriberXpLedgerRecord:
    """Domain Event Bus Subscriber record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_evbusu_stage: str = "EARNED"
    xp_velocity_evbusu: float = 23.3
    gam_evbusu_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "evbusu", "xp_ledger"])
    gam_evbusu_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_evbusu(self, weight: float = 1.48) -> float:
        """Evaluate evbusu weighted xp_velocity score for XpLedger."""
        gam_evbusu_xp_led_raw = (self.xp_velocity_evbusu * weight) + 4.3
        gam_evbusu_xp_led_clamped = max(19.0, min(118.0, gam_evbusu_xp_led_raw))
        return round(gam_evbusu_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger event_bus_subscriber invariants and xp_velocity bounds [19.0, 118.0]."""
        gam_evbusu_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_evbusu_xp_led_issues.append("GAM-evbusu-01: missing xp_ledger_id")
        if self.xp_velocity_evbusu < 19.0 or self.xp_velocity_evbusu > 118.0:
            gam_evbusu_xp_led_issues.append(f"GAM-evbusu-01: xp_velocity={self.xp_velocity_evbusu} outside [19.0, 118.0]")
        if self.gamification_evbusu_stage not in GAM_EVENT_BUS_SUBSCRIBER_STATES:
            gam_evbusu_xp_led_issues.append(f"GAM-evbusu-01: invalid stage {self.gamification_evbusu_stage}")
        return len(gam_evbusu_xp_led_issues) == 0, gam_evbusu_xp_led_issues


class GamificationEventBusSubscriberXpLedgerProcessor:
    """Domain Event Bus Subscriber processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 118
    GAM_XP_LEDGER_FACTOR = 1.48

    def __init__(self):
        self._gam_evbusu_xp_led_registry: Dict[str, GamificationEventBusSubscriberXpLedgerRecord] = {}
        self._gam_evbusu_xp_led_audit: List[str] = []

    def upsert_xp_ledger_evbusu(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationEventBusSubscriberXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in event_bus_subscriber."""
        gam_evbusu_xp_led_rec = GamificationEventBusSubscriberXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_evbusu_stage=stage,
            xp_velocity_evbusu=float(value),
        )
        self._gam_evbusu_xp_led_registry[rec_id] = gam_evbusu_xp_led_rec
        self._gam_evbusu_xp_led_audit.append(f"GAM:evbusu:XpLedger:{rec_id}={value:.2f}")
        return gam_evbusu_xp_led_rec

    def audit_xp_ledger_drift(self, gam_evbusu_xp_led_obs: List[float]) -> Dict[str, Any]:
        """Evaluate XpLedger threshold drift and integrity digest."""
        gam_evbusu_xp_led_breaches = [x for x in gam_evbusu_xp_led_obs if x < 19.0 or x > 118.0]
        gam_evbusu_xp_led_digest_src = f"GAM:evbusu:XpLedger:{len(gam_evbusu_xp_led_obs)}:{len(gam_evbusu_xp_led_breaches)}"
        gam_evbusu_xp_led_digest = hashlib.sha256(gam_evbusu_xp_led_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_evbusu_xp_led_ratio = round(len(gam_evbusu_xp_led_breaches) / float(len(gam_evbusu_xp_led_obs)), 4) if gam_evbusu_xp_led_obs else 0.0
        return {
            "entity": "XpLedger",
            "total": len(gam_evbusu_xp_led_obs),
            "breaches": len(gam_evbusu_xp_led_breaches),
            "breach_ratio": gam_evbusu_xp_led_ratio,
            "digest": gam_evbusu_xp_led_digest,
        }

    def filter_xp_ledger_above_evbusu(self, min_xp_velocity: float = 19.0) -> List[GamificationEventBusSubscriberXpLedgerRecord]:
        """Return XpLedger records in event_bus_subscriber where xp_velocity_evbusu >= threshold."""
        return [r for r in self._gam_evbusu_xp_led_registry.values() if r.xp_velocity_evbusu >= min_xp_velocity]

    def export_xp_ledger_snapshot_evbusu(self) -> str:
        """Serialize XpLedger event_bus_subscriber registry state as JSON snapshot."""
        gam_evbusu_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_evbusu_stage,
                "xp_velocity": r.xp_velocity_evbusu,
                "score": r.compute_xp_ledger_score_evbusu(),
            }
            for r in self._gam_evbusu_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "event_bus_subscriber", "entity": "XpLedger", "rows": gam_evbusu_xp_led_rows}, indent=2)

@dataclass
class GamificationEventBusSubscriberStreakTrackerRecord:
    """Domain Event Bus Subscriber record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_evbusu_stage: str = "STREAKING"
    streak_days_evbusu: float = 7.6
    gam_evbusu_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "evbusu", "streak_tracker"])
    gam_evbusu_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_evbusu(self, weight: float = 1.65) -> float:
        """Evaluate evbusu weighted streak_days score for StreakTracker."""
        gam_evbusu_streak_raw = (self.streak_days_evbusu * weight) + 2.6
        gam_evbusu_streak_clamped = max(5.0, min(147.0, gam_evbusu_streak_raw))
        return round(gam_evbusu_streak_clamped, 4)

    def validate_streak_tracker_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker event_bus_subscriber invariants and streak_days bounds [5.0, 147.0]."""
        gam_evbusu_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_evbusu_streak_issues.append("GAM-evbusu-02: missing streak_tracker_id")
        if self.streak_days_evbusu < 5.0 or self.streak_days_evbusu > 147.0:
            gam_evbusu_streak_issues.append(f"GAM-evbusu-02: streak_days={self.streak_days_evbusu} outside [5.0, 147.0]")
        if self.gamification_evbusu_stage not in GAM_EVENT_BUS_SUBSCRIBER_STATES:
            gam_evbusu_streak_issues.append(f"GAM-evbusu-02: invalid stage {self.gamification_evbusu_stage}")
        return len(gam_evbusu_streak_issues) == 0, gam_evbusu_streak_issues


class GamificationEventBusSubscriberStreakTrackerProcessor:
    """Domain Event Bus Subscriber processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 147
    GAM_STREAK_TRACKER_FACTOR = 1.65

    def __init__(self):
        self._gam_evbusu_streak_registry: Dict[str, GamificationEventBusSubscriberStreakTrackerRecord] = {}
        self._gam_evbusu_streak_audit: List[str] = []

    def upsert_streak_tracker_evbusu(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationEventBusSubscriberStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in event_bus_subscriber."""
        gam_evbusu_streak_rec = GamificationEventBusSubscriberStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_evbusu_stage=stage,
            streak_days_evbusu=float(value),
        )
        self._gam_evbusu_streak_registry[rec_id] = gam_evbusu_streak_rec
        self._gam_evbusu_streak_audit.append(f"GAM:evbusu:StreakTracker:{rec_id}={value:.2f}")
        return gam_evbusu_streak_rec

    def entropy_streak_tracker_buckets(self, gam_evbusu_streak_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for StreakTracker."""
        if not gam_evbusu_streak_points:
            return {"entity": "StreakTracker", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        gam_evbusu_streak_lo, gam_evbusu_streak_hi = min(gam_evbusu_streak_points), max(gam_evbusu_streak_points)
        gam_evbusu_streak_span = (gam_evbusu_streak_hi - gam_evbusu_streak_lo) or 1.0
        gam_evbusu_streak_hist = [0] * bins
        for gam_evbusu_streak_p in gam_evbusu_streak_points:
            gam_evbusu_streak_bi = min(bins - 1, int(((gam_evbusu_streak_p - gam_evbusu_streak_lo) / gam_evbusu_streak_span) * bins))
            gam_evbusu_streak_hist[gam_evbusu_streak_bi] += 1
        gam_evbusu_streak_tot = float(len(gam_evbusu_streak_points))
        gam_evbusu_streak_ent = -sum((c / gam_evbusu_streak_tot) * math.log2(c / gam_evbusu_streak_tot) for c in gam_evbusu_streak_hist if c > 0)
        return {
            "entity": "StreakTracker",
            "bins": gam_evbusu_streak_hist,
            "entropy": round(gam_evbusu_streak_ent, 4),
        }

    def filter_streak_tracker_above_evbusu(self, min_streak_days: float = 8.5) -> List[GamificationEventBusSubscriberStreakTrackerRecord]:
        """Return StreakTracker records in event_bus_subscriber where streak_days_evbusu >= threshold."""
        return [r for r in self._gam_evbusu_streak_registry.values() if r.streak_days_evbusu >= min_streak_days]

    def export_streak_tracker_snapshot_evbusu(self) -> str:
        """Serialize StreakTracker event_bus_subscriber registry state as JSON snapshot."""
        gam_evbusu_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_evbusu_stage,
                "streak_days": r.streak_days_evbusu,
                "score": r.compute_streak_tracker_score_evbusu(),
            }
            for r in self._gam_evbusu_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "event_bus_subscriber", "entity": "StreakTracker", "rows": gam_evbusu_streak_rows}, indent=2)

@dataclass
class GamificationEventBusSubscriberBadgeAwardRecord:
    """Domain Event Bus Subscriber record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_evbusu_stage: str = "PROMOTED"
    tier_progress_evbusu: float = 16.9
    gam_evbusu_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "evbusu", "badge_award"])
    gam_evbusu_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_evbusu(self, weight: float = 1.82) -> float:
        """Evaluate evbusu weighted tier_progress score for BadgeAward."""
        gam_evbusu_badge__raw = (self.tier_progress_evbusu * weight) + 0.9
        gam_evbusu_badge__clamped = max(16.0, min(176.0, gam_evbusu_badge__raw))
        return round(gam_evbusu_badge__clamped, 4)

    def validate_badge_award_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward event_bus_subscriber invariants and tier_progress bounds [16.0, 176.0]."""
        gam_evbusu_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_evbusu_badge__issues.append("GAM-evbusu-03: missing badge_award_id")
        if self.tier_progress_evbusu < 16.0 or self.tier_progress_evbusu > 176.0:
            gam_evbusu_badge__issues.append(f"GAM-evbusu-03: tier_progress={self.tier_progress_evbusu} outside [16.0, 176.0]")
        if self.gamification_evbusu_stage not in GAM_EVENT_BUS_SUBSCRIBER_STATES:
            gam_evbusu_badge__issues.append(f"GAM-evbusu-03: invalid stage {self.gamification_evbusu_stage}")
        return len(gam_evbusu_badge__issues) == 0, gam_evbusu_badge__issues


class GamificationEventBusSubscriberBadgeAwardProcessor:
    """Domain Event Bus Subscriber processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 176
    GAM_BADGE_AWARD_FACTOR = 1.82

    def __init__(self):
        self._gam_evbusu_badge__registry: Dict[str, GamificationEventBusSubscriberBadgeAwardRecord] = {}
        self._gam_evbusu_badge__audit: List[str] = []

    def upsert_badge_award_evbusu(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationEventBusSubscriberBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in event_bus_subscriber."""
        gam_evbusu_badge__rec = GamificationEventBusSubscriberBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_evbusu_stage=stage,
            tier_progress_evbusu=float(value),
        )
        self._gam_evbusu_badge__registry[rec_id] = gam_evbusu_badge__rec
        self._gam_evbusu_badge__audit.append(f"GAM:evbusu:BadgeAward:{rec_id}={value:.2f}")
        return gam_evbusu_badge__rec

    def evaluate_badge_award_cohort(self, gam_evbusu_badge__samples: List[float]) -> Dict[str, Any]:
        """Compute BadgeAward cohort dispersion and z-score outlier count."""
        if not gam_evbusu_badge__samples:
            return {"entity": "BadgeAward", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        gam_evbusu_badge__scaled = [round((v * self.GAM_BADGE_AWARD_FACTOR) + 0.9, 4) for v in gam_evbusu_badge__samples]
        gam_evbusu_badge__n = len(gam_evbusu_badge__scaled)
        gam_evbusu_badge__mean = sum(gam_evbusu_badge__scaled) / float(gam_evbusu_badge__n)
        gam_evbusu_badge__var = sum((x - gam_evbusu_badge__mean) ** 2 for x in gam_evbusu_badge__scaled) / float(gam_evbusu_badge__n)
        gam_evbusu_badge__std = math.sqrt(gam_evbusu_badge__var) or 1e-6
        gam_evbusu_badge__outliers = sum(1 for x in gam_evbusu_badge__scaled if abs(x - gam_evbusu_badge__mean) > 2.0 * gam_evbusu_badge__std)
        return {
            "entity": "BadgeAward",
            "metric": "tier_progress",
            "count": gam_evbusu_badge__n,
            "mean": round(gam_evbusu_badge__mean, 4),
            "std_dev": round(gam_evbusu_badge__std, 4),
            "outliers": gam_evbusu_badge__outliers,
        }

    def filter_badge_award_above_evbusu(self, min_tier_progress: float = 23.0) -> List[GamificationEventBusSubscriberBadgeAwardRecord]:
        """Return BadgeAward records in event_bus_subscriber where tier_progress_evbusu >= threshold."""
        return [r for r in self._gam_evbusu_badge__registry.values() if r.tier_progress_evbusu >= min_tier_progress]

    def export_badge_award_snapshot_evbusu(self) -> str:
        """Serialize BadgeAward event_bus_subscriber registry state as JSON snapshot."""
        gam_evbusu_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_evbusu_stage,
                "tier_progress": r.tier_progress_evbusu,
                "score": r.compute_badge_award_score_evbusu(),
            }
            for r in self._gam_evbusu_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "event_bus_subscriber", "entity": "BadgeAward", "rows": gam_evbusu_badge__rows}, indent=2)

@dataclass
class GamificationEventBusSubscriberTierThresholdRecord:
    """Domain Event Bus Subscriber record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_evbusu_stage: str = "CLAIMED"
    badge_rarity_evbusu: float = 5.9
    gam_evbusu_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "evbusu", "tier_threshold"])
    gam_evbusu_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_evbusu(self, weight: float = 1.14) -> float:
        """Evaluate evbusu weighted badge_rarity score for TierThreshold."""
        gam_evbusu_tier_t_raw = (self.badge_rarity_evbusu * weight) + 3.9
        gam_evbusu_tier_t_clamped = max(2.0, min(55.0, gam_evbusu_tier_t_raw))
        return round(gam_evbusu_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold event_bus_subscriber invariants and badge_rarity bounds [2.0, 55.0]."""
        gam_evbusu_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_evbusu_tier_t_issues.append("GAM-evbusu-04: missing tier_threshold_id")
        if self.badge_rarity_evbusu < 2.0 or self.badge_rarity_evbusu > 55.0:
            gam_evbusu_tier_t_issues.append(f"GAM-evbusu-04: badge_rarity={self.badge_rarity_evbusu} outside [2.0, 55.0]")
        if self.gamification_evbusu_stage not in GAM_EVENT_BUS_SUBSCRIBER_STATES:
            gam_evbusu_tier_t_issues.append(f"GAM-evbusu-04: invalid stage {self.gamification_evbusu_stage}")
        return len(gam_evbusu_tier_t_issues) == 0, gam_evbusu_tier_t_issues


class GamificationEventBusSubscriberTierThresholdProcessor:
    """Domain Event Bus Subscriber processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 55
    GAM_TIER_THRESHOLD_FACTOR = 1.14

    def __init__(self):
        self._gam_evbusu_tier_t_registry: Dict[str, GamificationEventBusSubscriberTierThresholdRecord] = {}
        self._gam_evbusu_tier_t_audit: List[str] = []

    def upsert_tier_threshold_evbusu(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationEventBusSubscriberTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in event_bus_subscriber."""
        gam_evbusu_tier_t_rec = GamificationEventBusSubscriberTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_evbusu_stage=stage,
            badge_rarity_evbusu=float(value),
        )
        self._gam_evbusu_tier_t_registry[rec_id] = gam_evbusu_tier_t_rec
        self._gam_evbusu_tier_t_audit.append(f"GAM:evbusu:TierThreshold:{rec_id}={value:.2f}")
        return gam_evbusu_tier_t_rec

    def smooth_tier_threshold_series(self, gam_evbusu_tier_t_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over TierThreshold badge_rarity time series."""
        if not gam_evbusu_tier_t_series:
            return {"entity": "TierThreshold", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        gam_evbusu_tier_t_ema = gam_evbusu_tier_t_series[0] * self.GAM_TIER_THRESHOLD_FACTOR
        gam_evbusu_tier_t_prev = gam_evbusu_tier_t_ema
        for gam_evbusu_tier_t_pt in gam_evbusu_tier_t_series[1:]:
            gam_evbusu_tier_t_prev = gam_evbusu_tier_t_ema
            gam_evbusu_tier_t_adj = (gam_evbusu_tier_t_pt * self.GAM_TIER_THRESHOLD_FACTOR) + 3.9
            gam_evbusu_tier_t_ema = (alpha * gam_evbusu_tier_t_adj) + ((1.0 - alpha) * gam_evbusu_tier_t_ema)
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "ema": round(gam_evbusu_tier_t_ema, 4),
            "slope": round(gam_evbusu_tier_t_ema - gam_evbusu_tier_t_prev, 4),
        }

    def filter_tier_threshold_above_evbusu(self, min_badge_rarity: float = 12.5) -> List[GamificationEventBusSubscriberTierThresholdRecord]:
        """Return TierThreshold records in event_bus_subscriber where badge_rarity_evbusu >= threshold."""
        return [r for r in self._gam_evbusu_tier_t_registry.values() if r.badge_rarity_evbusu >= min_badge_rarity]

    def export_tier_threshold_snapshot_evbusu(self) -> str:
        """Serialize TierThreshold event_bus_subscriber registry state as JSON snapshot."""
        gam_evbusu_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_evbusu_stage,
                "badge_rarity": r.badge_rarity_evbusu,
                "score": r.compute_tier_threshold_score_evbusu(),
            }
            for r in self._gam_evbusu_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "event_bus_subscriber", "entity": "TierThreshold", "rows": gam_evbusu_tier_t_rows}, indent=2)

@dataclass
class GamificationEventBusSubscriberLeaderboardRowRecord:
    """Domain Event Bus Subscriber record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_evbusu_stage: str = "EARNED"
    xp_velocity_evbusu: float = 15.2
    gam_evbusu_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "evbusu", "leaderboard_row"])
    gam_evbusu_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_evbusu(self, weight: float = 1.31) -> float:
        """Evaluate evbusu weighted xp_velocity score for LeaderboardRow."""
        gam_evbusu_leader_raw = (self.xp_velocity_evbusu * weight) + 2.2
        gam_evbusu_leader_clamped = max(13.0, min(84.0, gam_evbusu_leader_raw))
        return round(gam_evbusu_leader_clamped, 4)

    def validate_leaderboard_row_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow event_bus_subscriber invariants and xp_velocity bounds [13.0, 84.0]."""
        gam_evbusu_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_evbusu_leader_issues.append("GAM-evbusu-05: missing leaderboard_row_id")
        if self.xp_velocity_evbusu < 13.0 or self.xp_velocity_evbusu > 84.0:
            gam_evbusu_leader_issues.append(f"GAM-evbusu-05: xp_velocity={self.xp_velocity_evbusu} outside [13.0, 84.0]")
        if self.gamification_evbusu_stage not in GAM_EVENT_BUS_SUBSCRIBER_STATES:
            gam_evbusu_leader_issues.append(f"GAM-evbusu-05: invalid stage {self.gamification_evbusu_stage}")
        return len(gam_evbusu_leader_issues) == 0, gam_evbusu_leader_issues


class GamificationEventBusSubscriberLeaderboardRowProcessor:
    """Domain Event Bus Subscriber processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 84
    GAM_LEADERBOARD_ROW_FACTOR = 1.31

    def __init__(self):
        self._gam_evbusu_leader_registry: Dict[str, GamificationEventBusSubscriberLeaderboardRowRecord] = {}
        self._gam_evbusu_leader_audit: List[str] = []

    def upsert_leaderboard_row_evbusu(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationEventBusSubscriberLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in event_bus_subscriber."""
        gam_evbusu_leader_rec = GamificationEventBusSubscriberLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_evbusu_stage=stage,
            xp_velocity_evbusu=float(value),
        )
        self._gam_evbusu_leader_registry[rec_id] = gam_evbusu_leader_rec
        self._gam_evbusu_leader_audit.append(f"GAM:evbusu:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_evbusu_leader_rec

    def quantiles_leaderboard_row_band(self, gam_evbusu_leader_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LeaderboardRow xp_velocity."""
        if not gam_evbusu_leader_values:
            return {"entity": "LeaderboardRow", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_evbusu_leader_sorted = sorted(round(v * self.GAM_LEADERBOARD_ROW_FACTOR + 2.2, 4) for v in gam_evbusu_leader_values)
        gam_evbusu_leader_k = len(gam_evbusu_leader_sorted) - 1
        gam_evbusu_leader_p25 = gam_evbusu_leader_sorted[int(0.25 * gam_evbusu_leader_k)]
        gam_evbusu_leader_p50 = gam_evbusu_leader_sorted[int(0.50 * gam_evbusu_leader_k)]
        gam_evbusu_leader_p90 = gam_evbusu_leader_sorted[int(0.90 * gam_evbusu_leader_k)]
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "p25": gam_evbusu_leader_p25,
            "p50": gam_evbusu_leader_p50,
            "p90": gam_evbusu_leader_p90,
        }

    def filter_leaderboard_row_above_evbusu(self, min_xp_velocity: float = 27.0) -> List[GamificationEventBusSubscriberLeaderboardRowRecord]:
        """Return LeaderboardRow records in event_bus_subscriber where xp_velocity_evbusu >= threshold."""
        return [r for r in self._gam_evbusu_leader_registry.values() if r.xp_velocity_evbusu >= min_xp_velocity]

    def export_leaderboard_row_snapshot_evbusu(self) -> str:
        """Serialize LeaderboardRow event_bus_subscriber registry state as JSON snapshot."""
        gam_evbusu_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_evbusu_stage,
                "xp_velocity": r.xp_velocity_evbusu,
                "score": r.compute_leaderboard_row_score_evbusu(),
            }
            for r in self._gam_evbusu_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "event_bus_subscriber", "entity": "LeaderboardRow", "rows": gam_evbusu_leader_rows}, indent=2)

@dataclass
class GamificationEventBusSubscriberQuestMilestoneRecord:
    """Domain Event Bus Subscriber record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_evbusu_stage: str = "STREAKING"
    streak_days_evbusu: float = 24.5
    gam_evbusu_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "evbusu", "quest_milestone"])
    gam_evbusu_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_evbusu(self, weight: float = 1.48) -> float:
        """Evaluate evbusu weighted streak_days score for QuestMilestone."""
        gam_evbusu_quest__raw = (self.streak_days_evbusu * weight) + 0.5
        gam_evbusu_quest__clamped = max(24.0, min(113.0, gam_evbusu_quest__raw))
        return round(gam_evbusu_quest__clamped, 4)

    def validate_quest_milestone_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone event_bus_subscriber invariants and streak_days bounds [24.0, 113.0]."""
        gam_evbusu_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_evbusu_quest__issues.append("GAM-evbusu-06: missing quest_milestone_id")
        if self.streak_days_evbusu < 24.0 or self.streak_days_evbusu > 113.0:
            gam_evbusu_quest__issues.append(f"GAM-evbusu-06: streak_days={self.streak_days_evbusu} outside [24.0, 113.0]")
        if self.gamification_evbusu_stage not in GAM_EVENT_BUS_SUBSCRIBER_STATES:
            gam_evbusu_quest__issues.append(f"GAM-evbusu-06: invalid stage {self.gamification_evbusu_stage}")
        return len(gam_evbusu_quest__issues) == 0, gam_evbusu_quest__issues


class GamificationEventBusSubscriberQuestMilestoneProcessor:
    """Domain Event Bus Subscriber processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 113
    GAM_QUEST_MILESTONE_FACTOR = 1.48

    def __init__(self):
        self._gam_evbusu_quest__registry: Dict[str, GamificationEventBusSubscriberQuestMilestoneRecord] = {}
        self._gam_evbusu_quest__audit: List[str] = []

    def upsert_quest_milestone_evbusu(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationEventBusSubscriberQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in event_bus_subscriber."""
        gam_evbusu_quest__rec = GamificationEventBusSubscriberQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_evbusu_stage=stage,
            streak_days_evbusu=float(value),
        )
        self._gam_evbusu_quest__registry[rec_id] = gam_evbusu_quest__rec
        self._gam_evbusu_quest__audit.append(f"GAM:evbusu:QuestMilestone:{rec_id}={value:.2f}")
        return gam_evbusu_quest__rec

    def audit_quest_milestone_drift(self, gam_evbusu_quest__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QuestMilestone threshold drift and integrity digest."""
        gam_evbusu_quest__breaches = [x for x in gam_evbusu_quest__obs if x < 24.0 or x > 113.0]
        gam_evbusu_quest__digest_src = f"GAM:evbusu:QuestMilestone:{len(gam_evbusu_quest__obs)}:{len(gam_evbusu_quest__breaches)}"
        gam_evbusu_quest__digest = hashlib.sha256(gam_evbusu_quest__digest_src.encode("utf-8")).hexdigest()[:16]
        gam_evbusu_quest__ratio = round(len(gam_evbusu_quest__breaches) / float(len(gam_evbusu_quest__obs)), 4) if gam_evbusu_quest__obs else 0.0
        return {
            "entity": "QuestMilestone",
            "total": len(gam_evbusu_quest__obs),
            "breaches": len(gam_evbusu_quest__breaches),
            "breach_ratio": gam_evbusu_quest__ratio,
            "digest": gam_evbusu_quest__digest,
        }

    def filter_quest_milestone_above_evbusu(self, min_streak_days: float = 41.5) -> List[GamificationEventBusSubscriberQuestMilestoneRecord]:
        """Return QuestMilestone records in event_bus_subscriber where streak_days_evbusu >= threshold."""
        return [r for r in self._gam_evbusu_quest__registry.values() if r.streak_days_evbusu >= min_streak_days]

    def export_quest_milestone_snapshot_evbusu(self) -> str:
        """Serialize QuestMilestone event_bus_subscriber registry state as JSON snapshot."""
        gam_evbusu_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_evbusu_stage,
                "streak_days": r.streak_days_evbusu,
                "score": r.compute_quest_milestone_score_evbusu(),
            }
            for r in self._gam_evbusu_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "event_bus_subscriber", "entity": "QuestMilestone", "rows": gam_evbusu_quest__rows}, indent=2)
