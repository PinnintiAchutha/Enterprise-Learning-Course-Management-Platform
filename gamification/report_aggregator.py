"""Enterprise LMS Gamification: Analytical Report Aggregator.

Domain Code: GAM | Module: gamification.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for XpLedger, StreakTracker, and BadgeAward.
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

GAM_REPORT_AGGREGATOR_VERSION = "2.6.9"
GAM_REPORT_AGGREGATOR_SEED = 239
GAM_REPORT_AGGREGATOR_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_REPORT_AGGREGATOR_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationReportAggregatorDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.64
    streak_days: float = 2.45
    tier_progress: float = 69.0
    badge_rarity: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_report_aggregator_239"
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

class GamificationReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Gamification (GAM)."""

    def __init__(self, capacity: int = 339):
        self.capacity = capacity
        self._gamification_report_aggregator_items: Dict[str, GamificationReportAggregatorDescriptor] = {}
        self._gamification_report_aggregator_events: List[str] = []

    def register_xp_ledger_gam(self, item: GamificationReportAggregatorDescriptor) -> GamificationReportAggregatorDescriptor:
        """Register XpLedger descriptor inside Gamification report_aggregator."""
        uid = item.gamification_uid
        self._gamification_report_aggregator_items[uid] = item
        self._gamification_report_aggregator_events.append(f"GAM:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_streak_tracker_gam(self) -> Dict[str, Any]:
        """Summarize xp_velocity and streak_days across registered StreakTracker records."""
        items = list(self._gamification_report_aggregator_items.values())
        if not items:
            return {"domain": "gamification", "archetype": "report_aggregator", "count": 0, "xp_velocity_avg": 0.0}
        avg_m0 = sum(getattr(it, "xp_velocity", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "streak_days", 0.0) for it in items) / len(items)
        return {
            "domain": "gamification",
            "archetype": "report_aggregator",
            "count": len(items),
            "xp_velocity_avg": round(avg_m0, 4),
            "streak_days_avg": round(avg_m1, 4),
        }

@dataclass
class GamificationReportAggregatorXpLedgerRecord:
    """Analytical Report Aggregator record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_reag_stage: str = "EARNED"
    xp_velocity_reag: float = 16.2
    gam_reag_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "reag", "xp_ledger"])
    gam_reag_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_reag(self, weight: float = 1.69) -> float:
        """Evaluate reag weighted xp_velocity score for XpLedger."""
        gam_reag_xp_led_raw = (self.xp_velocity_reag * weight) + 1.2
        gam_reag_xp_led_clamped = max(15.0, min(139.0, gam_reag_xp_led_raw))
        return round(gam_reag_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger report_aggregator invariants and xp_velocity bounds [15.0, 139.0]."""
        gam_reag_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_reag_xp_led_issues.append("GAM-reag-01: missing xp_ledger_id")
        if self.xp_velocity_reag < 15.0 or self.xp_velocity_reag > 139.0:
            gam_reag_xp_led_issues.append(f"GAM-reag-01: xp_velocity={self.xp_velocity_reag} outside [15.0, 139.0]")
        if self.gamification_reag_stage not in GAM_REPORT_AGGREGATOR_STATES:
            gam_reag_xp_led_issues.append(f"GAM-reag-01: invalid stage {self.gamification_reag_stage}")
        return len(gam_reag_xp_led_issues) == 0, gam_reag_xp_led_issues


class GamificationReportAggregatorXpLedgerProcessor:
    """Analytical Report Aggregator processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 139
    GAM_XP_LEDGER_FACTOR = 1.69

    def __init__(self):
        self._gam_reag_xp_led_registry: Dict[str, GamificationReportAggregatorXpLedgerRecord] = {}
        self._gam_reag_xp_led_audit: List[str] = []

    def upsert_xp_ledger_reag(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationReportAggregatorXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in report_aggregator."""
        gam_reag_xp_led_rec = GamificationReportAggregatorXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_reag_stage=stage,
            xp_velocity_reag=float(value),
        )
        self._gam_reag_xp_led_registry[rec_id] = gam_reag_xp_led_rec
        self._gam_reag_xp_led_audit.append(f"GAM:reag:XpLedger:{rec_id}={value:.2f}")
        return gam_reag_xp_led_rec

    def smooth_xp_ledger_series(self, gam_reag_xp_led_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over XpLedger xp_velocity time series."""
        if not gam_reag_xp_led_series:
            return {"entity": "XpLedger", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        gam_reag_xp_led_ema = gam_reag_xp_led_series[0] * self.GAM_XP_LEDGER_FACTOR
        gam_reag_xp_led_prev = gam_reag_xp_led_ema
        for gam_reag_xp_led_pt in gam_reag_xp_led_series[1:]:
            gam_reag_xp_led_prev = gam_reag_xp_led_ema
            gam_reag_xp_led_adj = (gam_reag_xp_led_pt * self.GAM_XP_LEDGER_FACTOR) + 1.2
            gam_reag_xp_led_ema = (alpha * gam_reag_xp_led_adj) + ((1.0 - alpha) * gam_reag_xp_led_ema)
        return {
            "entity": "XpLedger",
            "metric": "xp_velocity",
            "ema": round(gam_reag_xp_led_ema, 4),
            "slope": round(gam_reag_xp_led_ema - gam_reag_xp_led_prev, 4),
        }

    def filter_xp_ledger_above_reag(self, min_xp_velocity: float = 15.0) -> List[GamificationReportAggregatorXpLedgerRecord]:
        """Return XpLedger records in report_aggregator where xp_velocity_reag >= threshold."""
        return [r for r in self._gam_reag_xp_led_registry.values() if r.xp_velocity_reag >= min_xp_velocity]

    def export_xp_ledger_snapshot_reag(self) -> str:
        """Serialize XpLedger report_aggregator registry state as JSON snapshot."""
        gam_reag_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_reag_stage,
                "xp_velocity": r.xp_velocity_reag,
                "score": r.compute_xp_ledger_score_reag(),
            }
            for r in self._gam_reag_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "report_aggregator", "entity": "XpLedger", "rows": gam_reag_xp_led_rows}, indent=2)

@dataclass
class GamificationReportAggregatorStreakTrackerRecord:
    """Analytical Report Aggregator record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_reag_stage: str = "STREAKING"
    streak_days_reag: float = 2.6
    gam_reag_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "reag", "streak_tracker"])
    gam_reag_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_reag(self, weight: float = 1.01) -> float:
        """Evaluate reag weighted streak_days score for StreakTracker."""
        gam_reag_streak_raw = (self.streak_days_reag * weight) + 1.6
        gam_reag_streak_clamped = max(1.0, min(168.0, gam_reag_streak_raw))
        return round(gam_reag_streak_clamped, 4)

    def validate_streak_tracker_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker report_aggregator invariants and streak_days bounds [1.0, 168.0]."""
        gam_reag_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_reag_streak_issues.append("GAM-reag-02: missing streak_tracker_id")
        if self.streak_days_reag < 1.0 or self.streak_days_reag > 168.0:
            gam_reag_streak_issues.append(f"GAM-reag-02: streak_days={self.streak_days_reag} outside [1.0, 168.0]")
        if self.gamification_reag_stage not in GAM_REPORT_AGGREGATOR_STATES:
            gam_reag_streak_issues.append(f"GAM-reag-02: invalid stage {self.gamification_reag_stage}")
        return len(gam_reag_streak_issues) == 0, gam_reag_streak_issues


class GamificationReportAggregatorStreakTrackerProcessor:
    """Analytical Report Aggregator processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 168
    GAM_STREAK_TRACKER_FACTOR = 1.01

    def __init__(self):
        self._gam_reag_streak_registry: Dict[str, GamificationReportAggregatorStreakTrackerRecord] = {}
        self._gam_reag_streak_audit: List[str] = []

    def upsert_streak_tracker_reag(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationReportAggregatorStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in report_aggregator."""
        gam_reag_streak_rec = GamificationReportAggregatorStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_reag_stage=stage,
            streak_days_reag=float(value),
        )
        self._gam_reag_streak_registry[rec_id] = gam_reag_streak_rec
        self._gam_reag_streak_audit.append(f"GAM:reag:StreakTracker:{rec_id}={value:.2f}")
        return gam_reag_streak_rec

    def quantiles_streak_tracker_band(self, gam_reag_streak_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StreakTracker streak_days."""
        if not gam_reag_streak_values:
            return {"entity": "StreakTracker", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_reag_streak_sorted = sorted(round(v * self.GAM_STREAK_TRACKER_FACTOR + 1.6, 4) for v in gam_reag_streak_values)
        gam_reag_streak_k = len(gam_reag_streak_sorted) - 1
        gam_reag_streak_p25 = gam_reag_streak_sorted[int(0.25 * gam_reag_streak_k)]
        gam_reag_streak_p50 = gam_reag_streak_sorted[int(0.50 * gam_reag_streak_k)]
        gam_reag_streak_p90 = gam_reag_streak_sorted[int(0.90 * gam_reag_streak_k)]
        return {
            "entity": "StreakTracker",
            "metric": "streak_days",
            "p25": gam_reag_streak_p25,
            "p50": gam_reag_streak_p50,
            "p90": gam_reag_streak_p90,
        }

    def filter_streak_tracker_above_reag(self, min_streak_days: float = 4.5) -> List[GamificationReportAggregatorStreakTrackerRecord]:
        """Return StreakTracker records in report_aggregator where streak_days_reag >= threshold."""
        return [r for r in self._gam_reag_streak_registry.values() if r.streak_days_reag >= min_streak_days]

    def export_streak_tracker_snapshot_reag(self) -> str:
        """Serialize StreakTracker report_aggregator registry state as JSON snapshot."""
        gam_reag_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_reag_stage,
                "streak_days": r.streak_days_reag,
                "score": r.compute_streak_tracker_score_reag(),
            }
            for r in self._gam_reag_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "report_aggregator", "entity": "StreakTracker", "rows": gam_reag_streak_rows}, indent=2)

@dataclass
class GamificationReportAggregatorBadgeAwardRecord:
    """Analytical Report Aggregator record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_reag_stage: str = "PROMOTED"
    tier_progress_reag: float = 14.0
    gam_reag_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "reag", "badge_award"])
    gam_reag_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_reag(self, weight: float = 1.18) -> float:
        """Evaluate reag weighted tier_progress score for BadgeAward."""
        gam_reag_badge__raw = (self.tier_progress_reag * weight) + 2.0
        gam_reag_badge__clamped = max(12.0, min(197.0, gam_reag_badge__raw))
        return round(gam_reag_badge__clamped, 4)

    def validate_badge_award_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward report_aggregator invariants and tier_progress bounds [12.0, 197.0]."""
        gam_reag_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_reag_badge__issues.append("GAM-reag-03: missing badge_award_id")
        if self.tier_progress_reag < 12.0 or self.tier_progress_reag > 197.0:
            gam_reag_badge__issues.append(f"GAM-reag-03: tier_progress={self.tier_progress_reag} outside [12.0, 197.0]")
        if self.gamification_reag_stage not in GAM_REPORT_AGGREGATOR_STATES:
            gam_reag_badge__issues.append(f"GAM-reag-03: invalid stage {self.gamification_reag_stage}")
        return len(gam_reag_badge__issues) == 0, gam_reag_badge__issues


class GamificationReportAggregatorBadgeAwardProcessor:
    """Analytical Report Aggregator processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 197
    GAM_BADGE_AWARD_FACTOR = 1.18

    def __init__(self):
        self._gam_reag_badge__registry: Dict[str, GamificationReportAggregatorBadgeAwardRecord] = {}
        self._gam_reag_badge__audit: List[str] = []

    def upsert_badge_award_reag(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationReportAggregatorBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in report_aggregator."""
        gam_reag_badge__rec = GamificationReportAggregatorBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_reag_stage=stage,
            tier_progress_reag=float(value),
        )
        self._gam_reag_badge__registry[rec_id] = gam_reag_badge__rec
        self._gam_reag_badge__audit.append(f"GAM:reag:BadgeAward:{rec_id}={value:.2f}")
        return gam_reag_badge__rec

    def audit_badge_award_drift(self, gam_reag_badge__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BadgeAward threshold drift and integrity digest."""
        gam_reag_badge__breaches = [x for x in gam_reag_badge__obs if x < 12.0 or x > 197.0]
        gam_reag_badge__digest_src = f"GAM:reag:BadgeAward:{len(gam_reag_badge__obs)}:{len(gam_reag_badge__breaches)}"
        gam_reag_badge__digest = hashlib.sha256(gam_reag_badge__digest_src.encode("utf-8")).hexdigest()[:16]
        gam_reag_badge__ratio = round(len(gam_reag_badge__breaches) / float(len(gam_reag_badge__obs)), 4) if gam_reag_badge__obs else 0.0
        return {
            "entity": "BadgeAward",
            "total": len(gam_reag_badge__obs),
            "breaches": len(gam_reag_badge__breaches),
            "breach_ratio": gam_reag_badge__ratio,
            "digest": gam_reag_badge__digest,
        }

    def filter_badge_award_above_reag(self, min_tier_progress: float = 19.0) -> List[GamificationReportAggregatorBadgeAwardRecord]:
        """Return BadgeAward records in report_aggregator where tier_progress_reag >= threshold."""
        return [r for r in self._gam_reag_badge__registry.values() if r.tier_progress_reag >= min_tier_progress]

    def export_badge_award_snapshot_reag(self) -> str:
        """Serialize BadgeAward report_aggregator registry state as JSON snapshot."""
        gam_reag_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_reag_stage,
                "tier_progress": r.tier_progress_reag,
                "score": r.compute_badge_award_score_reag(),
            }
            for r in self._gam_reag_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "report_aggregator", "entity": "BadgeAward", "rows": gam_reag_badge__rows}, indent=2)

@dataclass
class GamificationReportAggregatorTierThresholdRecord:
    """Analytical Report Aggregator record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_reag_stage: str = "CLAIMED"
    badge_rarity_reag: float = 25.4
    gam_reag_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "reag", "tier_threshold"])
    gam_reag_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_reag(self, weight: float = 1.35) -> float:
        """Evaluate reag weighted badge_rarity score for TierThreshold."""
        gam_reag_tier_t_raw = (self.badge_rarity_reag * weight) + 2.4
        gam_reag_tier_t_clamped = max(23.0, min(76.0, gam_reag_tier_t_raw))
        return round(gam_reag_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold report_aggregator invariants and badge_rarity bounds [23.0, 76.0]."""
        gam_reag_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_reag_tier_t_issues.append("GAM-reag-04: missing tier_threshold_id")
        if self.badge_rarity_reag < 23.0 or self.badge_rarity_reag > 76.0:
            gam_reag_tier_t_issues.append(f"GAM-reag-04: badge_rarity={self.badge_rarity_reag} outside [23.0, 76.0]")
        if self.gamification_reag_stage not in GAM_REPORT_AGGREGATOR_STATES:
            gam_reag_tier_t_issues.append(f"GAM-reag-04: invalid stage {self.gamification_reag_stage}")
        return len(gam_reag_tier_t_issues) == 0, gam_reag_tier_t_issues


class GamificationReportAggregatorTierThresholdProcessor:
    """Analytical Report Aggregator processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 76
    GAM_TIER_THRESHOLD_FACTOR = 1.35

    def __init__(self):
        self._gam_reag_tier_t_registry: Dict[str, GamificationReportAggregatorTierThresholdRecord] = {}
        self._gam_reag_tier_t_audit: List[str] = []

    def upsert_tier_threshold_reag(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationReportAggregatorTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in report_aggregator."""
        gam_reag_tier_t_rec = GamificationReportAggregatorTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_reag_stage=stage,
            badge_rarity_reag=float(value),
        )
        self._gam_reag_tier_t_registry[rec_id] = gam_reag_tier_t_rec
        self._gam_reag_tier_t_audit.append(f"GAM:reag:TierThreshold:{rec_id}={value:.2f}")
        return gam_reag_tier_t_rec

    def entropy_tier_threshold_buckets(self, gam_reag_tier_t_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TierThreshold."""
        if not gam_reag_tier_t_points:
            return {"entity": "TierThreshold", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        gam_reag_tier_t_lo, gam_reag_tier_t_hi = min(gam_reag_tier_t_points), max(gam_reag_tier_t_points)
        gam_reag_tier_t_span = (gam_reag_tier_t_hi - gam_reag_tier_t_lo) or 1.0
        gam_reag_tier_t_hist = [0] * bins
        for gam_reag_tier_t_p in gam_reag_tier_t_points:
            gam_reag_tier_t_bi = min(bins - 1, int(((gam_reag_tier_t_p - gam_reag_tier_t_lo) / gam_reag_tier_t_span) * bins))
            gam_reag_tier_t_hist[gam_reag_tier_t_bi] += 1
        gam_reag_tier_t_tot = float(len(gam_reag_tier_t_points))
        gam_reag_tier_t_ent = -sum((c / gam_reag_tier_t_tot) * math.log2(c / gam_reag_tier_t_tot) for c in gam_reag_tier_t_hist if c > 0)
        return {
            "entity": "TierThreshold",
            "bins": gam_reag_tier_t_hist,
            "entropy": round(gam_reag_tier_t_ent, 4),
        }

    def filter_tier_threshold_above_reag(self, min_badge_rarity: float = 33.5) -> List[GamificationReportAggregatorTierThresholdRecord]:
        """Return TierThreshold records in report_aggregator where badge_rarity_reag >= threshold."""
        return [r for r in self._gam_reag_tier_t_registry.values() if r.badge_rarity_reag >= min_badge_rarity]

    def export_tier_threshold_snapshot_reag(self) -> str:
        """Serialize TierThreshold report_aggregator registry state as JSON snapshot."""
        gam_reag_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_reag_stage,
                "badge_rarity": r.badge_rarity_reag,
                "score": r.compute_tier_threshold_score_reag(),
            }
            for r in self._gam_reag_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "report_aggregator", "entity": "TierThreshold", "rows": gam_reag_tier_t_rows}, indent=2)

@dataclass
class GamificationReportAggregatorLeaderboardRowRecord:
    """Analytical Report Aggregator record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_reag_stage: str = "EARNED"
    xp_velocity_reag: float = 11.8
    gam_reag_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "reag", "leaderboard_row"])
    gam_reag_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_reag(self, weight: float = 1.52) -> float:
        """Evaluate reag weighted xp_velocity score for LeaderboardRow."""
        gam_reag_leader_raw = (self.xp_velocity_reag * weight) + 2.8
        gam_reag_leader_clamped = max(9.0, min(105.0, gam_reag_leader_raw))
        return round(gam_reag_leader_clamped, 4)

    def validate_leaderboard_row_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow report_aggregator invariants and xp_velocity bounds [9.0, 105.0]."""
        gam_reag_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_reag_leader_issues.append("GAM-reag-05: missing leaderboard_row_id")
        if self.xp_velocity_reag < 9.0 or self.xp_velocity_reag > 105.0:
            gam_reag_leader_issues.append(f"GAM-reag-05: xp_velocity={self.xp_velocity_reag} outside [9.0, 105.0]")
        if self.gamification_reag_stage not in GAM_REPORT_AGGREGATOR_STATES:
            gam_reag_leader_issues.append(f"GAM-reag-05: invalid stage {self.gamification_reag_stage}")
        return len(gam_reag_leader_issues) == 0, gam_reag_leader_issues


class GamificationReportAggregatorLeaderboardRowProcessor:
    """Analytical Report Aggregator processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 105
    GAM_LEADERBOARD_ROW_FACTOR = 1.52

    def __init__(self):
        self._gam_reag_leader_registry: Dict[str, GamificationReportAggregatorLeaderboardRowRecord] = {}
        self._gam_reag_leader_audit: List[str] = []

    def upsert_leaderboard_row_reag(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationReportAggregatorLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in report_aggregator."""
        gam_reag_leader_rec = GamificationReportAggregatorLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_reag_stage=stage,
            xp_velocity_reag=float(value),
        )
        self._gam_reag_leader_registry[rec_id] = gam_reag_leader_rec
        self._gam_reag_leader_audit.append(f"GAM:reag:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_reag_leader_rec

    def evaluate_leaderboard_row_cohort(self, gam_reag_leader_samples: List[float]) -> Dict[str, Any]:
        """Compute LeaderboardRow cohort dispersion and z-score outlier count."""
        if not gam_reag_leader_samples:
            return {"entity": "LeaderboardRow", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        gam_reag_leader_scaled = [round((v * self.GAM_LEADERBOARD_ROW_FACTOR) + 2.8, 4) for v in gam_reag_leader_samples]
        gam_reag_leader_n = len(gam_reag_leader_scaled)
        gam_reag_leader_mean = sum(gam_reag_leader_scaled) / float(gam_reag_leader_n)
        gam_reag_leader_var = sum((x - gam_reag_leader_mean) ** 2 for x in gam_reag_leader_scaled) / float(gam_reag_leader_n)
        gam_reag_leader_std = math.sqrt(gam_reag_leader_var) or 1e-6
        gam_reag_leader_outliers = sum(1 for x in gam_reag_leader_scaled if abs(x - gam_reag_leader_mean) > 2.0 * gam_reag_leader_std)
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "count": gam_reag_leader_n,
            "mean": round(gam_reag_leader_mean, 4),
            "std_dev": round(gam_reag_leader_std, 4),
            "outliers": gam_reag_leader_outliers,
        }

    def filter_leaderboard_row_above_reag(self, min_xp_velocity: float = 23.0) -> List[GamificationReportAggregatorLeaderboardRowRecord]:
        """Return LeaderboardRow records in report_aggregator where xp_velocity_reag >= threshold."""
        return [r for r in self._gam_reag_leader_registry.values() if r.xp_velocity_reag >= min_xp_velocity]

    def export_leaderboard_row_snapshot_reag(self) -> str:
        """Serialize LeaderboardRow report_aggregator registry state as JSON snapshot."""
        gam_reag_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_reag_stage,
                "xp_velocity": r.xp_velocity_reag,
                "score": r.compute_leaderboard_row_score_reag(),
            }
            for r in self._gam_reag_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "report_aggregator", "entity": "LeaderboardRow", "rows": gam_reag_leader_rows}, indent=2)

@dataclass
class GamificationReportAggregatorQuestMilestoneRecord:
    """Analytical Report Aggregator record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_reag_stage: str = "STREAKING"
    streak_days_reag: float = 23.2
    gam_reag_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "reag", "quest_milestone"])
    gam_reag_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_reag(self, weight: float = 1.69) -> float:
        """Evaluate reag weighted streak_days score for QuestMilestone."""
        gam_reag_quest__raw = (self.streak_days_reag * weight) + 3.2
        gam_reag_quest__clamped = max(20.0, min(134.0, gam_reag_quest__raw))
        return round(gam_reag_quest__clamped, 4)

    def validate_quest_milestone_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone report_aggregator invariants and streak_days bounds [20.0, 134.0]."""
        gam_reag_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_reag_quest__issues.append("GAM-reag-06: missing quest_milestone_id")
        if self.streak_days_reag < 20.0 or self.streak_days_reag > 134.0:
            gam_reag_quest__issues.append(f"GAM-reag-06: streak_days={self.streak_days_reag} outside [20.0, 134.0]")
        if self.gamification_reag_stage not in GAM_REPORT_AGGREGATOR_STATES:
            gam_reag_quest__issues.append(f"GAM-reag-06: invalid stage {self.gamification_reag_stage}")
        return len(gam_reag_quest__issues) == 0, gam_reag_quest__issues


class GamificationReportAggregatorQuestMilestoneProcessor:
    """Analytical Report Aggregator processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 134
    GAM_QUEST_MILESTONE_FACTOR = 1.69

    def __init__(self):
        self._gam_reag_quest__registry: Dict[str, GamificationReportAggregatorQuestMilestoneRecord] = {}
        self._gam_reag_quest__audit: List[str] = []

    def upsert_quest_milestone_reag(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationReportAggregatorQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in report_aggregator."""
        gam_reag_quest__rec = GamificationReportAggregatorQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_reag_stage=stage,
            streak_days_reag=float(value),
        )
        self._gam_reag_quest__registry[rec_id] = gam_reag_quest__rec
        self._gam_reag_quest__audit.append(f"GAM:reag:QuestMilestone:{rec_id}={value:.2f}")
        return gam_reag_quest__rec

    def smooth_quest_milestone_series(self, gam_reag_quest__series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over QuestMilestone streak_days time series."""
        if not gam_reag_quest__series:
            return {"entity": "QuestMilestone", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        gam_reag_quest__ema = gam_reag_quest__series[0] * self.GAM_QUEST_MILESTONE_FACTOR
        gam_reag_quest__prev = gam_reag_quest__ema
        for gam_reag_quest__pt in gam_reag_quest__series[1:]:
            gam_reag_quest__prev = gam_reag_quest__ema
            gam_reag_quest__adj = (gam_reag_quest__pt * self.GAM_QUEST_MILESTONE_FACTOR) + 3.2
            gam_reag_quest__ema = (alpha * gam_reag_quest__adj) + ((1.0 - alpha) * gam_reag_quest__ema)
        return {
            "entity": "QuestMilestone",
            "metric": "streak_days",
            "ema": round(gam_reag_quest__ema, 4),
            "slope": round(gam_reag_quest__ema - gam_reag_quest__prev, 4),
        }

    def filter_quest_milestone_above_reag(self, min_streak_days: float = 37.5) -> List[GamificationReportAggregatorQuestMilestoneRecord]:
        """Return QuestMilestone records in report_aggregator where streak_days_reag >= threshold."""
        return [r for r in self._gam_reag_quest__registry.values() if r.streak_days_reag >= min_streak_days]

    def export_quest_milestone_snapshot_reag(self) -> str:
        """Serialize QuestMilestone report_aggregator registry state as JSON snapshot."""
        gam_reag_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_reag_stage,
                "streak_days": r.streak_days_reag,
                "score": r.compute_quest_milestone_score_reag(),
            }
            for r in self._gam_reag_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "report_aggregator", "entity": "QuestMilestone", "rows": gam_reag_quest__rows}, indent=2)
