"""Enterprise LMS Gamification: Business Intelligence Data Connector.

Domain Code: GAM | Module: gamification.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for XpLedger, StreakTracker, and BadgeAward.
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

GAM_BI_CONNECTOR_VERSION = "2.6.3"
GAM_BI_CONNECTOR_SEED = 323
GAM_BI_CONNECTOR_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_BI_CONNECTOR_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationBiConnectorDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.48
    streak_days: float = 2.15
    tier_progress: float = 63.0
    badge_rarity: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_bi_connector_323"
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

class GamificationBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Gamification (GAM)."""

    def __init__(self, capacity: int = 423):
        self.capacity = capacity
        self._gamification_bi_connector_items: Dict[str, GamificationBiConnectorDescriptor] = {}
        self._gamification_bi_connector_events: List[str] = []

    def register_xp_ledger_gam(self, item: GamificationBiConnectorDescriptor) -> GamificationBiConnectorDescriptor:
        """Register XpLedger descriptor inside Gamification bi_connector."""
        uid = item.gamification_uid
        self._gamification_bi_connector_items[uid] = item
        self._gamification_bi_connector_events.append(f"GAM:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_streak_tracker_gam(self) -> Dict[str, Any]:
        """Summarize xp_velocity and streak_days across registered StreakTracker records."""
        items = list(self._gamification_bi_connector_items.values())
        if not items:
            return {"domain": "gamification", "archetype": "bi_connector", "count": 0, "xp_velocity_avg": 0.0}
        avg_m0 = sum(getattr(it, "xp_velocity", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "streak_days", 0.0) for it in items) / len(items)
        return {
            "domain": "gamification",
            "archetype": "bi_connector",
            "count": len(items),
            "xp_velocity_avg": round(avg_m0, 4),
            "streak_days_avg": round(avg_m1, 4),
        }

@dataclass
class GamificationBiConnectorXpLedgerRecord:
    """Business Intelligence Data Connector record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_bico_stage: str = "EARNED"
    xp_velocity_bico: float = 26.9
    gam_bico_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "bico", "xp_ledger"])
    gam_bico_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_bico(self, weight: float = 1.68) -> float:
        """Evaluate bico weighted xp_velocity score for XpLedger."""
        gam_bico_xp_led_raw = (self.xp_velocity_bico * weight) + 2.9
        gam_bico_xp_led_clamped = max(24.0, min(73.0, gam_bico_xp_led_raw))
        return round(gam_bico_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger bi_connector invariants and xp_velocity bounds [24.0, 73.0]."""
        gam_bico_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_bico_xp_led_issues.append("GAM-bico-01: missing xp_ledger_id")
        if self.xp_velocity_bico < 24.0 or self.xp_velocity_bico > 73.0:
            gam_bico_xp_led_issues.append(f"GAM-bico-01: xp_velocity={self.xp_velocity_bico} outside [24.0, 73.0]")
        if self.gamification_bico_stage not in GAM_BI_CONNECTOR_STATES:
            gam_bico_xp_led_issues.append(f"GAM-bico-01: invalid stage {self.gamification_bico_stage}")
        return len(gam_bico_xp_led_issues) == 0, gam_bico_xp_led_issues


class GamificationBiConnectorXpLedgerProcessor:
    """Business Intelligence Data Connector processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 73
    GAM_XP_LEDGER_FACTOR = 1.68

    def __init__(self):
        self._gam_bico_xp_led_registry: Dict[str, GamificationBiConnectorXpLedgerRecord] = {}
        self._gam_bico_xp_led_audit: List[str] = []

    def upsert_xp_ledger_bico(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationBiConnectorXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in bi_connector."""
        gam_bico_xp_led_rec = GamificationBiConnectorXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_bico_stage=stage,
            xp_velocity_bico=float(value),
        )
        self._gam_bico_xp_led_registry[rec_id] = gam_bico_xp_led_rec
        self._gam_bico_xp_led_audit.append(f"GAM:bico:XpLedger:{rec_id}={value:.2f}")
        return gam_bico_xp_led_rec

    def audit_xp_ledger_drift(self, gam_bico_xp_led_obs: List[float]) -> Dict[str, Any]:
        """Evaluate XpLedger threshold drift and integrity digest."""
        gam_bico_xp_led_breaches = [x for x in gam_bico_xp_led_obs if x < 24.0 or x > 73.0]
        gam_bico_xp_led_digest_src = f"GAM:bico:XpLedger:{len(gam_bico_xp_led_obs)}:{len(gam_bico_xp_led_breaches)}"
        gam_bico_xp_led_digest = hashlib.sha256(gam_bico_xp_led_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_bico_xp_led_ratio = round(len(gam_bico_xp_led_breaches) / float(len(gam_bico_xp_led_obs)), 4) if gam_bico_xp_led_obs else 0.0
        return {
            "entity": "XpLedger",
            "total": len(gam_bico_xp_led_obs),
            "breaches": len(gam_bico_xp_led_breaches),
            "breach_ratio": gam_bico_xp_led_ratio,
            "digest": gam_bico_xp_led_digest,
        }

    def filter_xp_ledger_above_bico(self, min_xp_velocity: float = 24.0) -> List[GamificationBiConnectorXpLedgerRecord]:
        """Return XpLedger records in bi_connector where xp_velocity_bico >= threshold."""
        return [r for r in self._gam_bico_xp_led_registry.values() if r.xp_velocity_bico >= min_xp_velocity]

    def export_xp_ledger_snapshot_bico(self) -> str:
        """Serialize XpLedger bi_connector registry state as JSON snapshot."""
        gam_bico_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_bico_stage,
                "xp_velocity": r.xp_velocity_bico,
                "score": r.compute_xp_ledger_score_bico(),
            }
            for r in self._gam_bico_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "bi_connector", "entity": "XpLedger", "rows": gam_bico_xp_led_rows}, indent=2)

@dataclass
class GamificationBiConnectorStreakTrackerRecord:
    """Business Intelligence Data Connector record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_bico_stage: str = "STREAKING"
    streak_days_bico: float = 12.3
    gam_bico_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "bico", "streak_tracker"])
    gam_bico_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_bico(self, weight: float = 1.0) -> float:
        """Evaluate bico weighted streak_days score for StreakTracker."""
        gam_bico_streak_raw = (self.streak_days_bico * weight) + 2.3
        gam_bico_streak_clamped = max(10.0, min(102.0, gam_bico_streak_raw))
        return round(gam_bico_streak_clamped, 4)

    def validate_streak_tracker_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker bi_connector invariants and streak_days bounds [10.0, 102.0]."""
        gam_bico_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_bico_streak_issues.append("GAM-bico-02: missing streak_tracker_id")
        if self.streak_days_bico < 10.0 or self.streak_days_bico > 102.0:
            gam_bico_streak_issues.append(f"GAM-bico-02: streak_days={self.streak_days_bico} outside [10.0, 102.0]")
        if self.gamification_bico_stage not in GAM_BI_CONNECTOR_STATES:
            gam_bico_streak_issues.append(f"GAM-bico-02: invalid stage {self.gamification_bico_stage}")
        return len(gam_bico_streak_issues) == 0, gam_bico_streak_issues


class GamificationBiConnectorStreakTrackerProcessor:
    """Business Intelligence Data Connector processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 102
    GAM_STREAK_TRACKER_FACTOR = 1.0

    def __init__(self):
        self._gam_bico_streak_registry: Dict[str, GamificationBiConnectorStreakTrackerRecord] = {}
        self._gam_bico_streak_audit: List[str] = []

    def upsert_streak_tracker_bico(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationBiConnectorStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in bi_connector."""
        gam_bico_streak_rec = GamificationBiConnectorStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_bico_stage=stage,
            streak_days_bico=float(value),
        )
        self._gam_bico_streak_registry[rec_id] = gam_bico_streak_rec
        self._gam_bico_streak_audit.append(f"GAM:bico:StreakTracker:{rec_id}={value:.2f}")
        return gam_bico_streak_rec

    def entropy_streak_tracker_buckets(self, gam_bico_streak_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for StreakTracker."""
        if not gam_bico_streak_points:
            return {"entity": "StreakTracker", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        gam_bico_streak_lo, gam_bico_streak_hi = min(gam_bico_streak_points), max(gam_bico_streak_points)
        gam_bico_streak_span = (gam_bico_streak_hi - gam_bico_streak_lo) or 1.0
        gam_bico_streak_hist = [0] * bins
        for gam_bico_streak_p in gam_bico_streak_points:
            gam_bico_streak_bi = min(bins - 1, int(((gam_bico_streak_p - gam_bico_streak_lo) / gam_bico_streak_span) * bins))
            gam_bico_streak_hist[gam_bico_streak_bi] += 1
        gam_bico_streak_tot = float(len(gam_bico_streak_points))
        gam_bico_streak_ent = -sum((c / gam_bico_streak_tot) * math.log2(c / gam_bico_streak_tot) for c in gam_bico_streak_hist if c > 0)
        return {
            "entity": "StreakTracker",
            "bins": gam_bico_streak_hist,
            "entropy": round(gam_bico_streak_ent, 4),
        }

    def filter_streak_tracker_above_bico(self, min_streak_days: float = 13.5) -> List[GamificationBiConnectorStreakTrackerRecord]:
        """Return StreakTracker records in bi_connector where streak_days_bico >= threshold."""
        return [r for r in self._gam_bico_streak_registry.values() if r.streak_days_bico >= min_streak_days]

    def export_streak_tracker_snapshot_bico(self) -> str:
        """Serialize StreakTracker bi_connector registry state as JSON snapshot."""
        gam_bico_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_bico_stage,
                "streak_days": r.streak_days_bico,
                "score": r.compute_streak_tracker_score_bico(),
            }
            for r in self._gam_bico_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "bi_connector", "entity": "StreakTracker", "rows": gam_bico_streak_rows}, indent=2)

@dataclass
class GamificationBiConnectorBadgeAwardRecord:
    """Business Intelligence Data Connector record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_bico_stage: str = "PROMOTED"
    tier_progress_bico: float = 22.7
    gam_bico_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "bico", "badge_award"])
    gam_bico_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_bico(self, weight: float = 1.17) -> float:
        """Evaluate bico weighted tier_progress score for BadgeAward."""
        gam_bico_badge__raw = (self.tier_progress_bico * weight) + 1.7
        gam_bico_badge__clamped = max(21.0, min(131.0, gam_bico_badge__raw))
        return round(gam_bico_badge__clamped, 4)

    def validate_badge_award_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward bi_connector invariants and tier_progress bounds [21.0, 131.0]."""
        gam_bico_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_bico_badge__issues.append("GAM-bico-03: missing badge_award_id")
        if self.tier_progress_bico < 21.0 or self.tier_progress_bico > 131.0:
            gam_bico_badge__issues.append(f"GAM-bico-03: tier_progress={self.tier_progress_bico} outside [21.0, 131.0]")
        if self.gamification_bico_stage not in GAM_BI_CONNECTOR_STATES:
            gam_bico_badge__issues.append(f"GAM-bico-03: invalid stage {self.gamification_bico_stage}")
        return len(gam_bico_badge__issues) == 0, gam_bico_badge__issues


class GamificationBiConnectorBadgeAwardProcessor:
    """Business Intelligence Data Connector processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 131
    GAM_BADGE_AWARD_FACTOR = 1.17

    def __init__(self):
        self._gam_bico_badge__registry: Dict[str, GamificationBiConnectorBadgeAwardRecord] = {}
        self._gam_bico_badge__audit: List[str] = []

    def upsert_badge_award_bico(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationBiConnectorBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in bi_connector."""
        gam_bico_badge__rec = GamificationBiConnectorBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_bico_stage=stage,
            tier_progress_bico=float(value),
        )
        self._gam_bico_badge__registry[rec_id] = gam_bico_badge__rec
        self._gam_bico_badge__audit.append(f"GAM:bico:BadgeAward:{rec_id}={value:.2f}")
        return gam_bico_badge__rec

    def evaluate_badge_award_cohort(self, gam_bico_badge__samples: List[float]) -> Dict[str, Any]:
        """Compute BadgeAward cohort dispersion and z-score outlier count."""
        if not gam_bico_badge__samples:
            return {"entity": "BadgeAward", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        gam_bico_badge__scaled = [round((v * self.GAM_BADGE_AWARD_FACTOR) + 1.7, 4) for v in gam_bico_badge__samples]
        gam_bico_badge__n = len(gam_bico_badge__scaled)
        gam_bico_badge__mean = sum(gam_bico_badge__scaled) / float(gam_bico_badge__n)
        gam_bico_badge__var = sum((x - gam_bico_badge__mean) ** 2 for x in gam_bico_badge__scaled) / float(gam_bico_badge__n)
        gam_bico_badge__std = math.sqrt(gam_bico_badge__var) or 1e-6
        gam_bico_badge__outliers = sum(1 for x in gam_bico_badge__scaled if abs(x - gam_bico_badge__mean) > 2.0 * gam_bico_badge__std)
        return {
            "entity": "BadgeAward",
            "metric": "tier_progress",
            "count": gam_bico_badge__n,
            "mean": round(gam_bico_badge__mean, 4),
            "std_dev": round(gam_bico_badge__std, 4),
            "outliers": gam_bico_badge__outliers,
        }

    def filter_badge_award_above_bico(self, min_tier_progress: float = 28.0) -> List[GamificationBiConnectorBadgeAwardRecord]:
        """Return BadgeAward records in bi_connector where tier_progress_bico >= threshold."""
        return [r for r in self._gam_bico_badge__registry.values() if r.tier_progress_bico >= min_tier_progress]

    def export_badge_award_snapshot_bico(self) -> str:
        """Serialize BadgeAward bi_connector registry state as JSON snapshot."""
        gam_bico_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_bico_stage,
                "tier_progress": r.tier_progress_bico,
                "score": r.compute_badge_award_score_bico(),
            }
            for r in self._gam_bico_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "bi_connector", "entity": "BadgeAward", "rows": gam_bico_badge__rows}, indent=2)

@dataclass
class GamificationBiConnectorTierThresholdRecord:
    """Business Intelligence Data Connector record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_bico_stage: str = "CLAIMED"
    badge_rarity_bico: float = 8.1
    gam_bico_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "bico", "tier_threshold"])
    gam_bico_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_bico(self, weight: float = 1.34) -> float:
        """Evaluate bico weighted badge_rarity score for TierThreshold."""
        gam_bico_tier_t_raw = (self.badge_rarity_bico * weight) + 1.1
        gam_bico_tier_t_clamped = max(7.0, min(160.0, gam_bico_tier_t_raw))
        return round(gam_bico_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold bi_connector invariants and badge_rarity bounds [7.0, 160.0]."""
        gam_bico_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_bico_tier_t_issues.append("GAM-bico-04: missing tier_threshold_id")
        if self.badge_rarity_bico < 7.0 or self.badge_rarity_bico > 160.0:
            gam_bico_tier_t_issues.append(f"GAM-bico-04: badge_rarity={self.badge_rarity_bico} outside [7.0, 160.0]")
        if self.gamification_bico_stage not in GAM_BI_CONNECTOR_STATES:
            gam_bico_tier_t_issues.append(f"GAM-bico-04: invalid stage {self.gamification_bico_stage}")
        return len(gam_bico_tier_t_issues) == 0, gam_bico_tier_t_issues


class GamificationBiConnectorTierThresholdProcessor:
    """Business Intelligence Data Connector processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 160
    GAM_TIER_THRESHOLD_FACTOR = 1.34

    def __init__(self):
        self._gam_bico_tier_t_registry: Dict[str, GamificationBiConnectorTierThresholdRecord] = {}
        self._gam_bico_tier_t_audit: List[str] = []

    def upsert_tier_threshold_bico(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationBiConnectorTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in bi_connector."""
        gam_bico_tier_t_rec = GamificationBiConnectorTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_bico_stage=stage,
            badge_rarity_bico=float(value),
        )
        self._gam_bico_tier_t_registry[rec_id] = gam_bico_tier_t_rec
        self._gam_bico_tier_t_audit.append(f"GAM:bico:TierThreshold:{rec_id}={value:.2f}")
        return gam_bico_tier_t_rec

    def smooth_tier_threshold_series(self, gam_bico_tier_t_series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over TierThreshold badge_rarity time series."""
        if not gam_bico_tier_t_series:
            return {"entity": "TierThreshold", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        gam_bico_tier_t_ema = gam_bico_tier_t_series[0] * self.GAM_TIER_THRESHOLD_FACTOR
        gam_bico_tier_t_prev = gam_bico_tier_t_ema
        for gam_bico_tier_t_pt in gam_bico_tier_t_series[1:]:
            gam_bico_tier_t_prev = gam_bico_tier_t_ema
            gam_bico_tier_t_adj = (gam_bico_tier_t_pt * self.GAM_TIER_THRESHOLD_FACTOR) + 1.1
            gam_bico_tier_t_ema = (alpha * gam_bico_tier_t_adj) + ((1.0 - alpha) * gam_bico_tier_t_ema)
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "ema": round(gam_bico_tier_t_ema, 4),
            "slope": round(gam_bico_tier_t_ema - gam_bico_tier_t_prev, 4),
        }

    def filter_tier_threshold_above_bico(self, min_badge_rarity: float = 17.5) -> List[GamificationBiConnectorTierThresholdRecord]:
        """Return TierThreshold records in bi_connector where badge_rarity_bico >= threshold."""
        return [r for r in self._gam_bico_tier_t_registry.values() if r.badge_rarity_bico >= min_badge_rarity]

    def export_tier_threshold_snapshot_bico(self) -> str:
        """Serialize TierThreshold bi_connector registry state as JSON snapshot."""
        gam_bico_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_bico_stage,
                "badge_rarity": r.badge_rarity_bico,
                "score": r.compute_tier_threshold_score_bico(),
            }
            for r in self._gam_bico_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "bi_connector", "entity": "TierThreshold", "rows": gam_bico_tier_t_rows}, indent=2)

@dataclass
class GamificationBiConnectorLeaderboardRowRecord:
    """Business Intelligence Data Connector record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_bico_stage: str = "EARNED"
    xp_velocity_bico: float = 18.5
    gam_bico_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "bico", "leaderboard_row"])
    gam_bico_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_bico(self, weight: float = 1.51) -> float:
        """Evaluate bico weighted xp_velocity score for LeaderboardRow."""
        gam_bico_leader_raw = (self.xp_velocity_bico * weight) + 0.5
        gam_bico_leader_clamped = max(18.0, min(189.0, gam_bico_leader_raw))
        return round(gam_bico_leader_clamped, 4)

    def validate_leaderboard_row_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow bi_connector invariants and xp_velocity bounds [18.0, 189.0]."""
        gam_bico_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_bico_leader_issues.append("GAM-bico-05: missing leaderboard_row_id")
        if self.xp_velocity_bico < 18.0 or self.xp_velocity_bico > 189.0:
            gam_bico_leader_issues.append(f"GAM-bico-05: xp_velocity={self.xp_velocity_bico} outside [18.0, 189.0]")
        if self.gamification_bico_stage not in GAM_BI_CONNECTOR_STATES:
            gam_bico_leader_issues.append(f"GAM-bico-05: invalid stage {self.gamification_bico_stage}")
        return len(gam_bico_leader_issues) == 0, gam_bico_leader_issues


class GamificationBiConnectorLeaderboardRowProcessor:
    """Business Intelligence Data Connector processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 189
    GAM_LEADERBOARD_ROW_FACTOR = 1.51

    def __init__(self):
        self._gam_bico_leader_registry: Dict[str, GamificationBiConnectorLeaderboardRowRecord] = {}
        self._gam_bico_leader_audit: List[str] = []

    def upsert_leaderboard_row_bico(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationBiConnectorLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in bi_connector."""
        gam_bico_leader_rec = GamificationBiConnectorLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_bico_stage=stage,
            xp_velocity_bico=float(value),
        )
        self._gam_bico_leader_registry[rec_id] = gam_bico_leader_rec
        self._gam_bico_leader_audit.append(f"GAM:bico:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_bico_leader_rec

    def quantiles_leaderboard_row_band(self, gam_bico_leader_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LeaderboardRow xp_velocity."""
        if not gam_bico_leader_values:
            return {"entity": "LeaderboardRow", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_bico_leader_sorted = sorted(round(v * self.GAM_LEADERBOARD_ROW_FACTOR + 0.5, 4) for v in gam_bico_leader_values)
        gam_bico_leader_k = len(gam_bico_leader_sorted) - 1
        gam_bico_leader_p25 = gam_bico_leader_sorted[int(0.25 * gam_bico_leader_k)]
        gam_bico_leader_p50 = gam_bico_leader_sorted[int(0.50 * gam_bico_leader_k)]
        gam_bico_leader_p90 = gam_bico_leader_sorted[int(0.90 * gam_bico_leader_k)]
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "p25": gam_bico_leader_p25,
            "p50": gam_bico_leader_p50,
            "p90": gam_bico_leader_p90,
        }

    def filter_leaderboard_row_above_bico(self, min_xp_velocity: float = 32.0) -> List[GamificationBiConnectorLeaderboardRowRecord]:
        """Return LeaderboardRow records in bi_connector where xp_velocity_bico >= threshold."""
        return [r for r in self._gam_bico_leader_registry.values() if r.xp_velocity_bico >= min_xp_velocity]

    def export_leaderboard_row_snapshot_bico(self) -> str:
        """Serialize LeaderboardRow bi_connector registry state as JSON snapshot."""
        gam_bico_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_bico_stage,
                "xp_velocity": r.xp_velocity_bico,
                "score": r.compute_leaderboard_row_score_bico(),
            }
            for r in self._gam_bico_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "bi_connector", "entity": "LeaderboardRow", "rows": gam_bico_leader_rows}, indent=2)

@dataclass
class GamificationBiConnectorQuestMilestoneRecord:
    """Business Intelligence Data Connector record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_bico_stage: str = "STREAKING"
    streak_days_bico: float = 8.6
    gam_bico_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "bico", "quest_milestone"])
    gam_bico_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_bico(self, weight: float = 1.68) -> float:
        """Evaluate bico weighted streak_days score for QuestMilestone."""
        gam_bico_quest__raw = (self.streak_days_bico * weight) + 4.6
        gam_bico_quest__clamped = max(4.0, min(68.0, gam_bico_quest__raw))
        return round(gam_bico_quest__clamped, 4)

    def validate_quest_milestone_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone bi_connector invariants and streak_days bounds [4.0, 68.0]."""
        gam_bico_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_bico_quest__issues.append("GAM-bico-06: missing quest_milestone_id")
        if self.streak_days_bico < 4.0 or self.streak_days_bico > 68.0:
            gam_bico_quest__issues.append(f"GAM-bico-06: streak_days={self.streak_days_bico} outside [4.0, 68.0]")
        if self.gamification_bico_stage not in GAM_BI_CONNECTOR_STATES:
            gam_bico_quest__issues.append(f"GAM-bico-06: invalid stage {self.gamification_bico_stage}")
        return len(gam_bico_quest__issues) == 0, gam_bico_quest__issues


class GamificationBiConnectorQuestMilestoneProcessor:
    """Business Intelligence Data Connector processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 68
    GAM_QUEST_MILESTONE_FACTOR = 1.68

    def __init__(self):
        self._gam_bico_quest__registry: Dict[str, GamificationBiConnectorQuestMilestoneRecord] = {}
        self._gam_bico_quest__audit: List[str] = []

    def upsert_quest_milestone_bico(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationBiConnectorQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in bi_connector."""
        gam_bico_quest__rec = GamificationBiConnectorQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_bico_stage=stage,
            streak_days_bico=float(value),
        )
        self._gam_bico_quest__registry[rec_id] = gam_bico_quest__rec
        self._gam_bico_quest__audit.append(f"GAM:bico:QuestMilestone:{rec_id}={value:.2f}")
        return gam_bico_quest__rec

    def audit_quest_milestone_drift(self, gam_bico_quest__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QuestMilestone threshold drift and integrity digest."""
        gam_bico_quest__breaches = [x for x in gam_bico_quest__obs if x < 4.0 or x > 68.0]
        gam_bico_quest__digest_src = f"GAM:bico:QuestMilestone:{len(gam_bico_quest__obs)}:{len(gam_bico_quest__breaches)}"
        gam_bico_quest__digest = hashlib.sha256(gam_bico_quest__digest_src.encode("utf-8")).hexdigest()[:16]
        gam_bico_quest__ratio = round(len(gam_bico_quest__breaches) / float(len(gam_bico_quest__obs)), 4) if gam_bico_quest__obs else 0.0
        return {
            "entity": "QuestMilestone",
            "total": len(gam_bico_quest__obs),
            "breaches": len(gam_bico_quest__breaches),
            "breach_ratio": gam_bico_quest__ratio,
            "digest": gam_bico_quest__digest,
        }

    def filter_quest_milestone_above_bico(self, min_streak_days: float = 21.5) -> List[GamificationBiConnectorQuestMilestoneRecord]:
        """Return QuestMilestone records in bi_connector where streak_days_bico >= threshold."""
        return [r for r in self._gam_bico_quest__registry.values() if r.streak_days_bico >= min_streak_days]

    def export_quest_milestone_snapshot_bico(self) -> str:
        """Serialize QuestMilestone bi_connector registry state as JSON snapshot."""
        gam_bico_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_bico_stage,
                "streak_days": r.streak_days_bico,
                "score": r.compute_quest_milestone_score_bico(),
            }
            for r in self._gam_bico_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "bi_connector", "entity": "QuestMilestone", "rows": gam_bico_quest__rows}, indent=2)
