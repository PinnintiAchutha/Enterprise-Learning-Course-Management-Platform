"""Enterprise LMS Gamification: Security Boundary Interceptor.

Domain Code: GAM | Module: gamification.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for XpLedger, StreakTracker, and BadgeAward.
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

GAM_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
GAM_SECURITY_INTERCEPTOR_SEED = 295
GAM_SECURITY_INTERCEPTOR_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_SECURITY_INTERCEPTOR_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationSecurityInterceptorDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.7
    streak_days: float = 2.25
    tier_progress: float = 35.0
    badge_rarity: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_security_interceptor_295"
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

class GamificationSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Gamification (GAM)."""

    def __init__(self, capacity: float = 35.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._gamification_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_xp_ledger_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for XpLedger actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._gamification_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._gamification_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._gamification_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_streak_tracker_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from StreakTracker input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class GamificationSecurityInterceptorXpLedgerRecord:
    """Security Boundary Interceptor record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_sein_stage: str = "EARNED"
    xp_velocity_sein: float = 24.9
    gam_sein_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "xp_ledger"])
    gam_sein_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_sein(self, weight: float = 1.4) -> float:
        """Evaluate sein weighted xp_velocity score for XpLedger."""
        gam_sein_xp_led_raw = (self.xp_velocity_sein * weight) + 3.9
        gam_sein_xp_led_clamped = max(21.0, min(195.0, gam_sein_xp_led_raw))
        return round(gam_sein_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger security_interceptor invariants and xp_velocity bounds [21.0, 195.0]."""
        gam_sein_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_sein_xp_led_issues.append("GAM-sein-01: missing xp_ledger_id")
        if self.xp_velocity_sein < 21.0 or self.xp_velocity_sein > 195.0:
            gam_sein_xp_led_issues.append(f"GAM-sein-01: xp_velocity={self.xp_velocity_sein} outside [21.0, 195.0]")
        if self.gamification_sein_stage not in GAM_SECURITY_INTERCEPTOR_STATES:
            gam_sein_xp_led_issues.append(f"GAM-sein-01: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_xp_led_issues) == 0, gam_sein_xp_led_issues


class GamificationSecurityInterceptorXpLedgerProcessor:
    """Security Boundary Interceptor processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 195
    GAM_XP_LEDGER_FACTOR = 1.4

    def __init__(self):
        self._gam_sein_xp_led_registry: Dict[str, GamificationSecurityInterceptorXpLedgerRecord] = {}
        self._gam_sein_xp_led_audit: List[str] = []

    def upsert_xp_ledger_sein(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationSecurityInterceptorXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in security_interceptor."""
        gam_sein_xp_led_rec = GamificationSecurityInterceptorXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_sein_stage=stage,
            xp_velocity_sein=float(value),
        )
        self._gam_sein_xp_led_registry[rec_id] = gam_sein_xp_led_rec
        self._gam_sein_xp_led_audit.append(f"GAM:sein:XpLedger:{rec_id}={value:.2f}")
        return gam_sein_xp_led_rec

    def entropy_xp_ledger_buckets(self, gam_sein_xp_led_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for XpLedger."""
        if not gam_sein_xp_led_points:
            return {"entity": "XpLedger", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        gam_sein_xp_led_lo, gam_sein_xp_led_hi = min(gam_sein_xp_led_points), max(gam_sein_xp_led_points)
        gam_sein_xp_led_span = (gam_sein_xp_led_hi - gam_sein_xp_led_lo) or 1.0
        gam_sein_xp_led_hist = [0] * bins
        for gam_sein_xp_led_p in gam_sein_xp_led_points:
            gam_sein_xp_led_bi = min(bins - 1, int(((gam_sein_xp_led_p - gam_sein_xp_led_lo) / gam_sein_xp_led_span) * bins))
            gam_sein_xp_led_hist[gam_sein_xp_led_bi] += 1
        gam_sein_xp_led_tot = float(len(gam_sein_xp_led_points))
        gam_sein_xp_led_ent = -sum((c / gam_sein_xp_led_tot) * math.log2(c / gam_sein_xp_led_tot) for c in gam_sein_xp_led_hist if c > 0)
        return {
            "entity": "XpLedger",
            "bins": gam_sein_xp_led_hist,
            "entropy": round(gam_sein_xp_led_ent, 4),
        }

    def filter_xp_ledger_above_sein(self, min_xp_velocity: float = 21.0) -> List[GamificationSecurityInterceptorXpLedgerRecord]:
        """Return XpLedger records in security_interceptor where xp_velocity_sein >= threshold."""
        return [r for r in self._gam_sein_xp_led_registry.values() if r.xp_velocity_sein >= min_xp_velocity]

    def export_xp_ledger_snapshot_sein(self) -> str:
        """Serialize XpLedger security_interceptor registry state as JSON snapshot."""
        gam_sein_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_sein_stage,
                "xp_velocity": r.xp_velocity_sein,
                "score": r.compute_xp_ledger_score_sein(),
            }
            for r in self._gam_sein_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "security_interceptor", "entity": "XpLedger", "rows": gam_sein_xp_led_rows}, indent=2)

@dataclass
class GamificationSecurityInterceptorStreakTrackerRecord:
    """Security Boundary Interceptor record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_sein_stage: str = "STREAKING"
    streak_days_sein: float = 7.5
    gam_sein_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "streak_tracker"])
    gam_sein_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_sein(self, weight: float = 1.57) -> float:
        """Evaluate sein weighted streak_days score for StreakTracker."""
        gam_sein_streak_raw = (self.streak_days_sein * weight) + 0.5
        gam_sein_streak_clamped = max(7.0, min(74.0, gam_sein_streak_raw))
        return round(gam_sein_streak_clamped, 4)

    def validate_streak_tracker_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker security_interceptor invariants and streak_days bounds [7.0, 74.0]."""
        gam_sein_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_sein_streak_issues.append("GAM-sein-02: missing streak_tracker_id")
        if self.streak_days_sein < 7.0 or self.streak_days_sein > 74.0:
            gam_sein_streak_issues.append(f"GAM-sein-02: streak_days={self.streak_days_sein} outside [7.0, 74.0]")
        if self.gamification_sein_stage not in GAM_SECURITY_INTERCEPTOR_STATES:
            gam_sein_streak_issues.append(f"GAM-sein-02: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_streak_issues) == 0, gam_sein_streak_issues


class GamificationSecurityInterceptorStreakTrackerProcessor:
    """Security Boundary Interceptor processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 74
    GAM_STREAK_TRACKER_FACTOR = 1.57

    def __init__(self):
        self._gam_sein_streak_registry: Dict[str, GamificationSecurityInterceptorStreakTrackerRecord] = {}
        self._gam_sein_streak_audit: List[str] = []

    def upsert_streak_tracker_sein(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationSecurityInterceptorStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in security_interceptor."""
        gam_sein_streak_rec = GamificationSecurityInterceptorStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_sein_stage=stage,
            streak_days_sein=float(value),
        )
        self._gam_sein_streak_registry[rec_id] = gam_sein_streak_rec
        self._gam_sein_streak_audit.append(f"GAM:sein:StreakTracker:{rec_id}={value:.2f}")
        return gam_sein_streak_rec

    def evaluate_streak_tracker_cohort(self, gam_sein_streak_samples: List[float]) -> Dict[str, Any]:
        """Compute StreakTracker cohort dispersion and z-score outlier count."""
        if not gam_sein_streak_samples:
            return {"entity": "StreakTracker", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        gam_sein_streak_scaled = [round((v * self.GAM_STREAK_TRACKER_FACTOR) + 0.5, 4) for v in gam_sein_streak_samples]
        gam_sein_streak_n = len(gam_sein_streak_scaled)
        gam_sein_streak_mean = sum(gam_sein_streak_scaled) / float(gam_sein_streak_n)
        gam_sein_streak_var = sum((x - gam_sein_streak_mean) ** 2 for x in gam_sein_streak_scaled) / float(gam_sein_streak_n)
        gam_sein_streak_std = math.sqrt(gam_sein_streak_var) or 1e-6
        gam_sein_streak_outliers = sum(1 for x in gam_sein_streak_scaled if abs(x - gam_sein_streak_mean) > 2.0 * gam_sein_streak_std)
        return {
            "entity": "StreakTracker",
            "metric": "streak_days",
            "count": gam_sein_streak_n,
            "mean": round(gam_sein_streak_mean, 4),
            "std_dev": round(gam_sein_streak_std, 4),
            "outliers": gam_sein_streak_outliers,
        }

    def filter_streak_tracker_above_sein(self, min_streak_days: float = 10.5) -> List[GamificationSecurityInterceptorStreakTrackerRecord]:
        """Return StreakTracker records in security_interceptor where streak_days_sein >= threshold."""
        return [r for r in self._gam_sein_streak_registry.values() if r.streak_days_sein >= min_streak_days]

    def export_streak_tracker_snapshot_sein(self) -> str:
        """Serialize StreakTracker security_interceptor registry state as JSON snapshot."""
        gam_sein_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_sein_stage,
                "streak_days": r.streak_days_sein,
                "score": r.compute_streak_tracker_score_sein(),
            }
            for r in self._gam_sein_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "security_interceptor", "entity": "StreakTracker", "rows": gam_sein_streak_rows}, indent=2)

@dataclass
class GamificationSecurityInterceptorBadgeAwardRecord:
    """Security Boundary Interceptor record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_sein_stage: str = "PROMOTED"
    tier_progress_sein: float = 19.8
    gam_sein_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "badge_award"])
    gam_sein_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_sein(self, weight: float = 1.74) -> float:
        """Evaluate sein weighted tier_progress score for BadgeAward."""
        gam_sein_badge__raw = (self.tier_progress_sein * weight) + 1.8
        gam_sein_badge__clamped = max(18.0, min(103.0, gam_sein_badge__raw))
        return round(gam_sein_badge__clamped, 4)

    def validate_badge_award_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward security_interceptor invariants and tier_progress bounds [18.0, 103.0]."""
        gam_sein_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_sein_badge__issues.append("GAM-sein-03: missing badge_award_id")
        if self.tier_progress_sein < 18.0 or self.tier_progress_sein > 103.0:
            gam_sein_badge__issues.append(f"GAM-sein-03: tier_progress={self.tier_progress_sein} outside [18.0, 103.0]")
        if self.gamification_sein_stage not in GAM_SECURITY_INTERCEPTOR_STATES:
            gam_sein_badge__issues.append(f"GAM-sein-03: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_badge__issues) == 0, gam_sein_badge__issues


class GamificationSecurityInterceptorBadgeAwardProcessor:
    """Security Boundary Interceptor processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 103
    GAM_BADGE_AWARD_FACTOR = 1.74

    def __init__(self):
        self._gam_sein_badge__registry: Dict[str, GamificationSecurityInterceptorBadgeAwardRecord] = {}
        self._gam_sein_badge__audit: List[str] = []

    def upsert_badge_award_sein(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationSecurityInterceptorBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in security_interceptor."""
        gam_sein_badge__rec = GamificationSecurityInterceptorBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_sein_stage=stage,
            tier_progress_sein=float(value),
        )
        self._gam_sein_badge__registry[rec_id] = gam_sein_badge__rec
        self._gam_sein_badge__audit.append(f"GAM:sein:BadgeAward:{rec_id}={value:.2f}")
        return gam_sein_badge__rec

    def smooth_badge_award_series(self, gam_sein_badge__series: List[float], alpha: float = 0.72) -> Dict[str, Any]:
        """Apply exponential smoothing over BadgeAward tier_progress time series."""
        if not gam_sein_badge__series:
            return {"entity": "BadgeAward", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        gam_sein_badge__ema = gam_sein_badge__series[0] * self.GAM_BADGE_AWARD_FACTOR
        gam_sein_badge__prev = gam_sein_badge__ema
        for gam_sein_badge__pt in gam_sein_badge__series[1:]:
            gam_sein_badge__prev = gam_sein_badge__ema
            gam_sein_badge__adj = (gam_sein_badge__pt * self.GAM_BADGE_AWARD_FACTOR) + 1.8
            gam_sein_badge__ema = (alpha * gam_sein_badge__adj) + ((1.0 - alpha) * gam_sein_badge__ema)
        return {
            "entity": "BadgeAward",
            "metric": "tier_progress",
            "ema": round(gam_sein_badge__ema, 4),
            "slope": round(gam_sein_badge__ema - gam_sein_badge__prev, 4),
        }

    def filter_badge_award_above_sein(self, min_tier_progress: float = 25.0) -> List[GamificationSecurityInterceptorBadgeAwardRecord]:
        """Return BadgeAward records in security_interceptor where tier_progress_sein >= threshold."""
        return [r for r in self._gam_sein_badge__registry.values() if r.tier_progress_sein >= min_tier_progress]

    def export_badge_award_snapshot_sein(self) -> str:
        """Serialize BadgeAward security_interceptor registry state as JSON snapshot."""
        gam_sein_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_sein_stage,
                "tier_progress": r.tier_progress_sein,
                "score": r.compute_badge_award_score_sein(),
            }
            for r in self._gam_sein_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "security_interceptor", "entity": "BadgeAward", "rows": gam_sein_badge__rows}, indent=2)

@dataclass
class GamificationSecurityInterceptorTierThresholdRecord:
    """Security Boundary Interceptor record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_sein_stage: str = "CLAIMED"
    badge_rarity_sein: float = 7.1
    gam_sein_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "tier_threshold"])
    gam_sein_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_sein(self, weight: float = 1.06) -> float:
        """Evaluate sein weighted badge_rarity score for TierThreshold."""
        gam_sein_tier_t_raw = (self.badge_rarity_sein * weight) + 3.1
        gam_sein_tier_t_clamped = max(4.0, min(132.0, gam_sein_tier_t_raw))
        return round(gam_sein_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold security_interceptor invariants and badge_rarity bounds [4.0, 132.0]."""
        gam_sein_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_sein_tier_t_issues.append("GAM-sein-04: missing tier_threshold_id")
        if self.badge_rarity_sein < 4.0 or self.badge_rarity_sein > 132.0:
            gam_sein_tier_t_issues.append(f"GAM-sein-04: badge_rarity={self.badge_rarity_sein} outside [4.0, 132.0]")
        if self.gamification_sein_stage not in GAM_SECURITY_INTERCEPTOR_STATES:
            gam_sein_tier_t_issues.append(f"GAM-sein-04: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_tier_t_issues) == 0, gam_sein_tier_t_issues


class GamificationSecurityInterceptorTierThresholdProcessor:
    """Security Boundary Interceptor processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 132
    GAM_TIER_THRESHOLD_FACTOR = 1.06

    def __init__(self):
        self._gam_sein_tier_t_registry: Dict[str, GamificationSecurityInterceptorTierThresholdRecord] = {}
        self._gam_sein_tier_t_audit: List[str] = []

    def upsert_tier_threshold_sein(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationSecurityInterceptorTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in security_interceptor."""
        gam_sein_tier_t_rec = GamificationSecurityInterceptorTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_sein_stage=stage,
            badge_rarity_sein=float(value),
        )
        self._gam_sein_tier_t_registry[rec_id] = gam_sein_tier_t_rec
        self._gam_sein_tier_t_audit.append(f"GAM:sein:TierThreshold:{rec_id}={value:.2f}")
        return gam_sein_tier_t_rec

    def quantiles_tier_threshold_band(self, gam_sein_tier_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TierThreshold badge_rarity."""
        if not gam_sein_tier_t_values:
            return {"entity": "TierThreshold", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_sein_tier_t_sorted = sorted(round(v * self.GAM_TIER_THRESHOLD_FACTOR + 3.1, 4) for v in gam_sein_tier_t_values)
        gam_sein_tier_t_k = len(gam_sein_tier_t_sorted) - 1
        gam_sein_tier_t_p25 = gam_sein_tier_t_sorted[int(0.25 * gam_sein_tier_t_k)]
        gam_sein_tier_t_p50 = gam_sein_tier_t_sorted[int(0.50 * gam_sein_tier_t_k)]
        gam_sein_tier_t_p90 = gam_sein_tier_t_sorted[int(0.90 * gam_sein_tier_t_k)]
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "p25": gam_sein_tier_t_p25,
            "p50": gam_sein_tier_t_p50,
            "p90": gam_sein_tier_t_p90,
        }

    def filter_tier_threshold_above_sein(self, min_badge_rarity: float = 14.5) -> List[GamificationSecurityInterceptorTierThresholdRecord]:
        """Return TierThreshold records in security_interceptor where badge_rarity_sein >= threshold."""
        return [r for r in self._gam_sein_tier_t_registry.values() if r.badge_rarity_sein >= min_badge_rarity]

    def export_tier_threshold_snapshot_sein(self) -> str:
        """Serialize TierThreshold security_interceptor registry state as JSON snapshot."""
        gam_sein_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_sein_stage,
                "badge_rarity": r.badge_rarity_sein,
                "score": r.compute_tier_threshold_score_sein(),
            }
            for r in self._gam_sein_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "security_interceptor", "entity": "TierThreshold", "rows": gam_sein_tier_t_rows}, indent=2)

@dataclass
class GamificationSecurityInterceptorLeaderboardRowRecord:
    """Security Boundary Interceptor record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_sein_stage: str = "EARNED"
    xp_velocity_sein: float = 19.4
    gam_sein_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "leaderboard_row"])
    gam_sein_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_sein(self, weight: float = 1.23) -> float:
        """Evaluate sein weighted xp_velocity score for LeaderboardRow."""
        gam_sein_leader_raw = (self.xp_velocity_sein * weight) + 4.4
        gam_sein_leader_clamped = max(15.0, min(161.0, gam_sein_leader_raw))
        return round(gam_sein_leader_clamped, 4)

    def validate_leaderboard_row_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow security_interceptor invariants and xp_velocity bounds [15.0, 161.0]."""
        gam_sein_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_sein_leader_issues.append("GAM-sein-05: missing leaderboard_row_id")
        if self.xp_velocity_sein < 15.0 or self.xp_velocity_sein > 161.0:
            gam_sein_leader_issues.append(f"GAM-sein-05: xp_velocity={self.xp_velocity_sein} outside [15.0, 161.0]")
        if self.gamification_sein_stage not in GAM_SECURITY_INTERCEPTOR_STATES:
            gam_sein_leader_issues.append(f"GAM-sein-05: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_leader_issues) == 0, gam_sein_leader_issues


class GamificationSecurityInterceptorLeaderboardRowProcessor:
    """Security Boundary Interceptor processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 161
    GAM_LEADERBOARD_ROW_FACTOR = 1.23

    def __init__(self):
        self._gam_sein_leader_registry: Dict[str, GamificationSecurityInterceptorLeaderboardRowRecord] = {}
        self._gam_sein_leader_audit: List[str] = []

    def upsert_leaderboard_row_sein(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationSecurityInterceptorLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in security_interceptor."""
        gam_sein_leader_rec = GamificationSecurityInterceptorLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_sein_stage=stage,
            xp_velocity_sein=float(value),
        )
        self._gam_sein_leader_registry[rec_id] = gam_sein_leader_rec
        self._gam_sein_leader_audit.append(f"GAM:sein:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_sein_leader_rec

    def audit_leaderboard_row_drift(self, gam_sein_leader_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LeaderboardRow threshold drift and integrity digest."""
        gam_sein_leader_breaches = [x for x in gam_sein_leader_obs if x < 15.0 or x > 161.0]
        gam_sein_leader_digest_src = f"GAM:sein:LeaderboardRow:{len(gam_sein_leader_obs)}:{len(gam_sein_leader_breaches)}"
        gam_sein_leader_digest = hashlib.sha256(gam_sein_leader_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_sein_leader_ratio = round(len(gam_sein_leader_breaches) / float(len(gam_sein_leader_obs)), 4) if gam_sein_leader_obs else 0.0
        return {
            "entity": "LeaderboardRow",
            "total": len(gam_sein_leader_obs),
            "breaches": len(gam_sein_leader_breaches),
            "breach_ratio": gam_sein_leader_ratio,
            "digest": gam_sein_leader_digest,
        }

    def filter_leaderboard_row_above_sein(self, min_xp_velocity: float = 29.0) -> List[GamificationSecurityInterceptorLeaderboardRowRecord]:
        """Return LeaderboardRow records in security_interceptor where xp_velocity_sein >= threshold."""
        return [r for r in self._gam_sein_leader_registry.values() if r.xp_velocity_sein >= min_xp_velocity]

    def export_leaderboard_row_snapshot_sein(self) -> str:
        """Serialize LeaderboardRow security_interceptor registry state as JSON snapshot."""
        gam_sein_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_sein_stage,
                "xp_velocity": r.xp_velocity_sein,
                "score": r.compute_leaderboard_row_score_sein(),
            }
            for r in self._gam_sein_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "security_interceptor", "entity": "LeaderboardRow", "rows": gam_sein_leader_rows}, indent=2)

@dataclass
class GamificationSecurityInterceptorQuestMilestoneRecord:
    """Security Boundary Interceptor record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_sein_stage: str = "STREAKING"
    streak_days_sein: float = 2.0
    gam_sein_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "quest_milestone"])
    gam_sein_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_sein(self, weight: float = 1.4) -> float:
        """Evaluate sein weighted streak_days score for QuestMilestone."""
        gam_sein_quest__raw = (self.streak_days_sein * weight) + 1.0
        gam_sein_quest__clamped = max(1.0, min(190.0, gam_sein_quest__raw))
        return round(gam_sein_quest__clamped, 4)

    def validate_quest_milestone_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone security_interceptor invariants and streak_days bounds [1.0, 190.0]."""
        gam_sein_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_sein_quest__issues.append("GAM-sein-06: missing quest_milestone_id")
        if self.streak_days_sein < 1.0 or self.streak_days_sein > 190.0:
            gam_sein_quest__issues.append(f"GAM-sein-06: streak_days={self.streak_days_sein} outside [1.0, 190.0]")
        if self.gamification_sein_stage not in GAM_SECURITY_INTERCEPTOR_STATES:
            gam_sein_quest__issues.append(f"GAM-sein-06: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_quest__issues) == 0, gam_sein_quest__issues


class GamificationSecurityInterceptorQuestMilestoneProcessor:
    """Security Boundary Interceptor processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 190
    GAM_QUEST_MILESTONE_FACTOR = 1.4

    def __init__(self):
        self._gam_sein_quest__registry: Dict[str, GamificationSecurityInterceptorQuestMilestoneRecord] = {}
        self._gam_sein_quest__audit: List[str] = []

    def upsert_quest_milestone_sein(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationSecurityInterceptorQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in security_interceptor."""
        gam_sein_quest__rec = GamificationSecurityInterceptorQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_sein_stage=stage,
            streak_days_sein=float(value),
        )
        self._gam_sein_quest__registry[rec_id] = gam_sein_quest__rec
        self._gam_sein_quest__audit.append(f"GAM:sein:QuestMilestone:{rec_id}={value:.2f}")
        return gam_sein_quest__rec

    def entropy_quest_milestone_buckets(self, gam_sein_quest__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QuestMilestone."""
        if not gam_sein_quest__points:
            return {"entity": "QuestMilestone", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        gam_sein_quest__lo, gam_sein_quest__hi = min(gam_sein_quest__points), max(gam_sein_quest__points)
        gam_sein_quest__span = (gam_sein_quest__hi - gam_sein_quest__lo) or 1.0
        gam_sein_quest__hist = [0] * bins
        for gam_sein_quest__p in gam_sein_quest__points:
            gam_sein_quest__bi = min(bins - 1, int(((gam_sein_quest__p - gam_sein_quest__lo) / gam_sein_quest__span) * bins))
            gam_sein_quest__hist[gam_sein_quest__bi] += 1
        gam_sein_quest__tot = float(len(gam_sein_quest__points))
        gam_sein_quest__ent = -sum((c / gam_sein_quest__tot) * math.log2(c / gam_sein_quest__tot) for c in gam_sein_quest__hist if c > 0)
        return {
            "entity": "QuestMilestone",
            "bins": gam_sein_quest__hist,
            "entropy": round(gam_sein_quest__ent, 4),
        }

    def filter_quest_milestone_above_sein(self, min_streak_days: float = 18.5) -> List[GamificationSecurityInterceptorQuestMilestoneRecord]:
        """Return QuestMilestone records in security_interceptor where streak_days_sein >= threshold."""
        return [r for r in self._gam_sein_quest__registry.values() if r.streak_days_sein >= min_streak_days]

    def export_quest_milestone_snapshot_sein(self) -> str:
        """Serialize QuestMilestone security_interceptor registry state as JSON snapshot."""
        gam_sein_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_sein_stage,
                "streak_days": r.streak_days_sein,
                "score": r.compute_quest_milestone_score_sein(),
            }
            for r in self._gam_sein_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "security_interceptor", "entity": "QuestMilestone", "rows": gam_sein_quest__rows}, indent=2)
