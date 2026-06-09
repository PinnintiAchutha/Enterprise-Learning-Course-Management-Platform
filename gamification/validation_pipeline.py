"""Enterprise LMS Gamification: Business Invariant Validator.

Domain Code: GAM | Module: gamification.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for XpLedger, StreakTracker, and BadgeAward.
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

GAM_VALIDATION_PIPELINE_VERSION = "2.6.5"
GAM_VALIDATION_PIPELINE_SEED = 225
GAM_VALIDATION_PIPELINE_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_VALIDATION_PIPELINE_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationValidationPipelineDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.5
    streak_days: float = 1.75
    tier_progress: float = 55.0
    badge_rarity: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_validation_pipeline_225"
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

class GamificationValidationPipelineService:
    """Specialized Business Invariant Validator controller for Gamification (GAM)."""

    def __init__(self, capacity: int = 325):
        self.capacity = capacity
        self._gamification_validation_pipeline_items: Dict[str, GamificationValidationPipelineDescriptor] = {}
        self._gamification_validation_pipeline_events: List[str] = []

    def register_xp_ledger_gam(self, item: GamificationValidationPipelineDescriptor) -> GamificationValidationPipelineDescriptor:
        """Register XpLedger descriptor inside Gamification validation_pipeline."""
        uid = item.gamification_uid
        self._gamification_validation_pipeline_items[uid] = item
        self._gamification_validation_pipeline_events.append(f"GAM:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_streak_tracker_gam(self) -> Dict[str, Any]:
        """Summarize xp_velocity and streak_days across registered StreakTracker records."""
        items = list(self._gamification_validation_pipeline_items.values())
        if not items:
            return {"domain": "gamification", "archetype": "validation_pipeline", "count": 0, "xp_velocity_avg": 0.0}
        avg_m0 = sum(getattr(it, "xp_velocity", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "streak_days", 0.0) for it in items) / len(items)
        return {
            "domain": "gamification",
            "archetype": "validation_pipeline",
            "count": len(items),
            "xp_velocity_avg": round(avg_m0, 4),
            "streak_days_avg": round(avg_m1, 4),
        }

@dataclass
class GamificationValidationPipelineXpLedgerRecord:
    """Business Invariant Validator record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_vapi_stage: str = "EARNED"
    xp_velocity_vapi: float = 2.7
    gam_vapi_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "vapi", "xp_ledger"])
    gam_vapi_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_vapi(self, weight: float = 1.55) -> float:
        """Evaluate vapi weighted xp_velocity score for XpLedger."""
        gam_vapi_xp_led_raw = (self.xp_velocity_vapi * weight) + 1.7
        gam_vapi_xp_led_clamped = max(1.0, min(125.0, gam_vapi_xp_led_raw))
        return round(gam_vapi_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger validation_pipeline invariants and xp_velocity bounds [1.0, 125.0]."""
        gam_vapi_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_vapi_xp_led_issues.append("GAM-vapi-01: missing xp_ledger_id")
        if self.xp_velocity_vapi < 1.0 or self.xp_velocity_vapi > 125.0:
            gam_vapi_xp_led_issues.append(f"GAM-vapi-01: xp_velocity={self.xp_velocity_vapi} outside [1.0, 125.0]")
        if self.gamification_vapi_stage not in GAM_VALIDATION_PIPELINE_STATES:
            gam_vapi_xp_led_issues.append(f"GAM-vapi-01: invalid stage {self.gamification_vapi_stage}")
        return len(gam_vapi_xp_led_issues) == 0, gam_vapi_xp_led_issues


class GamificationValidationPipelineXpLedgerProcessor:
    """Business Invariant Validator processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 125
    GAM_XP_LEDGER_FACTOR = 1.55

    def __init__(self):
        self._gam_vapi_xp_led_registry: Dict[str, GamificationValidationPipelineXpLedgerRecord] = {}
        self._gam_vapi_xp_led_audit: List[str] = []

    def upsert_xp_ledger_vapi(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationValidationPipelineXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in validation_pipeline."""
        gam_vapi_xp_led_rec = GamificationValidationPipelineXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_vapi_stage=stage,
            xp_velocity_vapi=float(value),
        )
        self._gam_vapi_xp_led_registry[rec_id] = gam_vapi_xp_led_rec
        self._gam_vapi_xp_led_audit.append(f"GAM:vapi:XpLedger:{rec_id}={value:.2f}")
        return gam_vapi_xp_led_rec

    def entropy_xp_ledger_buckets(self, gam_vapi_xp_led_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for XpLedger."""
        if not gam_vapi_xp_led_points:
            return {"entity": "XpLedger", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        gam_vapi_xp_led_lo, gam_vapi_xp_led_hi = min(gam_vapi_xp_led_points), max(gam_vapi_xp_led_points)
        gam_vapi_xp_led_span = (gam_vapi_xp_led_hi - gam_vapi_xp_led_lo) or 1.0
        gam_vapi_xp_led_hist = [0] * bins
        for gam_vapi_xp_led_p in gam_vapi_xp_led_points:
            gam_vapi_xp_led_bi = min(bins - 1, int(((gam_vapi_xp_led_p - gam_vapi_xp_led_lo) / gam_vapi_xp_led_span) * bins))
            gam_vapi_xp_led_hist[gam_vapi_xp_led_bi] += 1
        gam_vapi_xp_led_tot = float(len(gam_vapi_xp_led_points))
        gam_vapi_xp_led_ent = -sum((c / gam_vapi_xp_led_tot) * math.log2(c / gam_vapi_xp_led_tot) for c in gam_vapi_xp_led_hist if c > 0)
        return {
            "entity": "XpLedger",
            "bins": gam_vapi_xp_led_hist,
            "entropy": round(gam_vapi_xp_led_ent, 4),
        }

    def filter_xp_ledger_above_vapi(self, min_xp_velocity: float = 1.0) -> List[GamificationValidationPipelineXpLedgerRecord]:
        """Return XpLedger records in validation_pipeline where xp_velocity_vapi >= threshold."""
        return [r for r in self._gam_vapi_xp_led_registry.values() if r.xp_velocity_vapi >= min_xp_velocity]

    def export_xp_ledger_snapshot_vapi(self) -> str:
        """Serialize XpLedger validation_pipeline registry state as JSON snapshot."""
        gam_vapi_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_vapi_stage,
                "xp_velocity": r.xp_velocity_vapi,
                "score": r.compute_xp_ledger_score_vapi(),
            }
            for r in self._gam_vapi_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "validation_pipeline", "entity": "XpLedger", "rows": gam_vapi_xp_led_rows}, indent=2)

@dataclass
class GamificationValidationPipelineStreakTrackerRecord:
    """Business Invariant Validator record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_vapi_stage: str = "STREAKING"
    streak_days_vapi: float = 12.7
    gam_vapi_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "vapi", "streak_tracker"])
    gam_vapi_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_vapi(self, weight: float = 1.72) -> float:
        """Evaluate vapi weighted streak_days score for StreakTracker."""
        gam_vapi_streak_raw = (self.streak_days_vapi * weight) + 0.7
        gam_vapi_streak_clamped = max(12.0, min(154.0, gam_vapi_streak_raw))
        return round(gam_vapi_streak_clamped, 4)

    def validate_streak_tracker_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker validation_pipeline invariants and streak_days bounds [12.0, 154.0]."""
        gam_vapi_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_vapi_streak_issues.append("GAM-vapi-02: missing streak_tracker_id")
        if self.streak_days_vapi < 12.0 or self.streak_days_vapi > 154.0:
            gam_vapi_streak_issues.append(f"GAM-vapi-02: streak_days={self.streak_days_vapi} outside [12.0, 154.0]")
        if self.gamification_vapi_stage not in GAM_VALIDATION_PIPELINE_STATES:
            gam_vapi_streak_issues.append(f"GAM-vapi-02: invalid stage {self.gamification_vapi_stage}")
        return len(gam_vapi_streak_issues) == 0, gam_vapi_streak_issues


class GamificationValidationPipelineStreakTrackerProcessor:
    """Business Invariant Validator processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 154
    GAM_STREAK_TRACKER_FACTOR = 1.72

    def __init__(self):
        self._gam_vapi_streak_registry: Dict[str, GamificationValidationPipelineStreakTrackerRecord] = {}
        self._gam_vapi_streak_audit: List[str] = []

    def upsert_streak_tracker_vapi(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationValidationPipelineStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in validation_pipeline."""
        gam_vapi_streak_rec = GamificationValidationPipelineStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_vapi_stage=stage,
            streak_days_vapi=float(value),
        )
        self._gam_vapi_streak_registry[rec_id] = gam_vapi_streak_rec
        self._gam_vapi_streak_audit.append(f"GAM:vapi:StreakTracker:{rec_id}={value:.2f}")
        return gam_vapi_streak_rec

    def evaluate_streak_tracker_cohort(self, gam_vapi_streak_samples: List[float]) -> Dict[str, Any]:
        """Compute StreakTracker cohort dispersion and z-score outlier count."""
        if not gam_vapi_streak_samples:
            return {"entity": "StreakTracker", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        gam_vapi_streak_scaled = [round((v * self.GAM_STREAK_TRACKER_FACTOR) + 0.7, 4) for v in gam_vapi_streak_samples]
        gam_vapi_streak_n = len(gam_vapi_streak_scaled)
        gam_vapi_streak_mean = sum(gam_vapi_streak_scaled) / float(gam_vapi_streak_n)
        gam_vapi_streak_var = sum((x - gam_vapi_streak_mean) ** 2 for x in gam_vapi_streak_scaled) / float(gam_vapi_streak_n)
        gam_vapi_streak_std = math.sqrt(gam_vapi_streak_var) or 1e-6
        gam_vapi_streak_outliers = sum(1 for x in gam_vapi_streak_scaled if abs(x - gam_vapi_streak_mean) > 2.0 * gam_vapi_streak_std)
        return {
            "entity": "StreakTracker",
            "metric": "streak_days",
            "count": gam_vapi_streak_n,
            "mean": round(gam_vapi_streak_mean, 4),
            "std_dev": round(gam_vapi_streak_std, 4),
            "outliers": gam_vapi_streak_outliers,
        }

    def filter_streak_tracker_above_vapi(self, min_streak_days: float = 15.5) -> List[GamificationValidationPipelineStreakTrackerRecord]:
        """Return StreakTracker records in validation_pipeline where streak_days_vapi >= threshold."""
        return [r for r in self._gam_vapi_streak_registry.values() if r.streak_days_vapi >= min_streak_days]

    def export_streak_tracker_snapshot_vapi(self) -> str:
        """Serialize StreakTracker validation_pipeline registry state as JSON snapshot."""
        gam_vapi_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_vapi_stage,
                "streak_days": r.streak_days_vapi,
                "score": r.compute_streak_tracker_score_vapi(),
            }
            for r in self._gam_vapi_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "validation_pipeline", "entity": "StreakTracker", "rows": gam_vapi_streak_rows}, indent=2)

@dataclass
class GamificationValidationPipelineBadgeAwardRecord:
    """Business Invariant Validator record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_vapi_stage: str = "PROMOTED"
    tier_progress_vapi: float = 27.4
    gam_vapi_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "vapi", "badge_award"])
    gam_vapi_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_vapi(self, weight: float = 1.04) -> float:
        """Evaluate vapi weighted tier_progress score for BadgeAward."""
        gam_vapi_badge__raw = (self.tier_progress_vapi * weight) + 4.4
        gam_vapi_badge__clamped = max(23.0, min(183.0, gam_vapi_badge__raw))
        return round(gam_vapi_badge__clamped, 4)

    def validate_badge_award_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward validation_pipeline invariants and tier_progress bounds [23.0, 183.0]."""
        gam_vapi_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_vapi_badge__issues.append("GAM-vapi-03: missing badge_award_id")
        if self.tier_progress_vapi < 23.0 or self.tier_progress_vapi > 183.0:
            gam_vapi_badge__issues.append(f"GAM-vapi-03: tier_progress={self.tier_progress_vapi} outside [23.0, 183.0]")
        if self.gamification_vapi_stage not in GAM_VALIDATION_PIPELINE_STATES:
            gam_vapi_badge__issues.append(f"GAM-vapi-03: invalid stage {self.gamification_vapi_stage}")
        return len(gam_vapi_badge__issues) == 0, gam_vapi_badge__issues


class GamificationValidationPipelineBadgeAwardProcessor:
    """Business Invariant Validator processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 183
    GAM_BADGE_AWARD_FACTOR = 1.04

    def __init__(self):
        self._gam_vapi_badge__registry: Dict[str, GamificationValidationPipelineBadgeAwardRecord] = {}
        self._gam_vapi_badge__audit: List[str] = []

    def upsert_badge_award_vapi(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationValidationPipelineBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in validation_pipeline."""
        gam_vapi_badge__rec = GamificationValidationPipelineBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_vapi_stage=stage,
            tier_progress_vapi=float(value),
        )
        self._gam_vapi_badge__registry[rec_id] = gam_vapi_badge__rec
        self._gam_vapi_badge__audit.append(f"GAM:vapi:BadgeAward:{rec_id}={value:.2f}")
        return gam_vapi_badge__rec

    def smooth_badge_award_series(self, gam_vapi_badge__series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over BadgeAward tier_progress time series."""
        if not gam_vapi_badge__series:
            return {"entity": "BadgeAward", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        gam_vapi_badge__ema = gam_vapi_badge__series[0] * self.GAM_BADGE_AWARD_FACTOR
        gam_vapi_badge__prev = gam_vapi_badge__ema
        for gam_vapi_badge__pt in gam_vapi_badge__series[1:]:
            gam_vapi_badge__prev = gam_vapi_badge__ema
            gam_vapi_badge__adj = (gam_vapi_badge__pt * self.GAM_BADGE_AWARD_FACTOR) + 4.4
            gam_vapi_badge__ema = (alpha * gam_vapi_badge__adj) + ((1.0 - alpha) * gam_vapi_badge__ema)
        return {
            "entity": "BadgeAward",
            "metric": "tier_progress",
            "ema": round(gam_vapi_badge__ema, 4),
            "slope": round(gam_vapi_badge__ema - gam_vapi_badge__prev, 4),
        }

    def filter_badge_award_above_vapi(self, min_tier_progress: float = 30.0) -> List[GamificationValidationPipelineBadgeAwardRecord]:
        """Return BadgeAward records in validation_pipeline where tier_progress_vapi >= threshold."""
        return [r for r in self._gam_vapi_badge__registry.values() if r.tier_progress_vapi >= min_tier_progress]

    def export_badge_award_snapshot_vapi(self) -> str:
        """Serialize BadgeAward validation_pipeline registry state as JSON snapshot."""
        gam_vapi_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_vapi_stage,
                "tier_progress": r.tier_progress_vapi,
                "score": r.compute_badge_award_score_vapi(),
            }
            for r in self._gam_vapi_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "validation_pipeline", "entity": "BadgeAward", "rows": gam_vapi_badge__rows}, indent=2)

@dataclass
class GamificationValidationPipelineTierThresholdRecord:
    """Business Invariant Validator record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_vapi_stage: str = "CLAIMED"
    badge_rarity_vapi: float = 12.4
    gam_vapi_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "vapi", "tier_threshold"])
    gam_vapi_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_vapi(self, weight: float = 1.21) -> float:
        """Evaluate vapi weighted badge_rarity score for TierThreshold."""
        gam_vapi_tier_t_raw = (self.badge_rarity_vapi * weight) + 3.4
        gam_vapi_tier_t_clamped = max(9.0, min(62.0, gam_vapi_tier_t_raw))
        return round(gam_vapi_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold validation_pipeline invariants and badge_rarity bounds [9.0, 62.0]."""
        gam_vapi_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_vapi_tier_t_issues.append("GAM-vapi-04: missing tier_threshold_id")
        if self.badge_rarity_vapi < 9.0 or self.badge_rarity_vapi > 62.0:
            gam_vapi_tier_t_issues.append(f"GAM-vapi-04: badge_rarity={self.badge_rarity_vapi} outside [9.0, 62.0]")
        if self.gamification_vapi_stage not in GAM_VALIDATION_PIPELINE_STATES:
            gam_vapi_tier_t_issues.append(f"GAM-vapi-04: invalid stage {self.gamification_vapi_stage}")
        return len(gam_vapi_tier_t_issues) == 0, gam_vapi_tier_t_issues


class GamificationValidationPipelineTierThresholdProcessor:
    """Business Invariant Validator processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 62
    GAM_TIER_THRESHOLD_FACTOR = 1.21

    def __init__(self):
        self._gam_vapi_tier_t_registry: Dict[str, GamificationValidationPipelineTierThresholdRecord] = {}
        self._gam_vapi_tier_t_audit: List[str] = []

    def upsert_tier_threshold_vapi(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationValidationPipelineTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in validation_pipeline."""
        gam_vapi_tier_t_rec = GamificationValidationPipelineTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_vapi_stage=stage,
            badge_rarity_vapi=float(value),
        )
        self._gam_vapi_tier_t_registry[rec_id] = gam_vapi_tier_t_rec
        self._gam_vapi_tier_t_audit.append(f"GAM:vapi:TierThreshold:{rec_id}={value:.2f}")
        return gam_vapi_tier_t_rec

    def quantiles_tier_threshold_band(self, gam_vapi_tier_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TierThreshold badge_rarity."""
        if not gam_vapi_tier_t_values:
            return {"entity": "TierThreshold", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_vapi_tier_t_sorted = sorted(round(v * self.GAM_TIER_THRESHOLD_FACTOR + 3.4, 4) for v in gam_vapi_tier_t_values)
        gam_vapi_tier_t_k = len(gam_vapi_tier_t_sorted) - 1
        gam_vapi_tier_t_p25 = gam_vapi_tier_t_sorted[int(0.25 * gam_vapi_tier_t_k)]
        gam_vapi_tier_t_p50 = gam_vapi_tier_t_sorted[int(0.50 * gam_vapi_tier_t_k)]
        gam_vapi_tier_t_p90 = gam_vapi_tier_t_sorted[int(0.90 * gam_vapi_tier_t_k)]
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "p25": gam_vapi_tier_t_p25,
            "p50": gam_vapi_tier_t_p50,
            "p90": gam_vapi_tier_t_p90,
        }

    def filter_tier_threshold_above_vapi(self, min_badge_rarity: float = 19.5) -> List[GamificationValidationPipelineTierThresholdRecord]:
        """Return TierThreshold records in validation_pipeline where badge_rarity_vapi >= threshold."""
        return [r for r in self._gam_vapi_tier_t_registry.values() if r.badge_rarity_vapi >= min_badge_rarity]

    def export_tier_threshold_snapshot_vapi(self) -> str:
        """Serialize TierThreshold validation_pipeline registry state as JSON snapshot."""
        gam_vapi_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_vapi_stage,
                "badge_rarity": r.badge_rarity_vapi,
                "score": r.compute_tier_threshold_score_vapi(),
            }
            for r in self._gam_vapi_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "validation_pipeline", "entity": "TierThreshold", "rows": gam_vapi_tier_t_rows}, indent=2)

@dataclass
class GamificationValidationPipelineLeaderboardRowRecord:
    """Business Invariant Validator record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_vapi_stage: str = "EARNED"
    xp_velocity_vapi: float = 22.4
    gam_vapi_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "vapi", "leaderboard_row"])
    gam_vapi_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_vapi(self, weight: float = 1.38) -> float:
        """Evaluate vapi weighted xp_velocity score for LeaderboardRow."""
        gam_vapi_leader_raw = (self.xp_velocity_vapi * weight) + 2.4
        gam_vapi_leader_clamped = max(20.0, min(91.0, gam_vapi_leader_raw))
        return round(gam_vapi_leader_clamped, 4)

    def validate_leaderboard_row_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow validation_pipeline invariants and xp_velocity bounds [20.0, 91.0]."""
        gam_vapi_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_vapi_leader_issues.append("GAM-vapi-05: missing leaderboard_row_id")
        if self.xp_velocity_vapi < 20.0 or self.xp_velocity_vapi > 91.0:
            gam_vapi_leader_issues.append(f"GAM-vapi-05: xp_velocity={self.xp_velocity_vapi} outside [20.0, 91.0]")
        if self.gamification_vapi_stage not in GAM_VALIDATION_PIPELINE_STATES:
            gam_vapi_leader_issues.append(f"GAM-vapi-05: invalid stage {self.gamification_vapi_stage}")
        return len(gam_vapi_leader_issues) == 0, gam_vapi_leader_issues


class GamificationValidationPipelineLeaderboardRowProcessor:
    """Business Invariant Validator processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 91
    GAM_LEADERBOARD_ROW_FACTOR = 1.38

    def __init__(self):
        self._gam_vapi_leader_registry: Dict[str, GamificationValidationPipelineLeaderboardRowRecord] = {}
        self._gam_vapi_leader_audit: List[str] = []

    def upsert_leaderboard_row_vapi(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationValidationPipelineLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in validation_pipeline."""
        gam_vapi_leader_rec = GamificationValidationPipelineLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_vapi_stage=stage,
            xp_velocity_vapi=float(value),
        )
        self._gam_vapi_leader_registry[rec_id] = gam_vapi_leader_rec
        self._gam_vapi_leader_audit.append(f"GAM:vapi:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_vapi_leader_rec

    def audit_leaderboard_row_drift(self, gam_vapi_leader_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LeaderboardRow threshold drift and integrity digest."""
        gam_vapi_leader_breaches = [x for x in gam_vapi_leader_obs if x < 20.0 or x > 91.0]
        gam_vapi_leader_digest_src = f"GAM:vapi:LeaderboardRow:{len(gam_vapi_leader_obs)}:{len(gam_vapi_leader_breaches)}"
        gam_vapi_leader_digest = hashlib.sha256(gam_vapi_leader_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_vapi_leader_ratio = round(len(gam_vapi_leader_breaches) / float(len(gam_vapi_leader_obs)), 4) if gam_vapi_leader_obs else 0.0
        return {
            "entity": "LeaderboardRow",
            "total": len(gam_vapi_leader_obs),
            "breaches": len(gam_vapi_leader_breaches),
            "breach_ratio": gam_vapi_leader_ratio,
            "digest": gam_vapi_leader_digest,
        }

    def filter_leaderboard_row_above_vapi(self, min_xp_velocity: float = 34.0) -> List[GamificationValidationPipelineLeaderboardRowRecord]:
        """Return LeaderboardRow records in validation_pipeline where xp_velocity_vapi >= threshold."""
        return [r for r in self._gam_vapi_leader_registry.values() if r.xp_velocity_vapi >= min_xp_velocity]

    def export_leaderboard_row_snapshot_vapi(self) -> str:
        """Serialize LeaderboardRow validation_pipeline registry state as JSON snapshot."""
        gam_vapi_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_vapi_stage,
                "xp_velocity": r.xp_velocity_vapi,
                "score": r.compute_leaderboard_row_score_vapi(),
            }
            for r in self._gam_vapi_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "validation_pipeline", "entity": "LeaderboardRow", "rows": gam_vapi_leader_rows}, indent=2)

@dataclass
class GamificationValidationPipelineQuestMilestoneRecord:
    """Business Invariant Validator record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_vapi_stage: str = "STREAKING"
    streak_days_vapi: float = 7.4
    gam_vapi_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "vapi", "quest_milestone"])
    gam_vapi_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_vapi(self, weight: float = 1.55) -> float:
        """Evaluate vapi weighted streak_days score for QuestMilestone."""
        gam_vapi_quest__raw = (self.streak_days_vapi * weight) + 1.4
        gam_vapi_quest__clamped = max(6.0, min(120.0, gam_vapi_quest__raw))
        return round(gam_vapi_quest__clamped, 4)

    def validate_quest_milestone_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone validation_pipeline invariants and streak_days bounds [6.0, 120.0]."""
        gam_vapi_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_vapi_quest__issues.append("GAM-vapi-06: missing quest_milestone_id")
        if self.streak_days_vapi < 6.0 or self.streak_days_vapi > 120.0:
            gam_vapi_quest__issues.append(f"GAM-vapi-06: streak_days={self.streak_days_vapi} outside [6.0, 120.0]")
        if self.gamification_vapi_stage not in GAM_VALIDATION_PIPELINE_STATES:
            gam_vapi_quest__issues.append(f"GAM-vapi-06: invalid stage {self.gamification_vapi_stage}")
        return len(gam_vapi_quest__issues) == 0, gam_vapi_quest__issues


class GamificationValidationPipelineQuestMilestoneProcessor:
    """Business Invariant Validator processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 120
    GAM_QUEST_MILESTONE_FACTOR = 1.55

    def __init__(self):
        self._gam_vapi_quest__registry: Dict[str, GamificationValidationPipelineQuestMilestoneRecord] = {}
        self._gam_vapi_quest__audit: List[str] = []

    def upsert_quest_milestone_vapi(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationValidationPipelineQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in validation_pipeline."""
        gam_vapi_quest__rec = GamificationValidationPipelineQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_vapi_stage=stage,
            streak_days_vapi=float(value),
        )
        self._gam_vapi_quest__registry[rec_id] = gam_vapi_quest__rec
        self._gam_vapi_quest__audit.append(f"GAM:vapi:QuestMilestone:{rec_id}={value:.2f}")
        return gam_vapi_quest__rec

    def entropy_quest_milestone_buckets(self, gam_vapi_quest__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QuestMilestone."""
        if not gam_vapi_quest__points:
            return {"entity": "QuestMilestone", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        gam_vapi_quest__lo, gam_vapi_quest__hi = min(gam_vapi_quest__points), max(gam_vapi_quest__points)
        gam_vapi_quest__span = (gam_vapi_quest__hi - gam_vapi_quest__lo) or 1.0
        gam_vapi_quest__hist = [0] * bins
        for gam_vapi_quest__p in gam_vapi_quest__points:
            gam_vapi_quest__bi = min(bins - 1, int(((gam_vapi_quest__p - gam_vapi_quest__lo) / gam_vapi_quest__span) * bins))
            gam_vapi_quest__hist[gam_vapi_quest__bi] += 1
        gam_vapi_quest__tot = float(len(gam_vapi_quest__points))
        gam_vapi_quest__ent = -sum((c / gam_vapi_quest__tot) * math.log2(c / gam_vapi_quest__tot) for c in gam_vapi_quest__hist if c > 0)
        return {
            "entity": "QuestMilestone",
            "bins": gam_vapi_quest__hist,
            "entropy": round(gam_vapi_quest__ent, 4),
        }

    def filter_quest_milestone_above_vapi(self, min_streak_days: float = 23.5) -> List[GamificationValidationPipelineQuestMilestoneRecord]:
        """Return QuestMilestone records in validation_pipeline where streak_days_vapi >= threshold."""
        return [r for r in self._gam_vapi_quest__registry.values() if r.streak_days_vapi >= min_streak_days]

    def export_quest_milestone_snapshot_vapi(self) -> str:
        """Serialize QuestMilestone validation_pipeline registry state as JSON snapshot."""
        gam_vapi_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_vapi_stage,
                "streak_days": r.streak_days_vapi,
                "score": r.compute_quest_milestone_score_vapi(),
            }
            for r in self._gam_vapi_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "validation_pipeline", "entity": "QuestMilestone", "rows": gam_vapi_quest__rows}, indent=2)
