"""Enterprise LMS Gamification: Performance Telemetry Collector.

Domain Code: GAM | Module: gamification.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for XpLedger, StreakTracker, and BadgeAward.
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

GAM_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
GAM_TELEMETRY_COLLECTOR_SEED = 281
GAM_TELEMETRY_COLLECTOR_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_TELEMETRY_COLLECTOR_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationTelemetryCollectorDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.56
    streak_days: float = 1.55
    tier_progress: float = 21.0
    badge_rarity: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_telemetry_collector_281"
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

class GamificationTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Gamification (GAM)."""

    def __init__(self, window_limit: int = 481):
        self.window_limit = window_limit
        self._gamification_samples: Dict[str, List[float]] = defaultdict(list)
        self._gamification_counters: Dict[str, int] = defaultdict(int)

    def record_xp_ledger_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._gamification_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._gamification_counters[operation] += 1

    def percentiles_streak_tracker(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for StreakTracker."""
        vals = sorted(self._gamification_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class GamificationTelemetryCollectorXpLedgerRecord:
    """Performance Telemetry Collector record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_teco_stage: str = "EARNED"
    xp_velocity_teco: float = 11.4
    gam_teco_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "teco", "xp_ledger"])
    gam_teco_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_teco(self, weight: float = 1.26) -> float:
        """Evaluate teco weighted xp_velocity score for XpLedger."""
        gam_teco_xp_led_raw = (self.xp_velocity_teco * weight) + 4.4
        gam_teco_xp_led_clamped = max(7.0, min(181.0, gam_teco_xp_led_raw))
        return round(gam_teco_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger telemetry_collector invariants and xp_velocity bounds [7.0, 181.0]."""
        gam_teco_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_teco_xp_led_issues.append("GAM-teco-01: missing xp_ledger_id")
        if self.xp_velocity_teco < 7.0 or self.xp_velocity_teco > 181.0:
            gam_teco_xp_led_issues.append(f"GAM-teco-01: xp_velocity={self.xp_velocity_teco} outside [7.0, 181.0]")
        if self.gamification_teco_stage not in GAM_TELEMETRY_COLLECTOR_STATES:
            gam_teco_xp_led_issues.append(f"GAM-teco-01: invalid stage {self.gamification_teco_stage}")
        return len(gam_teco_xp_led_issues) == 0, gam_teco_xp_led_issues


class GamificationTelemetryCollectorXpLedgerProcessor:
    """Performance Telemetry Collector processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 181
    GAM_XP_LEDGER_FACTOR = 1.26

    def __init__(self):
        self._gam_teco_xp_led_registry: Dict[str, GamificationTelemetryCollectorXpLedgerRecord] = {}
        self._gam_teco_xp_led_audit: List[str] = []

    def upsert_xp_ledger_teco(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationTelemetryCollectorXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in telemetry_collector."""
        gam_teco_xp_led_rec = GamificationTelemetryCollectorXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_teco_stage=stage,
            xp_velocity_teco=float(value),
        )
        self._gam_teco_xp_led_registry[rec_id] = gam_teco_xp_led_rec
        self._gam_teco_xp_led_audit.append(f"GAM:teco:XpLedger:{rec_id}={value:.2f}")
        return gam_teco_xp_led_rec

    def quantiles_xp_ledger_band(self, gam_teco_xp_led_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for XpLedger xp_velocity."""
        if not gam_teco_xp_led_values:
            return {"entity": "XpLedger", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_teco_xp_led_sorted = sorted(round(v * self.GAM_XP_LEDGER_FACTOR + 4.4, 4) for v in gam_teco_xp_led_values)
        gam_teco_xp_led_k = len(gam_teco_xp_led_sorted) - 1
        gam_teco_xp_led_p25 = gam_teco_xp_led_sorted[int(0.25 * gam_teco_xp_led_k)]
        gam_teco_xp_led_p50 = gam_teco_xp_led_sorted[int(0.50 * gam_teco_xp_led_k)]
        gam_teco_xp_led_p90 = gam_teco_xp_led_sorted[int(0.90 * gam_teco_xp_led_k)]
        return {
            "entity": "XpLedger",
            "metric": "xp_velocity",
            "p25": gam_teco_xp_led_p25,
            "p50": gam_teco_xp_led_p50,
            "p90": gam_teco_xp_led_p90,
        }

    def filter_xp_ledger_above_teco(self, min_xp_velocity: float = 7.0) -> List[GamificationTelemetryCollectorXpLedgerRecord]:
        """Return XpLedger records in telemetry_collector where xp_velocity_teco >= threshold."""
        return [r for r in self._gam_teco_xp_led_registry.values() if r.xp_velocity_teco >= min_xp_velocity]

    def export_xp_ledger_snapshot_teco(self) -> str:
        """Serialize XpLedger telemetry_collector registry state as JSON snapshot."""
        gam_teco_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_teco_stage,
                "xp_velocity": r.xp_velocity_teco,
                "score": r.compute_xp_ledger_score_teco(),
            }
            for r in self._gam_teco_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "telemetry_collector", "entity": "XpLedger", "rows": gam_teco_xp_led_rows}, indent=2)

@dataclass
class GamificationTelemetryCollectorStreakTrackerRecord:
    """Performance Telemetry Collector record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_teco_stage: str = "STREAKING"
    streak_days_teco: float = 22.3
    gam_teco_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "teco", "streak_tracker"])
    gam_teco_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_teco(self, weight: float = 1.43) -> float:
        """Evaluate teco weighted streak_days score for StreakTracker."""
        gam_teco_streak_raw = (self.streak_days_teco * weight) + 4.3
        gam_teco_streak_clamped = max(18.0, min(60.0, gam_teco_streak_raw))
        return round(gam_teco_streak_clamped, 4)

    def validate_streak_tracker_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker telemetry_collector invariants and streak_days bounds [18.0, 60.0]."""
        gam_teco_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_teco_streak_issues.append("GAM-teco-02: missing streak_tracker_id")
        if self.streak_days_teco < 18.0 or self.streak_days_teco > 60.0:
            gam_teco_streak_issues.append(f"GAM-teco-02: streak_days={self.streak_days_teco} outside [18.0, 60.0]")
        if self.gamification_teco_stage not in GAM_TELEMETRY_COLLECTOR_STATES:
            gam_teco_streak_issues.append(f"GAM-teco-02: invalid stage {self.gamification_teco_stage}")
        return len(gam_teco_streak_issues) == 0, gam_teco_streak_issues


class GamificationTelemetryCollectorStreakTrackerProcessor:
    """Performance Telemetry Collector processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 60
    GAM_STREAK_TRACKER_FACTOR = 1.43

    def __init__(self):
        self._gam_teco_streak_registry: Dict[str, GamificationTelemetryCollectorStreakTrackerRecord] = {}
        self._gam_teco_streak_audit: List[str] = []

    def upsert_streak_tracker_teco(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationTelemetryCollectorStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in telemetry_collector."""
        gam_teco_streak_rec = GamificationTelemetryCollectorStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_teco_stage=stage,
            streak_days_teco=float(value),
        )
        self._gam_teco_streak_registry[rec_id] = gam_teco_streak_rec
        self._gam_teco_streak_audit.append(f"GAM:teco:StreakTracker:{rec_id}={value:.2f}")
        return gam_teco_streak_rec

    def audit_streak_tracker_drift(self, gam_teco_streak_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StreakTracker threshold drift and integrity digest."""
        gam_teco_streak_breaches = [x for x in gam_teco_streak_obs if x < 18.0 or x > 60.0]
        gam_teco_streak_digest_src = f"GAM:teco:StreakTracker:{len(gam_teco_streak_obs)}:{len(gam_teco_streak_breaches)}"
        gam_teco_streak_digest = hashlib.sha256(gam_teco_streak_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_teco_streak_ratio = round(len(gam_teco_streak_breaches) / float(len(gam_teco_streak_obs)), 4) if gam_teco_streak_obs else 0.0
        return {
            "entity": "StreakTracker",
            "total": len(gam_teco_streak_obs),
            "breaches": len(gam_teco_streak_breaches),
            "breach_ratio": gam_teco_streak_ratio,
            "digest": gam_teco_streak_digest,
        }

    def filter_streak_tracker_above_teco(self, min_streak_days: float = 21.5) -> List[GamificationTelemetryCollectorStreakTrackerRecord]:
        """Return StreakTracker records in telemetry_collector where streak_days_teco >= threshold."""
        return [r for r in self._gam_teco_streak_registry.values() if r.streak_days_teco >= min_streak_days]

    def export_streak_tracker_snapshot_teco(self) -> str:
        """Serialize StreakTracker telemetry_collector registry state as JSON snapshot."""
        gam_teco_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_teco_stage,
                "streak_days": r.streak_days_teco,
                "score": r.compute_streak_tracker_score_teco(),
            }
            for r in self._gam_teco_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "telemetry_collector", "entity": "StreakTracker", "rows": gam_teco_streak_rows}, indent=2)

@dataclass
class GamificationTelemetryCollectorBadgeAwardRecord:
    """Performance Telemetry Collector record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_teco_stage: str = "PROMOTED"
    tier_progress_teco: float = 8.2
    gam_teco_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "teco", "badge_award"])
    gam_teco_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_teco(self, weight: float = 1.6) -> float:
        """Evaluate teco weighted tier_progress score for BadgeAward."""
        gam_teco_badge__raw = (self.tier_progress_teco * weight) + 4.2
        gam_teco_badge__clamped = max(4.0, min(89.0, gam_teco_badge__raw))
        return round(gam_teco_badge__clamped, 4)

    def validate_badge_award_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward telemetry_collector invariants and tier_progress bounds [4.0, 89.0]."""
        gam_teco_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_teco_badge__issues.append("GAM-teco-03: missing badge_award_id")
        if self.tier_progress_teco < 4.0 or self.tier_progress_teco > 89.0:
            gam_teco_badge__issues.append(f"GAM-teco-03: tier_progress={self.tier_progress_teco} outside [4.0, 89.0]")
        if self.gamification_teco_stage not in GAM_TELEMETRY_COLLECTOR_STATES:
            gam_teco_badge__issues.append(f"GAM-teco-03: invalid stage {self.gamification_teco_stage}")
        return len(gam_teco_badge__issues) == 0, gam_teco_badge__issues


class GamificationTelemetryCollectorBadgeAwardProcessor:
    """Performance Telemetry Collector processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 89
    GAM_BADGE_AWARD_FACTOR = 1.6

    def __init__(self):
        self._gam_teco_badge__registry: Dict[str, GamificationTelemetryCollectorBadgeAwardRecord] = {}
        self._gam_teco_badge__audit: List[str] = []

    def upsert_badge_award_teco(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationTelemetryCollectorBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in telemetry_collector."""
        gam_teco_badge__rec = GamificationTelemetryCollectorBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_teco_stage=stage,
            tier_progress_teco=float(value),
        )
        self._gam_teco_badge__registry[rec_id] = gam_teco_badge__rec
        self._gam_teco_badge__audit.append(f"GAM:teco:BadgeAward:{rec_id}={value:.2f}")
        return gam_teco_badge__rec

    def entropy_badge_award_buckets(self, gam_teco_badge__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BadgeAward."""
        if not gam_teco_badge__points:
            return {"entity": "BadgeAward", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        gam_teco_badge__lo, gam_teco_badge__hi = min(gam_teco_badge__points), max(gam_teco_badge__points)
        gam_teco_badge__span = (gam_teco_badge__hi - gam_teco_badge__lo) or 1.0
        gam_teco_badge__hist = [0] * bins
        for gam_teco_badge__p in gam_teco_badge__points:
            gam_teco_badge__bi = min(bins - 1, int(((gam_teco_badge__p - gam_teco_badge__lo) / gam_teco_badge__span) * bins))
            gam_teco_badge__hist[gam_teco_badge__bi] += 1
        gam_teco_badge__tot = float(len(gam_teco_badge__points))
        gam_teco_badge__ent = -sum((c / gam_teco_badge__tot) * math.log2(c / gam_teco_badge__tot) for c in gam_teco_badge__hist if c > 0)
        return {
            "entity": "BadgeAward",
            "bins": gam_teco_badge__hist,
            "entropy": round(gam_teco_badge__ent, 4),
        }

    def filter_badge_award_above_teco(self, min_tier_progress: float = 11.0) -> List[GamificationTelemetryCollectorBadgeAwardRecord]:
        """Return BadgeAward records in telemetry_collector where tier_progress_teco >= threshold."""
        return [r for r in self._gam_teco_badge__registry.values() if r.tier_progress_teco >= min_tier_progress]

    def export_badge_award_snapshot_teco(self) -> str:
        """Serialize BadgeAward telemetry_collector registry state as JSON snapshot."""
        gam_teco_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_teco_stage,
                "tier_progress": r.tier_progress_teco,
                "score": r.compute_badge_award_score_teco(),
            }
            for r in self._gam_teco_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "telemetry_collector", "entity": "BadgeAward", "rows": gam_teco_badge__rows}, indent=2)

@dataclass
class GamificationTelemetryCollectorTierThresholdRecord:
    """Performance Telemetry Collector record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_teco_stage: str = "CLAIMED"
    badge_rarity_teco: float = 19.1
    gam_teco_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "teco", "tier_threshold"])
    gam_teco_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_teco(self, weight: float = 1.77) -> float:
        """Evaluate teco weighted badge_rarity score for TierThreshold."""
        gam_teco_tier_t_raw = (self.badge_rarity_teco * weight) + 4.1
        gam_teco_tier_t_clamped = max(15.0, min(118.0, gam_teco_tier_t_raw))
        return round(gam_teco_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold telemetry_collector invariants and badge_rarity bounds [15.0, 118.0]."""
        gam_teco_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_teco_tier_t_issues.append("GAM-teco-04: missing tier_threshold_id")
        if self.badge_rarity_teco < 15.0 or self.badge_rarity_teco > 118.0:
            gam_teco_tier_t_issues.append(f"GAM-teco-04: badge_rarity={self.badge_rarity_teco} outside [15.0, 118.0]")
        if self.gamification_teco_stage not in GAM_TELEMETRY_COLLECTOR_STATES:
            gam_teco_tier_t_issues.append(f"GAM-teco-04: invalid stage {self.gamification_teco_stage}")
        return len(gam_teco_tier_t_issues) == 0, gam_teco_tier_t_issues


class GamificationTelemetryCollectorTierThresholdProcessor:
    """Performance Telemetry Collector processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 118
    GAM_TIER_THRESHOLD_FACTOR = 1.77

    def __init__(self):
        self._gam_teco_tier_t_registry: Dict[str, GamificationTelemetryCollectorTierThresholdRecord] = {}
        self._gam_teco_tier_t_audit: List[str] = []

    def upsert_tier_threshold_teco(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationTelemetryCollectorTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in telemetry_collector."""
        gam_teco_tier_t_rec = GamificationTelemetryCollectorTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_teco_stage=stage,
            badge_rarity_teco=float(value),
        )
        self._gam_teco_tier_t_registry[rec_id] = gam_teco_tier_t_rec
        self._gam_teco_tier_t_audit.append(f"GAM:teco:TierThreshold:{rec_id}={value:.2f}")
        return gam_teco_tier_t_rec

    def evaluate_tier_threshold_cohort(self, gam_teco_tier_t_samples: List[float]) -> Dict[str, Any]:
        """Compute TierThreshold cohort dispersion and z-score outlier count."""
        if not gam_teco_tier_t_samples:
            return {"entity": "TierThreshold", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        gam_teco_tier_t_scaled = [round((v * self.GAM_TIER_THRESHOLD_FACTOR) + 4.1, 4) for v in gam_teco_tier_t_samples]
        gam_teco_tier_t_n = len(gam_teco_tier_t_scaled)
        gam_teco_tier_t_mean = sum(gam_teco_tier_t_scaled) / float(gam_teco_tier_t_n)
        gam_teco_tier_t_var = sum((x - gam_teco_tier_t_mean) ** 2 for x in gam_teco_tier_t_scaled) / float(gam_teco_tier_t_n)
        gam_teco_tier_t_std = math.sqrt(gam_teco_tier_t_var) or 1e-6
        gam_teco_tier_t_outliers = sum(1 for x in gam_teco_tier_t_scaled if abs(x - gam_teco_tier_t_mean) > 2.0 * gam_teco_tier_t_std)
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "count": gam_teco_tier_t_n,
            "mean": round(gam_teco_tier_t_mean, 4),
            "std_dev": round(gam_teco_tier_t_std, 4),
            "outliers": gam_teco_tier_t_outliers,
        }

    def filter_tier_threshold_above_teco(self, min_badge_rarity: float = 25.5) -> List[GamificationTelemetryCollectorTierThresholdRecord]:
        """Return TierThreshold records in telemetry_collector where badge_rarity_teco >= threshold."""
        return [r for r in self._gam_teco_tier_t_registry.values() if r.badge_rarity_teco >= min_badge_rarity]

    def export_tier_threshold_snapshot_teco(self) -> str:
        """Serialize TierThreshold telemetry_collector registry state as JSON snapshot."""
        gam_teco_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_teco_stage,
                "badge_rarity": r.badge_rarity_teco,
                "score": r.compute_tier_threshold_score_teco(),
            }
            for r in self._gam_teco_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "telemetry_collector", "entity": "TierThreshold", "rows": gam_teco_tier_t_rows}, indent=2)

@dataclass
class GamificationTelemetryCollectorLeaderboardRowRecord:
    """Performance Telemetry Collector record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_teco_stage: str = "EARNED"
    xp_velocity_teco: float = 5.0
    gam_teco_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "teco", "leaderboard_row"])
    gam_teco_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_teco(self, weight: float = 1.09) -> float:
        """Evaluate teco weighted xp_velocity score for LeaderboardRow."""
        gam_teco_leader_raw = (self.xp_velocity_teco * weight) + 4.0
        gam_teco_leader_clamped = max(1.0, min(147.0, gam_teco_leader_raw))
        return round(gam_teco_leader_clamped, 4)

    def validate_leaderboard_row_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow telemetry_collector invariants and xp_velocity bounds [1.0, 147.0]."""
        gam_teco_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_teco_leader_issues.append("GAM-teco-05: missing leaderboard_row_id")
        if self.xp_velocity_teco < 1.0 or self.xp_velocity_teco > 147.0:
            gam_teco_leader_issues.append(f"GAM-teco-05: xp_velocity={self.xp_velocity_teco} outside [1.0, 147.0]")
        if self.gamification_teco_stage not in GAM_TELEMETRY_COLLECTOR_STATES:
            gam_teco_leader_issues.append(f"GAM-teco-05: invalid stage {self.gamification_teco_stage}")
        return len(gam_teco_leader_issues) == 0, gam_teco_leader_issues


class GamificationTelemetryCollectorLeaderboardRowProcessor:
    """Performance Telemetry Collector processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 147
    GAM_LEADERBOARD_ROW_FACTOR = 1.09

    def __init__(self):
        self._gam_teco_leader_registry: Dict[str, GamificationTelemetryCollectorLeaderboardRowRecord] = {}
        self._gam_teco_leader_audit: List[str] = []

    def upsert_leaderboard_row_teco(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationTelemetryCollectorLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in telemetry_collector."""
        gam_teco_leader_rec = GamificationTelemetryCollectorLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_teco_stage=stage,
            xp_velocity_teco=float(value),
        )
        self._gam_teco_leader_registry[rec_id] = gam_teco_leader_rec
        self._gam_teco_leader_audit.append(f"GAM:teco:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_teco_leader_rec

    def smooth_leaderboard_row_series(self, gam_teco_leader_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over LeaderboardRow xp_velocity time series."""
        if not gam_teco_leader_series:
            return {"entity": "LeaderboardRow", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        gam_teco_leader_ema = gam_teco_leader_series[0] * self.GAM_LEADERBOARD_ROW_FACTOR
        gam_teco_leader_prev = gam_teco_leader_ema
        for gam_teco_leader_pt in gam_teco_leader_series[1:]:
            gam_teco_leader_prev = gam_teco_leader_ema
            gam_teco_leader_adj = (gam_teco_leader_pt * self.GAM_LEADERBOARD_ROW_FACTOR) + 4.0
            gam_teco_leader_ema = (alpha * gam_teco_leader_adj) + ((1.0 - alpha) * gam_teco_leader_ema)
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "ema": round(gam_teco_leader_ema, 4),
            "slope": round(gam_teco_leader_ema - gam_teco_leader_prev, 4),
        }

    def filter_leaderboard_row_above_teco(self, min_xp_velocity: float = 15.0) -> List[GamificationTelemetryCollectorLeaderboardRowRecord]:
        """Return LeaderboardRow records in telemetry_collector where xp_velocity_teco >= threshold."""
        return [r for r in self._gam_teco_leader_registry.values() if r.xp_velocity_teco >= min_xp_velocity]

    def export_leaderboard_row_snapshot_teco(self) -> str:
        """Serialize LeaderboardRow telemetry_collector registry state as JSON snapshot."""
        gam_teco_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_teco_stage,
                "xp_velocity": r.xp_velocity_teco,
                "score": r.compute_leaderboard_row_score_teco(),
            }
            for r in self._gam_teco_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "telemetry_collector", "entity": "LeaderboardRow", "rows": gam_teco_leader_rows}, indent=2)

@dataclass
class GamificationTelemetryCollectorQuestMilestoneRecord:
    """Performance Telemetry Collector record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_teco_stage: str = "STREAKING"
    streak_days_teco: float = 15.9
    gam_teco_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "teco", "quest_milestone"])
    gam_teco_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_teco(self, weight: float = 1.26) -> float:
        """Evaluate teco weighted streak_days score for QuestMilestone."""
        gam_teco_quest__raw = (self.streak_days_teco * weight) + 3.9
        gam_teco_quest__clamped = max(12.0, min(176.0, gam_teco_quest__raw))
        return round(gam_teco_quest__clamped, 4)

    def validate_quest_milestone_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone telemetry_collector invariants and streak_days bounds [12.0, 176.0]."""
        gam_teco_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_teco_quest__issues.append("GAM-teco-06: missing quest_milestone_id")
        if self.streak_days_teco < 12.0 or self.streak_days_teco > 176.0:
            gam_teco_quest__issues.append(f"GAM-teco-06: streak_days={self.streak_days_teco} outside [12.0, 176.0]")
        if self.gamification_teco_stage not in GAM_TELEMETRY_COLLECTOR_STATES:
            gam_teco_quest__issues.append(f"GAM-teco-06: invalid stage {self.gamification_teco_stage}")
        return len(gam_teco_quest__issues) == 0, gam_teco_quest__issues


class GamificationTelemetryCollectorQuestMilestoneProcessor:
    """Performance Telemetry Collector processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 176
    GAM_QUEST_MILESTONE_FACTOR = 1.26

    def __init__(self):
        self._gam_teco_quest__registry: Dict[str, GamificationTelemetryCollectorQuestMilestoneRecord] = {}
        self._gam_teco_quest__audit: List[str] = []

    def upsert_quest_milestone_teco(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationTelemetryCollectorQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in telemetry_collector."""
        gam_teco_quest__rec = GamificationTelemetryCollectorQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_teco_stage=stage,
            streak_days_teco=float(value),
        )
        self._gam_teco_quest__registry[rec_id] = gam_teco_quest__rec
        self._gam_teco_quest__audit.append(f"GAM:teco:QuestMilestone:{rec_id}={value:.2f}")
        return gam_teco_quest__rec

    def quantiles_quest_milestone_band(self, gam_teco_quest__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QuestMilestone streak_days."""
        if not gam_teco_quest__values:
            return {"entity": "QuestMilestone", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_teco_quest__sorted = sorted(round(v * self.GAM_QUEST_MILESTONE_FACTOR + 3.9, 4) for v in gam_teco_quest__values)
        gam_teco_quest__k = len(gam_teco_quest__sorted) - 1
        gam_teco_quest__p25 = gam_teco_quest__sorted[int(0.25 * gam_teco_quest__k)]
        gam_teco_quest__p50 = gam_teco_quest__sorted[int(0.50 * gam_teco_quest__k)]
        gam_teco_quest__p90 = gam_teco_quest__sorted[int(0.90 * gam_teco_quest__k)]
        return {
            "entity": "QuestMilestone",
            "metric": "streak_days",
            "p25": gam_teco_quest__p25,
            "p50": gam_teco_quest__p50,
            "p90": gam_teco_quest__p90,
        }

    def filter_quest_milestone_above_teco(self, min_streak_days: float = 29.5) -> List[GamificationTelemetryCollectorQuestMilestoneRecord]:
        """Return QuestMilestone records in telemetry_collector where streak_days_teco >= threshold."""
        return [r for r in self._gam_teco_quest__registry.values() if r.streak_days_teco >= min_streak_days]

    def export_quest_milestone_snapshot_teco(self) -> str:
        """Serialize QuestMilestone telemetry_collector registry state as JSON snapshot."""
        gam_teco_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_teco_stage,
                "streak_days": r.streak_days_teco,
                "score": r.compute_quest_milestone_score_teco(),
            }
            for r in self._gam_teco_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "telemetry_collector", "entity": "QuestMilestone", "rows": gam_teco_quest__rows}, indent=2)
