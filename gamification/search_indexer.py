"""Enterprise LMS Gamification: Full-Text Search Indexer.

Domain Code: GAM | Module: gamification.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for XpLedger, StreakTracker, and BadgeAward.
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

GAM_SEARCH_INDEXER_VERSION = "2.6.2"
GAM_SEARCH_INDEXER_SEED = 302
GAM_SEARCH_INDEXER_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_SEARCH_INDEXER_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationSearchIndexerDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.27
    streak_days: float = 1.1
    tier_progress: float = 42.0
    badge_rarity: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_search_indexer_302"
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

class GamificationSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Gamification (GAM)."""

    def __init__(self):
        self._gamification_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_gam(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_xp_ledger(self, doc_id: str, text: str) -> int:
        """Index XpLedger document text into inverted postings."""
        tokens = self._tokenize_gam(text)
        self._gamification_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_streak_tracker(self, query: str, limit: int = 12) -> List[Tuple[str, float]]:
        """Rank matching StreakTracker documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_gam(query)
        n_docs = len(self._gamification_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class GamificationSearchIndexerXpLedgerRecord:
    """Full-Text Search Indexer record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_sein_stage: str = "EARNED"
    xp_velocity_sein: float = 4.3
    gam_sein_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "xp_ledger"])
    gam_sein_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_sein(self, weight: float = 1.47) -> float:
        """Evaluate sein weighted xp_velocity score for XpLedger."""
        gam_sein_xp_led_raw = (self.xp_velocity_sein * weight) + 1.3
        gam_sein_xp_led_clamped = max(3.0, min(52.0, gam_sein_xp_led_raw))
        return round(gam_sein_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger search_indexer invariants and xp_velocity bounds [3.0, 52.0]."""
        gam_sein_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_sein_xp_led_issues.append("GAM-sein-01: missing xp_ledger_id")
        if self.xp_velocity_sein < 3.0 or self.xp_velocity_sein > 52.0:
            gam_sein_xp_led_issues.append(f"GAM-sein-01: xp_velocity={self.xp_velocity_sein} outside [3.0, 52.0]")
        if self.gamification_sein_stage not in GAM_SEARCH_INDEXER_STATES:
            gam_sein_xp_led_issues.append(f"GAM-sein-01: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_xp_led_issues) == 0, gam_sein_xp_led_issues


class GamificationSearchIndexerXpLedgerProcessor:
    """Full-Text Search Indexer processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 52
    GAM_XP_LEDGER_FACTOR = 1.47

    def __init__(self):
        self._gam_sein_xp_led_registry: Dict[str, GamificationSearchIndexerXpLedgerRecord] = {}
        self._gam_sein_xp_led_audit: List[str] = []

    def upsert_xp_ledger_sein(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationSearchIndexerXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in search_indexer."""
        gam_sein_xp_led_rec = GamificationSearchIndexerXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_sein_stage=stage,
            xp_velocity_sein=float(value),
        )
        self._gam_sein_xp_led_registry[rec_id] = gam_sein_xp_led_rec
        self._gam_sein_xp_led_audit.append(f"GAM:sein:XpLedger:{rec_id}={value:.2f}")
        return gam_sein_xp_led_rec

    def evaluate_xp_ledger_cohort(self, gam_sein_xp_led_samples: List[float]) -> Dict[str, Any]:
        """Compute XpLedger cohort dispersion and z-score outlier count."""
        if not gam_sein_xp_led_samples:
            return {"entity": "XpLedger", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        gam_sein_xp_led_scaled = [round((v * self.GAM_XP_LEDGER_FACTOR) + 1.3, 4) for v in gam_sein_xp_led_samples]
        gam_sein_xp_led_n = len(gam_sein_xp_led_scaled)
        gam_sein_xp_led_mean = sum(gam_sein_xp_led_scaled) / float(gam_sein_xp_led_n)
        gam_sein_xp_led_var = sum((x - gam_sein_xp_led_mean) ** 2 for x in gam_sein_xp_led_scaled) / float(gam_sein_xp_led_n)
        gam_sein_xp_led_std = math.sqrt(gam_sein_xp_led_var) or 1e-6
        gam_sein_xp_led_outliers = sum(1 for x in gam_sein_xp_led_scaled if abs(x - gam_sein_xp_led_mean) > 2.0 * gam_sein_xp_led_std)
        return {
            "entity": "XpLedger",
            "metric": "xp_velocity",
            "count": gam_sein_xp_led_n,
            "mean": round(gam_sein_xp_led_mean, 4),
            "std_dev": round(gam_sein_xp_led_std, 4),
            "outliers": gam_sein_xp_led_outliers,
        }

    def filter_xp_ledger_above_sein(self, min_xp_velocity: float = 3.0) -> List[GamificationSearchIndexerXpLedgerRecord]:
        """Return XpLedger records in search_indexer where xp_velocity_sein >= threshold."""
        return [r for r in self._gam_sein_xp_led_registry.values() if r.xp_velocity_sein >= min_xp_velocity]

    def export_xp_ledger_snapshot_sein(self) -> str:
        """Serialize XpLedger search_indexer registry state as JSON snapshot."""
        gam_sein_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_sein_stage,
                "xp_velocity": r.xp_velocity_sein,
                "score": r.compute_xp_ledger_score_sein(),
            }
            for r in self._gam_sein_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "search_indexer", "entity": "XpLedger", "rows": gam_sein_xp_led_rows}, indent=2)

@dataclass
class GamificationSearchIndexerStreakTrackerRecord:
    """Full-Text Search Indexer record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_sein_stage: str = "STREAKING"
    streak_days_sein: float = 17.3
    gam_sein_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "streak_tracker"])
    gam_sein_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_sein(self, weight: float = 1.64) -> float:
        """Evaluate sein weighted streak_days score for StreakTracker."""
        gam_sein_streak_raw = (self.streak_days_sein * weight) + 3.3
        gam_sein_streak_clamped = max(14.0, min(81.0, gam_sein_streak_raw))
        return round(gam_sein_streak_clamped, 4)

    def validate_streak_tracker_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker search_indexer invariants and streak_days bounds [14.0, 81.0]."""
        gam_sein_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_sein_streak_issues.append("GAM-sein-02: missing streak_tracker_id")
        if self.streak_days_sein < 14.0 or self.streak_days_sein > 81.0:
            gam_sein_streak_issues.append(f"GAM-sein-02: streak_days={self.streak_days_sein} outside [14.0, 81.0]")
        if self.gamification_sein_stage not in GAM_SEARCH_INDEXER_STATES:
            gam_sein_streak_issues.append(f"GAM-sein-02: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_streak_issues) == 0, gam_sein_streak_issues


class GamificationSearchIndexerStreakTrackerProcessor:
    """Full-Text Search Indexer processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 81
    GAM_STREAK_TRACKER_FACTOR = 1.64

    def __init__(self):
        self._gam_sein_streak_registry: Dict[str, GamificationSearchIndexerStreakTrackerRecord] = {}
        self._gam_sein_streak_audit: List[str] = []

    def upsert_streak_tracker_sein(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationSearchIndexerStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in search_indexer."""
        gam_sein_streak_rec = GamificationSearchIndexerStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_sein_stage=stage,
            streak_days_sein=float(value),
        )
        self._gam_sein_streak_registry[rec_id] = gam_sein_streak_rec
        self._gam_sein_streak_audit.append(f"GAM:sein:StreakTracker:{rec_id}={value:.2f}")
        return gam_sein_streak_rec

    def smooth_streak_tracker_series(self, gam_sein_streak_series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over StreakTracker streak_days time series."""
        if not gam_sein_streak_series:
            return {"entity": "StreakTracker", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        gam_sein_streak_ema = gam_sein_streak_series[0] * self.GAM_STREAK_TRACKER_FACTOR
        gam_sein_streak_prev = gam_sein_streak_ema
        for gam_sein_streak_pt in gam_sein_streak_series[1:]:
            gam_sein_streak_prev = gam_sein_streak_ema
            gam_sein_streak_adj = (gam_sein_streak_pt * self.GAM_STREAK_TRACKER_FACTOR) + 3.3
            gam_sein_streak_ema = (alpha * gam_sein_streak_adj) + ((1.0 - alpha) * gam_sein_streak_ema)
        return {
            "entity": "StreakTracker",
            "metric": "streak_days",
            "ema": round(gam_sein_streak_ema, 4),
            "slope": round(gam_sein_streak_ema - gam_sein_streak_prev, 4),
        }

    def filter_streak_tracker_above_sein(self, min_streak_days: float = 17.5) -> List[GamificationSearchIndexerStreakTrackerRecord]:
        """Return StreakTracker records in search_indexer where streak_days_sein >= threshold."""
        return [r for r in self._gam_sein_streak_registry.values() if r.streak_days_sein >= min_streak_days]

    def export_streak_tracker_snapshot_sein(self) -> str:
        """Serialize StreakTracker search_indexer registry state as JSON snapshot."""
        gam_sein_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_sein_stage,
                "streak_days": r.streak_days_sein,
                "score": r.compute_streak_tracker_score_sein(),
            }
            for r in self._gam_sein_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "search_indexer", "entity": "StreakTracker", "rows": gam_sein_streak_rows}, indent=2)

@dataclass
class GamificationSearchIndexerBadgeAwardRecord:
    """Full-Text Search Indexer record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_sein_stage: str = "PROMOTED"
    tier_progress_sein: float = 25.6
    gam_sein_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "badge_award"])
    gam_sein_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_sein(self, weight: float = 1.81) -> float:
        """Evaluate sein weighted tier_progress score for BadgeAward."""
        gam_sein_badge__raw = (self.tier_progress_sein * weight) + 0.6
        gam_sein_badge__clamped = max(25.0, min(110.0, gam_sein_badge__raw))
        return round(gam_sein_badge__clamped, 4)

    def validate_badge_award_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward search_indexer invariants and tier_progress bounds [25.0, 110.0]."""
        gam_sein_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_sein_badge__issues.append("GAM-sein-03: missing badge_award_id")
        if self.tier_progress_sein < 25.0 or self.tier_progress_sein > 110.0:
            gam_sein_badge__issues.append(f"GAM-sein-03: tier_progress={self.tier_progress_sein} outside [25.0, 110.0]")
        if self.gamification_sein_stage not in GAM_SEARCH_INDEXER_STATES:
            gam_sein_badge__issues.append(f"GAM-sein-03: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_badge__issues) == 0, gam_sein_badge__issues


class GamificationSearchIndexerBadgeAwardProcessor:
    """Full-Text Search Indexer processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 110
    GAM_BADGE_AWARD_FACTOR = 1.81

    def __init__(self):
        self._gam_sein_badge__registry: Dict[str, GamificationSearchIndexerBadgeAwardRecord] = {}
        self._gam_sein_badge__audit: List[str] = []

    def upsert_badge_award_sein(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationSearchIndexerBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in search_indexer."""
        gam_sein_badge__rec = GamificationSearchIndexerBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_sein_stage=stage,
            tier_progress_sein=float(value),
        )
        self._gam_sein_badge__registry[rec_id] = gam_sein_badge__rec
        self._gam_sein_badge__audit.append(f"GAM:sein:BadgeAward:{rec_id}={value:.2f}")
        return gam_sein_badge__rec

    def quantiles_badge_award_band(self, gam_sein_badge__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BadgeAward tier_progress."""
        if not gam_sein_badge__values:
            return {"entity": "BadgeAward", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_sein_badge__sorted = sorted(round(v * self.GAM_BADGE_AWARD_FACTOR + 0.6, 4) for v in gam_sein_badge__values)
        gam_sein_badge__k = len(gam_sein_badge__sorted) - 1
        gam_sein_badge__p25 = gam_sein_badge__sorted[int(0.25 * gam_sein_badge__k)]
        gam_sein_badge__p50 = gam_sein_badge__sorted[int(0.50 * gam_sein_badge__k)]
        gam_sein_badge__p90 = gam_sein_badge__sorted[int(0.90 * gam_sein_badge__k)]
        return {
            "entity": "BadgeAward",
            "metric": "tier_progress",
            "p25": gam_sein_badge__p25,
            "p50": gam_sein_badge__p50,
            "p90": gam_sein_badge__p90,
        }

    def filter_badge_award_above_sein(self, min_tier_progress: float = 32.0) -> List[GamificationSearchIndexerBadgeAwardRecord]:
        """Return BadgeAward records in search_indexer where tier_progress_sein >= threshold."""
        return [r for r in self._gam_sein_badge__registry.values() if r.tier_progress_sein >= min_tier_progress]

    def export_badge_award_snapshot_sein(self) -> str:
        """Serialize BadgeAward search_indexer registry state as JSON snapshot."""
        gam_sein_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_sein_stage,
                "tier_progress": r.tier_progress_sein,
                "score": r.compute_badge_award_score_sein(),
            }
            for r in self._gam_sein_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "search_indexer", "entity": "BadgeAward", "rows": gam_sein_badge__rows}, indent=2)

@dataclass
class GamificationSearchIndexerTierThresholdRecord:
    """Full-Text Search Indexer record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_sein_stage: str = "CLAIMED"
    badge_rarity_sein: float = 13.6
    gam_sein_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "tier_threshold"])
    gam_sein_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_sein(self, weight: float = 1.13) -> float:
        """Evaluate sein weighted badge_rarity score for TierThreshold."""
        gam_sein_tier_t_raw = (self.badge_rarity_sein * weight) + 2.6
        gam_sein_tier_t_clamped = max(11.0, min(139.0, gam_sein_tier_t_raw))
        return round(gam_sein_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold search_indexer invariants and badge_rarity bounds [11.0, 139.0]."""
        gam_sein_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_sein_tier_t_issues.append("GAM-sein-04: missing tier_threshold_id")
        if self.badge_rarity_sein < 11.0 or self.badge_rarity_sein > 139.0:
            gam_sein_tier_t_issues.append(f"GAM-sein-04: badge_rarity={self.badge_rarity_sein} outside [11.0, 139.0]")
        if self.gamification_sein_stage not in GAM_SEARCH_INDEXER_STATES:
            gam_sein_tier_t_issues.append(f"GAM-sein-04: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_tier_t_issues) == 0, gam_sein_tier_t_issues


class GamificationSearchIndexerTierThresholdProcessor:
    """Full-Text Search Indexer processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 139
    GAM_TIER_THRESHOLD_FACTOR = 1.13

    def __init__(self):
        self._gam_sein_tier_t_registry: Dict[str, GamificationSearchIndexerTierThresholdRecord] = {}
        self._gam_sein_tier_t_audit: List[str] = []

    def upsert_tier_threshold_sein(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationSearchIndexerTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in search_indexer."""
        gam_sein_tier_t_rec = GamificationSearchIndexerTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_sein_stage=stage,
            badge_rarity_sein=float(value),
        )
        self._gam_sein_tier_t_registry[rec_id] = gam_sein_tier_t_rec
        self._gam_sein_tier_t_audit.append(f"GAM:sein:TierThreshold:{rec_id}={value:.2f}")
        return gam_sein_tier_t_rec

    def audit_tier_threshold_drift(self, gam_sein_tier_t_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TierThreshold threshold drift and integrity digest."""
        gam_sein_tier_t_breaches = [x for x in gam_sein_tier_t_obs if x < 11.0 or x > 139.0]
        gam_sein_tier_t_digest_src = f"GAM:sein:TierThreshold:{len(gam_sein_tier_t_obs)}:{len(gam_sein_tier_t_breaches)}"
        gam_sein_tier_t_digest = hashlib.sha256(gam_sein_tier_t_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_sein_tier_t_ratio = round(len(gam_sein_tier_t_breaches) / float(len(gam_sein_tier_t_obs)), 4) if gam_sein_tier_t_obs else 0.0
        return {
            "entity": "TierThreshold",
            "total": len(gam_sein_tier_t_obs),
            "breaches": len(gam_sein_tier_t_breaches),
            "breach_ratio": gam_sein_tier_t_ratio,
            "digest": gam_sein_tier_t_digest,
        }

    def filter_tier_threshold_above_sein(self, min_badge_rarity: float = 21.5) -> List[GamificationSearchIndexerTierThresholdRecord]:
        """Return TierThreshold records in search_indexer where badge_rarity_sein >= threshold."""
        return [r for r in self._gam_sein_tier_t_registry.values() if r.badge_rarity_sein >= min_badge_rarity]

    def export_tier_threshold_snapshot_sein(self) -> str:
        """Serialize TierThreshold search_indexer registry state as JSON snapshot."""
        gam_sein_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_sein_stage,
                "badge_rarity": r.badge_rarity_sein,
                "score": r.compute_tier_threshold_score_sein(),
            }
            for r in self._gam_sein_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "search_indexer", "entity": "TierThreshold", "rows": gam_sein_tier_t_rows}, indent=2)

@dataclass
class GamificationSearchIndexerLeaderboardRowRecord:
    """Full-Text Search Indexer record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_sein_stage: str = "EARNED"
    xp_velocity_sein: float = 26.6
    gam_sein_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "leaderboard_row"])
    gam_sein_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_sein(self, weight: float = 1.3) -> float:
        """Evaluate sein weighted xp_velocity score for LeaderboardRow."""
        gam_sein_leader_raw = (self.xp_velocity_sein * weight) + 4.6
        gam_sein_leader_clamped = max(22.0, min(168.0, gam_sein_leader_raw))
        return round(gam_sein_leader_clamped, 4)

    def validate_leaderboard_row_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow search_indexer invariants and xp_velocity bounds [22.0, 168.0]."""
        gam_sein_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_sein_leader_issues.append("GAM-sein-05: missing leaderboard_row_id")
        if self.xp_velocity_sein < 22.0 or self.xp_velocity_sein > 168.0:
            gam_sein_leader_issues.append(f"GAM-sein-05: xp_velocity={self.xp_velocity_sein} outside [22.0, 168.0]")
        if self.gamification_sein_stage not in GAM_SEARCH_INDEXER_STATES:
            gam_sein_leader_issues.append(f"GAM-sein-05: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_leader_issues) == 0, gam_sein_leader_issues


class GamificationSearchIndexerLeaderboardRowProcessor:
    """Full-Text Search Indexer processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 168
    GAM_LEADERBOARD_ROW_FACTOR = 1.3

    def __init__(self):
        self._gam_sein_leader_registry: Dict[str, GamificationSearchIndexerLeaderboardRowRecord] = {}
        self._gam_sein_leader_audit: List[str] = []

    def upsert_leaderboard_row_sein(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationSearchIndexerLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in search_indexer."""
        gam_sein_leader_rec = GamificationSearchIndexerLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_sein_stage=stage,
            xp_velocity_sein=float(value),
        )
        self._gam_sein_leader_registry[rec_id] = gam_sein_leader_rec
        self._gam_sein_leader_audit.append(f"GAM:sein:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_sein_leader_rec

    def entropy_leaderboard_row_buckets(self, gam_sein_leader_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for LeaderboardRow."""
        if not gam_sein_leader_points:
            return {"entity": "LeaderboardRow", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        gam_sein_leader_lo, gam_sein_leader_hi = min(gam_sein_leader_points), max(gam_sein_leader_points)
        gam_sein_leader_span = (gam_sein_leader_hi - gam_sein_leader_lo) or 1.0
        gam_sein_leader_hist = [0] * bins
        for gam_sein_leader_p in gam_sein_leader_points:
            gam_sein_leader_bi = min(bins - 1, int(((gam_sein_leader_p - gam_sein_leader_lo) / gam_sein_leader_span) * bins))
            gam_sein_leader_hist[gam_sein_leader_bi] += 1
        gam_sein_leader_tot = float(len(gam_sein_leader_points))
        gam_sein_leader_ent = -sum((c / gam_sein_leader_tot) * math.log2(c / gam_sein_leader_tot) for c in gam_sein_leader_hist if c > 0)
        return {
            "entity": "LeaderboardRow",
            "bins": gam_sein_leader_hist,
            "entropy": round(gam_sein_leader_ent, 4),
        }

    def filter_leaderboard_row_above_sein(self, min_xp_velocity: float = 36.0) -> List[GamificationSearchIndexerLeaderboardRowRecord]:
        """Return LeaderboardRow records in search_indexer where xp_velocity_sein >= threshold."""
        return [r for r in self._gam_sein_leader_registry.values() if r.xp_velocity_sein >= min_xp_velocity]

    def export_leaderboard_row_snapshot_sein(self) -> str:
        """Serialize LeaderboardRow search_indexer registry state as JSON snapshot."""
        gam_sein_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_sein_stage,
                "xp_velocity": r.xp_velocity_sein,
                "score": r.compute_leaderboard_row_score_sein(),
            }
            for r in self._gam_sein_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "search_indexer", "entity": "LeaderboardRow", "rows": gam_sein_leader_rows}, indent=2)

@dataclass
class GamificationSearchIndexerQuestMilestoneRecord:
    """Full-Text Search Indexer record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_sein_stage: str = "STREAKING"
    streak_days_sein: float = 9.9
    gam_sein_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "sein", "quest_milestone"])
    gam_sein_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_sein(self, weight: float = 1.47) -> float:
        """Evaluate sein weighted streak_days score for QuestMilestone."""
        gam_sein_quest__raw = (self.streak_days_sein * weight) + 1.9
        gam_sein_quest__clamped = max(8.0, min(197.0, gam_sein_quest__raw))
        return round(gam_sein_quest__clamped, 4)

    def validate_quest_milestone_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone search_indexer invariants and streak_days bounds [8.0, 197.0]."""
        gam_sein_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_sein_quest__issues.append("GAM-sein-06: missing quest_milestone_id")
        if self.streak_days_sein < 8.0 or self.streak_days_sein > 197.0:
            gam_sein_quest__issues.append(f"GAM-sein-06: streak_days={self.streak_days_sein} outside [8.0, 197.0]")
        if self.gamification_sein_stage not in GAM_SEARCH_INDEXER_STATES:
            gam_sein_quest__issues.append(f"GAM-sein-06: invalid stage {self.gamification_sein_stage}")
        return len(gam_sein_quest__issues) == 0, gam_sein_quest__issues


class GamificationSearchIndexerQuestMilestoneProcessor:
    """Full-Text Search Indexer processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 197
    GAM_QUEST_MILESTONE_FACTOR = 1.47

    def __init__(self):
        self._gam_sein_quest__registry: Dict[str, GamificationSearchIndexerQuestMilestoneRecord] = {}
        self._gam_sein_quest__audit: List[str] = []

    def upsert_quest_milestone_sein(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationSearchIndexerQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in search_indexer."""
        gam_sein_quest__rec = GamificationSearchIndexerQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_sein_stage=stage,
            streak_days_sein=float(value),
        )
        self._gam_sein_quest__registry[rec_id] = gam_sein_quest__rec
        self._gam_sein_quest__audit.append(f"GAM:sein:QuestMilestone:{rec_id}={value:.2f}")
        return gam_sein_quest__rec

    def evaluate_quest_milestone_cohort(self, gam_sein_quest__samples: List[float]) -> Dict[str, Any]:
        """Compute QuestMilestone cohort dispersion and z-score outlier count."""
        if not gam_sein_quest__samples:
            return {"entity": "QuestMilestone", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        gam_sein_quest__scaled = [round((v * self.GAM_QUEST_MILESTONE_FACTOR) + 1.9, 4) for v in gam_sein_quest__samples]
        gam_sein_quest__n = len(gam_sein_quest__scaled)
        gam_sein_quest__mean = sum(gam_sein_quest__scaled) / float(gam_sein_quest__n)
        gam_sein_quest__var = sum((x - gam_sein_quest__mean) ** 2 for x in gam_sein_quest__scaled) / float(gam_sein_quest__n)
        gam_sein_quest__std = math.sqrt(gam_sein_quest__var) or 1e-6
        gam_sein_quest__outliers = sum(1 for x in gam_sein_quest__scaled if abs(x - gam_sein_quest__mean) > 2.0 * gam_sein_quest__std)
        return {
            "entity": "QuestMilestone",
            "metric": "streak_days",
            "count": gam_sein_quest__n,
            "mean": round(gam_sein_quest__mean, 4),
            "std_dev": round(gam_sein_quest__std, 4),
            "outliers": gam_sein_quest__outliers,
        }

    def filter_quest_milestone_above_sein(self, min_streak_days: float = 25.5) -> List[GamificationSearchIndexerQuestMilestoneRecord]:
        """Return QuestMilestone records in search_indexer where streak_days_sein >= threshold."""
        return [r for r in self._gam_sein_quest__registry.values() if r.streak_days_sein >= min_streak_days]

    def export_quest_milestone_snapshot_sein(self) -> str:
        """Serialize QuestMilestone search_indexer registry state as JSON snapshot."""
        gam_sein_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_sein_stage,
                "streak_days": r.streak_days_sein,
                "score": r.compute_quest_milestone_score_sein(),
            }
            for r in self._gam_sein_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "search_indexer", "entity": "QuestMilestone", "rows": gam_sein_quest__rows}, indent=2)
