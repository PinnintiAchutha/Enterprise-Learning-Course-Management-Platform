"""Enterprise LMS Gamification: Cryptographic Audit Recorder.

Domain Code: GAM | Module: gamification.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for XpLedger, StreakTracker, and BadgeAward.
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

GAM_AUDIT_RECORDER_VERSION = "2.6.3"
GAM_AUDIT_RECORDER_SEED = 253
GAM_AUDIT_RECORDER_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_AUDIT_RECORDER_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationAuditRecorderDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.28
    streak_days: float = 1.65
    tier_progress: float = 83.0
    badge_rarity: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_audit_recorder_253"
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

class GamificationAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Gamification (GAM)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"gam_audit_recorder_253_genesis").hexdigest()
        self._gamification_blocks: List[Dict[str, Any]] = []

    def append_xp_ledger_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable XpLedger audit block linked to previous SHA-256 digest."""
        prev = self._gamification_blocks[-1]["block_hash"] if self._gamification_blocks else self._genesis
        seq = len(self._gamification_blocks) + 1
        body = {
            "seq": seq,
            "domain": "gamification",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._gamification_blocks.append(body)
        return body

    def verify_streak_tracker_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full StreakTracker ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._gamification_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class GamificationAuditRecorderXpLedgerRecord:
    """Cryptographic Audit Recorder record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_aure_stage: str = "EARNED"
    xp_velocity_aure: float = 4.7
    gam_aure_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "aure", "xp_ledger"])
    gam_aure_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_aure(self, weight: float = 1.83) -> float:
        """Evaluate aure weighted xp_velocity score for XpLedger."""
        gam_aure_xp_led_raw = (self.xp_velocity_aure * weight) + 0.7
        gam_aure_xp_led_clamped = max(4.0, min(153.0, gam_aure_xp_led_raw))
        return round(gam_aure_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger audit_recorder invariants and xp_velocity bounds [4.0, 153.0]."""
        gam_aure_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_aure_xp_led_issues.append("GAM-aure-01: missing xp_ledger_id")
        if self.xp_velocity_aure < 4.0 or self.xp_velocity_aure > 153.0:
            gam_aure_xp_led_issues.append(f"GAM-aure-01: xp_velocity={self.xp_velocity_aure} outside [4.0, 153.0]")
        if self.gamification_aure_stage not in GAM_AUDIT_RECORDER_STATES:
            gam_aure_xp_led_issues.append(f"GAM-aure-01: invalid stage {self.gamification_aure_stage}")
        return len(gam_aure_xp_led_issues) == 0, gam_aure_xp_led_issues


class GamificationAuditRecorderXpLedgerProcessor:
    """Cryptographic Audit Recorder processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 153
    GAM_XP_LEDGER_FACTOR = 1.83

    def __init__(self):
        self._gam_aure_xp_led_registry: Dict[str, GamificationAuditRecorderXpLedgerRecord] = {}
        self._gam_aure_xp_led_audit: List[str] = []

    def upsert_xp_ledger_aure(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationAuditRecorderXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in audit_recorder."""
        gam_aure_xp_led_rec = GamificationAuditRecorderXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_aure_stage=stage,
            xp_velocity_aure=float(value),
        )
        self._gam_aure_xp_led_registry[rec_id] = gam_aure_xp_led_rec
        self._gam_aure_xp_led_audit.append(f"GAM:aure:XpLedger:{rec_id}={value:.2f}")
        return gam_aure_xp_led_rec

    def audit_xp_ledger_drift(self, gam_aure_xp_led_obs: List[float]) -> Dict[str, Any]:
        """Evaluate XpLedger threshold drift and integrity digest."""
        gam_aure_xp_led_breaches = [x for x in gam_aure_xp_led_obs if x < 4.0 or x > 153.0]
        gam_aure_xp_led_digest_src = f"GAM:aure:XpLedger:{len(gam_aure_xp_led_obs)}:{len(gam_aure_xp_led_breaches)}"
        gam_aure_xp_led_digest = hashlib.sha256(gam_aure_xp_led_digest_src.encode("utf-8")).hexdigest()[:16]
        gam_aure_xp_led_ratio = round(len(gam_aure_xp_led_breaches) / float(len(gam_aure_xp_led_obs)), 4) if gam_aure_xp_led_obs else 0.0
        return {
            "entity": "XpLedger",
            "total": len(gam_aure_xp_led_obs),
            "breaches": len(gam_aure_xp_led_breaches),
            "breach_ratio": gam_aure_xp_led_ratio,
            "digest": gam_aure_xp_led_digest,
        }

    def filter_xp_ledger_above_aure(self, min_xp_velocity: float = 4.0) -> List[GamificationAuditRecorderXpLedgerRecord]:
        """Return XpLedger records in audit_recorder where xp_velocity_aure >= threshold."""
        return [r for r in self._gam_aure_xp_led_registry.values() if r.xp_velocity_aure >= min_xp_velocity]

    def export_xp_ledger_snapshot_aure(self) -> str:
        """Serialize XpLedger audit_recorder registry state as JSON snapshot."""
        gam_aure_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_aure_stage,
                "xp_velocity": r.xp_velocity_aure,
                "score": r.compute_xp_ledger_score_aure(),
            }
            for r in self._gam_aure_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "audit_recorder", "entity": "XpLedger", "rows": gam_aure_xp_led_rows}, indent=2)

@dataclass
class GamificationAuditRecorderStreakTrackerRecord:
    """Cryptographic Audit Recorder record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_aure_stage: str = "STREAKING"
    streak_days_aure: float = 17.5
    gam_aure_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "aure", "streak_tracker"])
    gam_aure_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_aure(self, weight: float = 1.15) -> float:
        """Evaluate aure weighted streak_days score for StreakTracker."""
        gam_aure_streak_raw = (self.streak_days_aure * weight) + 2.5
        gam_aure_streak_clamped = max(15.0, min(182.0, gam_aure_streak_raw))
        return round(gam_aure_streak_clamped, 4)

    def validate_streak_tracker_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker audit_recorder invariants and streak_days bounds [15.0, 182.0]."""
        gam_aure_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_aure_streak_issues.append("GAM-aure-02: missing streak_tracker_id")
        if self.streak_days_aure < 15.0 or self.streak_days_aure > 182.0:
            gam_aure_streak_issues.append(f"GAM-aure-02: streak_days={self.streak_days_aure} outside [15.0, 182.0]")
        if self.gamification_aure_stage not in GAM_AUDIT_RECORDER_STATES:
            gam_aure_streak_issues.append(f"GAM-aure-02: invalid stage {self.gamification_aure_stage}")
        return len(gam_aure_streak_issues) == 0, gam_aure_streak_issues


class GamificationAuditRecorderStreakTrackerProcessor:
    """Cryptographic Audit Recorder processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 182
    GAM_STREAK_TRACKER_FACTOR = 1.15

    def __init__(self):
        self._gam_aure_streak_registry: Dict[str, GamificationAuditRecorderStreakTrackerRecord] = {}
        self._gam_aure_streak_audit: List[str] = []

    def upsert_streak_tracker_aure(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationAuditRecorderStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in audit_recorder."""
        gam_aure_streak_rec = GamificationAuditRecorderStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_aure_stage=stage,
            streak_days_aure=float(value),
        )
        self._gam_aure_streak_registry[rec_id] = gam_aure_streak_rec
        self._gam_aure_streak_audit.append(f"GAM:aure:StreakTracker:{rec_id}={value:.2f}")
        return gam_aure_streak_rec

    def entropy_streak_tracker_buckets(self, gam_aure_streak_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for StreakTracker."""
        if not gam_aure_streak_points:
            return {"entity": "StreakTracker", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        gam_aure_streak_lo, gam_aure_streak_hi = min(gam_aure_streak_points), max(gam_aure_streak_points)
        gam_aure_streak_span = (gam_aure_streak_hi - gam_aure_streak_lo) or 1.0
        gam_aure_streak_hist = [0] * bins
        for gam_aure_streak_p in gam_aure_streak_points:
            gam_aure_streak_bi = min(bins - 1, int(((gam_aure_streak_p - gam_aure_streak_lo) / gam_aure_streak_span) * bins))
            gam_aure_streak_hist[gam_aure_streak_bi] += 1
        gam_aure_streak_tot = float(len(gam_aure_streak_points))
        gam_aure_streak_ent = -sum((c / gam_aure_streak_tot) * math.log2(c / gam_aure_streak_tot) for c in gam_aure_streak_hist if c > 0)
        return {
            "entity": "StreakTracker",
            "bins": gam_aure_streak_hist,
            "entropy": round(gam_aure_streak_ent, 4),
        }

    def filter_streak_tracker_above_aure(self, min_streak_days: float = 18.5) -> List[GamificationAuditRecorderStreakTrackerRecord]:
        """Return StreakTracker records in audit_recorder where streak_days_aure >= threshold."""
        return [r for r in self._gam_aure_streak_registry.values() if r.streak_days_aure >= min_streak_days]

    def export_streak_tracker_snapshot_aure(self) -> str:
        """Serialize StreakTracker audit_recorder registry state as JSON snapshot."""
        gam_aure_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_aure_stage,
                "streak_days": r.streak_days_aure,
                "score": r.compute_streak_tracker_score_aure(),
            }
            for r in self._gam_aure_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "audit_recorder", "entity": "StreakTracker", "rows": gam_aure_streak_rows}, indent=2)

@dataclass
class GamificationAuditRecorderBadgeAwardRecord:
    """Cryptographic Audit Recorder record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_aure_stage: str = "PROMOTED"
    tier_progress_aure: float = 5.3
    gam_aure_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "aure", "badge_award"])
    gam_aure_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_aure(self, weight: float = 1.32) -> float:
        """Evaluate aure weighted tier_progress score for BadgeAward."""
        gam_aure_badge__raw = (self.tier_progress_aure * weight) + 4.3
        gam_aure_badge__clamped = max(1.0, min(61.0, gam_aure_badge__raw))
        return round(gam_aure_badge__clamped, 4)

    def validate_badge_award_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward audit_recorder invariants and tier_progress bounds [1.0, 61.0]."""
        gam_aure_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_aure_badge__issues.append("GAM-aure-03: missing badge_award_id")
        if self.tier_progress_aure < 1.0 or self.tier_progress_aure > 61.0:
            gam_aure_badge__issues.append(f"GAM-aure-03: tier_progress={self.tier_progress_aure} outside [1.0, 61.0]")
        if self.gamification_aure_stage not in GAM_AUDIT_RECORDER_STATES:
            gam_aure_badge__issues.append(f"GAM-aure-03: invalid stage {self.gamification_aure_stage}")
        return len(gam_aure_badge__issues) == 0, gam_aure_badge__issues


class GamificationAuditRecorderBadgeAwardProcessor:
    """Cryptographic Audit Recorder processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 61
    GAM_BADGE_AWARD_FACTOR = 1.32

    def __init__(self):
        self._gam_aure_badge__registry: Dict[str, GamificationAuditRecorderBadgeAwardRecord] = {}
        self._gam_aure_badge__audit: List[str] = []

    def upsert_badge_award_aure(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationAuditRecorderBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in audit_recorder."""
        gam_aure_badge__rec = GamificationAuditRecorderBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_aure_stage=stage,
            tier_progress_aure=float(value),
        )
        self._gam_aure_badge__registry[rec_id] = gam_aure_badge__rec
        self._gam_aure_badge__audit.append(f"GAM:aure:BadgeAward:{rec_id}={value:.2f}")
        return gam_aure_badge__rec

    def evaluate_badge_award_cohort(self, gam_aure_badge__samples: List[float]) -> Dict[str, Any]:
        """Compute BadgeAward cohort dispersion and z-score outlier count."""
        if not gam_aure_badge__samples:
            return {"entity": "BadgeAward", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        gam_aure_badge__scaled = [round((v * self.GAM_BADGE_AWARD_FACTOR) + 4.3, 4) for v in gam_aure_badge__samples]
        gam_aure_badge__n = len(gam_aure_badge__scaled)
        gam_aure_badge__mean = sum(gam_aure_badge__scaled) / float(gam_aure_badge__n)
        gam_aure_badge__var = sum((x - gam_aure_badge__mean) ** 2 for x in gam_aure_badge__scaled) / float(gam_aure_badge__n)
        gam_aure_badge__std = math.sqrt(gam_aure_badge__var) or 1e-6
        gam_aure_badge__outliers = sum(1 for x in gam_aure_badge__scaled if abs(x - gam_aure_badge__mean) > 2.0 * gam_aure_badge__std)
        return {
            "entity": "BadgeAward",
            "metric": "tier_progress",
            "count": gam_aure_badge__n,
            "mean": round(gam_aure_badge__mean, 4),
            "std_dev": round(gam_aure_badge__std, 4),
            "outliers": gam_aure_badge__outliers,
        }

    def filter_badge_award_above_aure(self, min_tier_progress: float = 8.0) -> List[GamificationAuditRecorderBadgeAwardRecord]:
        """Return BadgeAward records in audit_recorder where tier_progress_aure >= threshold."""
        return [r for r in self._gam_aure_badge__registry.values() if r.tier_progress_aure >= min_tier_progress]

    def export_badge_award_snapshot_aure(self) -> str:
        """Serialize BadgeAward audit_recorder registry state as JSON snapshot."""
        gam_aure_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_aure_stage,
                "tier_progress": r.tier_progress_aure,
                "score": r.compute_badge_award_score_aure(),
            }
            for r in self._gam_aure_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "audit_recorder", "entity": "BadgeAward", "rows": gam_aure_badge__rows}, indent=2)

@dataclass
class GamificationAuditRecorderTierThresholdRecord:
    """Cryptographic Audit Recorder record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_aure_stage: str = "CLAIMED"
    badge_rarity_aure: float = 13.4
    gam_aure_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "aure", "tier_threshold"])
    gam_aure_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_aure(self, weight: float = 1.49) -> float:
        """Evaluate aure weighted badge_rarity score for TierThreshold."""
        gam_aure_tier_t_raw = (self.badge_rarity_aure * weight) + 1.4
        gam_aure_tier_t_clamped = max(12.0, min(90.0, gam_aure_tier_t_raw))
        return round(gam_aure_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold audit_recorder invariants and badge_rarity bounds [12.0, 90.0]."""
        gam_aure_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_aure_tier_t_issues.append("GAM-aure-04: missing tier_threshold_id")
        if self.badge_rarity_aure < 12.0 or self.badge_rarity_aure > 90.0:
            gam_aure_tier_t_issues.append(f"GAM-aure-04: badge_rarity={self.badge_rarity_aure} outside [12.0, 90.0]")
        if self.gamification_aure_stage not in GAM_AUDIT_RECORDER_STATES:
            gam_aure_tier_t_issues.append(f"GAM-aure-04: invalid stage {self.gamification_aure_stage}")
        return len(gam_aure_tier_t_issues) == 0, gam_aure_tier_t_issues


class GamificationAuditRecorderTierThresholdProcessor:
    """Cryptographic Audit Recorder processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 90
    GAM_TIER_THRESHOLD_FACTOR = 1.49

    def __init__(self):
        self._gam_aure_tier_t_registry: Dict[str, GamificationAuditRecorderTierThresholdRecord] = {}
        self._gam_aure_tier_t_audit: List[str] = []

    def upsert_tier_threshold_aure(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationAuditRecorderTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in audit_recorder."""
        gam_aure_tier_t_rec = GamificationAuditRecorderTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_aure_stage=stage,
            badge_rarity_aure=float(value),
        )
        self._gam_aure_tier_t_registry[rec_id] = gam_aure_tier_t_rec
        self._gam_aure_tier_t_audit.append(f"GAM:aure:TierThreshold:{rec_id}={value:.2f}")
        return gam_aure_tier_t_rec

    def smooth_tier_threshold_series(self, gam_aure_tier_t_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over TierThreshold badge_rarity time series."""
        if not gam_aure_tier_t_series:
            return {"entity": "TierThreshold", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        gam_aure_tier_t_ema = gam_aure_tier_t_series[0] * self.GAM_TIER_THRESHOLD_FACTOR
        gam_aure_tier_t_prev = gam_aure_tier_t_ema
        for gam_aure_tier_t_pt in gam_aure_tier_t_series[1:]:
            gam_aure_tier_t_prev = gam_aure_tier_t_ema
            gam_aure_tier_t_adj = (gam_aure_tier_t_pt * self.GAM_TIER_THRESHOLD_FACTOR) + 1.4
            gam_aure_tier_t_ema = (alpha * gam_aure_tier_t_adj) + ((1.0 - alpha) * gam_aure_tier_t_ema)
        return {
            "entity": "TierThreshold",
            "metric": "badge_rarity",
            "ema": round(gam_aure_tier_t_ema, 4),
            "slope": round(gam_aure_tier_t_ema - gam_aure_tier_t_prev, 4),
        }

    def filter_tier_threshold_above_aure(self, min_badge_rarity: float = 22.5) -> List[GamificationAuditRecorderTierThresholdRecord]:
        """Return TierThreshold records in audit_recorder where badge_rarity_aure >= threshold."""
        return [r for r in self._gam_aure_tier_t_registry.values() if r.badge_rarity_aure >= min_badge_rarity]

    def export_tier_threshold_snapshot_aure(self) -> str:
        """Serialize TierThreshold audit_recorder registry state as JSON snapshot."""
        gam_aure_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_aure_stage,
                "badge_rarity": r.badge_rarity_aure,
                "score": r.compute_tier_threshold_score_aure(),
            }
            for r in self._gam_aure_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "audit_recorder", "entity": "TierThreshold", "rows": gam_aure_tier_t_rows}, indent=2)

@dataclass
class GamificationAuditRecorderLeaderboardRowRecord:
    """Cryptographic Audit Recorder record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_aure_stage: str = "EARNED"
    xp_velocity_aure: float = 26.2
    gam_aure_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "aure", "leaderboard_row"])
    gam_aure_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_aure(self, weight: float = 1.66) -> float:
        """Evaluate aure weighted xp_velocity score for LeaderboardRow."""
        gam_aure_leader_raw = (self.xp_velocity_aure * weight) + 3.2
        gam_aure_leader_clamped = max(23.0, min(119.0, gam_aure_leader_raw))
        return round(gam_aure_leader_clamped, 4)

    def validate_leaderboard_row_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow audit_recorder invariants and xp_velocity bounds [23.0, 119.0]."""
        gam_aure_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_aure_leader_issues.append("GAM-aure-05: missing leaderboard_row_id")
        if self.xp_velocity_aure < 23.0 or self.xp_velocity_aure > 119.0:
            gam_aure_leader_issues.append(f"GAM-aure-05: xp_velocity={self.xp_velocity_aure} outside [23.0, 119.0]")
        if self.gamification_aure_stage not in GAM_AUDIT_RECORDER_STATES:
            gam_aure_leader_issues.append(f"GAM-aure-05: invalid stage {self.gamification_aure_stage}")
        return len(gam_aure_leader_issues) == 0, gam_aure_leader_issues


class GamificationAuditRecorderLeaderboardRowProcessor:
    """Cryptographic Audit Recorder processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 119
    GAM_LEADERBOARD_ROW_FACTOR = 1.66

    def __init__(self):
        self._gam_aure_leader_registry: Dict[str, GamificationAuditRecorderLeaderboardRowRecord] = {}
        self._gam_aure_leader_audit: List[str] = []

    def upsert_leaderboard_row_aure(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationAuditRecorderLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in audit_recorder."""
        gam_aure_leader_rec = GamificationAuditRecorderLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_aure_stage=stage,
            xp_velocity_aure=float(value),
        )
        self._gam_aure_leader_registry[rec_id] = gam_aure_leader_rec
        self._gam_aure_leader_audit.append(f"GAM:aure:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_aure_leader_rec

    def quantiles_leaderboard_row_band(self, gam_aure_leader_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LeaderboardRow xp_velocity."""
        if not gam_aure_leader_values:
            return {"entity": "LeaderboardRow", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_aure_leader_sorted = sorted(round(v * self.GAM_LEADERBOARD_ROW_FACTOR + 3.2, 4) for v in gam_aure_leader_values)
        gam_aure_leader_k = len(gam_aure_leader_sorted) - 1
        gam_aure_leader_p25 = gam_aure_leader_sorted[int(0.25 * gam_aure_leader_k)]
        gam_aure_leader_p50 = gam_aure_leader_sorted[int(0.50 * gam_aure_leader_k)]
        gam_aure_leader_p90 = gam_aure_leader_sorted[int(0.90 * gam_aure_leader_k)]
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "p25": gam_aure_leader_p25,
            "p50": gam_aure_leader_p50,
            "p90": gam_aure_leader_p90,
        }

    def filter_leaderboard_row_above_aure(self, min_xp_velocity: float = 37.0) -> List[GamificationAuditRecorderLeaderboardRowRecord]:
        """Return LeaderboardRow records in audit_recorder where xp_velocity_aure >= threshold."""
        return [r for r in self._gam_aure_leader_registry.values() if r.xp_velocity_aure >= min_xp_velocity]

    def export_leaderboard_row_snapshot_aure(self) -> str:
        """Serialize LeaderboardRow audit_recorder registry state as JSON snapshot."""
        gam_aure_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_aure_stage,
                "xp_velocity": r.xp_velocity_aure,
                "score": r.compute_leaderboard_row_score_aure(),
            }
            for r in self._gam_aure_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "audit_recorder", "entity": "LeaderboardRow", "rows": gam_aure_leader_rows}, indent=2)

@dataclass
class GamificationAuditRecorderQuestMilestoneRecord:
    """Cryptographic Audit Recorder record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_aure_stage: str = "STREAKING"
    streak_days_aure: float = 9.3
    gam_aure_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "aure", "quest_milestone"])
    gam_aure_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_aure(self, weight: float = 1.83) -> float:
        """Evaluate aure weighted streak_days score for QuestMilestone."""
        gam_aure_quest__raw = (self.streak_days_aure * weight) + 0.3
        gam_aure_quest__clamped = max(9.0, min(148.0, gam_aure_quest__raw))
        return round(gam_aure_quest__clamped, 4)

    def validate_quest_milestone_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone audit_recorder invariants and streak_days bounds [9.0, 148.0]."""
        gam_aure_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_aure_quest__issues.append("GAM-aure-06: missing quest_milestone_id")
        if self.streak_days_aure < 9.0 or self.streak_days_aure > 148.0:
            gam_aure_quest__issues.append(f"GAM-aure-06: streak_days={self.streak_days_aure} outside [9.0, 148.0]")
        if self.gamification_aure_stage not in GAM_AUDIT_RECORDER_STATES:
            gam_aure_quest__issues.append(f"GAM-aure-06: invalid stage {self.gamification_aure_stage}")
        return len(gam_aure_quest__issues) == 0, gam_aure_quest__issues


class GamificationAuditRecorderQuestMilestoneProcessor:
    """Cryptographic Audit Recorder processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 148
    GAM_QUEST_MILESTONE_FACTOR = 1.83

    def __init__(self):
        self._gam_aure_quest__registry: Dict[str, GamificationAuditRecorderQuestMilestoneRecord] = {}
        self._gam_aure_quest__audit: List[str] = []

    def upsert_quest_milestone_aure(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationAuditRecorderQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in audit_recorder."""
        gam_aure_quest__rec = GamificationAuditRecorderQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_aure_stage=stage,
            streak_days_aure=float(value),
        )
        self._gam_aure_quest__registry[rec_id] = gam_aure_quest__rec
        self._gam_aure_quest__audit.append(f"GAM:aure:QuestMilestone:{rec_id}={value:.2f}")
        return gam_aure_quest__rec

    def audit_quest_milestone_drift(self, gam_aure_quest__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QuestMilestone threshold drift and integrity digest."""
        gam_aure_quest__breaches = [x for x in gam_aure_quest__obs if x < 9.0 or x > 148.0]
        gam_aure_quest__digest_src = f"GAM:aure:QuestMilestone:{len(gam_aure_quest__obs)}:{len(gam_aure_quest__breaches)}"
        gam_aure_quest__digest = hashlib.sha256(gam_aure_quest__digest_src.encode("utf-8")).hexdigest()[:16]
        gam_aure_quest__ratio = round(len(gam_aure_quest__breaches) / float(len(gam_aure_quest__obs)), 4) if gam_aure_quest__obs else 0.0
        return {
            "entity": "QuestMilestone",
            "total": len(gam_aure_quest__obs),
            "breaches": len(gam_aure_quest__breaches),
            "breach_ratio": gam_aure_quest__ratio,
            "digest": gam_aure_quest__digest,
        }

    def filter_quest_milestone_above_aure(self, min_streak_days: float = 26.5) -> List[GamificationAuditRecorderQuestMilestoneRecord]:
        """Return QuestMilestone records in audit_recorder where streak_days_aure >= threshold."""
        return [r for r in self._gam_aure_quest__registry.values() if r.streak_days_aure >= min_streak_days]

    def export_quest_milestone_snapshot_aure(self) -> str:
        """Serialize QuestMilestone audit_recorder registry state as JSON snapshot."""
        gam_aure_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_aure_stage,
                "streak_days": r.streak_days_aure,
                "score": r.compute_quest_milestone_score_aure(),
            }
            for r in self._gam_aure_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "audit_recorder", "entity": "QuestMilestone", "rows": gam_aure_quest__rows}, indent=2)
