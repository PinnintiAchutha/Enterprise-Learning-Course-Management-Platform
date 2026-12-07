"""Enterprise LMS Gamification: Finite State Machine Engine.

Domain Code: GAM | Module: gamification.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for XpLedger, StreakTracker, and BadgeAward.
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

GAM_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
GAM_WORKFLOW_STATE_MACHINE_SEED = 309
GAM_WORKFLOW_STATE_MACHINE_STATES = ('EARNED', 'STREAKING', 'PROMOTED', 'CLAIMED')
GAM_WORKFLOW_STATE_MACHINE_METRICS = ('xp_velocity', 'streak_days', 'tier_progress', 'badge_rarity')


@dataclass
class GamificationWorkflowStateMachineDescriptor:
    """Typed descriptor for Gamification XpLedger (GAM)."""
    gamification_uid: str = field(default_factory=lambda: f"GAM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "XpLedger"
    lifecycle_state: str = "EARNED"
    xp_velocity: float = 0.34
    streak_days: float = 1.45
    tier_progress: float = 49.0
    badge_rarity: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["gamification", "gam", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_gam(self) -> str:
        """Generate deterministic SHA-256 signature for XpLedger."""
        raw_str = f"{self.gamification_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.xp_velocity:.4f}|gam_workflow_state_machine_309"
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

class GamificationWorkflowStateMachineMachine:
    """Deterministic finite state machine for Gamification (GAM)."""

    TRANSITIONS_GAM: Dict[str, Set[str]] = {
        "EARNED": {"STREAKING", "CLAIMED"},
        "STREAKING": {"PROMOTED", "CLAIMED"},
        "PROMOTED": {"CLAIMED", "STREAKING"},
        "CLAIMED": set(),
    }

    def __init__(self):
        self._gamification_states: Dict[str, str] = {}
        self._gamification_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_xp_ledger_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_streak_tracker(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for StreakTracker to target_state."""
        current = self._gamification_states.get(entity_id, "EARNED")
        allowed = self.TRANSITIONS_GAM.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed gamification transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked gamification transition {current} -> {target_state}"
        self._gamification_states[entity_id] = target_state
        self._gamification_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class GamificationWorkflowStateMachineXpLedgerRecord:
    """Finite State Machine Engine record for XpLedger in Gamification (GAM)."""
    xp_ledger_id: str
    gamification_wostma_stage: str = "EARNED"
    xp_velocity_wostma: float = 13.4
    gam_wostma_xp_led_tags: List[str] = field(default_factory=lambda: ["GAM", "wostma", "xp_ledger"])
    gam_wostma_xp_led_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_xp_ledger_score_wostma(self, weight: float = 1.54) -> float:
        """Evaluate wostma weighted xp_velocity score for XpLedger."""
        gam_wostma_xp_led_raw = (self.xp_velocity_wostma * weight) + 3.4
        gam_wostma_xp_led_clamped = max(10.0, min(59.0, gam_wostma_xp_led_raw))
        return round(gam_wostma_xp_led_clamped, 4)

    def validate_xp_ledger_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify XpLedger workflow_state_machine invariants and xp_velocity bounds [10.0, 59.0]."""
        gam_wostma_xp_led_issues: List[str] = []
        if not self.xp_ledger_id:
            gam_wostma_xp_led_issues.append("GAM-wostma-01: missing xp_ledger_id")
        if self.xp_velocity_wostma < 10.0 or self.xp_velocity_wostma > 59.0:
            gam_wostma_xp_led_issues.append(f"GAM-wostma-01: xp_velocity={self.xp_velocity_wostma} outside [10.0, 59.0]")
        if self.gamification_wostma_stage not in GAM_WORKFLOW_STATE_MACHINE_STATES:
            gam_wostma_xp_led_issues.append(f"GAM-wostma-01: invalid stage {self.gamification_wostma_stage}")
        return len(gam_wostma_xp_led_issues) == 0, gam_wostma_xp_led_issues


class GamificationWorkflowStateMachineXpLedgerProcessor:
    """Finite State Machine Engine processor for XpLedger within Gamification (GAM)."""

    GAM_XP_LEDGER_LIMIT = 59
    GAM_XP_LEDGER_FACTOR = 1.54

    def __init__(self):
        self._gam_wostma_xp_led_registry: Dict[str, GamificationWorkflowStateMachineXpLedgerRecord] = {}
        self._gam_wostma_xp_led_audit: List[str] = []

    def upsert_xp_ledger_wostma(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationWorkflowStateMachineXpLedgerRecord:
        """Create or update XpLedger record with xp_velocity in workflow_state_machine."""
        gam_wostma_xp_led_rec = GamificationWorkflowStateMachineXpLedgerRecord(
            xp_ledger_id=rec_id,
            gamification_wostma_stage=stage,
            xp_velocity_wostma=float(value),
        )
        self._gam_wostma_xp_led_registry[rec_id] = gam_wostma_xp_led_rec
        self._gam_wostma_xp_led_audit.append(f"GAM:wostma:XpLedger:{rec_id}={value:.2f}")
        return gam_wostma_xp_led_rec

    def smooth_xp_ledger_series(self, gam_wostma_xp_led_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over XpLedger xp_velocity time series."""
        if not gam_wostma_xp_led_series:
            return {"entity": "XpLedger", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        gam_wostma_xp_led_ema = gam_wostma_xp_led_series[0] * self.GAM_XP_LEDGER_FACTOR
        gam_wostma_xp_led_prev = gam_wostma_xp_led_ema
        for gam_wostma_xp_led_pt in gam_wostma_xp_led_series[1:]:
            gam_wostma_xp_led_prev = gam_wostma_xp_led_ema
            gam_wostma_xp_led_adj = (gam_wostma_xp_led_pt * self.GAM_XP_LEDGER_FACTOR) + 3.4
            gam_wostma_xp_led_ema = (alpha * gam_wostma_xp_led_adj) + ((1.0 - alpha) * gam_wostma_xp_led_ema)
        return {
            "entity": "XpLedger",
            "metric": "xp_velocity",
            "ema": round(gam_wostma_xp_led_ema, 4),
            "slope": round(gam_wostma_xp_led_ema - gam_wostma_xp_led_prev, 4),
        }

    def filter_xp_ledger_above_wostma(self, min_xp_velocity: float = 10.0) -> List[GamificationWorkflowStateMachineXpLedgerRecord]:
        """Return XpLedger records in workflow_state_machine where xp_velocity_wostma >= threshold."""
        return [r for r in self._gam_wostma_xp_led_registry.values() if r.xp_velocity_wostma >= min_xp_velocity]

    def export_xp_ledger_snapshot_wostma(self) -> str:
        """Serialize XpLedger workflow_state_machine registry state as JSON snapshot."""
        gam_wostma_xp_led_rows = [
            {
                "id": r.xp_ledger_id,
                "stage": r.gamification_wostma_stage,
                "xp_velocity": r.xp_velocity_wostma,
                "score": r.compute_xp_ledger_score_wostma(),
            }
            for r in self._gam_wostma_xp_led_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "workflow_state_machine", "entity": "XpLedger", "rows": gam_wostma_xp_led_rows}, indent=2)

@dataclass
class GamificationWorkflowStateMachineStreakTrackerRecord:
    """Finite State Machine Engine record for StreakTracker in Gamification (GAM)."""
    streak_tracker_id: str
    gamification_wostma_stage: str = "STREAKING"
    streak_days_wostma: float = 22.4
    gam_wostma_streak_tags: List[str] = field(default_factory=lambda: ["GAM", "wostma", "streak_tracker"])
    gam_wostma_streak_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_streak_tracker_score_wostma(self, weight: float = 1.71) -> float:
        """Evaluate wostma weighted streak_days score for StreakTracker."""
        gam_wostma_streak_raw = (self.streak_days_wostma * weight) + 1.4
        gam_wostma_streak_clamped = max(21.0, min(88.0, gam_wostma_streak_raw))
        return round(gam_wostma_streak_clamped, 4)

    def validate_streak_tracker_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify StreakTracker workflow_state_machine invariants and streak_days bounds [21.0, 88.0]."""
        gam_wostma_streak_issues: List[str] = []
        if not self.streak_tracker_id:
            gam_wostma_streak_issues.append("GAM-wostma-02: missing streak_tracker_id")
        if self.streak_days_wostma < 21.0 or self.streak_days_wostma > 88.0:
            gam_wostma_streak_issues.append(f"GAM-wostma-02: streak_days={self.streak_days_wostma} outside [21.0, 88.0]")
        if self.gamification_wostma_stage not in GAM_WORKFLOW_STATE_MACHINE_STATES:
            gam_wostma_streak_issues.append(f"GAM-wostma-02: invalid stage {self.gamification_wostma_stage}")
        return len(gam_wostma_streak_issues) == 0, gam_wostma_streak_issues


class GamificationWorkflowStateMachineStreakTrackerProcessor:
    """Finite State Machine Engine processor for StreakTracker within Gamification (GAM)."""

    GAM_STREAK_TRACKER_LIMIT = 88
    GAM_STREAK_TRACKER_FACTOR = 1.71

    def __init__(self):
        self._gam_wostma_streak_registry: Dict[str, GamificationWorkflowStateMachineStreakTrackerRecord] = {}
        self._gam_wostma_streak_audit: List[str] = []

    def upsert_streak_tracker_wostma(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationWorkflowStateMachineStreakTrackerRecord:
        """Create or update StreakTracker record with streak_days in workflow_state_machine."""
        gam_wostma_streak_rec = GamificationWorkflowStateMachineStreakTrackerRecord(
            streak_tracker_id=rec_id,
            gamification_wostma_stage=stage,
            streak_days_wostma=float(value),
        )
        self._gam_wostma_streak_registry[rec_id] = gam_wostma_streak_rec
        self._gam_wostma_streak_audit.append(f"GAM:wostma:StreakTracker:{rec_id}={value:.2f}")
        return gam_wostma_streak_rec

    def quantiles_streak_tracker_band(self, gam_wostma_streak_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StreakTracker streak_days."""
        if not gam_wostma_streak_values:
            return {"entity": "StreakTracker", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        gam_wostma_streak_sorted = sorted(round(v * self.GAM_STREAK_TRACKER_FACTOR + 1.4, 4) for v in gam_wostma_streak_values)
        gam_wostma_streak_k = len(gam_wostma_streak_sorted) - 1
        gam_wostma_streak_p25 = gam_wostma_streak_sorted[int(0.25 * gam_wostma_streak_k)]
        gam_wostma_streak_p50 = gam_wostma_streak_sorted[int(0.50 * gam_wostma_streak_k)]
        gam_wostma_streak_p90 = gam_wostma_streak_sorted[int(0.90 * gam_wostma_streak_k)]
        return {
            "entity": "StreakTracker",
            "metric": "streak_days",
            "p25": gam_wostma_streak_p25,
            "p50": gam_wostma_streak_p50,
            "p90": gam_wostma_streak_p90,
        }

    def filter_streak_tracker_above_wostma(self, min_streak_days: float = 24.5) -> List[GamificationWorkflowStateMachineStreakTrackerRecord]:
        """Return StreakTracker records in workflow_state_machine where streak_days_wostma >= threshold."""
        return [r for r in self._gam_wostma_streak_registry.values() if r.streak_days_wostma >= min_streak_days]

    def export_streak_tracker_snapshot_wostma(self) -> str:
        """Serialize StreakTracker workflow_state_machine registry state as JSON snapshot."""
        gam_wostma_streak_rows = [
            {
                "id": r.streak_tracker_id,
                "stage": r.gamification_wostma_stage,
                "streak_days": r.streak_days_wostma,
                "score": r.compute_streak_tracker_score_wostma(),
            }
            for r in self._gam_wostma_streak_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "workflow_state_machine", "entity": "StreakTracker", "rows": gam_wostma_streak_rows}, indent=2)

@dataclass
class GamificationWorkflowStateMachineBadgeAwardRecord:
    """Finite State Machine Engine record for BadgeAward in Gamification (GAM)."""
    badge_award_id: str
    gamification_wostma_stage: str = "PROMOTED"
    tier_progress_wostma: float = 11.1
    gam_wostma_badge__tags: List[str] = field(default_factory=lambda: ["GAM", "wostma", "badge_award"])
    gam_wostma_badge__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_badge_award_score_wostma(self, weight: float = 1.03) -> float:
        """Evaluate wostma weighted tier_progress score for BadgeAward."""
        gam_wostma_badge__raw = (self.tier_progress_wostma * weight) + 4.1
        gam_wostma_badge__clamped = max(7.0, min(117.0, gam_wostma_badge__raw))
        return round(gam_wostma_badge__clamped, 4)

    def validate_badge_award_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BadgeAward workflow_state_machine invariants and tier_progress bounds [7.0, 117.0]."""
        gam_wostma_badge__issues: List[str] = []
        if not self.badge_award_id:
            gam_wostma_badge__issues.append("GAM-wostma-03: missing badge_award_id")
        if self.tier_progress_wostma < 7.0 or self.tier_progress_wostma > 117.0:
            gam_wostma_badge__issues.append(f"GAM-wostma-03: tier_progress={self.tier_progress_wostma} outside [7.0, 117.0]")
        if self.gamification_wostma_stage not in GAM_WORKFLOW_STATE_MACHINE_STATES:
            gam_wostma_badge__issues.append(f"GAM-wostma-03: invalid stage {self.gamification_wostma_stage}")
        return len(gam_wostma_badge__issues) == 0, gam_wostma_badge__issues


class GamificationWorkflowStateMachineBadgeAwardProcessor:
    """Finite State Machine Engine processor for BadgeAward within Gamification (GAM)."""

    GAM_BADGE_AWARD_LIMIT = 117
    GAM_BADGE_AWARD_FACTOR = 1.03

    def __init__(self):
        self._gam_wostma_badge__registry: Dict[str, GamificationWorkflowStateMachineBadgeAwardRecord] = {}
        self._gam_wostma_badge__audit: List[str] = []

    def upsert_badge_award_wostma(self, rec_id: str, value: float, stage: str = "PROMOTED") -> GamificationWorkflowStateMachineBadgeAwardRecord:
        """Create or update BadgeAward record with tier_progress in workflow_state_machine."""
        gam_wostma_badge__rec = GamificationWorkflowStateMachineBadgeAwardRecord(
            badge_award_id=rec_id,
            gamification_wostma_stage=stage,
            tier_progress_wostma=float(value),
        )
        self._gam_wostma_badge__registry[rec_id] = gam_wostma_badge__rec
        self._gam_wostma_badge__audit.append(f"GAM:wostma:BadgeAward:{rec_id}={value:.2f}")
        return gam_wostma_badge__rec

    def audit_badge_award_drift(self, gam_wostma_badge__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BadgeAward threshold drift and integrity digest."""
        gam_wostma_badge__breaches = [x for x in gam_wostma_badge__obs if x < 7.0 or x > 117.0]
        gam_wostma_badge__digest_src = f"GAM:wostma:BadgeAward:{len(gam_wostma_badge__obs)}:{len(gam_wostma_badge__breaches)}"
        gam_wostma_badge__digest = hashlib.sha256(gam_wostma_badge__digest_src.encode("utf-8")).hexdigest()[:16]
        gam_wostma_badge__ratio = round(len(gam_wostma_badge__breaches) / float(len(gam_wostma_badge__obs)), 4) if gam_wostma_badge__obs else 0.0
        return {
            "entity": "BadgeAward",
            "total": len(gam_wostma_badge__obs),
            "breaches": len(gam_wostma_badge__breaches),
            "breach_ratio": gam_wostma_badge__ratio,
            "digest": gam_wostma_badge__digest,
        }

    def filter_badge_award_above_wostma(self, min_tier_progress: float = 14.0) -> List[GamificationWorkflowStateMachineBadgeAwardRecord]:
        """Return BadgeAward records in workflow_state_machine where tier_progress_wostma >= threshold."""
        return [r for r in self._gam_wostma_badge__registry.values() if r.tier_progress_wostma >= min_tier_progress]

    def export_badge_award_snapshot_wostma(self) -> str:
        """Serialize BadgeAward workflow_state_machine registry state as JSON snapshot."""
        gam_wostma_badge__rows = [
            {
                "id": r.badge_award_id,
                "stage": r.gamification_wostma_stage,
                "tier_progress": r.tier_progress_wostma,
                "score": r.compute_badge_award_score_wostma(),
            }
            for r in self._gam_wostma_badge__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "workflow_state_machine", "entity": "BadgeAward", "rows": gam_wostma_badge__rows}, indent=2)

@dataclass
class GamificationWorkflowStateMachineTierThresholdRecord:
    """Finite State Machine Engine record for TierThreshold in Gamification (GAM)."""
    tier_threshold_id: str
    gamification_wostma_stage: str = "CLAIMED"
    badge_rarity_wostma: float = 20.1
    gam_wostma_tier_t_tags: List[str] = field(default_factory=lambda: ["GAM", "wostma", "tier_threshold"])
    gam_wostma_tier_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tier_threshold_score_wostma(self, weight: float = 1.2) -> float:
        """Evaluate wostma weighted badge_rarity score for TierThreshold."""
        gam_wostma_tier_t_raw = (self.badge_rarity_wostma * weight) + 2.1
        gam_wostma_tier_t_clamped = max(18.0, min(146.0, gam_wostma_tier_t_raw))
        return round(gam_wostma_tier_t_clamped, 4)

    def validate_tier_threshold_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TierThreshold workflow_state_machine invariants and badge_rarity bounds [18.0, 146.0]."""
        gam_wostma_tier_t_issues: List[str] = []
        if not self.tier_threshold_id:
            gam_wostma_tier_t_issues.append("GAM-wostma-04: missing tier_threshold_id")
        if self.badge_rarity_wostma < 18.0 or self.badge_rarity_wostma > 146.0:
            gam_wostma_tier_t_issues.append(f"GAM-wostma-04: badge_rarity={self.badge_rarity_wostma} outside [18.0, 146.0]")
        if self.gamification_wostma_stage not in GAM_WORKFLOW_STATE_MACHINE_STATES:
            gam_wostma_tier_t_issues.append(f"GAM-wostma-04: invalid stage {self.gamification_wostma_stage}")
        return len(gam_wostma_tier_t_issues) == 0, gam_wostma_tier_t_issues


class GamificationWorkflowStateMachineTierThresholdProcessor:
    """Finite State Machine Engine processor for TierThreshold within Gamification (GAM)."""

    GAM_TIER_THRESHOLD_LIMIT = 146
    GAM_TIER_THRESHOLD_FACTOR = 1.2

    def __init__(self):
        self._gam_wostma_tier_t_registry: Dict[str, GamificationWorkflowStateMachineTierThresholdRecord] = {}
        self._gam_wostma_tier_t_audit: List[str] = []

    def upsert_tier_threshold_wostma(self, rec_id: str, value: float, stage: str = "CLAIMED") -> GamificationWorkflowStateMachineTierThresholdRecord:
        """Create or update TierThreshold record with badge_rarity in workflow_state_machine."""
        gam_wostma_tier_t_rec = GamificationWorkflowStateMachineTierThresholdRecord(
            tier_threshold_id=rec_id,
            gamification_wostma_stage=stage,
            badge_rarity_wostma=float(value),
        )
        self._gam_wostma_tier_t_registry[rec_id] = gam_wostma_tier_t_rec
        self._gam_wostma_tier_t_audit.append(f"GAM:wostma:TierThreshold:{rec_id}={value:.2f}")
        return gam_wostma_tier_t_rec

    def entropy_tier_threshold_buckets(self, gam_wostma_tier_t_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TierThreshold."""
        if not gam_wostma_tier_t_points:
            return {"entity": "TierThreshold", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        gam_wostma_tier_t_lo, gam_wostma_tier_t_hi = min(gam_wostma_tier_t_points), max(gam_wostma_tier_t_points)
        gam_wostma_tier_t_span = (gam_wostma_tier_t_hi - gam_wostma_tier_t_lo) or 1.0
        gam_wostma_tier_t_hist = [0] * bins
        for gam_wostma_tier_t_p in gam_wostma_tier_t_points:
            gam_wostma_tier_t_bi = min(bins - 1, int(((gam_wostma_tier_t_p - gam_wostma_tier_t_lo) / gam_wostma_tier_t_span) * bins))
            gam_wostma_tier_t_hist[gam_wostma_tier_t_bi] += 1
        gam_wostma_tier_t_tot = float(len(gam_wostma_tier_t_points))
        gam_wostma_tier_t_ent = -sum((c / gam_wostma_tier_t_tot) * math.log2(c / gam_wostma_tier_t_tot) for c in gam_wostma_tier_t_hist if c > 0)
        return {
            "entity": "TierThreshold",
            "bins": gam_wostma_tier_t_hist,
            "entropy": round(gam_wostma_tier_t_ent, 4),
        }

    def filter_tier_threshold_above_wostma(self, min_badge_rarity: float = 28.5) -> List[GamificationWorkflowStateMachineTierThresholdRecord]:
        """Return TierThreshold records in workflow_state_machine where badge_rarity_wostma >= threshold."""
        return [r for r in self._gam_wostma_tier_t_registry.values() if r.badge_rarity_wostma >= min_badge_rarity]

    def export_tier_threshold_snapshot_wostma(self) -> str:
        """Serialize TierThreshold workflow_state_machine registry state as JSON snapshot."""
        gam_wostma_tier_t_rows = [
            {
                "id": r.tier_threshold_id,
                "stage": r.gamification_wostma_stage,
                "badge_rarity": r.badge_rarity_wostma,
                "score": r.compute_tier_threshold_score_wostma(),
            }
            for r in self._gam_wostma_tier_t_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "workflow_state_machine", "entity": "TierThreshold", "rows": gam_wostma_tier_t_rows}, indent=2)

@dataclass
class GamificationWorkflowStateMachineLeaderboardRowRecord:
    """Finite State Machine Engine record for LeaderboardRow in Gamification (GAM)."""
    leaderboard_row_id: str
    gamification_wostma_stage: str = "EARNED"
    xp_velocity_wostma: float = 4.1
    gam_wostma_leader_tags: List[str] = field(default_factory=lambda: ["GAM", "wostma", "leaderboard_row"])
    gam_wostma_leader_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_leaderboard_row_score_wostma(self, weight: float = 1.37) -> float:
        """Evaluate wostma weighted xp_velocity score for LeaderboardRow."""
        gam_wostma_leader_raw = (self.xp_velocity_wostma * weight) + 0.1
        gam_wostma_leader_clamped = max(4.0, min(175.0, gam_wostma_leader_raw))
        return round(gam_wostma_leader_clamped, 4)

    def validate_leaderboard_row_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LeaderboardRow workflow_state_machine invariants and xp_velocity bounds [4.0, 175.0]."""
        gam_wostma_leader_issues: List[str] = []
        if not self.leaderboard_row_id:
            gam_wostma_leader_issues.append("GAM-wostma-05: missing leaderboard_row_id")
        if self.xp_velocity_wostma < 4.0 or self.xp_velocity_wostma > 175.0:
            gam_wostma_leader_issues.append(f"GAM-wostma-05: xp_velocity={self.xp_velocity_wostma} outside [4.0, 175.0]")
        if self.gamification_wostma_stage not in GAM_WORKFLOW_STATE_MACHINE_STATES:
            gam_wostma_leader_issues.append(f"GAM-wostma-05: invalid stage {self.gamification_wostma_stage}")
        return len(gam_wostma_leader_issues) == 0, gam_wostma_leader_issues


class GamificationWorkflowStateMachineLeaderboardRowProcessor:
    """Finite State Machine Engine processor for LeaderboardRow within Gamification (GAM)."""

    GAM_LEADERBOARD_ROW_LIMIT = 175
    GAM_LEADERBOARD_ROW_FACTOR = 1.37

    def __init__(self):
        self._gam_wostma_leader_registry: Dict[str, GamificationWorkflowStateMachineLeaderboardRowRecord] = {}
        self._gam_wostma_leader_audit: List[str] = []

    def upsert_leaderboard_row_wostma(self, rec_id: str, value: float, stage: str = "EARNED") -> GamificationWorkflowStateMachineLeaderboardRowRecord:
        """Create or update LeaderboardRow record with xp_velocity in workflow_state_machine."""
        gam_wostma_leader_rec = GamificationWorkflowStateMachineLeaderboardRowRecord(
            leaderboard_row_id=rec_id,
            gamification_wostma_stage=stage,
            xp_velocity_wostma=float(value),
        )
        self._gam_wostma_leader_registry[rec_id] = gam_wostma_leader_rec
        self._gam_wostma_leader_audit.append(f"GAM:wostma:LeaderboardRow:{rec_id}={value:.2f}")
        return gam_wostma_leader_rec

    def evaluate_leaderboard_row_cohort(self, gam_wostma_leader_samples: List[float]) -> Dict[str, Any]:
        """Compute LeaderboardRow cohort dispersion and z-score outlier count."""
        if not gam_wostma_leader_samples:
            return {"entity": "LeaderboardRow", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        gam_wostma_leader_scaled = [round((v * self.GAM_LEADERBOARD_ROW_FACTOR) + 0.1, 4) for v in gam_wostma_leader_samples]
        gam_wostma_leader_n = len(gam_wostma_leader_scaled)
        gam_wostma_leader_mean = sum(gam_wostma_leader_scaled) / float(gam_wostma_leader_n)
        gam_wostma_leader_var = sum((x - gam_wostma_leader_mean) ** 2 for x in gam_wostma_leader_scaled) / float(gam_wostma_leader_n)
        gam_wostma_leader_std = math.sqrt(gam_wostma_leader_var) or 1e-6
        gam_wostma_leader_outliers = sum(1 for x in gam_wostma_leader_scaled if abs(x - gam_wostma_leader_mean) > 2.0 * gam_wostma_leader_std)
        return {
            "entity": "LeaderboardRow",
            "metric": "xp_velocity",
            "count": gam_wostma_leader_n,
            "mean": round(gam_wostma_leader_mean, 4),
            "std_dev": round(gam_wostma_leader_std, 4),
            "outliers": gam_wostma_leader_outliers,
        }

    def filter_leaderboard_row_above_wostma(self, min_xp_velocity: float = 18.0) -> List[GamificationWorkflowStateMachineLeaderboardRowRecord]:
        """Return LeaderboardRow records in workflow_state_machine where xp_velocity_wostma >= threshold."""
        return [r for r in self._gam_wostma_leader_registry.values() if r.xp_velocity_wostma >= min_xp_velocity]

    def export_leaderboard_row_snapshot_wostma(self) -> str:
        """Serialize LeaderboardRow workflow_state_machine registry state as JSON snapshot."""
        gam_wostma_leader_rows = [
            {
                "id": r.leaderboard_row_id,
                "stage": r.gamification_wostma_stage,
                "xp_velocity": r.xp_velocity_wostma,
                "score": r.compute_leaderboard_row_score_wostma(),
            }
            for r in self._gam_wostma_leader_registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "workflow_state_machine", "entity": "LeaderboardRow", "rows": gam_wostma_leader_rows}, indent=2)

@dataclass
class GamificationWorkflowStateMachineQuestMilestoneRecord:
    """Finite State Machine Engine record for QuestMilestone in Gamification (GAM)."""
    quest_milestone_id: str
    gamification_wostma_stage: str = "STREAKING"
    streak_days_wostma: float = 17.8
    gam_wostma_quest__tags: List[str] = field(default_factory=lambda: ["GAM", "wostma", "quest_milestone"])
    gam_wostma_quest__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_quest_milestone_score_wostma(self, weight: float = 1.54) -> float:
        """Evaluate wostma weighted streak_days score for QuestMilestone."""
        gam_wostma_quest__raw = (self.streak_days_wostma * weight) + 2.8
        gam_wostma_quest__clamped = max(15.0, min(54.0, gam_wostma_quest__raw))
        return round(gam_wostma_quest__clamped, 4)

    def validate_quest_milestone_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify QuestMilestone workflow_state_machine invariants and streak_days bounds [15.0, 54.0]."""
        gam_wostma_quest__issues: List[str] = []
        if not self.quest_milestone_id:
            gam_wostma_quest__issues.append("GAM-wostma-06: missing quest_milestone_id")
        if self.streak_days_wostma < 15.0 or self.streak_days_wostma > 54.0:
            gam_wostma_quest__issues.append(f"GAM-wostma-06: streak_days={self.streak_days_wostma} outside [15.0, 54.0]")
        if self.gamification_wostma_stage not in GAM_WORKFLOW_STATE_MACHINE_STATES:
            gam_wostma_quest__issues.append(f"GAM-wostma-06: invalid stage {self.gamification_wostma_stage}")
        return len(gam_wostma_quest__issues) == 0, gam_wostma_quest__issues


class GamificationWorkflowStateMachineQuestMilestoneProcessor:
    """Finite State Machine Engine processor for QuestMilestone within Gamification (GAM)."""

    GAM_QUEST_MILESTONE_LIMIT = 54
    GAM_QUEST_MILESTONE_FACTOR = 1.54

    def __init__(self):
        self._gam_wostma_quest__registry: Dict[str, GamificationWorkflowStateMachineQuestMilestoneRecord] = {}
        self._gam_wostma_quest__audit: List[str] = []

    def upsert_quest_milestone_wostma(self, rec_id: str, value: float, stage: str = "STREAKING") -> GamificationWorkflowStateMachineQuestMilestoneRecord:
        """Create or update QuestMilestone record with streak_days in workflow_state_machine."""
        gam_wostma_quest__rec = GamificationWorkflowStateMachineQuestMilestoneRecord(
            quest_milestone_id=rec_id,
            gamification_wostma_stage=stage,
            streak_days_wostma=float(value),
        )
        self._gam_wostma_quest__registry[rec_id] = gam_wostma_quest__rec
        self._gam_wostma_quest__audit.append(f"GAM:wostma:QuestMilestone:{rec_id}={value:.2f}")
        return gam_wostma_quest__rec

    def smooth_quest_milestone_series(self, gam_wostma_quest__series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over QuestMilestone streak_days time series."""
        if not gam_wostma_quest__series:
            return {"entity": "QuestMilestone", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        gam_wostma_quest__ema = gam_wostma_quest__series[0] * self.GAM_QUEST_MILESTONE_FACTOR
        gam_wostma_quest__prev = gam_wostma_quest__ema
        for gam_wostma_quest__pt in gam_wostma_quest__series[1:]:
            gam_wostma_quest__prev = gam_wostma_quest__ema
            gam_wostma_quest__adj = (gam_wostma_quest__pt * self.GAM_QUEST_MILESTONE_FACTOR) + 2.8
            gam_wostma_quest__ema = (alpha * gam_wostma_quest__adj) + ((1.0 - alpha) * gam_wostma_quest__ema)
        return {
            "entity": "QuestMilestone",
            "metric": "streak_days",
            "ema": round(gam_wostma_quest__ema, 4),
            "slope": round(gam_wostma_quest__ema - gam_wostma_quest__prev, 4),
        }

    def filter_quest_milestone_above_wostma(self, min_streak_days: float = 32.5) -> List[GamificationWorkflowStateMachineQuestMilestoneRecord]:
        """Return QuestMilestone records in workflow_state_machine where streak_days_wostma >= threshold."""
        return [r for r in self._gam_wostma_quest__registry.values() if r.streak_days_wostma >= min_streak_days]

    def export_quest_milestone_snapshot_wostma(self) -> str:
        """Serialize QuestMilestone workflow_state_machine registry state as JSON snapshot."""
        gam_wostma_quest__rows = [
            {
                "id": r.quest_milestone_id,
                "stage": r.gamification_wostma_stage,
                "streak_days": r.streak_days_wostma,
                "score": r.compute_quest_milestone_score_wostma(),
            }
            for r in self._gam_wostma_quest__registry.values()
        ]
        return json.dumps({"domain": "gamification", "module": "workflow_state_machine", "entity": "QuestMilestone", "rows": gam_wostma_quest__rows}, indent=2)
