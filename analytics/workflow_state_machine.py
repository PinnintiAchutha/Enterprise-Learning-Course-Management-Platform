"""Enterprise LMS Analytics: Finite State Machine Engine.

Domain Code: ANL | Module: analytics.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for TelemetryEvent, CohortMetric, and RetentionScore.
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

ANL_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
ANL_WORKFLOW_STATE_MACHINE_SEED = 213
ANL_WORKFLOW_STATE_MACHINE_STATES = ('COLLECTED', 'AGGREGATED', 'CALIBRATED', 'ARCHIVED')
ANL_WORKFLOW_STATE_MACHINE_METRICS = ('engagement_rate', 'retention_prob', 'active_minutes', 'mastery_delta')


@dataclass
class AnalyticsWorkflowStateMachineDescriptor:
    """Typed descriptor for Analytics TelemetryEvent (ANL)."""
    analytics_uid: str = field(default_factory=lambda: f"ANL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "TelemetryEvent"
    lifecycle_state: str = "COLLECTED"
    engagement_rate: float = 0.38
    retention_prob: float = 1.15
    active_minutes: float = 43.0
    mastery_delta: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["analytics", "anl", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_anl(self) -> str:
        """Generate deterministic SHA-256 signature for TelemetryEvent."""
        raw_str = f"{self.analytics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.engagement_rate:.4f}|anl_workflow_state_machine_213"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_anl_map(self) -> Dict[str, Any]:
        """Convert TelemetryEvent descriptor to canonical dictionary."""
        return {
            "analytics_uid": self.analytics_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "engagement_rate": self.engagement_rate,
            "retention_prob": self.retention_prob,
            "active_minutes": self.active_minutes,
            "mastery_delta": self.mastery_delta,
            "signature": self.signature_anl(),
        }

class AnalyticsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Analytics (ANL)."""

    TRANSITIONS_ANL: Dict[str, Set[str]] = {
        "COLLECTED": {"AGGREGATED", "ARCHIVED"},
        "AGGREGATED": {"CALIBRATED", "ARCHIVED"},
        "CALIBRATED": {"ARCHIVED", "AGGREGATED"},
        "ARCHIVED": set(),
    }

    def __init__(self):
        self._analytics_states: Dict[str, str] = {}
        self._analytics_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_telemetry_event_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_cohort_metric(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for CohortMetric to target_state."""
        current = self._analytics_states.get(entity_id, "COLLECTED")
        allowed = self.TRANSITIONS_ANL.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed analytics transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked analytics transition {current} -> {target_state}"
        self._analytics_states[entity_id] = target_state
        self._analytics_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class AnalyticsWorkflowStateMachineTelemetryEventRecord:
    """Finite State Machine Engine record for TelemetryEvent in Analytics (ANL)."""
    telemetry_event_id: str
    analytics_wostma_stage: str = "COLLECTED"
    engagement_rate_wostma: float = 16.8
    anl_wostma_teleme_tags: List[str] = field(default_factory=lambda: ["ANL", "wostma", "telemetry_event"])
    anl_wostma_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_event_score_wostma(self, weight: float = 1.43) -> float:
        """Evaluate wostma weighted engagement_rate score for TelemetryEvent."""
        anl_wostma_teleme_raw = (self.engagement_rate_wostma * weight) + 2.8
        anl_wostma_teleme_clamped = max(14.0, min(113.0, anl_wostma_teleme_raw))
        return round(anl_wostma_teleme_clamped, 4)

    def validate_telemetry_event_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryEvent workflow_state_machine invariants and engagement_rate bounds [14.0, 113.0]."""
        anl_wostma_teleme_issues: List[str] = []
        if not self.telemetry_event_id:
            anl_wostma_teleme_issues.append("ANL-wostma-01: missing telemetry_event_id")
        if self.engagement_rate_wostma < 14.0 or self.engagement_rate_wostma > 113.0:
            anl_wostma_teleme_issues.append(f"ANL-wostma-01: engagement_rate={self.engagement_rate_wostma} outside [14.0, 113.0]")
        if self.analytics_wostma_stage not in ANL_WORKFLOW_STATE_MACHINE_STATES:
            anl_wostma_teleme_issues.append(f"ANL-wostma-01: invalid stage {self.analytics_wostma_stage}")
        return len(anl_wostma_teleme_issues) == 0, anl_wostma_teleme_issues


class AnalyticsWorkflowStateMachineTelemetryEventProcessor:
    """Finite State Machine Engine processor for TelemetryEvent within Analytics (ANL)."""

    ANL_TELEMETRY_EVENT_LIMIT = 113
    ANL_TELEMETRY_EVENT_FACTOR = 1.43

    def __init__(self):
        self._anl_wostma_teleme_registry: Dict[str, AnalyticsWorkflowStateMachineTelemetryEventRecord] = {}
        self._anl_wostma_teleme_audit: List[str] = []

    def upsert_telemetry_event_wostma(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsWorkflowStateMachineTelemetryEventRecord:
        """Create or update TelemetryEvent record with engagement_rate in workflow_state_machine."""
        anl_wostma_teleme_rec = AnalyticsWorkflowStateMachineTelemetryEventRecord(
            telemetry_event_id=rec_id,
            analytics_wostma_stage=stage,
            engagement_rate_wostma=float(value),
        )
        self._anl_wostma_teleme_registry[rec_id] = anl_wostma_teleme_rec
        self._anl_wostma_teleme_audit.append(f"ANL:wostma:TelemetryEvent:{rec_id}={value:.2f}")
        return anl_wostma_teleme_rec

    def smooth_telemetry_event_series(self, anl_wostma_teleme_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over TelemetryEvent engagement_rate time series."""
        if not anl_wostma_teleme_series:
            return {"entity": "TelemetryEvent", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        anl_wostma_teleme_ema = anl_wostma_teleme_series[0] * self.ANL_TELEMETRY_EVENT_FACTOR
        anl_wostma_teleme_prev = anl_wostma_teleme_ema
        for anl_wostma_teleme_pt in anl_wostma_teleme_series[1:]:
            anl_wostma_teleme_prev = anl_wostma_teleme_ema
            anl_wostma_teleme_adj = (anl_wostma_teleme_pt * self.ANL_TELEMETRY_EVENT_FACTOR) + 2.8
            anl_wostma_teleme_ema = (alpha * anl_wostma_teleme_adj) + ((1.0 - alpha) * anl_wostma_teleme_ema)
        return {
            "entity": "TelemetryEvent",
            "metric": "engagement_rate",
            "ema": round(anl_wostma_teleme_ema, 4),
            "slope": round(anl_wostma_teleme_ema - anl_wostma_teleme_prev, 4),
        }

    def filter_telemetry_event_above_wostma(self, min_engagement_rate: float = 14.0) -> List[AnalyticsWorkflowStateMachineTelemetryEventRecord]:
        """Return TelemetryEvent records in workflow_state_machine where engagement_rate_wostma >= threshold."""
        return [r for r in self._anl_wostma_teleme_registry.values() if r.engagement_rate_wostma >= min_engagement_rate]

    def export_telemetry_event_snapshot_wostma(self) -> str:
        """Serialize TelemetryEvent workflow_state_machine registry state as JSON snapshot."""
        anl_wostma_teleme_rows = [
            {
                "id": r.telemetry_event_id,
                "stage": r.analytics_wostma_stage,
                "engagement_rate": r.engagement_rate_wostma,
                "score": r.compute_telemetry_event_score_wostma(),
            }
            for r in self._anl_wostma_teleme_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "workflow_state_machine", "entity": "TelemetryEvent", "rows": anl_wostma_teleme_rows}, indent=2)

@dataclass
class AnalyticsWorkflowStateMachineCohortMetricRecord:
    """Finite State Machine Engine record for CohortMetric in Analytics (ANL)."""
    cohort_metric_id: str
    analytics_wostma_stage: str = "AGGREGATED"
    retention_prob_wostma: float = 25.6
    anl_wostma_cohort_tags: List[str] = field(default_factory=lambda: ["ANL", "wostma", "cohort_metric"])
    anl_wostma_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_metric_score_wostma(self, weight: float = 1.6) -> float:
        """Evaluate wostma weighted retention_prob score for CohortMetric."""
        anl_wostma_cohort_raw = (self.retention_prob_wostma * weight) + 0.6
        anl_wostma_cohort_clamped = max(25.0, min(142.0, anl_wostma_cohort_raw))
        return round(anl_wostma_cohort_clamped, 4)

    def validate_cohort_metric_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CohortMetric workflow_state_machine invariants and retention_prob bounds [25.0, 142.0]."""
        anl_wostma_cohort_issues: List[str] = []
        if not self.cohort_metric_id:
            anl_wostma_cohort_issues.append("ANL-wostma-02: missing cohort_metric_id")
        if self.retention_prob_wostma < 25.0 or self.retention_prob_wostma > 142.0:
            anl_wostma_cohort_issues.append(f"ANL-wostma-02: retention_prob={self.retention_prob_wostma} outside [25.0, 142.0]")
        if self.analytics_wostma_stage not in ANL_WORKFLOW_STATE_MACHINE_STATES:
            anl_wostma_cohort_issues.append(f"ANL-wostma-02: invalid stage {self.analytics_wostma_stage}")
        return len(anl_wostma_cohort_issues) == 0, anl_wostma_cohort_issues


class AnalyticsWorkflowStateMachineCohortMetricProcessor:
    """Finite State Machine Engine processor for CohortMetric within Analytics (ANL)."""

    ANL_COHORT_METRIC_LIMIT = 142
    ANL_COHORT_METRIC_FACTOR = 1.6

    def __init__(self):
        self._anl_wostma_cohort_registry: Dict[str, AnalyticsWorkflowStateMachineCohortMetricRecord] = {}
        self._anl_wostma_cohort_audit: List[str] = []

    def upsert_cohort_metric_wostma(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsWorkflowStateMachineCohortMetricRecord:
        """Create or update CohortMetric record with retention_prob in workflow_state_machine."""
        anl_wostma_cohort_rec = AnalyticsWorkflowStateMachineCohortMetricRecord(
            cohort_metric_id=rec_id,
            analytics_wostma_stage=stage,
            retention_prob_wostma=float(value),
        )
        self._anl_wostma_cohort_registry[rec_id] = anl_wostma_cohort_rec
        self._anl_wostma_cohort_audit.append(f"ANL:wostma:CohortMetric:{rec_id}={value:.2f}")
        return anl_wostma_cohort_rec

    def quantiles_cohort_metric_band(self, anl_wostma_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortMetric retention_prob."""
        if not anl_wostma_cohort_values:
            return {"entity": "CohortMetric", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        anl_wostma_cohort_sorted = sorted(round(v * self.ANL_COHORT_METRIC_FACTOR + 0.6, 4) for v in anl_wostma_cohort_values)
        anl_wostma_cohort_k = len(anl_wostma_cohort_sorted) - 1
        anl_wostma_cohort_p25 = anl_wostma_cohort_sorted[int(0.25 * anl_wostma_cohort_k)]
        anl_wostma_cohort_p50 = anl_wostma_cohort_sorted[int(0.50 * anl_wostma_cohort_k)]
        anl_wostma_cohort_p90 = anl_wostma_cohort_sorted[int(0.90 * anl_wostma_cohort_k)]
        return {
            "entity": "CohortMetric",
            "metric": "retention_prob",
            "p25": anl_wostma_cohort_p25,
            "p50": anl_wostma_cohort_p50,
            "p90": anl_wostma_cohort_p90,
        }

    def filter_cohort_metric_above_wostma(self, min_retention_prob: float = 28.5) -> List[AnalyticsWorkflowStateMachineCohortMetricRecord]:
        """Return CohortMetric records in workflow_state_machine where retention_prob_wostma >= threshold."""
        return [r for r in self._anl_wostma_cohort_registry.values() if r.retention_prob_wostma >= min_retention_prob]

    def export_cohort_metric_snapshot_wostma(self) -> str:
        """Serialize CohortMetric workflow_state_machine registry state as JSON snapshot."""
        anl_wostma_cohort_rows = [
            {
                "id": r.cohort_metric_id,
                "stage": r.analytics_wostma_stage,
                "retention_prob": r.retention_prob_wostma,
                "score": r.compute_cohort_metric_score_wostma(),
            }
            for r in self._anl_wostma_cohort_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "workflow_state_machine", "entity": "CohortMetric", "rows": anl_wostma_cohort_rows}, indent=2)

@dataclass
class AnalyticsWorkflowStateMachineRetentionScoreRecord:
    """Finite State Machine Engine record for RetentionScore in Analytics (ANL)."""
    retention_score_id: str
    analytics_wostma_stage: str = "CALIBRATED"
    active_minutes_wostma: float = 14.1
    anl_wostma_retent_tags: List[str] = field(default_factory=lambda: ["ANL", "wostma", "retention_score"])
    anl_wostma_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_score_score_wostma(self, weight: float = 1.77) -> float:
        """Evaluate wostma weighted active_minutes score for RetentionScore."""
        anl_wostma_retent_raw = (self.active_minutes_wostma * weight) + 3.1
        anl_wostma_retent_clamped = max(11.0, min(171.0, anl_wostma_retent_raw))
        return round(anl_wostma_retent_clamped, 4)

    def validate_retention_score_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RetentionScore workflow_state_machine invariants and active_minutes bounds [11.0, 171.0]."""
        anl_wostma_retent_issues: List[str] = []
        if not self.retention_score_id:
            anl_wostma_retent_issues.append("ANL-wostma-03: missing retention_score_id")
        if self.active_minutes_wostma < 11.0 or self.active_minutes_wostma > 171.0:
            anl_wostma_retent_issues.append(f"ANL-wostma-03: active_minutes={self.active_minutes_wostma} outside [11.0, 171.0]")
        if self.analytics_wostma_stage not in ANL_WORKFLOW_STATE_MACHINE_STATES:
            anl_wostma_retent_issues.append(f"ANL-wostma-03: invalid stage {self.analytics_wostma_stage}")
        return len(anl_wostma_retent_issues) == 0, anl_wostma_retent_issues


class AnalyticsWorkflowStateMachineRetentionScoreProcessor:
    """Finite State Machine Engine processor for RetentionScore within Analytics (ANL)."""

    ANL_RETENTION_SCORE_LIMIT = 171
    ANL_RETENTION_SCORE_FACTOR = 1.77

    def __init__(self):
        self._anl_wostma_retent_registry: Dict[str, AnalyticsWorkflowStateMachineRetentionScoreRecord] = {}
        self._anl_wostma_retent_audit: List[str] = []

    def upsert_retention_score_wostma(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> AnalyticsWorkflowStateMachineRetentionScoreRecord:
        """Create or update RetentionScore record with active_minutes in workflow_state_machine."""
        anl_wostma_retent_rec = AnalyticsWorkflowStateMachineRetentionScoreRecord(
            retention_score_id=rec_id,
            analytics_wostma_stage=stage,
            active_minutes_wostma=float(value),
        )
        self._anl_wostma_retent_registry[rec_id] = anl_wostma_retent_rec
        self._anl_wostma_retent_audit.append(f"ANL:wostma:RetentionScore:{rec_id}={value:.2f}")
        return anl_wostma_retent_rec

    def audit_retention_score_drift(self, anl_wostma_retent_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RetentionScore threshold drift and integrity digest."""
        anl_wostma_retent_breaches = [x for x in anl_wostma_retent_obs if x < 11.0 or x > 171.0]
        anl_wostma_retent_digest_src = f"ANL:wostma:RetentionScore:{len(anl_wostma_retent_obs)}:{len(anl_wostma_retent_breaches)}"
        anl_wostma_retent_digest = hashlib.sha256(anl_wostma_retent_digest_src.encode("utf-8")).hexdigest()[:16]
        anl_wostma_retent_ratio = round(len(anl_wostma_retent_breaches) / float(len(anl_wostma_retent_obs)), 4) if anl_wostma_retent_obs else 0.0
        return {
            "entity": "RetentionScore",
            "total": len(anl_wostma_retent_obs),
            "breaches": len(anl_wostma_retent_breaches),
            "breach_ratio": anl_wostma_retent_ratio,
            "digest": anl_wostma_retent_digest,
        }

    def filter_retention_score_above_wostma(self, min_active_minutes: float = 18.0) -> List[AnalyticsWorkflowStateMachineRetentionScoreRecord]:
        """Return RetentionScore records in workflow_state_machine where active_minutes_wostma >= threshold."""
        return [r for r in self._anl_wostma_retent_registry.values() if r.active_minutes_wostma >= min_active_minutes]

    def export_retention_score_snapshot_wostma(self) -> str:
        """Serialize RetentionScore workflow_state_machine registry state as JSON snapshot."""
        anl_wostma_retent_rows = [
            {
                "id": r.retention_score_id,
                "stage": r.analytics_wostma_stage,
                "active_minutes": r.active_minutes_wostma,
                "score": r.compute_retention_score_score_wostma(),
            }
            for r in self._anl_wostma_retent_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "workflow_state_machine", "entity": "RetentionScore", "rows": anl_wostma_retent_rows}, indent=2)

@dataclass
class AnalyticsWorkflowStateMachineEngagementIndexRecord:
    """Finite State Machine Engine record for EngagementIndex in Analytics (ANL)."""
    engagement_index_id: str
    analytics_wostma_stage: str = "ARCHIVED"
    mastery_delta_wostma: float = 22.9
    anl_wostma_engage_tags: List[str] = field(default_factory=lambda: ["ANL", "wostma", "engagement_index"])
    anl_wostma_engage_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_engagement_index_score_wostma(self, weight: float = 1.09) -> float:
        """Evaluate wostma weighted mastery_delta score for EngagementIndex."""
        anl_wostma_engage_raw = (self.mastery_delta_wostma * weight) + 0.9
        anl_wostma_engage_clamped = max(22.0, min(50.0, anl_wostma_engage_raw))
        return round(anl_wostma_engage_clamped, 4)

    def validate_engagement_index_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify EngagementIndex workflow_state_machine invariants and mastery_delta bounds [22.0, 50.0]."""
        anl_wostma_engage_issues: List[str] = []
        if not self.engagement_index_id:
            anl_wostma_engage_issues.append("ANL-wostma-04: missing engagement_index_id")
        if self.mastery_delta_wostma < 22.0 or self.mastery_delta_wostma > 50.0:
            anl_wostma_engage_issues.append(f"ANL-wostma-04: mastery_delta={self.mastery_delta_wostma} outside [22.0, 50.0]")
        if self.analytics_wostma_stage not in ANL_WORKFLOW_STATE_MACHINE_STATES:
            anl_wostma_engage_issues.append(f"ANL-wostma-04: invalid stage {self.analytics_wostma_stage}")
        return len(anl_wostma_engage_issues) == 0, anl_wostma_engage_issues


class AnalyticsWorkflowStateMachineEngagementIndexProcessor:
    """Finite State Machine Engine processor for EngagementIndex within Analytics (ANL)."""

    ANL_ENGAGEMENT_INDEX_LIMIT = 50
    ANL_ENGAGEMENT_INDEX_FACTOR = 1.09

    def __init__(self):
        self._anl_wostma_engage_registry: Dict[str, AnalyticsWorkflowStateMachineEngagementIndexRecord] = {}
        self._anl_wostma_engage_audit: List[str] = []

    def upsert_engagement_index_wostma(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> AnalyticsWorkflowStateMachineEngagementIndexRecord:
        """Create or update EngagementIndex record with mastery_delta in workflow_state_machine."""
        anl_wostma_engage_rec = AnalyticsWorkflowStateMachineEngagementIndexRecord(
            engagement_index_id=rec_id,
            analytics_wostma_stage=stage,
            mastery_delta_wostma=float(value),
        )
        self._anl_wostma_engage_registry[rec_id] = anl_wostma_engage_rec
        self._anl_wostma_engage_audit.append(f"ANL:wostma:EngagementIndex:{rec_id}={value:.2f}")
        return anl_wostma_engage_rec

    def entropy_engagement_index_buckets(self, anl_wostma_engage_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for EngagementIndex."""
        if not anl_wostma_engage_points:
            return {"entity": "EngagementIndex", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        anl_wostma_engage_lo, anl_wostma_engage_hi = min(anl_wostma_engage_points), max(anl_wostma_engage_points)
        anl_wostma_engage_span = (anl_wostma_engage_hi - anl_wostma_engage_lo) or 1.0
        anl_wostma_engage_hist = [0] * bins
        for anl_wostma_engage_p in anl_wostma_engage_points:
            anl_wostma_engage_bi = min(bins - 1, int(((anl_wostma_engage_p - anl_wostma_engage_lo) / anl_wostma_engage_span) * bins))
            anl_wostma_engage_hist[anl_wostma_engage_bi] += 1
        anl_wostma_engage_tot = float(len(anl_wostma_engage_points))
        anl_wostma_engage_ent = -sum((c / anl_wostma_engage_tot) * math.log2(c / anl_wostma_engage_tot) for c in anl_wostma_engage_hist if c > 0)
        return {
            "entity": "EngagementIndex",
            "bins": anl_wostma_engage_hist,
            "entropy": round(anl_wostma_engage_ent, 4),
        }

    def filter_engagement_index_above_wostma(self, min_mastery_delta: float = 32.5) -> List[AnalyticsWorkflowStateMachineEngagementIndexRecord]:
        """Return EngagementIndex records in workflow_state_machine where mastery_delta_wostma >= threshold."""
        return [r for r in self._anl_wostma_engage_registry.values() if r.mastery_delta_wostma >= min_mastery_delta]

    def export_engagement_index_snapshot_wostma(self) -> str:
        """Serialize EngagementIndex workflow_state_machine registry state as JSON snapshot."""
        anl_wostma_engage_rows = [
            {
                "id": r.engagement_index_id,
                "stage": r.analytics_wostma_stage,
                "mastery_delta": r.mastery_delta_wostma,
                "score": r.compute_engagement_index_score_wostma(),
            }
            for r in self._anl_wostma_engage_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "workflow_state_machine", "entity": "EngagementIndex", "rows": anl_wostma_engage_rows}, indent=2)

@dataclass
class AnalyticsWorkflowStateMachineDropoutRiskRecord:
    """Finite State Machine Engine record for DropoutRisk in Analytics (ANL)."""
    dropout_risk_id: str
    analytics_wostma_stage: str = "COLLECTED"
    engagement_rate_wostma: float = 11.4
    anl_wostma_dropou_tags: List[str] = field(default_factory=lambda: ["ANL", "wostma", "dropout_risk"])
    anl_wostma_dropou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dropout_risk_score_wostma(self, weight: float = 1.26) -> float:
        """Evaluate wostma weighted engagement_rate score for DropoutRisk."""
        anl_wostma_dropou_raw = (self.engagement_rate_wostma * weight) + 3.4
        anl_wostma_dropou_clamped = max(8.0, min(79.0, anl_wostma_dropou_raw))
        return round(anl_wostma_dropou_clamped, 4)

    def validate_dropout_risk_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DropoutRisk workflow_state_machine invariants and engagement_rate bounds [8.0, 79.0]."""
        anl_wostma_dropou_issues: List[str] = []
        if not self.dropout_risk_id:
            anl_wostma_dropou_issues.append("ANL-wostma-05: missing dropout_risk_id")
        if self.engagement_rate_wostma < 8.0 or self.engagement_rate_wostma > 79.0:
            anl_wostma_dropou_issues.append(f"ANL-wostma-05: engagement_rate={self.engagement_rate_wostma} outside [8.0, 79.0]")
        if self.analytics_wostma_stage not in ANL_WORKFLOW_STATE_MACHINE_STATES:
            anl_wostma_dropou_issues.append(f"ANL-wostma-05: invalid stage {self.analytics_wostma_stage}")
        return len(anl_wostma_dropou_issues) == 0, anl_wostma_dropou_issues


class AnalyticsWorkflowStateMachineDropoutRiskProcessor:
    """Finite State Machine Engine processor for DropoutRisk within Analytics (ANL)."""

    ANL_DROPOUT_RISK_LIMIT = 79
    ANL_DROPOUT_RISK_FACTOR = 1.26

    def __init__(self):
        self._anl_wostma_dropou_registry: Dict[str, AnalyticsWorkflowStateMachineDropoutRiskRecord] = {}
        self._anl_wostma_dropou_audit: List[str] = []

    def upsert_dropout_risk_wostma(self, rec_id: str, value: float, stage: str = "COLLECTED") -> AnalyticsWorkflowStateMachineDropoutRiskRecord:
        """Create or update DropoutRisk record with engagement_rate in workflow_state_machine."""
        anl_wostma_dropou_rec = AnalyticsWorkflowStateMachineDropoutRiskRecord(
            dropout_risk_id=rec_id,
            analytics_wostma_stage=stage,
            engagement_rate_wostma=float(value),
        )
        self._anl_wostma_dropou_registry[rec_id] = anl_wostma_dropou_rec
        self._anl_wostma_dropou_audit.append(f"ANL:wostma:DropoutRisk:{rec_id}={value:.2f}")
        return anl_wostma_dropou_rec

    def evaluate_dropout_risk_cohort(self, anl_wostma_dropou_samples: List[float]) -> Dict[str, Any]:
        """Compute DropoutRisk cohort dispersion and z-score outlier count."""
        if not anl_wostma_dropou_samples:
            return {"entity": "DropoutRisk", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        anl_wostma_dropou_scaled = [round((v * self.ANL_DROPOUT_RISK_FACTOR) + 3.4, 4) for v in anl_wostma_dropou_samples]
        anl_wostma_dropou_n = len(anl_wostma_dropou_scaled)
        anl_wostma_dropou_mean = sum(anl_wostma_dropou_scaled) / float(anl_wostma_dropou_n)
        anl_wostma_dropou_var = sum((x - anl_wostma_dropou_mean) ** 2 for x in anl_wostma_dropou_scaled) / float(anl_wostma_dropou_n)
        anl_wostma_dropou_std = math.sqrt(anl_wostma_dropou_var) or 1e-6
        anl_wostma_dropou_outliers = sum(1 for x in anl_wostma_dropou_scaled if abs(x - anl_wostma_dropou_mean) > 2.0 * anl_wostma_dropou_std)
        return {
            "entity": "DropoutRisk",
            "metric": "engagement_rate",
            "count": anl_wostma_dropou_n,
            "mean": round(anl_wostma_dropou_mean, 4),
            "std_dev": round(anl_wostma_dropou_std, 4),
            "outliers": anl_wostma_dropou_outliers,
        }

    def filter_dropout_risk_above_wostma(self, min_engagement_rate: float = 22.0) -> List[AnalyticsWorkflowStateMachineDropoutRiskRecord]:
        """Return DropoutRisk records in workflow_state_machine where engagement_rate_wostma >= threshold."""
        return [r for r in self._anl_wostma_dropou_registry.values() if r.engagement_rate_wostma >= min_engagement_rate]

    def export_dropout_risk_snapshot_wostma(self) -> str:
        """Serialize DropoutRisk workflow_state_machine registry state as JSON snapshot."""
        anl_wostma_dropou_rows = [
            {
                "id": r.dropout_risk_id,
                "stage": r.analytics_wostma_stage,
                "engagement_rate": r.engagement_rate_wostma,
                "score": r.compute_dropout_risk_score_wostma(),
            }
            for r in self._anl_wostma_dropou_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "workflow_state_machine", "entity": "DropoutRisk", "rows": anl_wostma_dropou_rows}, indent=2)

@dataclass
class AnalyticsWorkflowStateMachineMasteryTrendRecord:
    """Finite State Machine Engine record for MasteryTrend in Analytics (ANL)."""
    mastery_trend_id: str
    analytics_wostma_stage: str = "AGGREGATED"
    retention_prob_wostma: float = 20.2
    anl_wostma_master_tags: List[str] = field(default_factory=lambda: ["ANL", "wostma", "mastery_trend"])
    anl_wostma_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_trend_score_wostma(self, weight: float = 1.43) -> float:
        """Evaluate wostma weighted retention_prob score for MasteryTrend."""
        anl_wostma_master_raw = (self.retention_prob_wostma * weight) + 1.2
        anl_wostma_master_clamped = max(19.0, min(108.0, anl_wostma_master_raw))
        return round(anl_wostma_master_clamped, 4)

    def validate_mastery_trend_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MasteryTrend workflow_state_machine invariants and retention_prob bounds [19.0, 108.0]."""
        anl_wostma_master_issues: List[str] = []
        if not self.mastery_trend_id:
            anl_wostma_master_issues.append("ANL-wostma-06: missing mastery_trend_id")
        if self.retention_prob_wostma < 19.0 or self.retention_prob_wostma > 108.0:
            anl_wostma_master_issues.append(f"ANL-wostma-06: retention_prob={self.retention_prob_wostma} outside [19.0, 108.0]")
        if self.analytics_wostma_stage not in ANL_WORKFLOW_STATE_MACHINE_STATES:
            anl_wostma_master_issues.append(f"ANL-wostma-06: invalid stage {self.analytics_wostma_stage}")
        return len(anl_wostma_master_issues) == 0, anl_wostma_master_issues


class AnalyticsWorkflowStateMachineMasteryTrendProcessor:
    """Finite State Machine Engine processor for MasteryTrend within Analytics (ANL)."""

    ANL_MASTERY_TREND_LIMIT = 108
    ANL_MASTERY_TREND_FACTOR = 1.43

    def __init__(self):
        self._anl_wostma_master_registry: Dict[str, AnalyticsWorkflowStateMachineMasteryTrendRecord] = {}
        self._anl_wostma_master_audit: List[str] = []

    def upsert_mastery_trend_wostma(self, rec_id: str, value: float, stage: str = "AGGREGATED") -> AnalyticsWorkflowStateMachineMasteryTrendRecord:
        """Create or update MasteryTrend record with retention_prob in workflow_state_machine."""
        anl_wostma_master_rec = AnalyticsWorkflowStateMachineMasteryTrendRecord(
            mastery_trend_id=rec_id,
            analytics_wostma_stage=stage,
            retention_prob_wostma=float(value),
        )
        self._anl_wostma_master_registry[rec_id] = anl_wostma_master_rec
        self._anl_wostma_master_audit.append(f"ANL:wostma:MasteryTrend:{rec_id}={value:.2f}")
        return anl_wostma_master_rec

    def smooth_mastery_trend_series(self, anl_wostma_master_series: List[float], alpha: float = 0.53) -> Dict[str, Any]:
        """Apply exponential smoothing over MasteryTrend retention_prob time series."""
        if not anl_wostma_master_series:
            return {"entity": "MasteryTrend", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        anl_wostma_master_ema = anl_wostma_master_series[0] * self.ANL_MASTERY_TREND_FACTOR
        anl_wostma_master_prev = anl_wostma_master_ema
        for anl_wostma_master_pt in anl_wostma_master_series[1:]:
            anl_wostma_master_prev = anl_wostma_master_ema
            anl_wostma_master_adj = (anl_wostma_master_pt * self.ANL_MASTERY_TREND_FACTOR) + 1.2
            anl_wostma_master_ema = (alpha * anl_wostma_master_adj) + ((1.0 - alpha) * anl_wostma_master_ema)
        return {
            "entity": "MasteryTrend",
            "metric": "retention_prob",
            "ema": round(anl_wostma_master_ema, 4),
            "slope": round(anl_wostma_master_ema - anl_wostma_master_prev, 4),
        }

    def filter_mastery_trend_above_wostma(self, min_retention_prob: float = 36.5) -> List[AnalyticsWorkflowStateMachineMasteryTrendRecord]:
        """Return MasteryTrend records in workflow_state_machine where retention_prob_wostma >= threshold."""
        return [r for r in self._anl_wostma_master_registry.values() if r.retention_prob_wostma >= min_retention_prob]

    def export_mastery_trend_snapshot_wostma(self) -> str:
        """Serialize MasteryTrend workflow_state_machine registry state as JSON snapshot."""
        anl_wostma_master_rows = [
            {
                "id": r.mastery_trend_id,
                "stage": r.analytics_wostma_stage,
                "retention_prob": r.retention_prob_wostma,
                "score": r.compute_mastery_trend_score_wostma(),
            }
            for r in self._anl_wostma_master_registry.values()
        ]
        return json.dumps({"domain": "analytics", "module": "workflow_state_machine", "entity": "MasteryTrend", "rows": anl_wostma_master_rows}, indent=2)
