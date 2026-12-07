"""Enterprise LMS Reports: Finite State Machine Engine.

Domain Code: RPS | Module: reports.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
RPS_WORKFLOW_STATE_MACHINE_SEED = 395
RPS_WORKFLOW_STATE_MACHINE_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_WORKFLOW_STATE_MACHINE_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsWorkflowStateMachineDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.7
    percentile_90: float = 1.25
    variance_val: float = 45.0
    page_count: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_workflow_state_machine_395"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_rps_map(self) -> Dict[str, Any]:
        """Convert AccreditationPack descriptor to canonical dictionary."""
        return {
            "reports_uid": self.reports_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "cohort_mean": self.cohort_mean,
            "percentile_90": self.percentile_90,
            "variance_val": self.variance_val,
            "page_count": self.page_count,
            "signature": self.signature_rps(),
        }

class ReportsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Reports (RPS)."""

    TRANSITIONS_RPS: Dict[str, Set[str]] = {
        "COMPILED": {"REVIEWED", "DISTRIBUTED"},
        "REVIEWED": {"SIGNED", "DISTRIBUTED"},
        "SIGNED": {"DISTRIBUTED", "REVIEWED"},
        "DISTRIBUTED": set(),
    }

    def __init__(self):
        self._reports_states: Dict[str, str] = {}
        self._reports_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_accreditation_pack_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_cohort_summary(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for CohortSummary to target_state."""
        current = self._reports_states.get(entity_id, "COMPILED")
        allowed = self.TRANSITIONS_RPS.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed reports transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked reports transition {current} -> {target_state}"
        self._reports_states[entity_id] = target_state
        self._reports_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class ReportsWorkflowStateMachineAccreditationPackRecord:
    """Finite State Machine Engine record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_wostma_stage: str = "COMPILED"
    cohort_mean_wostma: float = 22.0
    rps_wostma_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "wostma", "accreditation_pack"])
    rps_wostma_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_wostma(self, weight: float = 1.55) -> float:
        """Evaluate wostma weighted cohort_mean score for AccreditationPack."""
        rps_wostma_accred_raw = (self.cohort_mean_wostma * weight) + 1.0
        rps_wostma_accred_clamped = max(21.0, min(145.0, rps_wostma_accred_raw))
        return round(rps_wostma_accred_clamped, 4)

    def validate_accreditation_pack_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack workflow_state_machine invariants and cohort_mean bounds [21.0, 145.0]."""
        rps_wostma_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_wostma_accred_issues.append("RPS-wostma-01: missing accreditation_pack_id")
        if self.cohort_mean_wostma < 21.0 or self.cohort_mean_wostma > 145.0:
            rps_wostma_accred_issues.append(f"RPS-wostma-01: cohort_mean={self.cohort_mean_wostma} outside [21.0, 145.0]")
        if self.reports_wostma_stage not in RPS_WORKFLOW_STATE_MACHINE_STATES:
            rps_wostma_accred_issues.append(f"RPS-wostma-01: invalid stage {self.reports_wostma_stage}")
        return len(rps_wostma_accred_issues) == 0, rps_wostma_accred_issues


class ReportsWorkflowStateMachineAccreditationPackProcessor:
    """Finite State Machine Engine processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 145
    RPS_ACCREDITATION_PACK_FACTOR = 1.55

    def __init__(self):
        self._rps_wostma_accred_registry: Dict[str, ReportsWorkflowStateMachineAccreditationPackRecord] = {}
        self._rps_wostma_accred_audit: List[str] = []

    def upsert_accreditation_pack_wostma(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsWorkflowStateMachineAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in workflow_state_machine."""
        rps_wostma_accred_rec = ReportsWorkflowStateMachineAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_wostma_stage=stage,
            cohort_mean_wostma=float(value),
        )
        self._rps_wostma_accred_registry[rec_id] = rps_wostma_accred_rec
        self._rps_wostma_accred_audit.append(f"RPS:wostma:AccreditationPack:{rec_id}={value:.2f}")
        return rps_wostma_accred_rec

    def smooth_accreditation_pack_series(self, rps_wostma_accred_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over AccreditationPack cohort_mean time series."""
        if not rps_wostma_accred_series:
            return {"entity": "AccreditationPack", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rps_wostma_accred_ema = rps_wostma_accred_series[0] * self.RPS_ACCREDITATION_PACK_FACTOR
        rps_wostma_accred_prev = rps_wostma_accred_ema
        for rps_wostma_accred_pt in rps_wostma_accred_series[1:]:
            rps_wostma_accred_prev = rps_wostma_accred_ema
            rps_wostma_accred_adj = (rps_wostma_accred_pt * self.RPS_ACCREDITATION_PACK_FACTOR) + 1.0
            rps_wostma_accred_ema = (alpha * rps_wostma_accred_adj) + ((1.0 - alpha) * rps_wostma_accred_ema)
        return {
            "entity": "AccreditationPack",
            "metric": "cohort_mean",
            "ema": round(rps_wostma_accred_ema, 4),
            "slope": round(rps_wostma_accred_ema - rps_wostma_accred_prev, 4),
        }

    def filter_accreditation_pack_above_wostma(self, min_cohort_mean: float = 21.0) -> List[ReportsWorkflowStateMachineAccreditationPackRecord]:
        """Return AccreditationPack records in workflow_state_machine where cohort_mean_wostma >= threshold."""
        return [r for r in self._rps_wostma_accred_registry.values() if r.cohort_mean_wostma >= min_cohort_mean]

    def export_accreditation_pack_snapshot_wostma(self) -> str:
        """Serialize AccreditationPack workflow_state_machine registry state as JSON snapshot."""
        rps_wostma_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_wostma_stage,
                "cohort_mean": r.cohort_mean_wostma,
                "score": r.compute_accreditation_pack_score_wostma(),
            }
            for r in self._rps_wostma_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "workflow_state_machine", "entity": "AccreditationPack", "rows": rps_wostma_accred_rows}, indent=2)

@dataclass
class ReportsWorkflowStateMachineCohortSummaryRecord:
    """Finite State Machine Engine record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_wostma_stage: str = "REVIEWED"
    percentile_90_wostma: float = 9.9
    rps_wostma_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "wostma", "cohort_summary"])
    rps_wostma_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_wostma(self, weight: float = 1.72) -> float:
        """Evaluate wostma weighted percentile_90 score for CohortSummary."""
        rps_wostma_cohort_raw = (self.percentile_90_wostma * weight) + 2.9
        rps_wostma_cohort_clamped = max(7.0, min(174.0, rps_wostma_cohort_raw))
        return round(rps_wostma_cohort_clamped, 4)

    def validate_cohort_summary_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary workflow_state_machine invariants and percentile_90 bounds [7.0, 174.0]."""
        rps_wostma_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_wostma_cohort_issues.append("RPS-wostma-02: missing cohort_summary_id")
        if self.percentile_90_wostma < 7.0 or self.percentile_90_wostma > 174.0:
            rps_wostma_cohort_issues.append(f"RPS-wostma-02: percentile_90={self.percentile_90_wostma} outside [7.0, 174.0]")
        if self.reports_wostma_stage not in RPS_WORKFLOW_STATE_MACHINE_STATES:
            rps_wostma_cohort_issues.append(f"RPS-wostma-02: invalid stage {self.reports_wostma_stage}")
        return len(rps_wostma_cohort_issues) == 0, rps_wostma_cohort_issues


class ReportsWorkflowStateMachineCohortSummaryProcessor:
    """Finite State Machine Engine processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 174
    RPS_COHORT_SUMMARY_FACTOR = 1.72

    def __init__(self):
        self._rps_wostma_cohort_registry: Dict[str, ReportsWorkflowStateMachineCohortSummaryRecord] = {}
        self._rps_wostma_cohort_audit: List[str] = []

    def upsert_cohort_summary_wostma(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsWorkflowStateMachineCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in workflow_state_machine."""
        rps_wostma_cohort_rec = ReportsWorkflowStateMachineCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_wostma_stage=stage,
            percentile_90_wostma=float(value),
        )
        self._rps_wostma_cohort_registry[rec_id] = rps_wostma_cohort_rec
        self._rps_wostma_cohort_audit.append(f"RPS:wostma:CohortSummary:{rec_id}={value:.2f}")
        return rps_wostma_cohort_rec

    def quantiles_cohort_summary_band(self, rps_wostma_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortSummary percentile_90."""
        if not rps_wostma_cohort_values:
            return {"entity": "CohortSummary", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_wostma_cohort_sorted = sorted(round(v * self.RPS_COHORT_SUMMARY_FACTOR + 2.9, 4) for v in rps_wostma_cohort_values)
        rps_wostma_cohort_k = len(rps_wostma_cohort_sorted) - 1
        rps_wostma_cohort_p25 = rps_wostma_cohort_sorted[int(0.25 * rps_wostma_cohort_k)]
        rps_wostma_cohort_p50 = rps_wostma_cohort_sorted[int(0.50 * rps_wostma_cohort_k)]
        rps_wostma_cohort_p90 = rps_wostma_cohort_sorted[int(0.90 * rps_wostma_cohort_k)]
        return {
            "entity": "CohortSummary",
            "metric": "percentile_90",
            "p25": rps_wostma_cohort_p25,
            "p50": rps_wostma_cohort_p50,
            "p90": rps_wostma_cohort_p90,
        }

    def filter_cohort_summary_above_wostma(self, min_percentile_90: float = 10.5) -> List[ReportsWorkflowStateMachineCohortSummaryRecord]:
        """Return CohortSummary records in workflow_state_machine where percentile_90_wostma >= threshold."""
        return [r for r in self._rps_wostma_cohort_registry.values() if r.percentile_90_wostma >= min_percentile_90]

    def export_cohort_summary_snapshot_wostma(self) -> str:
        """Serialize CohortSummary workflow_state_machine registry state as JSON snapshot."""
        rps_wostma_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_wostma_stage,
                "percentile_90": r.percentile_90_wostma,
                "score": r.compute_cohort_summary_score_wostma(),
            }
            for r in self._rps_wostma_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "workflow_state_machine", "entity": "CohortSummary", "rows": rps_wostma_cohort_rows}, indent=2)

@dataclass
class ReportsWorkflowStateMachineGradeHistogramRecord:
    """Finite State Machine Engine record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_wostma_stage: str = "SIGNED"
    variance_val_wostma: float = 18.1
    rps_wostma_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "wostma", "grade_histogram"])
    rps_wostma_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_wostma(self, weight: float = 1.04) -> float:
        """Evaluate wostma weighted variance_val score for GradeHistogram."""
        rps_wostma_grade__raw = (self.variance_val_wostma * weight) + 0.1
        rps_wostma_grade__clamped = max(18.0, min(53.0, rps_wostma_grade__raw))
        return round(rps_wostma_grade__clamped, 4)

    def validate_grade_histogram_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram workflow_state_machine invariants and variance_val bounds [18.0, 53.0]."""
        rps_wostma_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_wostma_grade__issues.append("RPS-wostma-03: missing grade_histogram_id")
        if self.variance_val_wostma < 18.0 or self.variance_val_wostma > 53.0:
            rps_wostma_grade__issues.append(f"RPS-wostma-03: variance_val={self.variance_val_wostma} outside [18.0, 53.0]")
        if self.reports_wostma_stage not in RPS_WORKFLOW_STATE_MACHINE_STATES:
            rps_wostma_grade__issues.append(f"RPS-wostma-03: invalid stage {self.reports_wostma_stage}")
        return len(rps_wostma_grade__issues) == 0, rps_wostma_grade__issues


class ReportsWorkflowStateMachineGradeHistogramProcessor:
    """Finite State Machine Engine processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 53
    RPS_GRADE_HISTOGRAM_FACTOR = 1.04

    def __init__(self):
        self._rps_wostma_grade__registry: Dict[str, ReportsWorkflowStateMachineGradeHistogramRecord] = {}
        self._rps_wostma_grade__audit: List[str] = []

    def upsert_grade_histogram_wostma(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsWorkflowStateMachineGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in workflow_state_machine."""
        rps_wostma_grade__rec = ReportsWorkflowStateMachineGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_wostma_stage=stage,
            variance_val_wostma=float(value),
        )
        self._rps_wostma_grade__registry[rec_id] = rps_wostma_grade__rec
        self._rps_wostma_grade__audit.append(f"RPS:wostma:GradeHistogram:{rec_id}={value:.2f}")
        return rps_wostma_grade__rec

    def audit_grade_histogram_drift(self, rps_wostma_grade__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GradeHistogram threshold drift and integrity digest."""
        rps_wostma_grade__breaches = [x for x in rps_wostma_grade__obs if x < 18.0 or x > 53.0]
        rps_wostma_grade__digest_src = f"RPS:wostma:GradeHistogram:{len(rps_wostma_grade__obs)}:{len(rps_wostma_grade__breaches)}"
        rps_wostma_grade__digest = hashlib.sha256(rps_wostma_grade__digest_src.encode("utf-8")).hexdigest()[:16]
        rps_wostma_grade__ratio = round(len(rps_wostma_grade__breaches) / float(len(rps_wostma_grade__obs)), 4) if rps_wostma_grade__obs else 0.0
        return {
            "entity": "GradeHistogram",
            "total": len(rps_wostma_grade__obs),
            "breaches": len(rps_wostma_grade__breaches),
            "breach_ratio": rps_wostma_grade__ratio,
            "digest": rps_wostma_grade__digest,
        }

    def filter_grade_histogram_above_wostma(self, min_variance_val: float = 25.0) -> List[ReportsWorkflowStateMachineGradeHistogramRecord]:
        """Return GradeHistogram records in workflow_state_machine where variance_val_wostma >= threshold."""
        return [r for r in self._rps_wostma_grade__registry.values() if r.variance_val_wostma >= min_variance_val]

    def export_grade_histogram_snapshot_wostma(self) -> str:
        """Serialize GradeHistogram workflow_state_machine registry state as JSON snapshot."""
        rps_wostma_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_wostma_stage,
                "variance_val": r.variance_val_wostma,
                "score": r.compute_grade_histogram_score_wostma(),
            }
            for r in self._rps_wostma_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "workflow_state_machine", "entity": "GradeHistogram", "rows": rps_wostma_grade__rows}, indent=2)

@dataclass
class ReportsWorkflowStateMachineAuditDigestRecord:
    """Finite State Machine Engine record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_wostma_stage: str = "DISTRIBUTED"
    page_count_wostma: float = 6.0
    rps_wostma_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "wostma", "audit_digest"])
    rps_wostma_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_wostma(self, weight: float = 1.21) -> float:
        """Evaluate wostma weighted page_count score for AuditDigest."""
        rps_wostma_audit__raw = (self.page_count_wostma * weight) + 2.0
        rps_wostma_audit__clamped = max(4.0, min(82.0, rps_wostma_audit__raw))
        return round(rps_wostma_audit__clamped, 4)

    def validate_audit_digest_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest workflow_state_machine invariants and page_count bounds [4.0, 82.0]."""
        rps_wostma_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_wostma_audit__issues.append("RPS-wostma-04: missing audit_digest_id")
        if self.page_count_wostma < 4.0 or self.page_count_wostma > 82.0:
            rps_wostma_audit__issues.append(f"RPS-wostma-04: page_count={self.page_count_wostma} outside [4.0, 82.0]")
        if self.reports_wostma_stage not in RPS_WORKFLOW_STATE_MACHINE_STATES:
            rps_wostma_audit__issues.append(f"RPS-wostma-04: invalid stage {self.reports_wostma_stage}")
        return len(rps_wostma_audit__issues) == 0, rps_wostma_audit__issues


class ReportsWorkflowStateMachineAuditDigestProcessor:
    """Finite State Machine Engine processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 82
    RPS_AUDIT_DIGEST_FACTOR = 1.21

    def __init__(self):
        self._rps_wostma_audit__registry: Dict[str, ReportsWorkflowStateMachineAuditDigestRecord] = {}
        self._rps_wostma_audit__audit: List[str] = []

    def upsert_audit_digest_wostma(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsWorkflowStateMachineAuditDigestRecord:
        """Create or update AuditDigest record with page_count in workflow_state_machine."""
        rps_wostma_audit__rec = ReportsWorkflowStateMachineAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_wostma_stage=stage,
            page_count_wostma=float(value),
        )
        self._rps_wostma_audit__registry[rec_id] = rps_wostma_audit__rec
        self._rps_wostma_audit__audit.append(f"RPS:wostma:AuditDigest:{rec_id}={value:.2f}")
        return rps_wostma_audit__rec

    def entropy_audit_digest_buckets(self, rps_wostma_audit__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AuditDigest."""
        if not rps_wostma_audit__points:
            return {"entity": "AuditDigest", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        rps_wostma_audit__lo, rps_wostma_audit__hi = min(rps_wostma_audit__points), max(rps_wostma_audit__points)
        rps_wostma_audit__span = (rps_wostma_audit__hi - rps_wostma_audit__lo) or 1.0
        rps_wostma_audit__hist = [0] * bins
        for rps_wostma_audit__p in rps_wostma_audit__points:
            rps_wostma_audit__bi = min(bins - 1, int(((rps_wostma_audit__p - rps_wostma_audit__lo) / rps_wostma_audit__span) * bins))
            rps_wostma_audit__hist[rps_wostma_audit__bi] += 1
        rps_wostma_audit__tot = float(len(rps_wostma_audit__points))
        rps_wostma_audit__ent = -sum((c / rps_wostma_audit__tot) * math.log2(c / rps_wostma_audit__tot) for c in rps_wostma_audit__hist if c > 0)
        return {
            "entity": "AuditDigest",
            "bins": rps_wostma_audit__hist,
            "entropy": round(rps_wostma_audit__ent, 4),
        }

    def filter_audit_digest_above_wostma(self, min_page_count: float = 14.5) -> List[ReportsWorkflowStateMachineAuditDigestRecord]:
        """Return AuditDigest records in workflow_state_machine where page_count_wostma >= threshold."""
        return [r for r in self._rps_wostma_audit__registry.values() if r.page_count_wostma >= min_page_count]

    def export_audit_digest_snapshot_wostma(self) -> str:
        """Serialize AuditDigest workflow_state_machine registry state as JSON snapshot."""
        rps_wostma_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_wostma_stage,
                "page_count": r.page_count_wostma,
                "score": r.compute_audit_digest_score_wostma(),
            }
            for r in self._rps_wostma_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "workflow_state_machine", "entity": "AuditDigest", "rows": rps_wostma_audit__rows}, indent=2)

@dataclass
class ReportsWorkflowStateMachineDeanBriefingRecord:
    """Finite State Machine Engine record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_wostma_stage: str = "COMPILED"
    cohort_mean_wostma: float = 18.9
    rps_wostma_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "wostma", "dean_briefing"])
    rps_wostma_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_wostma(self, weight: float = 1.38) -> float:
        """Evaluate wostma weighted cohort_mean score for DeanBriefing."""
        rps_wostma_dean_b_raw = (self.cohort_mean_wostma * weight) + 3.9
        rps_wostma_dean_b_clamped = max(15.0, min(111.0, rps_wostma_dean_b_raw))
        return round(rps_wostma_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing workflow_state_machine invariants and cohort_mean bounds [15.0, 111.0]."""
        rps_wostma_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_wostma_dean_b_issues.append("RPS-wostma-05: missing dean_briefing_id")
        if self.cohort_mean_wostma < 15.0 or self.cohort_mean_wostma > 111.0:
            rps_wostma_dean_b_issues.append(f"RPS-wostma-05: cohort_mean={self.cohort_mean_wostma} outside [15.0, 111.0]")
        if self.reports_wostma_stage not in RPS_WORKFLOW_STATE_MACHINE_STATES:
            rps_wostma_dean_b_issues.append(f"RPS-wostma-05: invalid stage {self.reports_wostma_stage}")
        return len(rps_wostma_dean_b_issues) == 0, rps_wostma_dean_b_issues


class ReportsWorkflowStateMachineDeanBriefingProcessor:
    """Finite State Machine Engine processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 111
    RPS_DEAN_BRIEFING_FACTOR = 1.38

    def __init__(self):
        self._rps_wostma_dean_b_registry: Dict[str, ReportsWorkflowStateMachineDeanBriefingRecord] = {}
        self._rps_wostma_dean_b_audit: List[str] = []

    def upsert_dean_briefing_wostma(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsWorkflowStateMachineDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in workflow_state_machine."""
        rps_wostma_dean_b_rec = ReportsWorkflowStateMachineDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_wostma_stage=stage,
            cohort_mean_wostma=float(value),
        )
        self._rps_wostma_dean_b_registry[rec_id] = rps_wostma_dean_b_rec
        self._rps_wostma_dean_b_audit.append(f"RPS:wostma:DeanBriefing:{rec_id}={value:.2f}")
        return rps_wostma_dean_b_rec

    def evaluate_dean_briefing_cohort(self, rps_wostma_dean_b_samples: List[float]) -> Dict[str, Any]:
        """Compute DeanBriefing cohort dispersion and z-score outlier count."""
        if not rps_wostma_dean_b_samples:
            return {"entity": "DeanBriefing", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        rps_wostma_dean_b_scaled = [round((v * self.RPS_DEAN_BRIEFING_FACTOR) + 3.9, 4) for v in rps_wostma_dean_b_samples]
        rps_wostma_dean_b_n = len(rps_wostma_dean_b_scaled)
        rps_wostma_dean_b_mean = sum(rps_wostma_dean_b_scaled) / float(rps_wostma_dean_b_n)
        rps_wostma_dean_b_var = sum((x - rps_wostma_dean_b_mean) ** 2 for x in rps_wostma_dean_b_scaled) / float(rps_wostma_dean_b_n)
        rps_wostma_dean_b_std = math.sqrt(rps_wostma_dean_b_var) or 1e-6
        rps_wostma_dean_b_outliers = sum(1 for x in rps_wostma_dean_b_scaled if abs(x - rps_wostma_dean_b_mean) > 2.0 * rps_wostma_dean_b_std)
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "count": rps_wostma_dean_b_n,
            "mean": round(rps_wostma_dean_b_mean, 4),
            "std_dev": round(rps_wostma_dean_b_std, 4),
            "outliers": rps_wostma_dean_b_outliers,
        }

    def filter_dean_briefing_above_wostma(self, min_cohort_mean: float = 29.0) -> List[ReportsWorkflowStateMachineDeanBriefingRecord]:
        """Return DeanBriefing records in workflow_state_machine where cohort_mean_wostma >= threshold."""
        return [r for r in self._rps_wostma_dean_b_registry.values() if r.cohort_mean_wostma >= min_cohort_mean]

    def export_dean_briefing_snapshot_wostma(self) -> str:
        """Serialize DeanBriefing workflow_state_machine registry state as JSON snapshot."""
        rps_wostma_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_wostma_stage,
                "cohort_mean": r.cohort_mean_wostma,
                "score": r.compute_dean_briefing_score_wostma(),
            }
            for r in self._rps_wostma_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "workflow_state_machine", "entity": "DeanBriefing", "rows": rps_wostma_dean_b_rows}, indent=2)

@dataclass
class ReportsWorkflowStateMachineExportManifestRecord:
    """Finite State Machine Engine record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_wostma_stage: str = "REVIEWED"
    percentile_90_wostma: float = 2.1
    rps_wostma_export_tags: List[str] = field(default_factory=lambda: ["RPS", "wostma", "export_manifest"])
    rps_wostma_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_wostma(self, weight: float = 1.55) -> float:
        """Evaluate wostma weighted percentile_90 score for ExportManifest."""
        rps_wostma_export_raw = (self.percentile_90_wostma * weight) + 1.1
        rps_wostma_export_clamped = max(1.0, min(140.0, rps_wostma_export_raw))
        return round(rps_wostma_export_clamped, 4)

    def validate_export_manifest_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest workflow_state_machine invariants and percentile_90 bounds [1.0, 140.0]."""
        rps_wostma_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_wostma_export_issues.append("RPS-wostma-06: missing export_manifest_id")
        if self.percentile_90_wostma < 1.0 or self.percentile_90_wostma > 140.0:
            rps_wostma_export_issues.append(f"RPS-wostma-06: percentile_90={self.percentile_90_wostma} outside [1.0, 140.0]")
        if self.reports_wostma_stage not in RPS_WORKFLOW_STATE_MACHINE_STATES:
            rps_wostma_export_issues.append(f"RPS-wostma-06: invalid stage {self.reports_wostma_stage}")
        return len(rps_wostma_export_issues) == 0, rps_wostma_export_issues


class ReportsWorkflowStateMachineExportManifestProcessor:
    """Finite State Machine Engine processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 140
    RPS_EXPORT_MANIFEST_FACTOR = 1.55

    def __init__(self):
        self._rps_wostma_export_registry: Dict[str, ReportsWorkflowStateMachineExportManifestRecord] = {}
        self._rps_wostma_export_audit: List[str] = []

    def upsert_export_manifest_wostma(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsWorkflowStateMachineExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in workflow_state_machine."""
        rps_wostma_export_rec = ReportsWorkflowStateMachineExportManifestRecord(
            export_manifest_id=rec_id,
            reports_wostma_stage=stage,
            percentile_90_wostma=float(value),
        )
        self._rps_wostma_export_registry[rec_id] = rps_wostma_export_rec
        self._rps_wostma_export_audit.append(f"RPS:wostma:ExportManifest:{rec_id}={value:.2f}")
        return rps_wostma_export_rec

    def smooth_export_manifest_series(self, rps_wostma_export_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over ExportManifest percentile_90 time series."""
        if not rps_wostma_export_series:
            return {"entity": "ExportManifest", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rps_wostma_export_ema = rps_wostma_export_series[0] * self.RPS_EXPORT_MANIFEST_FACTOR
        rps_wostma_export_prev = rps_wostma_export_ema
        for rps_wostma_export_pt in rps_wostma_export_series[1:]:
            rps_wostma_export_prev = rps_wostma_export_ema
            rps_wostma_export_adj = (rps_wostma_export_pt * self.RPS_EXPORT_MANIFEST_FACTOR) + 1.1
            rps_wostma_export_ema = (alpha * rps_wostma_export_adj) + ((1.0 - alpha) * rps_wostma_export_ema)
        return {
            "entity": "ExportManifest",
            "metric": "percentile_90",
            "ema": round(rps_wostma_export_ema, 4),
            "slope": round(rps_wostma_export_ema - rps_wostma_export_prev, 4),
        }

    def filter_export_manifest_above_wostma(self, min_percentile_90: float = 18.5) -> List[ReportsWorkflowStateMachineExportManifestRecord]:
        """Return ExportManifest records in workflow_state_machine where percentile_90_wostma >= threshold."""
        return [r for r in self._rps_wostma_export_registry.values() if r.percentile_90_wostma >= min_percentile_90]

    def export_export_manifest_snapshot_wostma(self) -> str:
        """Serialize ExportManifest workflow_state_machine registry state as JSON snapshot."""
        rps_wostma_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_wostma_stage,
                "percentile_90": r.percentile_90_wostma,
                "score": r.compute_export_manifest_score_wostma(),
            }
            for r in self._rps_wostma_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "workflow_state_machine", "entity": "ExportManifest", "rows": rps_wostma_export_rows}, indent=2)
