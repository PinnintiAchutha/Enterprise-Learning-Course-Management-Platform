"""Enterprise LMS Reports: Institutional Policy Evaluator.

Domain Code: RPS | Module: reports.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_POLICY_EVALUATOR_VERSION = "2.6.0"
RPS_POLICY_EVALUATOR_SEED = 360
RPS_POLICY_EVALUATOR_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_POLICY_EVALUATOR_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsPolicyEvaluatorDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.35
    percentile_90: float = 1.0
    variance_val: float = 10.0
    page_count: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_policy_evaluator_360"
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

class ReportsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Reports (RPS)."""

    def __init__(self, capacity: int = 460):
        self.capacity = capacity
        self._reports_policy_evaluator_items: Dict[str, ReportsPolicyEvaluatorDescriptor] = {}
        self._reports_policy_evaluator_events: List[str] = []

    def register_accreditation_pack_rps(self, item: ReportsPolicyEvaluatorDescriptor) -> ReportsPolicyEvaluatorDescriptor:
        """Register AccreditationPack descriptor inside Reports policy_evaluator."""
        uid = item.reports_uid
        self._reports_policy_evaluator_items[uid] = item
        self._reports_policy_evaluator_events.append(f"RPS:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_cohort_summary_rps(self) -> Dict[str, Any]:
        """Summarize cohort_mean and percentile_90 across registered CohortSummary records."""
        items = list(self._reports_policy_evaluator_items.values())
        if not items:
            return {"domain": "reports", "archetype": "policy_evaluator", "count": 0, "cohort_mean_avg": 0.0}
        avg_m0 = sum(getattr(it, "cohort_mean", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "percentile_90", 0.0) for it in items) / len(items)
        return {
            "domain": "reports",
            "archetype": "policy_evaluator",
            "count": len(items),
            "cohort_mean_avg": round(avg_m0, 4),
            "percentile_90_avg": round(avg_m1, 4),
        }

@dataclass
class ReportsPolicyEvaluatorAccreditationPackRecord:
    """Institutional Policy Evaluator record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_poev_stage: str = "COMPILED"
    cohort_mean_poev: float = 15.6
    rps_poev_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "poev", "accreditation_pack"])
    rps_poev_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_poev(self, weight: float = 1.2) -> float:
        """Evaluate poev weighted cohort_mean score for AccreditationPack."""
        rps_poev_accred_raw = (self.cohort_mean_poev * weight) + 4.6
        rps_poev_accred_clamped = max(11.0, min(110.0, rps_poev_accred_raw))
        return round(rps_poev_accred_clamped, 4)

    def validate_accreditation_pack_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack policy_evaluator invariants and cohort_mean bounds [11.0, 110.0]."""
        rps_poev_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_poev_accred_issues.append("RPS-poev-01: missing accreditation_pack_id")
        if self.cohort_mean_poev < 11.0 or self.cohort_mean_poev > 110.0:
            rps_poev_accred_issues.append(f"RPS-poev-01: cohort_mean={self.cohort_mean_poev} outside [11.0, 110.0]")
        if self.reports_poev_stage not in RPS_POLICY_EVALUATOR_STATES:
            rps_poev_accred_issues.append(f"RPS-poev-01: invalid stage {self.reports_poev_stage}")
        return len(rps_poev_accred_issues) == 0, rps_poev_accred_issues


class ReportsPolicyEvaluatorAccreditationPackProcessor:
    """Institutional Policy Evaluator processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 110
    RPS_ACCREDITATION_PACK_FACTOR = 1.2

    def __init__(self):
        self._rps_poev_accred_registry: Dict[str, ReportsPolicyEvaluatorAccreditationPackRecord] = {}
        self._rps_poev_accred_audit: List[str] = []

    def upsert_accreditation_pack_poev(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsPolicyEvaluatorAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in policy_evaluator."""
        rps_poev_accred_rec = ReportsPolicyEvaluatorAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_poev_stage=stage,
            cohort_mean_poev=float(value),
        )
        self._rps_poev_accred_registry[rec_id] = rps_poev_accred_rec
        self._rps_poev_accred_audit.append(f"RPS:poev:AccreditationPack:{rec_id}={value:.2f}")
        return rps_poev_accred_rec

    def smooth_accreditation_pack_series(self, rps_poev_accred_series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over AccreditationPack cohort_mean time series."""
        if not rps_poev_accred_series:
            return {"entity": "AccreditationPack", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        rps_poev_accred_ema = rps_poev_accred_series[0] * self.RPS_ACCREDITATION_PACK_FACTOR
        rps_poev_accred_prev = rps_poev_accred_ema
        for rps_poev_accred_pt in rps_poev_accred_series[1:]:
            rps_poev_accred_prev = rps_poev_accred_ema
            rps_poev_accred_adj = (rps_poev_accred_pt * self.RPS_ACCREDITATION_PACK_FACTOR) + 4.6
            rps_poev_accred_ema = (alpha * rps_poev_accred_adj) + ((1.0 - alpha) * rps_poev_accred_ema)
        return {
            "entity": "AccreditationPack",
            "metric": "cohort_mean",
            "ema": round(rps_poev_accred_ema, 4),
            "slope": round(rps_poev_accred_ema - rps_poev_accred_prev, 4),
        }

    def filter_accreditation_pack_above_poev(self, min_cohort_mean: float = 11.0) -> List[ReportsPolicyEvaluatorAccreditationPackRecord]:
        """Return AccreditationPack records in policy_evaluator where cohort_mean_poev >= threshold."""
        return [r for r in self._rps_poev_accred_registry.values() if r.cohort_mean_poev >= min_cohort_mean]

    def export_accreditation_pack_snapshot_poev(self) -> str:
        """Serialize AccreditationPack policy_evaluator registry state as JSON snapshot."""
        rps_poev_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_poev_stage,
                "cohort_mean": r.cohort_mean_poev,
                "score": r.compute_accreditation_pack_score_poev(),
            }
            for r in self._rps_poev_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "policy_evaluator", "entity": "AccreditationPack", "rows": rps_poev_accred_rows}, indent=2)

@dataclass
class ReportsPolicyEvaluatorCohortSummaryRecord:
    """Institutional Policy Evaluator record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_poev_stage: str = "REVIEWED"
    percentile_90_poev: float = 25.0
    rps_poev_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "poev", "cohort_summary"])
    rps_poev_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_poev(self, weight: float = 1.37) -> float:
        """Evaluate poev weighted percentile_90 score for CohortSummary."""
        rps_poev_cohort_raw = (self.percentile_90_poev * weight) + 3.0
        rps_poev_cohort_clamped = max(22.0, min(139.0, rps_poev_cohort_raw))
        return round(rps_poev_cohort_clamped, 4)

    def validate_cohort_summary_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary policy_evaluator invariants and percentile_90 bounds [22.0, 139.0]."""
        rps_poev_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_poev_cohort_issues.append("RPS-poev-02: missing cohort_summary_id")
        if self.percentile_90_poev < 22.0 or self.percentile_90_poev > 139.0:
            rps_poev_cohort_issues.append(f"RPS-poev-02: percentile_90={self.percentile_90_poev} outside [22.0, 139.0]")
        if self.reports_poev_stage not in RPS_POLICY_EVALUATOR_STATES:
            rps_poev_cohort_issues.append(f"RPS-poev-02: invalid stage {self.reports_poev_stage}")
        return len(rps_poev_cohort_issues) == 0, rps_poev_cohort_issues


class ReportsPolicyEvaluatorCohortSummaryProcessor:
    """Institutional Policy Evaluator processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 139
    RPS_COHORT_SUMMARY_FACTOR = 1.37

    def __init__(self):
        self._rps_poev_cohort_registry: Dict[str, ReportsPolicyEvaluatorCohortSummaryRecord] = {}
        self._rps_poev_cohort_audit: List[str] = []

    def upsert_cohort_summary_poev(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsPolicyEvaluatorCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in policy_evaluator."""
        rps_poev_cohort_rec = ReportsPolicyEvaluatorCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_poev_stage=stage,
            percentile_90_poev=float(value),
        )
        self._rps_poev_cohort_registry[rec_id] = rps_poev_cohort_rec
        self._rps_poev_cohort_audit.append(f"RPS:poev:CohortSummary:{rec_id}={value:.2f}")
        return rps_poev_cohort_rec

    def quantiles_cohort_summary_band(self, rps_poev_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortSummary percentile_90."""
        if not rps_poev_cohort_values:
            return {"entity": "CohortSummary", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_poev_cohort_sorted = sorted(round(v * self.RPS_COHORT_SUMMARY_FACTOR + 3.0, 4) for v in rps_poev_cohort_values)
        rps_poev_cohort_k = len(rps_poev_cohort_sorted) - 1
        rps_poev_cohort_p25 = rps_poev_cohort_sorted[int(0.25 * rps_poev_cohort_k)]
        rps_poev_cohort_p50 = rps_poev_cohort_sorted[int(0.50 * rps_poev_cohort_k)]
        rps_poev_cohort_p90 = rps_poev_cohort_sorted[int(0.90 * rps_poev_cohort_k)]
        return {
            "entity": "CohortSummary",
            "metric": "percentile_90",
            "p25": rps_poev_cohort_p25,
            "p50": rps_poev_cohort_p50,
            "p90": rps_poev_cohort_p90,
        }

    def filter_cohort_summary_above_poev(self, min_percentile_90: float = 25.5) -> List[ReportsPolicyEvaluatorCohortSummaryRecord]:
        """Return CohortSummary records in policy_evaluator where percentile_90_poev >= threshold."""
        return [r for r in self._rps_poev_cohort_registry.values() if r.percentile_90_poev >= min_percentile_90]

    def export_cohort_summary_snapshot_poev(self) -> str:
        """Serialize CohortSummary policy_evaluator registry state as JSON snapshot."""
        rps_poev_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_poev_stage,
                "percentile_90": r.percentile_90_poev,
                "score": r.compute_cohort_summary_score_poev(),
            }
            for r in self._rps_poev_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "policy_evaluator", "entity": "CohortSummary", "rows": rps_poev_cohort_rows}, indent=2)

@dataclass
class ReportsPolicyEvaluatorGradeHistogramRecord:
    """Institutional Policy Evaluator record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_poev_stage: str = "SIGNED"
    variance_val_poev: float = 9.4
    rps_poev_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "poev", "grade_histogram"])
    rps_poev_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_poev(self, weight: float = 1.54) -> float:
        """Evaluate poev weighted variance_val score for GradeHistogram."""
        rps_poev_grade__raw = (self.variance_val_poev * weight) + 1.4
        rps_poev_grade__clamped = max(8.0, min(168.0, rps_poev_grade__raw))
        return round(rps_poev_grade__clamped, 4)

    def validate_grade_histogram_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram policy_evaluator invariants and variance_val bounds [8.0, 168.0]."""
        rps_poev_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_poev_grade__issues.append("RPS-poev-03: missing grade_histogram_id")
        if self.variance_val_poev < 8.0 or self.variance_val_poev > 168.0:
            rps_poev_grade__issues.append(f"RPS-poev-03: variance_val={self.variance_val_poev} outside [8.0, 168.0]")
        if self.reports_poev_stage not in RPS_POLICY_EVALUATOR_STATES:
            rps_poev_grade__issues.append(f"RPS-poev-03: invalid stage {self.reports_poev_stage}")
        return len(rps_poev_grade__issues) == 0, rps_poev_grade__issues


class ReportsPolicyEvaluatorGradeHistogramProcessor:
    """Institutional Policy Evaluator processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 168
    RPS_GRADE_HISTOGRAM_FACTOR = 1.54

    def __init__(self):
        self._rps_poev_grade__registry: Dict[str, ReportsPolicyEvaluatorGradeHistogramRecord] = {}
        self._rps_poev_grade__audit: List[str] = []

    def upsert_grade_histogram_poev(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsPolicyEvaluatorGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in policy_evaluator."""
        rps_poev_grade__rec = ReportsPolicyEvaluatorGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_poev_stage=stage,
            variance_val_poev=float(value),
        )
        self._rps_poev_grade__registry[rec_id] = rps_poev_grade__rec
        self._rps_poev_grade__audit.append(f"RPS:poev:GradeHistogram:{rec_id}={value:.2f}")
        return rps_poev_grade__rec

    def audit_grade_histogram_drift(self, rps_poev_grade__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GradeHistogram threshold drift and integrity digest."""
        rps_poev_grade__breaches = [x for x in rps_poev_grade__obs if x < 8.0 or x > 168.0]
        rps_poev_grade__digest_src = f"RPS:poev:GradeHistogram:{len(rps_poev_grade__obs)}:{len(rps_poev_grade__breaches)}"
        rps_poev_grade__digest = hashlib.sha256(rps_poev_grade__digest_src.encode("utf-8")).hexdigest()[:16]
        rps_poev_grade__ratio = round(len(rps_poev_grade__breaches) / float(len(rps_poev_grade__obs)), 4) if rps_poev_grade__obs else 0.0
        return {
            "entity": "GradeHistogram",
            "total": len(rps_poev_grade__obs),
            "breaches": len(rps_poev_grade__breaches),
            "breach_ratio": rps_poev_grade__ratio,
            "digest": rps_poev_grade__digest,
        }

    def filter_grade_histogram_above_poev(self, min_variance_val: float = 15.0) -> List[ReportsPolicyEvaluatorGradeHistogramRecord]:
        """Return GradeHistogram records in policy_evaluator where variance_val_poev >= threshold."""
        return [r for r in self._rps_poev_grade__registry.values() if r.variance_val_poev >= min_variance_val]

    def export_grade_histogram_snapshot_poev(self) -> str:
        """Serialize GradeHistogram policy_evaluator registry state as JSON snapshot."""
        rps_poev_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_poev_stage,
                "variance_val": r.variance_val_poev,
                "score": r.compute_grade_histogram_score_poev(),
            }
            for r in self._rps_poev_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "policy_evaluator", "entity": "GradeHistogram", "rows": rps_poev_grade__rows}, indent=2)

@dataclass
class ReportsPolicyEvaluatorAuditDigestRecord:
    """Institutional Policy Evaluator record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_poev_stage: str = "DISTRIBUTED"
    page_count_poev: float = 23.5
    rps_poev_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "poev", "audit_digest"])
    rps_poev_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_poev(self, weight: float = 1.71) -> float:
        """Evaluate poev weighted page_count score for AuditDigest."""
        rps_poev_audit__raw = (self.page_count_poev * weight) + 4.5
        rps_poev_audit__clamped = max(19.0, min(197.0, rps_poev_audit__raw))
        return round(rps_poev_audit__clamped, 4)

    def validate_audit_digest_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest policy_evaluator invariants and page_count bounds [19.0, 197.0]."""
        rps_poev_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_poev_audit__issues.append("RPS-poev-04: missing audit_digest_id")
        if self.page_count_poev < 19.0 or self.page_count_poev > 197.0:
            rps_poev_audit__issues.append(f"RPS-poev-04: page_count={self.page_count_poev} outside [19.0, 197.0]")
        if self.reports_poev_stage not in RPS_POLICY_EVALUATOR_STATES:
            rps_poev_audit__issues.append(f"RPS-poev-04: invalid stage {self.reports_poev_stage}")
        return len(rps_poev_audit__issues) == 0, rps_poev_audit__issues


class ReportsPolicyEvaluatorAuditDigestProcessor:
    """Institutional Policy Evaluator processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 197
    RPS_AUDIT_DIGEST_FACTOR = 1.71

    def __init__(self):
        self._rps_poev_audit__registry: Dict[str, ReportsPolicyEvaluatorAuditDigestRecord] = {}
        self._rps_poev_audit__audit: List[str] = []

    def upsert_audit_digest_poev(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsPolicyEvaluatorAuditDigestRecord:
        """Create or update AuditDigest record with page_count in policy_evaluator."""
        rps_poev_audit__rec = ReportsPolicyEvaluatorAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_poev_stage=stage,
            page_count_poev=float(value),
        )
        self._rps_poev_audit__registry[rec_id] = rps_poev_audit__rec
        self._rps_poev_audit__audit.append(f"RPS:poev:AuditDigest:{rec_id}={value:.2f}")
        return rps_poev_audit__rec

    def entropy_audit_digest_buckets(self, rps_poev_audit__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AuditDigest."""
        if not rps_poev_audit__points:
            return {"entity": "AuditDigest", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        rps_poev_audit__lo, rps_poev_audit__hi = min(rps_poev_audit__points), max(rps_poev_audit__points)
        rps_poev_audit__span = (rps_poev_audit__hi - rps_poev_audit__lo) or 1.0
        rps_poev_audit__hist = [0] * bins
        for rps_poev_audit__p in rps_poev_audit__points:
            rps_poev_audit__bi = min(bins - 1, int(((rps_poev_audit__p - rps_poev_audit__lo) / rps_poev_audit__span) * bins))
            rps_poev_audit__hist[rps_poev_audit__bi] += 1
        rps_poev_audit__tot = float(len(rps_poev_audit__points))
        rps_poev_audit__ent = -sum((c / rps_poev_audit__tot) * math.log2(c / rps_poev_audit__tot) for c in rps_poev_audit__hist if c > 0)
        return {
            "entity": "AuditDigest",
            "bins": rps_poev_audit__hist,
            "entropy": round(rps_poev_audit__ent, 4),
        }

    def filter_audit_digest_above_poev(self, min_page_count: float = 29.5) -> List[ReportsPolicyEvaluatorAuditDigestRecord]:
        """Return AuditDigest records in policy_evaluator where page_count_poev >= threshold."""
        return [r for r in self._rps_poev_audit__registry.values() if r.page_count_poev >= min_page_count]

    def export_audit_digest_snapshot_poev(self) -> str:
        """Serialize AuditDigest policy_evaluator registry state as JSON snapshot."""
        rps_poev_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_poev_stage,
                "page_count": r.page_count_poev,
                "score": r.compute_audit_digest_score_poev(),
            }
            for r in self._rps_poev_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "policy_evaluator", "entity": "AuditDigest", "rows": rps_poev_audit__rows}, indent=2)

@dataclass
class ReportsPolicyEvaluatorDeanBriefingRecord:
    """Institutional Policy Evaluator record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_poev_stage: str = "COMPILED"
    cohort_mean_poev: float = 7.9
    rps_poev_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "poev", "dean_briefing"])
    rps_poev_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_poev(self, weight: float = 1.03) -> float:
        """Evaluate poev weighted cohort_mean score for DeanBriefing."""
        rps_poev_dean_b_raw = (self.cohort_mean_poev * weight) + 2.9
        rps_poev_dean_b_clamped = max(5.0, min(76.0, rps_poev_dean_b_raw))
        return round(rps_poev_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing policy_evaluator invariants and cohort_mean bounds [5.0, 76.0]."""
        rps_poev_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_poev_dean_b_issues.append("RPS-poev-05: missing dean_briefing_id")
        if self.cohort_mean_poev < 5.0 or self.cohort_mean_poev > 76.0:
            rps_poev_dean_b_issues.append(f"RPS-poev-05: cohort_mean={self.cohort_mean_poev} outside [5.0, 76.0]")
        if self.reports_poev_stage not in RPS_POLICY_EVALUATOR_STATES:
            rps_poev_dean_b_issues.append(f"RPS-poev-05: invalid stage {self.reports_poev_stage}")
        return len(rps_poev_dean_b_issues) == 0, rps_poev_dean_b_issues


class ReportsPolicyEvaluatorDeanBriefingProcessor:
    """Institutional Policy Evaluator processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 76
    RPS_DEAN_BRIEFING_FACTOR = 1.03

    def __init__(self):
        self._rps_poev_dean_b_registry: Dict[str, ReportsPolicyEvaluatorDeanBriefingRecord] = {}
        self._rps_poev_dean_b_audit: List[str] = []

    def upsert_dean_briefing_poev(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsPolicyEvaluatorDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in policy_evaluator."""
        rps_poev_dean_b_rec = ReportsPolicyEvaluatorDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_poev_stage=stage,
            cohort_mean_poev=float(value),
        )
        self._rps_poev_dean_b_registry[rec_id] = rps_poev_dean_b_rec
        self._rps_poev_dean_b_audit.append(f"RPS:poev:DeanBriefing:{rec_id}={value:.2f}")
        return rps_poev_dean_b_rec

    def evaluate_dean_briefing_cohort(self, rps_poev_dean_b_samples: List[float]) -> Dict[str, Any]:
        """Compute DeanBriefing cohort dispersion and z-score outlier count."""
        if not rps_poev_dean_b_samples:
            return {"entity": "DeanBriefing", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        rps_poev_dean_b_scaled = [round((v * self.RPS_DEAN_BRIEFING_FACTOR) + 2.9, 4) for v in rps_poev_dean_b_samples]
        rps_poev_dean_b_n = len(rps_poev_dean_b_scaled)
        rps_poev_dean_b_mean = sum(rps_poev_dean_b_scaled) / float(rps_poev_dean_b_n)
        rps_poev_dean_b_var = sum((x - rps_poev_dean_b_mean) ** 2 for x in rps_poev_dean_b_scaled) / float(rps_poev_dean_b_n)
        rps_poev_dean_b_std = math.sqrt(rps_poev_dean_b_var) or 1e-6
        rps_poev_dean_b_outliers = sum(1 for x in rps_poev_dean_b_scaled if abs(x - rps_poev_dean_b_mean) > 2.0 * rps_poev_dean_b_std)
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "count": rps_poev_dean_b_n,
            "mean": round(rps_poev_dean_b_mean, 4),
            "std_dev": round(rps_poev_dean_b_std, 4),
            "outliers": rps_poev_dean_b_outliers,
        }

    def filter_dean_briefing_above_poev(self, min_cohort_mean: float = 19.0) -> List[ReportsPolicyEvaluatorDeanBriefingRecord]:
        """Return DeanBriefing records in policy_evaluator where cohort_mean_poev >= threshold."""
        return [r for r in self._rps_poev_dean_b_registry.values() if r.cohort_mean_poev >= min_cohort_mean]

    def export_dean_briefing_snapshot_poev(self) -> str:
        """Serialize DeanBriefing policy_evaluator registry state as JSON snapshot."""
        rps_poev_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_poev_stage,
                "cohort_mean": r.cohort_mean_poev,
                "score": r.compute_dean_briefing_score_poev(),
            }
            for r in self._rps_poev_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "policy_evaluator", "entity": "DeanBriefing", "rows": rps_poev_dean_b_rows}, indent=2)

@dataclass
class ReportsPolicyEvaluatorExportManifestRecord:
    """Institutional Policy Evaluator record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_poev_stage: str = "REVIEWED"
    percentile_90_poev: float = 17.3
    rps_poev_export_tags: List[str] = field(default_factory=lambda: ["RPS", "poev", "export_manifest"])
    rps_poev_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_poev(self, weight: float = 1.2) -> float:
        """Evaluate poev weighted percentile_90 score for ExportManifest."""
        rps_poev_export_raw = (self.percentile_90_poev * weight) + 1.3
        rps_poev_export_clamped = max(16.0, min(105.0, rps_poev_export_raw))
        return round(rps_poev_export_clamped, 4)

    def validate_export_manifest_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest policy_evaluator invariants and percentile_90 bounds [16.0, 105.0]."""
        rps_poev_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_poev_export_issues.append("RPS-poev-06: missing export_manifest_id")
        if self.percentile_90_poev < 16.0 or self.percentile_90_poev > 105.0:
            rps_poev_export_issues.append(f"RPS-poev-06: percentile_90={self.percentile_90_poev} outside [16.0, 105.0]")
        if self.reports_poev_stage not in RPS_POLICY_EVALUATOR_STATES:
            rps_poev_export_issues.append(f"RPS-poev-06: invalid stage {self.reports_poev_stage}")
        return len(rps_poev_export_issues) == 0, rps_poev_export_issues


class ReportsPolicyEvaluatorExportManifestProcessor:
    """Institutional Policy Evaluator processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 105
    RPS_EXPORT_MANIFEST_FACTOR = 1.2

    def __init__(self):
        self._rps_poev_export_registry: Dict[str, ReportsPolicyEvaluatorExportManifestRecord] = {}
        self._rps_poev_export_audit: List[str] = []

    def upsert_export_manifest_poev(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsPolicyEvaluatorExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in policy_evaluator."""
        rps_poev_export_rec = ReportsPolicyEvaluatorExportManifestRecord(
            export_manifest_id=rec_id,
            reports_poev_stage=stage,
            percentile_90_poev=float(value),
        )
        self._rps_poev_export_registry[rec_id] = rps_poev_export_rec
        self._rps_poev_export_audit.append(f"RPS:poev:ExportManifest:{rec_id}={value:.2f}")
        return rps_poev_export_rec

    def smooth_export_manifest_series(self, rps_poev_export_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over ExportManifest percentile_90 time series."""
        if not rps_poev_export_series:
            return {"entity": "ExportManifest", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        rps_poev_export_ema = rps_poev_export_series[0] * self.RPS_EXPORT_MANIFEST_FACTOR
        rps_poev_export_prev = rps_poev_export_ema
        for rps_poev_export_pt in rps_poev_export_series[1:]:
            rps_poev_export_prev = rps_poev_export_ema
            rps_poev_export_adj = (rps_poev_export_pt * self.RPS_EXPORT_MANIFEST_FACTOR) + 1.3
            rps_poev_export_ema = (alpha * rps_poev_export_adj) + ((1.0 - alpha) * rps_poev_export_ema)
        return {
            "entity": "ExportManifest",
            "metric": "percentile_90",
            "ema": round(rps_poev_export_ema, 4),
            "slope": round(rps_poev_export_ema - rps_poev_export_prev, 4),
        }

    def filter_export_manifest_above_poev(self, min_percentile_90: float = 33.5) -> List[ReportsPolicyEvaluatorExportManifestRecord]:
        """Return ExportManifest records in policy_evaluator where percentile_90_poev >= threshold."""
        return [r for r in self._rps_poev_export_registry.values() if r.percentile_90_poev >= min_percentile_90]

    def export_export_manifest_snapshot_poev(self) -> str:
        """Serialize ExportManifest policy_evaluator registry state as JSON snapshot."""
        rps_poev_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_poev_stage,
                "percentile_90": r.percentile_90_poev,
                "score": r.compute_export_manifest_score_poev(),
            }
            for r in self._rps_poev_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "policy_evaluator", "entity": "ExportManifest", "rows": rps_poev_export_rows}, indent=2)
