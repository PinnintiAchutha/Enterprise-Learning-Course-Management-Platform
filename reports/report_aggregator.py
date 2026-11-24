"""Enterprise LMS Reports: Analytical Report Aggregator.

Domain Code: RPS | Module: reports.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_REPORT_AGGREGATOR_VERSION = "2.6.5"
RPS_REPORT_AGGREGATOR_SEED = 325
RPS_REPORT_AGGREGATOR_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_REPORT_AGGREGATOR_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsReportAggregatorDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.5
    percentile_90: float = 2.25
    variance_val: float = 65.0
    page_count: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_report_aggregator_325"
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

class ReportsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Reports (RPS)."""

    def __init__(self, capacity: int = 425):
        self.capacity = capacity
        self._reports_report_aggregator_items: Dict[str, ReportsReportAggregatorDescriptor] = {}
        self._reports_report_aggregator_events: List[str] = []

    def register_accreditation_pack_rps(self, item: ReportsReportAggregatorDescriptor) -> ReportsReportAggregatorDescriptor:
        """Register AccreditationPack descriptor inside Reports report_aggregator."""
        uid = item.reports_uid
        self._reports_report_aggregator_items[uid] = item
        self._reports_report_aggregator_events.append(f"RPS:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_cohort_summary_rps(self) -> Dict[str, Any]:
        """Summarize cohort_mean and percentile_90 across registered CohortSummary records."""
        items = list(self._reports_report_aggregator_items.values())
        if not items:
            return {"domain": "reports", "archetype": "report_aggregator", "count": 0, "cohort_mean_avg": 0.0}
        avg_m0 = sum(getattr(it, "cohort_mean", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "percentile_90", 0.0) for it in items) / len(items)
        return {
            "domain": "reports",
            "archetype": "report_aggregator",
            "count": len(items),
            "cohort_mean_avg": round(avg_m0, 4),
            "percentile_90_avg": round(avg_m1, 4),
        }

@dataclass
class ReportsReportAggregatorAccreditationPackRecord:
    """Analytical Report Aggregator record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_reag_stage: str = "COMPILED"
    cohort_mean_reag: float = 4.5
    rps_reag_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "reag", "accreditation_pack"])
    rps_reag_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_reag(self, weight: float = 1.7) -> float:
        """Evaluate reag weighted cohort_mean score for AccreditationPack."""
        rps_reag_accred_raw = (self.cohort_mean_reag * weight) + 3.5
        rps_reag_accred_clamped = max(1.0, min(75.0, rps_reag_accred_raw))
        return round(rps_reag_accred_clamped, 4)

    def validate_accreditation_pack_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack report_aggregator invariants and cohort_mean bounds [1.0, 75.0]."""
        rps_reag_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_reag_accred_issues.append("RPS-reag-01: missing accreditation_pack_id")
        if self.cohort_mean_reag < 1.0 or self.cohort_mean_reag > 75.0:
            rps_reag_accred_issues.append(f"RPS-reag-01: cohort_mean={self.cohort_mean_reag} outside [1.0, 75.0]")
        if self.reports_reag_stage not in RPS_REPORT_AGGREGATOR_STATES:
            rps_reag_accred_issues.append(f"RPS-reag-01: invalid stage {self.reports_reag_stage}")
        return len(rps_reag_accred_issues) == 0, rps_reag_accred_issues


class ReportsReportAggregatorAccreditationPackProcessor:
    """Analytical Report Aggregator processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 75
    RPS_ACCREDITATION_PACK_FACTOR = 1.7

    def __init__(self):
        self._rps_reag_accred_registry: Dict[str, ReportsReportAggregatorAccreditationPackRecord] = {}
        self._rps_reag_accred_audit: List[str] = []

    def upsert_accreditation_pack_reag(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsReportAggregatorAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in report_aggregator."""
        rps_reag_accred_rec = ReportsReportAggregatorAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_reag_stage=stage,
            cohort_mean_reag=float(value),
        )
        self._rps_reag_accred_registry[rec_id] = rps_reag_accred_rec
        self._rps_reag_accred_audit.append(f"RPS:reag:AccreditationPack:{rec_id}={value:.2f}")
        return rps_reag_accred_rec

    def smooth_accreditation_pack_series(self, rps_reag_accred_series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over AccreditationPack cohort_mean time series."""
        if not rps_reag_accred_series:
            return {"entity": "AccreditationPack", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rps_reag_accred_ema = rps_reag_accred_series[0] * self.RPS_ACCREDITATION_PACK_FACTOR
        rps_reag_accred_prev = rps_reag_accred_ema
        for rps_reag_accred_pt in rps_reag_accred_series[1:]:
            rps_reag_accred_prev = rps_reag_accred_ema
            rps_reag_accred_adj = (rps_reag_accred_pt * self.RPS_ACCREDITATION_PACK_FACTOR) + 3.5
            rps_reag_accred_ema = (alpha * rps_reag_accred_adj) + ((1.0 - alpha) * rps_reag_accred_ema)
        return {
            "entity": "AccreditationPack",
            "metric": "cohort_mean",
            "ema": round(rps_reag_accred_ema, 4),
            "slope": round(rps_reag_accred_ema - rps_reag_accred_prev, 4),
        }

    def filter_accreditation_pack_above_reag(self, min_cohort_mean: float = 1.0) -> List[ReportsReportAggregatorAccreditationPackRecord]:
        """Return AccreditationPack records in report_aggregator where cohort_mean_reag >= threshold."""
        return [r for r in self._rps_reag_accred_registry.values() if r.cohort_mean_reag >= min_cohort_mean]

    def export_accreditation_pack_snapshot_reag(self) -> str:
        """Serialize AccreditationPack report_aggregator registry state as JSON snapshot."""
        rps_reag_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_reag_stage,
                "cohort_mean": r.cohort_mean_reag,
                "score": r.compute_accreditation_pack_score_reag(),
            }
            for r in self._rps_reag_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "report_aggregator", "entity": "AccreditationPack", "rows": rps_reag_accred_rows}, indent=2)

@dataclass
class ReportsReportAggregatorCohortSummaryRecord:
    """Analytical Report Aggregator record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_reag_stage: str = "REVIEWED"
    percentile_90_reag: float = 15.1
    rps_reag_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "reag", "cohort_summary"])
    rps_reag_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_reag(self, weight: float = 1.02) -> float:
        """Evaluate reag weighted percentile_90 score for CohortSummary."""
        rps_reag_cohort_raw = (self.percentile_90_reag * weight) + 3.1
        rps_reag_cohort_clamped = max(12.0, min(104.0, rps_reag_cohort_raw))
        return round(rps_reag_cohort_clamped, 4)

    def validate_cohort_summary_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary report_aggregator invariants and percentile_90 bounds [12.0, 104.0]."""
        rps_reag_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_reag_cohort_issues.append("RPS-reag-02: missing cohort_summary_id")
        if self.percentile_90_reag < 12.0 or self.percentile_90_reag > 104.0:
            rps_reag_cohort_issues.append(f"RPS-reag-02: percentile_90={self.percentile_90_reag} outside [12.0, 104.0]")
        if self.reports_reag_stage not in RPS_REPORT_AGGREGATOR_STATES:
            rps_reag_cohort_issues.append(f"RPS-reag-02: invalid stage {self.reports_reag_stage}")
        return len(rps_reag_cohort_issues) == 0, rps_reag_cohort_issues


class ReportsReportAggregatorCohortSummaryProcessor:
    """Analytical Report Aggregator processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 104
    RPS_COHORT_SUMMARY_FACTOR = 1.02

    def __init__(self):
        self._rps_reag_cohort_registry: Dict[str, ReportsReportAggregatorCohortSummaryRecord] = {}
        self._rps_reag_cohort_audit: List[str] = []

    def upsert_cohort_summary_reag(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsReportAggregatorCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in report_aggregator."""
        rps_reag_cohort_rec = ReportsReportAggregatorCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_reag_stage=stage,
            percentile_90_reag=float(value),
        )
        self._rps_reag_cohort_registry[rec_id] = rps_reag_cohort_rec
        self._rps_reag_cohort_audit.append(f"RPS:reag:CohortSummary:{rec_id}={value:.2f}")
        return rps_reag_cohort_rec

    def quantiles_cohort_summary_band(self, rps_reag_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortSummary percentile_90."""
        if not rps_reag_cohort_values:
            return {"entity": "CohortSummary", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_reag_cohort_sorted = sorted(round(v * self.RPS_COHORT_SUMMARY_FACTOR + 3.1, 4) for v in rps_reag_cohort_values)
        rps_reag_cohort_k = len(rps_reag_cohort_sorted) - 1
        rps_reag_cohort_p25 = rps_reag_cohort_sorted[int(0.25 * rps_reag_cohort_k)]
        rps_reag_cohort_p50 = rps_reag_cohort_sorted[int(0.50 * rps_reag_cohort_k)]
        rps_reag_cohort_p90 = rps_reag_cohort_sorted[int(0.90 * rps_reag_cohort_k)]
        return {
            "entity": "CohortSummary",
            "metric": "percentile_90",
            "p25": rps_reag_cohort_p25,
            "p50": rps_reag_cohort_p50,
            "p90": rps_reag_cohort_p90,
        }

    def filter_cohort_summary_above_reag(self, min_percentile_90: float = 15.5) -> List[ReportsReportAggregatorCohortSummaryRecord]:
        """Return CohortSummary records in report_aggregator where percentile_90_reag >= threshold."""
        return [r for r in self._rps_reag_cohort_registry.values() if r.percentile_90_reag >= min_percentile_90]

    def export_cohort_summary_snapshot_reag(self) -> str:
        """Serialize CohortSummary report_aggregator registry state as JSON snapshot."""
        rps_reag_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_reag_stage,
                "percentile_90": r.percentile_90_reag,
                "score": r.compute_cohort_summary_score_reag(),
            }
            for r in self._rps_reag_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "report_aggregator", "entity": "CohortSummary", "rows": rps_reag_cohort_rows}, indent=2)

@dataclass
class ReportsReportAggregatorGradeHistogramRecord:
    """Analytical Report Aggregator record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_reag_stage: str = "SIGNED"
    variance_val_reag: float = 25.7
    rps_reag_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "reag", "grade_histogram"])
    rps_reag_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_reag(self, weight: float = 1.19) -> float:
        """Evaluate reag weighted variance_val score for GradeHistogram."""
        rps_reag_grade__raw = (self.variance_val_reag * weight) + 2.7
        rps_reag_grade__clamped = max(23.0, min(133.0, rps_reag_grade__raw))
        return round(rps_reag_grade__clamped, 4)

    def validate_grade_histogram_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram report_aggregator invariants and variance_val bounds [23.0, 133.0]."""
        rps_reag_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_reag_grade__issues.append("RPS-reag-03: missing grade_histogram_id")
        if self.variance_val_reag < 23.0 or self.variance_val_reag > 133.0:
            rps_reag_grade__issues.append(f"RPS-reag-03: variance_val={self.variance_val_reag} outside [23.0, 133.0]")
        if self.reports_reag_stage not in RPS_REPORT_AGGREGATOR_STATES:
            rps_reag_grade__issues.append(f"RPS-reag-03: invalid stage {self.reports_reag_stage}")
        return len(rps_reag_grade__issues) == 0, rps_reag_grade__issues


class ReportsReportAggregatorGradeHistogramProcessor:
    """Analytical Report Aggregator processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 133
    RPS_GRADE_HISTOGRAM_FACTOR = 1.19

    def __init__(self):
        self._rps_reag_grade__registry: Dict[str, ReportsReportAggregatorGradeHistogramRecord] = {}
        self._rps_reag_grade__audit: List[str] = []

    def upsert_grade_histogram_reag(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsReportAggregatorGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in report_aggregator."""
        rps_reag_grade__rec = ReportsReportAggregatorGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_reag_stage=stage,
            variance_val_reag=float(value),
        )
        self._rps_reag_grade__registry[rec_id] = rps_reag_grade__rec
        self._rps_reag_grade__audit.append(f"RPS:reag:GradeHistogram:{rec_id}={value:.2f}")
        return rps_reag_grade__rec

    def audit_grade_histogram_drift(self, rps_reag_grade__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GradeHistogram threshold drift and integrity digest."""
        rps_reag_grade__breaches = [x for x in rps_reag_grade__obs if x < 23.0 or x > 133.0]
        rps_reag_grade__digest_src = f"RPS:reag:GradeHistogram:{len(rps_reag_grade__obs)}:{len(rps_reag_grade__breaches)}"
        rps_reag_grade__digest = hashlib.sha256(rps_reag_grade__digest_src.encode("utf-8")).hexdigest()[:16]
        rps_reag_grade__ratio = round(len(rps_reag_grade__breaches) / float(len(rps_reag_grade__obs)), 4) if rps_reag_grade__obs else 0.0
        return {
            "entity": "GradeHistogram",
            "total": len(rps_reag_grade__obs),
            "breaches": len(rps_reag_grade__breaches),
            "breach_ratio": rps_reag_grade__ratio,
            "digest": rps_reag_grade__digest,
        }

    def filter_grade_histogram_above_reag(self, min_variance_val: float = 30.0) -> List[ReportsReportAggregatorGradeHistogramRecord]:
        """Return GradeHistogram records in report_aggregator where variance_val_reag >= threshold."""
        return [r for r in self._rps_reag_grade__registry.values() if r.variance_val_reag >= min_variance_val]

    def export_grade_histogram_snapshot_reag(self) -> str:
        """Serialize GradeHistogram report_aggregator registry state as JSON snapshot."""
        rps_reag_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_reag_stage,
                "variance_val": r.variance_val_reag,
                "score": r.compute_grade_histogram_score_reag(),
            }
            for r in self._rps_reag_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "report_aggregator", "entity": "GradeHistogram", "rows": rps_reag_grade__rows}, indent=2)

@dataclass
class ReportsReportAggregatorAuditDigestRecord:
    """Analytical Report Aggregator record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_reag_stage: str = "DISTRIBUTED"
    page_count_reag: float = 11.3
    rps_reag_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "reag", "audit_digest"])
    rps_reag_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_reag(self, weight: float = 1.36) -> float:
        """Evaluate reag weighted page_count score for AuditDigest."""
        rps_reag_audit__raw = (self.page_count_reag * weight) + 2.3
        rps_reag_audit__clamped = max(9.0, min(162.0, rps_reag_audit__raw))
        return round(rps_reag_audit__clamped, 4)

    def validate_audit_digest_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest report_aggregator invariants and page_count bounds [9.0, 162.0]."""
        rps_reag_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_reag_audit__issues.append("RPS-reag-04: missing audit_digest_id")
        if self.page_count_reag < 9.0 or self.page_count_reag > 162.0:
            rps_reag_audit__issues.append(f"RPS-reag-04: page_count={self.page_count_reag} outside [9.0, 162.0]")
        if self.reports_reag_stage not in RPS_REPORT_AGGREGATOR_STATES:
            rps_reag_audit__issues.append(f"RPS-reag-04: invalid stage {self.reports_reag_stage}")
        return len(rps_reag_audit__issues) == 0, rps_reag_audit__issues


class ReportsReportAggregatorAuditDigestProcessor:
    """Analytical Report Aggregator processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 162
    RPS_AUDIT_DIGEST_FACTOR = 1.36

    def __init__(self):
        self._rps_reag_audit__registry: Dict[str, ReportsReportAggregatorAuditDigestRecord] = {}
        self._rps_reag_audit__audit: List[str] = []

    def upsert_audit_digest_reag(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsReportAggregatorAuditDigestRecord:
        """Create or update AuditDigest record with page_count in report_aggregator."""
        rps_reag_audit__rec = ReportsReportAggregatorAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_reag_stage=stage,
            page_count_reag=float(value),
        )
        self._rps_reag_audit__registry[rec_id] = rps_reag_audit__rec
        self._rps_reag_audit__audit.append(f"RPS:reag:AuditDigest:{rec_id}={value:.2f}")
        return rps_reag_audit__rec

    def entropy_audit_digest_buckets(self, rps_reag_audit__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for AuditDigest."""
        if not rps_reag_audit__points:
            return {"entity": "AuditDigest", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        rps_reag_audit__lo, rps_reag_audit__hi = min(rps_reag_audit__points), max(rps_reag_audit__points)
        rps_reag_audit__span = (rps_reag_audit__hi - rps_reag_audit__lo) or 1.0
        rps_reag_audit__hist = [0] * bins
        for rps_reag_audit__p in rps_reag_audit__points:
            rps_reag_audit__bi = min(bins - 1, int(((rps_reag_audit__p - rps_reag_audit__lo) / rps_reag_audit__span) * bins))
            rps_reag_audit__hist[rps_reag_audit__bi] += 1
        rps_reag_audit__tot = float(len(rps_reag_audit__points))
        rps_reag_audit__ent = -sum((c / rps_reag_audit__tot) * math.log2(c / rps_reag_audit__tot) for c in rps_reag_audit__hist if c > 0)
        return {
            "entity": "AuditDigest",
            "bins": rps_reag_audit__hist,
            "entropy": round(rps_reag_audit__ent, 4),
        }

    def filter_audit_digest_above_reag(self, min_page_count: float = 19.5) -> List[ReportsReportAggregatorAuditDigestRecord]:
        """Return AuditDigest records in report_aggregator where page_count_reag >= threshold."""
        return [r for r in self._rps_reag_audit__registry.values() if r.page_count_reag >= min_page_count]

    def export_audit_digest_snapshot_reag(self) -> str:
        """Serialize AuditDigest report_aggregator registry state as JSON snapshot."""
        rps_reag_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_reag_stage,
                "page_count": r.page_count_reag,
                "score": r.compute_audit_digest_score_reag(),
            }
            for r in self._rps_reag_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "report_aggregator", "entity": "AuditDigest", "rows": rps_reag_audit__rows}, indent=2)

@dataclass
class ReportsReportAggregatorDeanBriefingRecord:
    """Analytical Report Aggregator record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_reag_stage: str = "COMPILED"
    cohort_mean_reag: float = 21.9
    rps_reag_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "reag", "dean_briefing"])
    rps_reag_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_reag(self, weight: float = 1.53) -> float:
        """Evaluate reag weighted cohort_mean score for DeanBriefing."""
        rps_reag_dean_b_raw = (self.cohort_mean_reag * weight) + 1.9
        rps_reag_dean_b_clamped = max(20.0, min(191.0, rps_reag_dean_b_raw))
        return round(rps_reag_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing report_aggregator invariants and cohort_mean bounds [20.0, 191.0]."""
        rps_reag_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_reag_dean_b_issues.append("RPS-reag-05: missing dean_briefing_id")
        if self.cohort_mean_reag < 20.0 or self.cohort_mean_reag > 191.0:
            rps_reag_dean_b_issues.append(f"RPS-reag-05: cohort_mean={self.cohort_mean_reag} outside [20.0, 191.0]")
        if self.reports_reag_stage not in RPS_REPORT_AGGREGATOR_STATES:
            rps_reag_dean_b_issues.append(f"RPS-reag-05: invalid stage {self.reports_reag_stage}")
        return len(rps_reag_dean_b_issues) == 0, rps_reag_dean_b_issues


class ReportsReportAggregatorDeanBriefingProcessor:
    """Analytical Report Aggregator processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 191
    RPS_DEAN_BRIEFING_FACTOR = 1.53

    def __init__(self):
        self._rps_reag_dean_b_registry: Dict[str, ReportsReportAggregatorDeanBriefingRecord] = {}
        self._rps_reag_dean_b_audit: List[str] = []

    def upsert_dean_briefing_reag(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsReportAggregatorDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in report_aggregator."""
        rps_reag_dean_b_rec = ReportsReportAggregatorDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_reag_stage=stage,
            cohort_mean_reag=float(value),
        )
        self._rps_reag_dean_b_registry[rec_id] = rps_reag_dean_b_rec
        self._rps_reag_dean_b_audit.append(f"RPS:reag:DeanBriefing:{rec_id}={value:.2f}")
        return rps_reag_dean_b_rec

    def evaluate_dean_briefing_cohort(self, rps_reag_dean_b_samples: List[float]) -> Dict[str, Any]:
        """Compute DeanBriefing cohort dispersion and z-score outlier count."""
        if not rps_reag_dean_b_samples:
            return {"entity": "DeanBriefing", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        rps_reag_dean_b_scaled = [round((v * self.RPS_DEAN_BRIEFING_FACTOR) + 1.9, 4) for v in rps_reag_dean_b_samples]
        rps_reag_dean_b_n = len(rps_reag_dean_b_scaled)
        rps_reag_dean_b_mean = sum(rps_reag_dean_b_scaled) / float(rps_reag_dean_b_n)
        rps_reag_dean_b_var = sum((x - rps_reag_dean_b_mean) ** 2 for x in rps_reag_dean_b_scaled) / float(rps_reag_dean_b_n)
        rps_reag_dean_b_std = math.sqrt(rps_reag_dean_b_var) or 1e-6
        rps_reag_dean_b_outliers = sum(1 for x in rps_reag_dean_b_scaled if abs(x - rps_reag_dean_b_mean) > 2.0 * rps_reag_dean_b_std)
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "count": rps_reag_dean_b_n,
            "mean": round(rps_reag_dean_b_mean, 4),
            "std_dev": round(rps_reag_dean_b_std, 4),
            "outliers": rps_reag_dean_b_outliers,
        }

    def filter_dean_briefing_above_reag(self, min_cohort_mean: float = 34.0) -> List[ReportsReportAggregatorDeanBriefingRecord]:
        """Return DeanBriefing records in report_aggregator where cohort_mean_reag >= threshold."""
        return [r for r in self._rps_reag_dean_b_registry.values() if r.cohort_mean_reag >= min_cohort_mean]

    def export_dean_briefing_snapshot_reag(self) -> str:
        """Serialize DeanBriefing report_aggregator registry state as JSON snapshot."""
        rps_reag_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_reag_stage,
                "cohort_mean": r.cohort_mean_reag,
                "score": r.compute_dean_briefing_score_reag(),
            }
            for r in self._rps_reag_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "report_aggregator", "entity": "DeanBriefing", "rows": rps_reag_dean_b_rows}, indent=2)

@dataclass
class ReportsReportAggregatorExportManifestRecord:
    """Analytical Report Aggregator record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_reag_stage: str = "REVIEWED"
    percentile_90_reag: float = 7.5
    rps_reag_export_tags: List[str] = field(default_factory=lambda: ["RPS", "reag", "export_manifest"])
    rps_reag_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_reag(self, weight: float = 1.7) -> float:
        """Evaluate reag weighted percentile_90 score for ExportManifest."""
        rps_reag_export_raw = (self.percentile_90_reag * weight) + 1.5
        rps_reag_export_clamped = max(6.0, min(70.0, rps_reag_export_raw))
        return round(rps_reag_export_clamped, 4)

    def validate_export_manifest_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest report_aggregator invariants and percentile_90 bounds [6.0, 70.0]."""
        rps_reag_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_reag_export_issues.append("RPS-reag-06: missing export_manifest_id")
        if self.percentile_90_reag < 6.0 or self.percentile_90_reag > 70.0:
            rps_reag_export_issues.append(f"RPS-reag-06: percentile_90={self.percentile_90_reag} outside [6.0, 70.0]")
        if self.reports_reag_stage not in RPS_REPORT_AGGREGATOR_STATES:
            rps_reag_export_issues.append(f"RPS-reag-06: invalid stage {self.reports_reag_stage}")
        return len(rps_reag_export_issues) == 0, rps_reag_export_issues


class ReportsReportAggregatorExportManifestProcessor:
    """Analytical Report Aggregator processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 70
    RPS_EXPORT_MANIFEST_FACTOR = 1.7

    def __init__(self):
        self._rps_reag_export_registry: Dict[str, ReportsReportAggregatorExportManifestRecord] = {}
        self._rps_reag_export_audit: List[str] = []

    def upsert_export_manifest_reag(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsReportAggregatorExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in report_aggregator."""
        rps_reag_export_rec = ReportsReportAggregatorExportManifestRecord(
            export_manifest_id=rec_id,
            reports_reag_stage=stage,
            percentile_90_reag=float(value),
        )
        self._rps_reag_export_registry[rec_id] = rps_reag_export_rec
        self._rps_reag_export_audit.append(f"RPS:reag:ExportManifest:{rec_id}={value:.2f}")
        return rps_reag_export_rec

    def smooth_export_manifest_series(self, rps_reag_export_series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over ExportManifest percentile_90 time series."""
        if not rps_reag_export_series:
            return {"entity": "ExportManifest", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rps_reag_export_ema = rps_reag_export_series[0] * self.RPS_EXPORT_MANIFEST_FACTOR
        rps_reag_export_prev = rps_reag_export_ema
        for rps_reag_export_pt in rps_reag_export_series[1:]:
            rps_reag_export_prev = rps_reag_export_ema
            rps_reag_export_adj = (rps_reag_export_pt * self.RPS_EXPORT_MANIFEST_FACTOR) + 1.5
            rps_reag_export_ema = (alpha * rps_reag_export_adj) + ((1.0 - alpha) * rps_reag_export_ema)
        return {
            "entity": "ExportManifest",
            "metric": "percentile_90",
            "ema": round(rps_reag_export_ema, 4),
            "slope": round(rps_reag_export_ema - rps_reag_export_prev, 4),
        }

    def filter_export_manifest_above_reag(self, min_percentile_90: float = 23.5) -> List[ReportsReportAggregatorExportManifestRecord]:
        """Return ExportManifest records in report_aggregator where percentile_90_reag >= threshold."""
        return [r for r in self._rps_reag_export_registry.values() if r.percentile_90_reag >= min_percentile_90]

    def export_export_manifest_snapshot_reag(self) -> str:
        """Serialize ExportManifest report_aggregator registry state as JSON snapshot."""
        rps_reag_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_reag_stage,
                "percentile_90": r.percentile_90_reag,
                "score": r.compute_export_manifest_score_reag(),
            }
            for r in self._rps_reag_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "report_aggregator", "entity": "ExportManifest", "rows": rps_reag_export_rows}, indent=2)
