"""Enterprise LMS Reports: Business Invariant Validator.

Domain Code: RPS | Module: reports.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_VALIDATION_PIPELINE_VERSION = "2.6.1"
RPS_VALIDATION_PIPELINE_SEED = 311
RPS_VALIDATION_PIPELINE_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_VALIDATION_PIPELINE_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsValidationPipelineDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.36
    percentile_90: float = 1.55
    variance_val: float = 51.0
    page_count: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_validation_pipeline_311"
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

class ReportsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Reports (RPS)."""

    def __init__(self, capacity: int = 411):
        self.capacity = capacity
        self._reports_validation_pipeline_items: Dict[str, ReportsValidationPipelineDescriptor] = {}
        self._reports_validation_pipeline_events: List[str] = []

    def register_accreditation_pack_rps(self, item: ReportsValidationPipelineDescriptor) -> ReportsValidationPipelineDescriptor:
        """Register AccreditationPack descriptor inside Reports validation_pipeline."""
        uid = item.reports_uid
        self._reports_validation_pipeline_items[uid] = item
        self._reports_validation_pipeline_events.append(f"RPS:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_cohort_summary_rps(self) -> Dict[str, Any]:
        """Summarize cohort_mean and percentile_90 across registered CohortSummary records."""
        items = list(self._reports_validation_pipeline_items.values())
        if not items:
            return {"domain": "reports", "archetype": "validation_pipeline", "count": 0, "cohort_mean_avg": 0.0}
        avg_m0 = sum(getattr(it, "cohort_mean", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "percentile_90", 0.0) for it in items) / len(items)
        return {
            "domain": "reports",
            "archetype": "validation_pipeline",
            "count": len(items),
            "cohort_mean_avg": round(avg_m0, 4),
            "percentile_90_avg": round(avg_m1, 4),
        }

@dataclass
class ReportsValidationPipelineAccreditationPackRecord:
    """Business Invariant Validator record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_vapi_stage: str = "COMPILED"
    cohort_mean_vapi: float = 16.0
    rps_vapi_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "vapi", "accreditation_pack"])
    rps_vapi_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_vapi(self, weight: float = 1.56) -> float:
        """Evaluate vapi weighted cohort_mean score for AccreditationPack."""
        rps_vapi_accred_raw = (self.cohort_mean_vapi * weight) + 4.0
        rps_vapi_accred_clamped = max(12.0, min(61.0, rps_vapi_accred_raw))
        return round(rps_vapi_accred_clamped, 4)

    def validate_accreditation_pack_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack validation_pipeline invariants and cohort_mean bounds [12.0, 61.0]."""
        rps_vapi_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_vapi_accred_issues.append("RPS-vapi-01: missing accreditation_pack_id")
        if self.cohort_mean_vapi < 12.0 or self.cohort_mean_vapi > 61.0:
            rps_vapi_accred_issues.append(f"RPS-vapi-01: cohort_mean={self.cohort_mean_vapi} outside [12.0, 61.0]")
        if self.reports_vapi_stage not in RPS_VALIDATION_PIPELINE_STATES:
            rps_vapi_accred_issues.append(f"RPS-vapi-01: invalid stage {self.reports_vapi_stage}")
        return len(rps_vapi_accred_issues) == 0, rps_vapi_accred_issues


class ReportsValidationPipelineAccreditationPackProcessor:
    """Business Invariant Validator processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 61
    RPS_ACCREDITATION_PACK_FACTOR = 1.56

    def __init__(self):
        self._rps_vapi_accred_registry: Dict[str, ReportsValidationPipelineAccreditationPackRecord] = {}
        self._rps_vapi_accred_audit: List[str] = []

    def upsert_accreditation_pack_vapi(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsValidationPipelineAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in validation_pipeline."""
        rps_vapi_accred_rec = ReportsValidationPipelineAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_vapi_stage=stage,
            cohort_mean_vapi=float(value),
        )
        self._rps_vapi_accred_registry[rec_id] = rps_vapi_accred_rec
        self._rps_vapi_accred_audit.append(f"RPS:vapi:AccreditationPack:{rec_id}={value:.2f}")
        return rps_vapi_accred_rec

    def entropy_accreditation_pack_buckets(self, rps_vapi_accred_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AccreditationPack."""
        if not rps_vapi_accred_points:
            return {"entity": "AccreditationPack", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        rps_vapi_accred_lo, rps_vapi_accred_hi = min(rps_vapi_accred_points), max(rps_vapi_accred_points)
        rps_vapi_accred_span = (rps_vapi_accred_hi - rps_vapi_accred_lo) or 1.0
        rps_vapi_accred_hist = [0] * bins
        for rps_vapi_accred_p in rps_vapi_accred_points:
            rps_vapi_accred_bi = min(bins - 1, int(((rps_vapi_accred_p - rps_vapi_accred_lo) / rps_vapi_accred_span) * bins))
            rps_vapi_accred_hist[rps_vapi_accred_bi] += 1
        rps_vapi_accred_tot = float(len(rps_vapi_accred_points))
        rps_vapi_accred_ent = -sum((c / rps_vapi_accred_tot) * math.log2(c / rps_vapi_accred_tot) for c in rps_vapi_accred_hist if c > 0)
        return {
            "entity": "AccreditationPack",
            "bins": rps_vapi_accred_hist,
            "entropy": round(rps_vapi_accred_ent, 4),
        }

    def filter_accreditation_pack_above_vapi(self, min_cohort_mean: float = 12.0) -> List[ReportsValidationPipelineAccreditationPackRecord]:
        """Return AccreditationPack records in validation_pipeline where cohort_mean_vapi >= threshold."""
        return [r for r in self._rps_vapi_accred_registry.values() if r.cohort_mean_vapi >= min_cohort_mean]

    def export_accreditation_pack_snapshot_vapi(self) -> str:
        """Serialize AccreditationPack validation_pipeline registry state as JSON snapshot."""
        rps_vapi_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_vapi_stage,
                "cohort_mean": r.cohort_mean_vapi,
                "score": r.compute_accreditation_pack_score_vapi(),
            }
            for r in self._rps_vapi_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "validation_pipeline", "entity": "AccreditationPack", "rows": rps_vapi_accred_rows}, indent=2)

@dataclass
class ReportsValidationPipelineCohortSummaryRecord:
    """Business Invariant Validator record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_vapi_stage: str = "REVIEWED"
    percentile_90_vapi: float = 25.2
    rps_vapi_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "vapi", "cohort_summary"])
    rps_vapi_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_vapi(self, weight: float = 1.73) -> float:
        """Evaluate vapi weighted percentile_90 score for CohortSummary."""
        rps_vapi_cohort_raw = (self.percentile_90_vapi * weight) + 2.2
        rps_vapi_cohort_clamped = max(23.0, min(90.0, rps_vapi_cohort_raw))
        return round(rps_vapi_cohort_clamped, 4)

    def validate_cohort_summary_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary validation_pipeline invariants and percentile_90 bounds [23.0, 90.0]."""
        rps_vapi_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_vapi_cohort_issues.append("RPS-vapi-02: missing cohort_summary_id")
        if self.percentile_90_vapi < 23.0 or self.percentile_90_vapi > 90.0:
            rps_vapi_cohort_issues.append(f"RPS-vapi-02: percentile_90={self.percentile_90_vapi} outside [23.0, 90.0]")
        if self.reports_vapi_stage not in RPS_VALIDATION_PIPELINE_STATES:
            rps_vapi_cohort_issues.append(f"RPS-vapi-02: invalid stage {self.reports_vapi_stage}")
        return len(rps_vapi_cohort_issues) == 0, rps_vapi_cohort_issues


class ReportsValidationPipelineCohortSummaryProcessor:
    """Business Invariant Validator processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 90
    RPS_COHORT_SUMMARY_FACTOR = 1.73

    def __init__(self):
        self._rps_vapi_cohort_registry: Dict[str, ReportsValidationPipelineCohortSummaryRecord] = {}
        self._rps_vapi_cohort_audit: List[str] = []

    def upsert_cohort_summary_vapi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsValidationPipelineCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in validation_pipeline."""
        rps_vapi_cohort_rec = ReportsValidationPipelineCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_vapi_stage=stage,
            percentile_90_vapi=float(value),
        )
        self._rps_vapi_cohort_registry[rec_id] = rps_vapi_cohort_rec
        self._rps_vapi_cohort_audit.append(f"RPS:vapi:CohortSummary:{rec_id}={value:.2f}")
        return rps_vapi_cohort_rec

    def evaluate_cohort_summary_cohort(self, rps_vapi_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortSummary cohort dispersion and z-score outlier count."""
        if not rps_vapi_cohort_samples:
            return {"entity": "CohortSummary", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        rps_vapi_cohort_scaled = [round((v * self.RPS_COHORT_SUMMARY_FACTOR) + 2.2, 4) for v in rps_vapi_cohort_samples]
        rps_vapi_cohort_n = len(rps_vapi_cohort_scaled)
        rps_vapi_cohort_mean = sum(rps_vapi_cohort_scaled) / float(rps_vapi_cohort_n)
        rps_vapi_cohort_var = sum((x - rps_vapi_cohort_mean) ** 2 for x in rps_vapi_cohort_scaled) / float(rps_vapi_cohort_n)
        rps_vapi_cohort_std = math.sqrt(rps_vapi_cohort_var) or 1e-6
        rps_vapi_cohort_outliers = sum(1 for x in rps_vapi_cohort_scaled if abs(x - rps_vapi_cohort_mean) > 2.0 * rps_vapi_cohort_std)
        return {
            "entity": "CohortSummary",
            "metric": "percentile_90",
            "count": rps_vapi_cohort_n,
            "mean": round(rps_vapi_cohort_mean, 4),
            "std_dev": round(rps_vapi_cohort_std, 4),
            "outliers": rps_vapi_cohort_outliers,
        }

    def filter_cohort_summary_above_vapi(self, min_percentile_90: float = 26.5) -> List[ReportsValidationPipelineCohortSummaryRecord]:
        """Return CohortSummary records in validation_pipeline where percentile_90_vapi >= threshold."""
        return [r for r in self._rps_vapi_cohort_registry.values() if r.percentile_90_vapi >= min_percentile_90]

    def export_cohort_summary_snapshot_vapi(self) -> str:
        """Serialize CohortSummary validation_pipeline registry state as JSON snapshot."""
        rps_vapi_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_vapi_stage,
                "percentile_90": r.percentile_90_vapi,
                "score": r.compute_cohort_summary_score_vapi(),
            }
            for r in self._rps_vapi_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "validation_pipeline", "entity": "CohortSummary", "rows": rps_vapi_cohort_rows}, indent=2)

@dataclass
class ReportsValidationPipelineGradeHistogramRecord:
    """Business Invariant Validator record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_vapi_stage: str = "SIGNED"
    variance_val_vapi: float = 9.4
    rps_vapi_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "vapi", "grade_histogram"])
    rps_vapi_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_vapi(self, weight: float = 1.05) -> float:
        """Evaluate vapi weighted variance_val score for GradeHistogram."""
        rps_vapi_grade__raw = (self.variance_val_vapi * weight) + 0.4
        rps_vapi_grade__clamped = max(9.0, min(119.0, rps_vapi_grade__raw))
        return round(rps_vapi_grade__clamped, 4)

    def validate_grade_histogram_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram validation_pipeline invariants and variance_val bounds [9.0, 119.0]."""
        rps_vapi_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_vapi_grade__issues.append("RPS-vapi-03: missing grade_histogram_id")
        if self.variance_val_vapi < 9.0 or self.variance_val_vapi > 119.0:
            rps_vapi_grade__issues.append(f"RPS-vapi-03: variance_val={self.variance_val_vapi} outside [9.0, 119.0]")
        if self.reports_vapi_stage not in RPS_VALIDATION_PIPELINE_STATES:
            rps_vapi_grade__issues.append(f"RPS-vapi-03: invalid stage {self.reports_vapi_stage}")
        return len(rps_vapi_grade__issues) == 0, rps_vapi_grade__issues


class ReportsValidationPipelineGradeHistogramProcessor:
    """Business Invariant Validator processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 119
    RPS_GRADE_HISTOGRAM_FACTOR = 1.05

    def __init__(self):
        self._rps_vapi_grade__registry: Dict[str, ReportsValidationPipelineGradeHistogramRecord] = {}
        self._rps_vapi_grade__audit: List[str] = []

    def upsert_grade_histogram_vapi(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsValidationPipelineGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in validation_pipeline."""
        rps_vapi_grade__rec = ReportsValidationPipelineGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_vapi_stage=stage,
            variance_val_vapi=float(value),
        )
        self._rps_vapi_grade__registry[rec_id] = rps_vapi_grade__rec
        self._rps_vapi_grade__audit.append(f"RPS:vapi:GradeHistogram:{rec_id}={value:.2f}")
        return rps_vapi_grade__rec

    def smooth_grade_histogram_series(self, rps_vapi_grade__series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over GradeHistogram variance_val time series."""
        if not rps_vapi_grade__series:
            return {"entity": "GradeHistogram", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        rps_vapi_grade__ema = rps_vapi_grade__series[0] * self.RPS_GRADE_HISTOGRAM_FACTOR
        rps_vapi_grade__prev = rps_vapi_grade__ema
        for rps_vapi_grade__pt in rps_vapi_grade__series[1:]:
            rps_vapi_grade__prev = rps_vapi_grade__ema
            rps_vapi_grade__adj = (rps_vapi_grade__pt * self.RPS_GRADE_HISTOGRAM_FACTOR) + 0.4
            rps_vapi_grade__ema = (alpha * rps_vapi_grade__adj) + ((1.0 - alpha) * rps_vapi_grade__ema)
        return {
            "entity": "GradeHistogram",
            "metric": "variance_val",
            "ema": round(rps_vapi_grade__ema, 4),
            "slope": round(rps_vapi_grade__ema - rps_vapi_grade__prev, 4),
        }

    def filter_grade_histogram_above_vapi(self, min_variance_val: float = 16.0) -> List[ReportsValidationPipelineGradeHistogramRecord]:
        """Return GradeHistogram records in validation_pipeline where variance_val_vapi >= threshold."""
        return [r for r in self._rps_vapi_grade__registry.values() if r.variance_val_vapi >= min_variance_val]

    def export_grade_histogram_snapshot_vapi(self) -> str:
        """Serialize GradeHistogram validation_pipeline registry state as JSON snapshot."""
        rps_vapi_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_vapi_stage,
                "variance_val": r.variance_val_vapi,
                "score": r.compute_grade_histogram_score_vapi(),
            }
            for r in self._rps_vapi_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "validation_pipeline", "entity": "GradeHistogram", "rows": rps_vapi_grade__rows}, indent=2)

@dataclass
class ReportsValidationPipelineAuditDigestRecord:
    """Business Invariant Validator record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_vapi_stage: str = "DISTRIBUTED"
    page_count_vapi: float = 23.3
    rps_vapi_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "vapi", "audit_digest"])
    rps_vapi_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_vapi(self, weight: float = 1.22) -> float:
        """Evaluate vapi weighted page_count score for AuditDigest."""
        rps_vapi_audit__raw = (self.page_count_vapi * weight) + 3.3
        rps_vapi_audit__clamped = max(20.0, min(148.0, rps_vapi_audit__raw))
        return round(rps_vapi_audit__clamped, 4)

    def validate_audit_digest_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest validation_pipeline invariants and page_count bounds [20.0, 148.0]."""
        rps_vapi_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_vapi_audit__issues.append("RPS-vapi-04: missing audit_digest_id")
        if self.page_count_vapi < 20.0 or self.page_count_vapi > 148.0:
            rps_vapi_audit__issues.append(f"RPS-vapi-04: page_count={self.page_count_vapi} outside [20.0, 148.0]")
        if self.reports_vapi_stage not in RPS_VALIDATION_PIPELINE_STATES:
            rps_vapi_audit__issues.append(f"RPS-vapi-04: invalid stage {self.reports_vapi_stage}")
        return len(rps_vapi_audit__issues) == 0, rps_vapi_audit__issues


class ReportsValidationPipelineAuditDigestProcessor:
    """Business Invariant Validator processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 148
    RPS_AUDIT_DIGEST_FACTOR = 1.22

    def __init__(self):
        self._rps_vapi_audit__registry: Dict[str, ReportsValidationPipelineAuditDigestRecord] = {}
        self._rps_vapi_audit__audit: List[str] = []

    def upsert_audit_digest_vapi(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsValidationPipelineAuditDigestRecord:
        """Create or update AuditDigest record with page_count in validation_pipeline."""
        rps_vapi_audit__rec = ReportsValidationPipelineAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_vapi_stage=stage,
            page_count_vapi=float(value),
        )
        self._rps_vapi_audit__registry[rec_id] = rps_vapi_audit__rec
        self._rps_vapi_audit__audit.append(f"RPS:vapi:AuditDigest:{rec_id}={value:.2f}")
        return rps_vapi_audit__rec

    def quantiles_audit_digest_band(self, rps_vapi_audit__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AuditDigest page_count."""
        if not rps_vapi_audit__values:
            return {"entity": "AuditDigest", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_vapi_audit__sorted = sorted(round(v * self.RPS_AUDIT_DIGEST_FACTOR + 3.3, 4) for v in rps_vapi_audit__values)
        rps_vapi_audit__k = len(rps_vapi_audit__sorted) - 1
        rps_vapi_audit__p25 = rps_vapi_audit__sorted[int(0.25 * rps_vapi_audit__k)]
        rps_vapi_audit__p50 = rps_vapi_audit__sorted[int(0.50 * rps_vapi_audit__k)]
        rps_vapi_audit__p90 = rps_vapi_audit__sorted[int(0.90 * rps_vapi_audit__k)]
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "p25": rps_vapi_audit__p25,
            "p50": rps_vapi_audit__p50,
            "p90": rps_vapi_audit__p90,
        }

    def filter_audit_digest_above_vapi(self, min_page_count: float = 30.5) -> List[ReportsValidationPipelineAuditDigestRecord]:
        """Return AuditDigest records in validation_pipeline where page_count_vapi >= threshold."""
        return [r for r in self._rps_vapi_audit__registry.values() if r.page_count_vapi >= min_page_count]

    def export_audit_digest_snapshot_vapi(self) -> str:
        """Serialize AuditDigest validation_pipeline registry state as JSON snapshot."""
        rps_vapi_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_vapi_stage,
                "page_count": r.page_count_vapi,
                "score": r.compute_audit_digest_score_vapi(),
            }
            for r in self._rps_vapi_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "validation_pipeline", "entity": "AuditDigest", "rows": rps_vapi_audit__rows}, indent=2)

@dataclass
class ReportsValidationPipelineDeanBriefingRecord:
    """Business Invariant Validator record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_vapi_stage: str = "COMPILED"
    cohort_mean_vapi: float = 7.5
    rps_vapi_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "vapi", "dean_briefing"])
    rps_vapi_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_vapi(self, weight: float = 1.39) -> float:
        """Evaluate vapi weighted cohort_mean score for DeanBriefing."""
        rps_vapi_dean_b_raw = (self.cohort_mean_vapi * weight) + 1.5
        rps_vapi_dean_b_clamped = max(6.0, min(177.0, rps_vapi_dean_b_raw))
        return round(rps_vapi_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing validation_pipeline invariants and cohort_mean bounds [6.0, 177.0]."""
        rps_vapi_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_vapi_dean_b_issues.append("RPS-vapi-05: missing dean_briefing_id")
        if self.cohort_mean_vapi < 6.0 or self.cohort_mean_vapi > 177.0:
            rps_vapi_dean_b_issues.append(f"RPS-vapi-05: cohort_mean={self.cohort_mean_vapi} outside [6.0, 177.0]")
        if self.reports_vapi_stage not in RPS_VALIDATION_PIPELINE_STATES:
            rps_vapi_dean_b_issues.append(f"RPS-vapi-05: invalid stage {self.reports_vapi_stage}")
        return len(rps_vapi_dean_b_issues) == 0, rps_vapi_dean_b_issues


class ReportsValidationPipelineDeanBriefingProcessor:
    """Business Invariant Validator processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 177
    RPS_DEAN_BRIEFING_FACTOR = 1.39

    def __init__(self):
        self._rps_vapi_dean_b_registry: Dict[str, ReportsValidationPipelineDeanBriefingRecord] = {}
        self._rps_vapi_dean_b_audit: List[str] = []

    def upsert_dean_briefing_vapi(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsValidationPipelineDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in validation_pipeline."""
        rps_vapi_dean_b_rec = ReportsValidationPipelineDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_vapi_stage=stage,
            cohort_mean_vapi=float(value),
        )
        self._rps_vapi_dean_b_registry[rec_id] = rps_vapi_dean_b_rec
        self._rps_vapi_dean_b_audit.append(f"RPS:vapi:DeanBriefing:{rec_id}={value:.2f}")
        return rps_vapi_dean_b_rec

    def audit_dean_briefing_drift(self, rps_vapi_dean_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeanBriefing threshold drift and integrity digest."""
        rps_vapi_dean_b_breaches = [x for x in rps_vapi_dean_b_obs if x < 6.0 or x > 177.0]
        rps_vapi_dean_b_digest_src = f"RPS:vapi:DeanBriefing:{len(rps_vapi_dean_b_obs)}:{len(rps_vapi_dean_b_breaches)}"
        rps_vapi_dean_b_digest = hashlib.sha256(rps_vapi_dean_b_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_vapi_dean_b_ratio = round(len(rps_vapi_dean_b_breaches) / float(len(rps_vapi_dean_b_obs)), 4) if rps_vapi_dean_b_obs else 0.0
        return {
            "entity": "DeanBriefing",
            "total": len(rps_vapi_dean_b_obs),
            "breaches": len(rps_vapi_dean_b_breaches),
            "breach_ratio": rps_vapi_dean_b_ratio,
            "digest": rps_vapi_dean_b_digest,
        }

    def filter_dean_briefing_above_vapi(self, min_cohort_mean: float = 20.0) -> List[ReportsValidationPipelineDeanBriefingRecord]:
        """Return DeanBriefing records in validation_pipeline where cohort_mean_vapi >= threshold."""
        return [r for r in self._rps_vapi_dean_b_registry.values() if r.cohort_mean_vapi >= min_cohort_mean]

    def export_dean_briefing_snapshot_vapi(self) -> str:
        """Serialize DeanBriefing validation_pipeline registry state as JSON snapshot."""
        rps_vapi_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_vapi_stage,
                "cohort_mean": r.cohort_mean_vapi,
                "score": r.compute_dean_briefing_score_vapi(),
            }
            for r in self._rps_vapi_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "validation_pipeline", "entity": "DeanBriefing", "rows": rps_vapi_dean_b_rows}, indent=2)

@dataclass
class ReportsValidationPipelineExportManifestRecord:
    """Business Invariant Validator record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_vapi_stage: str = "REVIEWED"
    percentile_90_vapi: float = 21.4
    rps_vapi_export_tags: List[str] = field(default_factory=lambda: ["RPS", "vapi", "export_manifest"])
    rps_vapi_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_vapi(self, weight: float = 1.56) -> float:
        """Evaluate vapi weighted percentile_90 score for ExportManifest."""
        rps_vapi_export_raw = (self.percentile_90_vapi * weight) + 4.4
        rps_vapi_export_clamped = max(17.0, min(56.0, rps_vapi_export_raw))
        return round(rps_vapi_export_clamped, 4)

    def validate_export_manifest_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest validation_pipeline invariants and percentile_90 bounds [17.0, 56.0]."""
        rps_vapi_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_vapi_export_issues.append("RPS-vapi-06: missing export_manifest_id")
        if self.percentile_90_vapi < 17.0 or self.percentile_90_vapi > 56.0:
            rps_vapi_export_issues.append(f"RPS-vapi-06: percentile_90={self.percentile_90_vapi} outside [17.0, 56.0]")
        if self.reports_vapi_stage not in RPS_VALIDATION_PIPELINE_STATES:
            rps_vapi_export_issues.append(f"RPS-vapi-06: invalid stage {self.reports_vapi_stage}")
        return len(rps_vapi_export_issues) == 0, rps_vapi_export_issues


class ReportsValidationPipelineExportManifestProcessor:
    """Business Invariant Validator processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 56
    RPS_EXPORT_MANIFEST_FACTOR = 1.56

    def __init__(self):
        self._rps_vapi_export_registry: Dict[str, ReportsValidationPipelineExportManifestRecord] = {}
        self._rps_vapi_export_audit: List[str] = []

    def upsert_export_manifest_vapi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsValidationPipelineExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in validation_pipeline."""
        rps_vapi_export_rec = ReportsValidationPipelineExportManifestRecord(
            export_manifest_id=rec_id,
            reports_vapi_stage=stage,
            percentile_90_vapi=float(value),
        )
        self._rps_vapi_export_registry[rec_id] = rps_vapi_export_rec
        self._rps_vapi_export_audit.append(f"RPS:vapi:ExportManifest:{rec_id}={value:.2f}")
        return rps_vapi_export_rec

    def entropy_export_manifest_buckets(self, rps_vapi_export_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExportManifest."""
        if not rps_vapi_export_points:
            return {"entity": "ExportManifest", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        rps_vapi_export_lo, rps_vapi_export_hi = min(rps_vapi_export_points), max(rps_vapi_export_points)
        rps_vapi_export_span = (rps_vapi_export_hi - rps_vapi_export_lo) or 1.0
        rps_vapi_export_hist = [0] * bins
        for rps_vapi_export_p in rps_vapi_export_points:
            rps_vapi_export_bi = min(bins - 1, int(((rps_vapi_export_p - rps_vapi_export_lo) / rps_vapi_export_span) * bins))
            rps_vapi_export_hist[rps_vapi_export_bi] += 1
        rps_vapi_export_tot = float(len(rps_vapi_export_points))
        rps_vapi_export_ent = -sum((c / rps_vapi_export_tot) * math.log2(c / rps_vapi_export_tot) for c in rps_vapi_export_hist if c > 0)
        return {
            "entity": "ExportManifest",
            "bins": rps_vapi_export_hist,
            "entropy": round(rps_vapi_export_ent, 4),
        }

    def filter_export_manifest_above_vapi(self, min_percentile_90: float = 34.5) -> List[ReportsValidationPipelineExportManifestRecord]:
        """Return ExportManifest records in validation_pipeline where percentile_90_vapi >= threshold."""
        return [r for r in self._rps_vapi_export_registry.values() if r.percentile_90_vapi >= min_percentile_90]

    def export_export_manifest_snapshot_vapi(self) -> str:
        """Serialize ExportManifest validation_pipeline registry state as JSON snapshot."""
        rps_vapi_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_vapi_stage,
                "percentile_90": r.percentile_90_vapi,
                "score": r.compute_export_manifest_score_vapi(),
            }
            for r in self._rps_vapi_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "validation_pipeline", "entity": "ExportManifest", "rows": rps_vapi_export_rows}, indent=2)
