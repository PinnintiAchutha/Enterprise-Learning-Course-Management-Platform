"""Enterprise LMS Reports: REST API Endpoint Controller.

Domain Code: RPS | Module: reports.rest_controller
Implements request validation, route dispatch, and structured response envelopes for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_REST_CONTROLLER_VERSION = "2.6.6"
RPS_REST_CONTROLLER_SEED = 346
RPS_REST_CONTROLLER_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_REST_CONTROLLER_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsRestControllerDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.71
    percentile_90: float = 1.8
    variance_val: float = 86.0
    page_count: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_rest_controller_346"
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

class ReportsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Reports (RPS)."""

    def __init__(self, capacity: int = 446):
        self.capacity = capacity
        self._reports_rest_controller_items: Dict[str, ReportsRestControllerDescriptor] = {}
        self._reports_rest_controller_events: List[str] = []

    def register_accreditation_pack_rps(self, item: ReportsRestControllerDescriptor) -> ReportsRestControllerDescriptor:
        """Register AccreditationPack descriptor inside Reports rest_controller."""
        uid = item.reports_uid
        self._reports_rest_controller_items[uid] = item
        self._reports_rest_controller_events.append(f"RPS:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_cohort_summary_rps(self) -> Dict[str, Any]:
        """Summarize cohort_mean and percentile_90 across registered CohortSummary records."""
        items = list(self._reports_rest_controller_items.values())
        if not items:
            return {"domain": "reports", "archetype": "rest_controller", "count": 0, "cohort_mean_avg": 0.0}
        avg_m0 = sum(getattr(it, "cohort_mean", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "percentile_90", 0.0) for it in items) / len(items)
        return {
            "domain": "reports",
            "archetype": "rest_controller",
            "count": len(items),
            "cohort_mean_avg": round(avg_m0, 4),
            "percentile_90_avg": round(avg_m1, 4),
        }

@dataclass
class ReportsRestControllerAccreditationPackRecord:
    """REST API Endpoint Controller record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_reco_stage: str = "COMPILED"
    cohort_mean_reco: float = 22.4
    rps_reco_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "reco", "accreditation_pack"])
    rps_reco_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_reco(self, weight: float = 1.06) -> float:
        """Evaluate reco weighted cohort_mean score for AccreditationPack."""
        rps_reco_accred_raw = (self.cohort_mean_reco * weight) + 0.4
        rps_reco_accred_clamped = max(22.0, min(96.0, rps_reco_accred_raw))
        return round(rps_reco_accred_clamped, 4)

    def validate_accreditation_pack_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack rest_controller invariants and cohort_mean bounds [22.0, 96.0]."""
        rps_reco_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_reco_accred_issues.append("RPS-reco-01: missing accreditation_pack_id")
        if self.cohort_mean_reco < 22.0 or self.cohort_mean_reco > 96.0:
            rps_reco_accred_issues.append(f"RPS-reco-01: cohort_mean={self.cohort_mean_reco} outside [22.0, 96.0]")
        if self.reports_reco_stage not in RPS_REST_CONTROLLER_STATES:
            rps_reco_accred_issues.append(f"RPS-reco-01: invalid stage {self.reports_reco_stage}")
        return len(rps_reco_accred_issues) == 0, rps_reco_accred_issues


class ReportsRestControllerAccreditationPackProcessor:
    """REST API Endpoint Controller processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 96
    RPS_ACCREDITATION_PACK_FACTOR = 1.06

    def __init__(self):
        self._rps_reco_accred_registry: Dict[str, ReportsRestControllerAccreditationPackRecord] = {}
        self._rps_reco_accred_audit: List[str] = []

    def upsert_accreditation_pack_reco(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsRestControllerAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in rest_controller."""
        rps_reco_accred_rec = ReportsRestControllerAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_reco_stage=stage,
            cohort_mean_reco=float(value),
        )
        self._rps_reco_accred_registry[rec_id] = rps_reco_accred_rec
        self._rps_reco_accred_audit.append(f"RPS:reco:AccreditationPack:{rec_id}={value:.2f}")
        return rps_reco_accred_rec

    def entropy_accreditation_pack_buckets(self, rps_reco_accred_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AccreditationPack."""
        if not rps_reco_accred_points:
            return {"entity": "AccreditationPack", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        rps_reco_accred_lo, rps_reco_accred_hi = min(rps_reco_accred_points), max(rps_reco_accred_points)
        rps_reco_accred_span = (rps_reco_accred_hi - rps_reco_accred_lo) or 1.0
        rps_reco_accred_hist = [0] * bins
        for rps_reco_accred_p in rps_reco_accred_points:
            rps_reco_accred_bi = min(bins - 1, int(((rps_reco_accred_p - rps_reco_accred_lo) / rps_reco_accred_span) * bins))
            rps_reco_accred_hist[rps_reco_accred_bi] += 1
        rps_reco_accred_tot = float(len(rps_reco_accred_points))
        rps_reco_accred_ent = -sum((c / rps_reco_accred_tot) * math.log2(c / rps_reco_accred_tot) for c in rps_reco_accred_hist if c > 0)
        return {
            "entity": "AccreditationPack",
            "bins": rps_reco_accred_hist,
            "entropy": round(rps_reco_accred_ent, 4),
        }

    def filter_accreditation_pack_above_reco(self, min_cohort_mean: float = 22.0) -> List[ReportsRestControllerAccreditationPackRecord]:
        """Return AccreditationPack records in rest_controller where cohort_mean_reco >= threshold."""
        return [r for r in self._rps_reco_accred_registry.values() if r.cohort_mean_reco >= min_cohort_mean]

    def export_accreditation_pack_snapshot_reco(self) -> str:
        """Serialize AccreditationPack rest_controller registry state as JSON snapshot."""
        rps_reco_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_reco_stage,
                "cohort_mean": r.cohort_mean_reco,
                "score": r.compute_accreditation_pack_score_reco(),
            }
            for r in self._rps_reco_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "rest_controller", "entity": "AccreditationPack", "rows": rps_reco_accred_rows}, indent=2)

@dataclass
class ReportsRestControllerCohortSummaryRecord:
    """REST API Endpoint Controller record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_reco_stage: str = "REVIEWED"
    percentile_90_reco: float = 10.1
    rps_reco_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "reco", "cohort_summary"])
    rps_reco_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_reco(self, weight: float = 1.23) -> float:
        """Evaluate reco weighted percentile_90 score for CohortSummary."""
        rps_reco_cohort_raw = (self.percentile_90_reco * weight) + 2.1
        rps_reco_cohort_clamped = max(8.0, min(125.0, rps_reco_cohort_raw))
        return round(rps_reco_cohort_clamped, 4)

    def validate_cohort_summary_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary rest_controller invariants and percentile_90 bounds [8.0, 125.0]."""
        rps_reco_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_reco_cohort_issues.append("RPS-reco-02: missing cohort_summary_id")
        if self.percentile_90_reco < 8.0 or self.percentile_90_reco > 125.0:
            rps_reco_cohort_issues.append(f"RPS-reco-02: percentile_90={self.percentile_90_reco} outside [8.0, 125.0]")
        if self.reports_reco_stage not in RPS_REST_CONTROLLER_STATES:
            rps_reco_cohort_issues.append(f"RPS-reco-02: invalid stage {self.reports_reco_stage}")
        return len(rps_reco_cohort_issues) == 0, rps_reco_cohort_issues


class ReportsRestControllerCohortSummaryProcessor:
    """REST API Endpoint Controller processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 125
    RPS_COHORT_SUMMARY_FACTOR = 1.23

    def __init__(self):
        self._rps_reco_cohort_registry: Dict[str, ReportsRestControllerCohortSummaryRecord] = {}
        self._rps_reco_cohort_audit: List[str] = []

    def upsert_cohort_summary_reco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsRestControllerCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in rest_controller."""
        rps_reco_cohort_rec = ReportsRestControllerCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_reco_stage=stage,
            percentile_90_reco=float(value),
        )
        self._rps_reco_cohort_registry[rec_id] = rps_reco_cohort_rec
        self._rps_reco_cohort_audit.append(f"RPS:reco:CohortSummary:{rec_id}={value:.2f}")
        return rps_reco_cohort_rec

    def evaluate_cohort_summary_cohort(self, rps_reco_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortSummary cohort dispersion and z-score outlier count."""
        if not rps_reco_cohort_samples:
            return {"entity": "CohortSummary", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        rps_reco_cohort_scaled = [round((v * self.RPS_COHORT_SUMMARY_FACTOR) + 2.1, 4) for v in rps_reco_cohort_samples]
        rps_reco_cohort_n = len(rps_reco_cohort_scaled)
        rps_reco_cohort_mean = sum(rps_reco_cohort_scaled) / float(rps_reco_cohort_n)
        rps_reco_cohort_var = sum((x - rps_reco_cohort_mean) ** 2 for x in rps_reco_cohort_scaled) / float(rps_reco_cohort_n)
        rps_reco_cohort_std = math.sqrt(rps_reco_cohort_var) or 1e-6
        rps_reco_cohort_outliers = sum(1 for x in rps_reco_cohort_scaled if abs(x - rps_reco_cohort_mean) > 2.0 * rps_reco_cohort_std)
        return {
            "entity": "CohortSummary",
            "metric": "percentile_90",
            "count": rps_reco_cohort_n,
            "mean": round(rps_reco_cohort_mean, 4),
            "std_dev": round(rps_reco_cohort_std, 4),
            "outliers": rps_reco_cohort_outliers,
        }

    def filter_cohort_summary_above_reco(self, min_percentile_90: float = 11.5) -> List[ReportsRestControllerCohortSummaryRecord]:
        """Return CohortSummary records in rest_controller where percentile_90_reco >= threshold."""
        return [r for r in self._rps_reco_cohort_registry.values() if r.percentile_90_reco >= min_percentile_90]

    def export_cohort_summary_snapshot_reco(self) -> str:
        """Serialize CohortSummary rest_controller registry state as JSON snapshot."""
        rps_reco_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_reco_stage,
                "percentile_90": r.percentile_90_reco,
                "score": r.compute_cohort_summary_score_reco(),
            }
            for r in self._rps_reco_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "rest_controller", "entity": "CohortSummary", "rows": rps_reco_cohort_rows}, indent=2)

@dataclass
class ReportsRestControllerGradeHistogramRecord:
    """REST API Endpoint Controller record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_reco_stage: str = "SIGNED"
    variance_val_reco: float = 22.8
    rps_reco_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "reco", "grade_histogram"])
    rps_reco_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_reco(self, weight: float = 1.4) -> float:
        """Evaluate reco weighted variance_val score for GradeHistogram."""
        rps_reco_grade__raw = (self.variance_val_reco * weight) + 3.8
        rps_reco_grade__clamped = max(19.0, min(154.0, rps_reco_grade__raw))
        return round(rps_reco_grade__clamped, 4)

    def validate_grade_histogram_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram rest_controller invariants and variance_val bounds [19.0, 154.0]."""
        rps_reco_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_reco_grade__issues.append("RPS-reco-03: missing grade_histogram_id")
        if self.variance_val_reco < 19.0 or self.variance_val_reco > 154.0:
            rps_reco_grade__issues.append(f"RPS-reco-03: variance_val={self.variance_val_reco} outside [19.0, 154.0]")
        if self.reports_reco_stage not in RPS_REST_CONTROLLER_STATES:
            rps_reco_grade__issues.append(f"RPS-reco-03: invalid stage {self.reports_reco_stage}")
        return len(rps_reco_grade__issues) == 0, rps_reco_grade__issues


class ReportsRestControllerGradeHistogramProcessor:
    """REST API Endpoint Controller processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 154
    RPS_GRADE_HISTOGRAM_FACTOR = 1.4

    def __init__(self):
        self._rps_reco_grade__registry: Dict[str, ReportsRestControllerGradeHistogramRecord] = {}
        self._rps_reco_grade__audit: List[str] = []

    def upsert_grade_histogram_reco(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsRestControllerGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in rest_controller."""
        rps_reco_grade__rec = ReportsRestControllerGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_reco_stage=stage,
            variance_val_reco=float(value),
        )
        self._rps_reco_grade__registry[rec_id] = rps_reco_grade__rec
        self._rps_reco_grade__audit.append(f"RPS:reco:GradeHistogram:{rec_id}={value:.2f}")
        return rps_reco_grade__rec

    def smooth_grade_histogram_series(self, rps_reco_grade__series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over GradeHistogram variance_val time series."""
        if not rps_reco_grade__series:
            return {"entity": "GradeHistogram", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        rps_reco_grade__ema = rps_reco_grade__series[0] * self.RPS_GRADE_HISTOGRAM_FACTOR
        rps_reco_grade__prev = rps_reco_grade__ema
        for rps_reco_grade__pt in rps_reco_grade__series[1:]:
            rps_reco_grade__prev = rps_reco_grade__ema
            rps_reco_grade__adj = (rps_reco_grade__pt * self.RPS_GRADE_HISTOGRAM_FACTOR) + 3.8
            rps_reco_grade__ema = (alpha * rps_reco_grade__adj) + ((1.0 - alpha) * rps_reco_grade__ema)
        return {
            "entity": "GradeHistogram",
            "metric": "variance_val",
            "ema": round(rps_reco_grade__ema, 4),
            "slope": round(rps_reco_grade__ema - rps_reco_grade__prev, 4),
        }

    def filter_grade_histogram_above_reco(self, min_variance_val: float = 26.0) -> List[ReportsRestControllerGradeHistogramRecord]:
        """Return GradeHistogram records in rest_controller where variance_val_reco >= threshold."""
        return [r for r in self._rps_reco_grade__registry.values() if r.variance_val_reco >= min_variance_val]

    def export_grade_histogram_snapshot_reco(self) -> str:
        """Serialize GradeHistogram rest_controller registry state as JSON snapshot."""
        rps_reco_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_reco_stage,
                "variance_val": r.variance_val_reco,
                "score": r.compute_grade_histogram_score_reco(),
            }
            for r in self._rps_reco_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "rest_controller", "entity": "GradeHistogram", "rows": rps_reco_grade__rows}, indent=2)

@dataclass
class ReportsRestControllerAuditDigestRecord:
    """REST API Endpoint Controller record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_reco_stage: str = "DISTRIBUTED"
    page_count_reco: float = 5.8
    rps_reco_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "reco", "audit_digest"])
    rps_reco_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_reco(self, weight: float = 1.57) -> float:
        """Evaluate reco weighted page_count score for AuditDigest."""
        rps_reco_audit__raw = (self.page_count_reco * weight) + 0.8
        rps_reco_audit__clamped = max(5.0, min(183.0, rps_reco_audit__raw))
        return round(rps_reco_audit__clamped, 4)

    def validate_audit_digest_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest rest_controller invariants and page_count bounds [5.0, 183.0]."""
        rps_reco_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_reco_audit__issues.append("RPS-reco-04: missing audit_digest_id")
        if self.page_count_reco < 5.0 or self.page_count_reco > 183.0:
            rps_reco_audit__issues.append(f"RPS-reco-04: page_count={self.page_count_reco} outside [5.0, 183.0]")
        if self.reports_reco_stage not in RPS_REST_CONTROLLER_STATES:
            rps_reco_audit__issues.append(f"RPS-reco-04: invalid stage {self.reports_reco_stage}")
        return len(rps_reco_audit__issues) == 0, rps_reco_audit__issues


class ReportsRestControllerAuditDigestProcessor:
    """REST API Endpoint Controller processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 183
    RPS_AUDIT_DIGEST_FACTOR = 1.57

    def __init__(self):
        self._rps_reco_audit__registry: Dict[str, ReportsRestControllerAuditDigestRecord] = {}
        self._rps_reco_audit__audit: List[str] = []

    def upsert_audit_digest_reco(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsRestControllerAuditDigestRecord:
        """Create or update AuditDigest record with page_count in rest_controller."""
        rps_reco_audit__rec = ReportsRestControllerAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_reco_stage=stage,
            page_count_reco=float(value),
        )
        self._rps_reco_audit__registry[rec_id] = rps_reco_audit__rec
        self._rps_reco_audit__audit.append(f"RPS:reco:AuditDigest:{rec_id}={value:.2f}")
        return rps_reco_audit__rec

    def quantiles_audit_digest_band(self, rps_reco_audit__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AuditDigest page_count."""
        if not rps_reco_audit__values:
            return {"entity": "AuditDigest", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_reco_audit__sorted = sorted(round(v * self.RPS_AUDIT_DIGEST_FACTOR + 0.8, 4) for v in rps_reco_audit__values)
        rps_reco_audit__k = len(rps_reco_audit__sorted) - 1
        rps_reco_audit__p25 = rps_reco_audit__sorted[int(0.25 * rps_reco_audit__k)]
        rps_reco_audit__p50 = rps_reco_audit__sorted[int(0.50 * rps_reco_audit__k)]
        rps_reco_audit__p90 = rps_reco_audit__sorted[int(0.90 * rps_reco_audit__k)]
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "p25": rps_reco_audit__p25,
            "p50": rps_reco_audit__p50,
            "p90": rps_reco_audit__p90,
        }

    def filter_audit_digest_above_reco(self, min_page_count: float = 15.5) -> List[ReportsRestControllerAuditDigestRecord]:
        """Return AuditDigest records in rest_controller where page_count_reco >= threshold."""
        return [r for r in self._rps_reco_audit__registry.values() if r.page_count_reco >= min_page_count]

    def export_audit_digest_snapshot_reco(self) -> str:
        """Serialize AuditDigest rest_controller registry state as JSON snapshot."""
        rps_reco_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_reco_stage,
                "page_count": r.page_count_reco,
                "score": r.compute_audit_digest_score_reco(),
            }
            for r in self._rps_reco_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "rest_controller", "entity": "AuditDigest", "rows": rps_reco_audit__rows}, indent=2)

@dataclass
class ReportsRestControllerDeanBriefingRecord:
    """REST API Endpoint Controller record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_reco_stage: str = "COMPILED"
    cohort_mean_reco: float = 18.5
    rps_reco_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "reco", "dean_briefing"])
    rps_reco_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_reco(self, weight: float = 1.74) -> float:
        """Evaluate reco weighted cohort_mean score for DeanBriefing."""
        rps_reco_dean_b_raw = (self.cohort_mean_reco * weight) + 2.5
        rps_reco_dean_b_clamped = max(16.0, min(62.0, rps_reco_dean_b_raw))
        return round(rps_reco_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing rest_controller invariants and cohort_mean bounds [16.0, 62.0]."""
        rps_reco_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_reco_dean_b_issues.append("RPS-reco-05: missing dean_briefing_id")
        if self.cohort_mean_reco < 16.0 or self.cohort_mean_reco > 62.0:
            rps_reco_dean_b_issues.append(f"RPS-reco-05: cohort_mean={self.cohort_mean_reco} outside [16.0, 62.0]")
        if self.reports_reco_stage not in RPS_REST_CONTROLLER_STATES:
            rps_reco_dean_b_issues.append(f"RPS-reco-05: invalid stage {self.reports_reco_stage}")
        return len(rps_reco_dean_b_issues) == 0, rps_reco_dean_b_issues


class ReportsRestControllerDeanBriefingProcessor:
    """REST API Endpoint Controller processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 62
    RPS_DEAN_BRIEFING_FACTOR = 1.74

    def __init__(self):
        self._rps_reco_dean_b_registry: Dict[str, ReportsRestControllerDeanBriefingRecord] = {}
        self._rps_reco_dean_b_audit: List[str] = []

    def upsert_dean_briefing_reco(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsRestControllerDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in rest_controller."""
        rps_reco_dean_b_rec = ReportsRestControllerDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_reco_stage=stage,
            cohort_mean_reco=float(value),
        )
        self._rps_reco_dean_b_registry[rec_id] = rps_reco_dean_b_rec
        self._rps_reco_dean_b_audit.append(f"RPS:reco:DeanBriefing:{rec_id}={value:.2f}")
        return rps_reco_dean_b_rec

    def audit_dean_briefing_drift(self, rps_reco_dean_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeanBriefing threshold drift and integrity digest."""
        rps_reco_dean_b_breaches = [x for x in rps_reco_dean_b_obs if x < 16.0 or x > 62.0]
        rps_reco_dean_b_digest_src = f"RPS:reco:DeanBriefing:{len(rps_reco_dean_b_obs)}:{len(rps_reco_dean_b_breaches)}"
        rps_reco_dean_b_digest = hashlib.sha256(rps_reco_dean_b_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_reco_dean_b_ratio = round(len(rps_reco_dean_b_breaches) / float(len(rps_reco_dean_b_obs)), 4) if rps_reco_dean_b_obs else 0.0
        return {
            "entity": "DeanBriefing",
            "total": len(rps_reco_dean_b_obs),
            "breaches": len(rps_reco_dean_b_breaches),
            "breach_ratio": rps_reco_dean_b_ratio,
            "digest": rps_reco_dean_b_digest,
        }

    def filter_dean_briefing_above_reco(self, min_cohort_mean: float = 30.0) -> List[ReportsRestControllerDeanBriefingRecord]:
        """Return DeanBriefing records in rest_controller where cohort_mean_reco >= threshold."""
        return [r for r in self._rps_reco_dean_b_registry.values() if r.cohort_mean_reco >= min_cohort_mean]

    def export_dean_briefing_snapshot_reco(self) -> str:
        """Serialize DeanBriefing rest_controller registry state as JSON snapshot."""
        rps_reco_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_reco_stage,
                "cohort_mean": r.cohort_mean_reco,
                "score": r.compute_dean_briefing_score_reco(),
            }
            for r in self._rps_reco_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "rest_controller", "entity": "DeanBriefing", "rows": rps_reco_dean_b_rows}, indent=2)

@dataclass
class ReportsRestControllerExportManifestRecord:
    """REST API Endpoint Controller record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_reco_stage: str = "REVIEWED"
    percentile_90_reco: float = 6.2
    rps_reco_export_tags: List[str] = field(default_factory=lambda: ["RPS", "reco", "export_manifest"])
    rps_reco_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_reco(self, weight: float = 1.06) -> float:
        """Evaluate reco weighted percentile_90 score for ExportManifest."""
        rps_reco_export_raw = (self.percentile_90_reco * weight) + 4.2
        rps_reco_export_clamped = max(2.0, min(91.0, rps_reco_export_raw))
        return round(rps_reco_export_clamped, 4)

    def validate_export_manifest_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest rest_controller invariants and percentile_90 bounds [2.0, 91.0]."""
        rps_reco_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_reco_export_issues.append("RPS-reco-06: missing export_manifest_id")
        if self.percentile_90_reco < 2.0 or self.percentile_90_reco > 91.0:
            rps_reco_export_issues.append(f"RPS-reco-06: percentile_90={self.percentile_90_reco} outside [2.0, 91.0]")
        if self.reports_reco_stage not in RPS_REST_CONTROLLER_STATES:
            rps_reco_export_issues.append(f"RPS-reco-06: invalid stage {self.reports_reco_stage}")
        return len(rps_reco_export_issues) == 0, rps_reco_export_issues


class ReportsRestControllerExportManifestProcessor:
    """REST API Endpoint Controller processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 91
    RPS_EXPORT_MANIFEST_FACTOR = 1.06

    def __init__(self):
        self._rps_reco_export_registry: Dict[str, ReportsRestControllerExportManifestRecord] = {}
        self._rps_reco_export_audit: List[str] = []

    def upsert_export_manifest_reco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsRestControllerExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in rest_controller."""
        rps_reco_export_rec = ReportsRestControllerExportManifestRecord(
            export_manifest_id=rec_id,
            reports_reco_stage=stage,
            percentile_90_reco=float(value),
        )
        self._rps_reco_export_registry[rec_id] = rps_reco_export_rec
        self._rps_reco_export_audit.append(f"RPS:reco:ExportManifest:{rec_id}={value:.2f}")
        return rps_reco_export_rec

    def entropy_export_manifest_buckets(self, rps_reco_export_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExportManifest."""
        if not rps_reco_export_points:
            return {"entity": "ExportManifest", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        rps_reco_export_lo, rps_reco_export_hi = min(rps_reco_export_points), max(rps_reco_export_points)
        rps_reco_export_span = (rps_reco_export_hi - rps_reco_export_lo) or 1.0
        rps_reco_export_hist = [0] * bins
        for rps_reco_export_p in rps_reco_export_points:
            rps_reco_export_bi = min(bins - 1, int(((rps_reco_export_p - rps_reco_export_lo) / rps_reco_export_span) * bins))
            rps_reco_export_hist[rps_reco_export_bi] += 1
        rps_reco_export_tot = float(len(rps_reco_export_points))
        rps_reco_export_ent = -sum((c / rps_reco_export_tot) * math.log2(c / rps_reco_export_tot) for c in rps_reco_export_hist if c > 0)
        return {
            "entity": "ExportManifest",
            "bins": rps_reco_export_hist,
            "entropy": round(rps_reco_export_ent, 4),
        }

    def filter_export_manifest_above_reco(self, min_percentile_90: float = 19.5) -> List[ReportsRestControllerExportManifestRecord]:
        """Return ExportManifest records in rest_controller where percentile_90_reco >= threshold."""
        return [r for r in self._rps_reco_export_registry.values() if r.percentile_90_reco >= min_percentile_90]

    def export_export_manifest_snapshot_reco(self) -> str:
        """Serialize ExportManifest rest_controller registry state as JSON snapshot."""
        rps_reco_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_reco_stage,
                "percentile_90": r.percentile_90_reco,
                "score": r.compute_export_manifest_score_reco(),
            }
            for r in self._rps_reco_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "rest_controller", "entity": "ExportManifest", "rows": rps_reco_export_rows}, indent=2)
