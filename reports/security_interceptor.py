"""Enterprise LMS Reports: Security Boundary Interceptor.

Domain Code: RPS | Module: reports.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
RPS_SECURITY_INTERCEPTOR_SEED = 381
RPS_SECURITY_INTERCEPTOR_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_SECURITY_INTERCEPTOR_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsSecurityInterceptorDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.56
    percentile_90: float = 2.05
    variance_val: float = 31.0
    page_count: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_security_interceptor_381"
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

class ReportsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Reports (RPS)."""

    def __init__(self, capacity: float = 41.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._reports_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_accreditation_pack_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for AccreditationPack actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._reports_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._reports_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._reports_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_cohort_summary_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from CohortSummary input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class ReportsSecurityInterceptorAccreditationPackRecord:
    """Security Boundary Interceptor record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_sein_stage: str = "COMPILED"
    cohort_mean_sein: float = 8.5
    rps_sein_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "accreditation_pack"])
    rps_sein_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted cohort_mean score for AccreditationPack."""
        rps_sein_accred_raw = (self.cohort_mean_sein * weight) + 1.5
        rps_sein_accred_clamped = max(7.0, min(131.0, rps_sein_accred_raw))
        return round(rps_sein_accred_clamped, 4)

    def validate_accreditation_pack_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack security_interceptor invariants and cohort_mean bounds [7.0, 131.0]."""
        rps_sein_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_sein_accred_issues.append("RPS-sein-01: missing accreditation_pack_id")
        if self.cohort_mean_sein < 7.0 or self.cohort_mean_sein > 131.0:
            rps_sein_accred_issues.append(f"RPS-sein-01: cohort_mean={self.cohort_mean_sein} outside [7.0, 131.0]")
        if self.reports_sein_stage not in RPS_SECURITY_INTERCEPTOR_STATES:
            rps_sein_accred_issues.append(f"RPS-sein-01: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_accred_issues) == 0, rps_sein_accred_issues


class ReportsSecurityInterceptorAccreditationPackProcessor:
    """Security Boundary Interceptor processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 131
    RPS_ACCREDITATION_PACK_FACTOR = 1.41

    def __init__(self):
        self._rps_sein_accred_registry: Dict[str, ReportsSecurityInterceptorAccreditationPackRecord] = {}
        self._rps_sein_accred_audit: List[str] = []

    def upsert_accreditation_pack_sein(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsSecurityInterceptorAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in security_interceptor."""
        rps_sein_accred_rec = ReportsSecurityInterceptorAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_sein_stage=stage,
            cohort_mean_sein=float(value),
        )
        self._rps_sein_accred_registry[rec_id] = rps_sein_accred_rec
        self._rps_sein_accred_audit.append(f"RPS:sein:AccreditationPack:{rec_id}={value:.2f}")
        return rps_sein_accred_rec

    def entropy_accreditation_pack_buckets(self, rps_sein_accred_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AccreditationPack."""
        if not rps_sein_accred_points:
            return {"entity": "AccreditationPack", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rps_sein_accred_lo, rps_sein_accred_hi = min(rps_sein_accred_points), max(rps_sein_accred_points)
        rps_sein_accred_span = (rps_sein_accred_hi - rps_sein_accred_lo) or 1.0
        rps_sein_accred_hist = [0] * bins
        for rps_sein_accred_p in rps_sein_accred_points:
            rps_sein_accred_bi = min(bins - 1, int(((rps_sein_accred_p - rps_sein_accred_lo) / rps_sein_accred_span) * bins))
            rps_sein_accred_hist[rps_sein_accred_bi] += 1
        rps_sein_accred_tot = float(len(rps_sein_accred_points))
        rps_sein_accred_ent = -sum((c / rps_sein_accred_tot) * math.log2(c / rps_sein_accred_tot) for c in rps_sein_accred_hist if c > 0)
        return {
            "entity": "AccreditationPack",
            "bins": rps_sein_accred_hist,
            "entropy": round(rps_sein_accred_ent, 4),
        }

    def filter_accreditation_pack_above_sein(self, min_cohort_mean: float = 7.0) -> List[ReportsSecurityInterceptorAccreditationPackRecord]:
        """Return AccreditationPack records in security_interceptor where cohort_mean_sein >= threshold."""
        return [r for r in self._rps_sein_accred_registry.values() if r.cohort_mean_sein >= min_cohort_mean]

    def export_accreditation_pack_snapshot_sein(self) -> str:
        """Serialize AccreditationPack security_interceptor registry state as JSON snapshot."""
        rps_sein_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_sein_stage,
                "cohort_mean": r.cohort_mean_sein,
                "score": r.compute_accreditation_pack_score_sein(),
            }
            for r in self._rps_sein_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "security_interceptor", "entity": "AccreditationPack", "rows": rps_sein_accred_rows}, indent=2)

@dataclass
class ReportsSecurityInterceptorCohortSummaryRecord:
    """Security Boundary Interceptor record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_sein_stage: str = "REVIEWED"
    percentile_90_sein: float = 20.0
    rps_sein_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "cohort_summary"])
    rps_sein_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_sein(self, weight: float = 1.58) -> float:
        """Evaluate sein weighted percentile_90 score for CohortSummary."""
        rps_sein_cohort_raw = (self.percentile_90_sein * weight) + 2.0
        rps_sein_cohort_clamped = max(18.0, min(160.0, rps_sein_cohort_raw))
        return round(rps_sein_cohort_clamped, 4)

    def validate_cohort_summary_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary security_interceptor invariants and percentile_90 bounds [18.0, 160.0]."""
        rps_sein_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_sein_cohort_issues.append("RPS-sein-02: missing cohort_summary_id")
        if self.percentile_90_sein < 18.0 or self.percentile_90_sein > 160.0:
            rps_sein_cohort_issues.append(f"RPS-sein-02: percentile_90={self.percentile_90_sein} outside [18.0, 160.0]")
        if self.reports_sein_stage not in RPS_SECURITY_INTERCEPTOR_STATES:
            rps_sein_cohort_issues.append(f"RPS-sein-02: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_cohort_issues) == 0, rps_sein_cohort_issues


class ReportsSecurityInterceptorCohortSummaryProcessor:
    """Security Boundary Interceptor processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 160
    RPS_COHORT_SUMMARY_FACTOR = 1.58

    def __init__(self):
        self._rps_sein_cohort_registry: Dict[str, ReportsSecurityInterceptorCohortSummaryRecord] = {}
        self._rps_sein_cohort_audit: List[str] = []

    def upsert_cohort_summary_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsSecurityInterceptorCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in security_interceptor."""
        rps_sein_cohort_rec = ReportsSecurityInterceptorCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_sein_stage=stage,
            percentile_90_sein=float(value),
        )
        self._rps_sein_cohort_registry[rec_id] = rps_sein_cohort_rec
        self._rps_sein_cohort_audit.append(f"RPS:sein:CohortSummary:{rec_id}={value:.2f}")
        return rps_sein_cohort_rec

    def evaluate_cohort_summary_cohort(self, rps_sein_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortSummary cohort dispersion and z-score outlier count."""
        if not rps_sein_cohort_samples:
            return {"entity": "CohortSummary", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rps_sein_cohort_scaled = [round((v * self.RPS_COHORT_SUMMARY_FACTOR) + 2.0, 4) for v in rps_sein_cohort_samples]
        rps_sein_cohort_n = len(rps_sein_cohort_scaled)
        rps_sein_cohort_mean = sum(rps_sein_cohort_scaled) / float(rps_sein_cohort_n)
        rps_sein_cohort_var = sum((x - rps_sein_cohort_mean) ** 2 for x in rps_sein_cohort_scaled) / float(rps_sein_cohort_n)
        rps_sein_cohort_std = math.sqrt(rps_sein_cohort_var) or 1e-6
        rps_sein_cohort_outliers = sum(1 for x in rps_sein_cohort_scaled if abs(x - rps_sein_cohort_mean) > 2.0 * rps_sein_cohort_std)
        return {
            "entity": "CohortSummary",
            "metric": "percentile_90",
            "count": rps_sein_cohort_n,
            "mean": round(rps_sein_cohort_mean, 4),
            "std_dev": round(rps_sein_cohort_std, 4),
            "outliers": rps_sein_cohort_outliers,
        }

    def filter_cohort_summary_above_sein(self, min_percentile_90: float = 21.5) -> List[ReportsSecurityInterceptorCohortSummaryRecord]:
        """Return CohortSummary records in security_interceptor where percentile_90_sein >= threshold."""
        return [r for r in self._rps_sein_cohort_registry.values() if r.percentile_90_sein >= min_percentile_90]

    def export_cohort_summary_snapshot_sein(self) -> str:
        """Serialize CohortSummary security_interceptor registry state as JSON snapshot."""
        rps_sein_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_sein_stage,
                "percentile_90": r.percentile_90_sein,
                "score": r.compute_cohort_summary_score_sein(),
            }
            for r in self._rps_sein_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "security_interceptor", "entity": "CohortSummary", "rows": rps_sein_cohort_rows}, indent=2)

@dataclass
class ReportsSecurityInterceptorGradeHistogramRecord:
    """Security Boundary Interceptor record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_sein_stage: str = "SIGNED"
    variance_val_sein: float = 6.5
    rps_sein_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "grade_histogram"])
    rps_sein_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_sein(self, weight: float = 1.75) -> float:
        """Evaluate sein weighted variance_val score for GradeHistogram."""
        rps_sein_grade__raw = (self.variance_val_sein * weight) + 2.5
        rps_sein_grade__clamped = max(4.0, min(189.0, rps_sein_grade__raw))
        return round(rps_sein_grade__clamped, 4)

    def validate_grade_histogram_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram security_interceptor invariants and variance_val bounds [4.0, 189.0]."""
        rps_sein_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_sein_grade__issues.append("RPS-sein-03: missing grade_histogram_id")
        if self.variance_val_sein < 4.0 or self.variance_val_sein > 189.0:
            rps_sein_grade__issues.append(f"RPS-sein-03: variance_val={self.variance_val_sein} outside [4.0, 189.0]")
        if self.reports_sein_stage not in RPS_SECURITY_INTERCEPTOR_STATES:
            rps_sein_grade__issues.append(f"RPS-sein-03: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_grade__issues) == 0, rps_sein_grade__issues


class ReportsSecurityInterceptorGradeHistogramProcessor:
    """Security Boundary Interceptor processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 189
    RPS_GRADE_HISTOGRAM_FACTOR = 1.75

    def __init__(self):
        self._rps_sein_grade__registry: Dict[str, ReportsSecurityInterceptorGradeHistogramRecord] = {}
        self._rps_sein_grade__audit: List[str] = []

    def upsert_grade_histogram_sein(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsSecurityInterceptorGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in security_interceptor."""
        rps_sein_grade__rec = ReportsSecurityInterceptorGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_sein_stage=stage,
            variance_val_sein=float(value),
        )
        self._rps_sein_grade__registry[rec_id] = rps_sein_grade__rec
        self._rps_sein_grade__audit.append(f"RPS:sein:GradeHistogram:{rec_id}={value:.2f}")
        return rps_sein_grade__rec

    def smooth_grade_histogram_series(self, rps_sein_grade__series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over GradeHistogram variance_val time series."""
        if not rps_sein_grade__series:
            return {"entity": "GradeHistogram", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        rps_sein_grade__ema = rps_sein_grade__series[0] * self.RPS_GRADE_HISTOGRAM_FACTOR
        rps_sein_grade__prev = rps_sein_grade__ema
        for rps_sein_grade__pt in rps_sein_grade__series[1:]:
            rps_sein_grade__prev = rps_sein_grade__ema
            rps_sein_grade__adj = (rps_sein_grade__pt * self.RPS_GRADE_HISTOGRAM_FACTOR) + 2.5
            rps_sein_grade__ema = (alpha * rps_sein_grade__adj) + ((1.0 - alpha) * rps_sein_grade__ema)
        return {
            "entity": "GradeHistogram",
            "metric": "variance_val",
            "ema": round(rps_sein_grade__ema, 4),
            "slope": round(rps_sein_grade__ema - rps_sein_grade__prev, 4),
        }

    def filter_grade_histogram_above_sein(self, min_variance_val: float = 11.0) -> List[ReportsSecurityInterceptorGradeHistogramRecord]:
        """Return GradeHistogram records in security_interceptor where variance_val_sein >= threshold."""
        return [r for r in self._rps_sein_grade__registry.values() if r.variance_val_sein >= min_variance_val]

    def export_grade_histogram_snapshot_sein(self) -> str:
        """Serialize GradeHistogram security_interceptor registry state as JSON snapshot."""
        rps_sein_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_sein_stage,
                "variance_val": r.variance_val_sein,
                "score": r.compute_grade_histogram_score_sein(),
            }
            for r in self._rps_sein_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "security_interceptor", "entity": "GradeHistogram", "rows": rps_sein_grade__rows}, indent=2)

@dataclass
class ReportsSecurityInterceptorAuditDigestRecord:
    """Security Boundary Interceptor record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_sein_stage: str = "DISTRIBUTED"
    page_count_sein: float = 18.0
    rps_sein_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "audit_digest"])
    rps_sein_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_sein(self, weight: float = 1.07) -> float:
        """Evaluate sein weighted page_count score for AuditDigest."""
        rps_sein_audit__raw = (self.page_count_sein * weight) + 3.0
        rps_sein_audit__clamped = max(15.0, min(68.0, rps_sein_audit__raw))
        return round(rps_sein_audit__clamped, 4)

    def validate_audit_digest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest security_interceptor invariants and page_count bounds [15.0, 68.0]."""
        rps_sein_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_sein_audit__issues.append("RPS-sein-04: missing audit_digest_id")
        if self.page_count_sein < 15.0 or self.page_count_sein > 68.0:
            rps_sein_audit__issues.append(f"RPS-sein-04: page_count={self.page_count_sein} outside [15.0, 68.0]")
        if self.reports_sein_stage not in RPS_SECURITY_INTERCEPTOR_STATES:
            rps_sein_audit__issues.append(f"RPS-sein-04: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_audit__issues) == 0, rps_sein_audit__issues


class ReportsSecurityInterceptorAuditDigestProcessor:
    """Security Boundary Interceptor processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 68
    RPS_AUDIT_DIGEST_FACTOR = 1.07

    def __init__(self):
        self._rps_sein_audit__registry: Dict[str, ReportsSecurityInterceptorAuditDigestRecord] = {}
        self._rps_sein_audit__audit: List[str] = []

    def upsert_audit_digest_sein(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsSecurityInterceptorAuditDigestRecord:
        """Create or update AuditDigest record with page_count in security_interceptor."""
        rps_sein_audit__rec = ReportsSecurityInterceptorAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_sein_stage=stage,
            page_count_sein=float(value),
        )
        self._rps_sein_audit__registry[rec_id] = rps_sein_audit__rec
        self._rps_sein_audit__audit.append(f"RPS:sein:AuditDigest:{rec_id}={value:.2f}")
        return rps_sein_audit__rec

    def quantiles_audit_digest_band(self, rps_sein_audit__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AuditDigest page_count."""
        if not rps_sein_audit__values:
            return {"entity": "AuditDigest", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_sein_audit__sorted = sorted(round(v * self.RPS_AUDIT_DIGEST_FACTOR + 3.0, 4) for v in rps_sein_audit__values)
        rps_sein_audit__k = len(rps_sein_audit__sorted) - 1
        rps_sein_audit__p25 = rps_sein_audit__sorted[int(0.25 * rps_sein_audit__k)]
        rps_sein_audit__p50 = rps_sein_audit__sorted[int(0.50 * rps_sein_audit__k)]
        rps_sein_audit__p90 = rps_sein_audit__sorted[int(0.90 * rps_sein_audit__k)]
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "p25": rps_sein_audit__p25,
            "p50": rps_sein_audit__p50,
            "p90": rps_sein_audit__p90,
        }

    def filter_audit_digest_above_sein(self, min_page_count: float = 25.5) -> List[ReportsSecurityInterceptorAuditDigestRecord]:
        """Return AuditDigest records in security_interceptor where page_count_sein >= threshold."""
        return [r for r in self._rps_sein_audit__registry.values() if r.page_count_sein >= min_page_count]

    def export_audit_digest_snapshot_sein(self) -> str:
        """Serialize AuditDigest security_interceptor registry state as JSON snapshot."""
        rps_sein_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_sein_stage,
                "page_count": r.page_count_sein,
                "score": r.compute_audit_digest_score_sein(),
            }
            for r in self._rps_sein_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "security_interceptor", "entity": "AuditDigest", "rows": rps_sein_audit__rows}, indent=2)

@dataclass
class ReportsSecurityInterceptorDeanBriefingRecord:
    """Security Boundary Interceptor record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_sein_stage: str = "COMPILED"
    cohort_mean_sein: float = 4.5
    rps_sein_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "dean_briefing"])
    rps_sein_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_sein(self, weight: float = 1.24) -> float:
        """Evaluate sein weighted cohort_mean score for DeanBriefing."""
        rps_sein_dean_b_raw = (self.cohort_mean_sein * weight) + 3.5
        rps_sein_dean_b_clamped = max(1.0, min(97.0, rps_sein_dean_b_raw))
        return round(rps_sein_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing security_interceptor invariants and cohort_mean bounds [1.0, 97.0]."""
        rps_sein_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_sein_dean_b_issues.append("RPS-sein-05: missing dean_briefing_id")
        if self.cohort_mean_sein < 1.0 or self.cohort_mean_sein > 97.0:
            rps_sein_dean_b_issues.append(f"RPS-sein-05: cohort_mean={self.cohort_mean_sein} outside [1.0, 97.0]")
        if self.reports_sein_stage not in RPS_SECURITY_INTERCEPTOR_STATES:
            rps_sein_dean_b_issues.append(f"RPS-sein-05: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_dean_b_issues) == 0, rps_sein_dean_b_issues


class ReportsSecurityInterceptorDeanBriefingProcessor:
    """Security Boundary Interceptor processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 97
    RPS_DEAN_BRIEFING_FACTOR = 1.24

    def __init__(self):
        self._rps_sein_dean_b_registry: Dict[str, ReportsSecurityInterceptorDeanBriefingRecord] = {}
        self._rps_sein_dean_b_audit: List[str] = []

    def upsert_dean_briefing_sein(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsSecurityInterceptorDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in security_interceptor."""
        rps_sein_dean_b_rec = ReportsSecurityInterceptorDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_sein_stage=stage,
            cohort_mean_sein=float(value),
        )
        self._rps_sein_dean_b_registry[rec_id] = rps_sein_dean_b_rec
        self._rps_sein_dean_b_audit.append(f"RPS:sein:DeanBriefing:{rec_id}={value:.2f}")
        return rps_sein_dean_b_rec

    def audit_dean_briefing_drift(self, rps_sein_dean_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeanBriefing threshold drift and integrity digest."""
        rps_sein_dean_b_breaches = [x for x in rps_sein_dean_b_obs if x < 1.0 or x > 97.0]
        rps_sein_dean_b_digest_src = f"RPS:sein:DeanBriefing:{len(rps_sein_dean_b_obs)}:{len(rps_sein_dean_b_breaches)}"
        rps_sein_dean_b_digest = hashlib.sha256(rps_sein_dean_b_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_sein_dean_b_ratio = round(len(rps_sein_dean_b_breaches) / float(len(rps_sein_dean_b_obs)), 4) if rps_sein_dean_b_obs else 0.0
        return {
            "entity": "DeanBriefing",
            "total": len(rps_sein_dean_b_obs),
            "breaches": len(rps_sein_dean_b_breaches),
            "breach_ratio": rps_sein_dean_b_ratio,
            "digest": rps_sein_dean_b_digest,
        }

    def filter_dean_briefing_above_sein(self, min_cohort_mean: float = 15.0) -> List[ReportsSecurityInterceptorDeanBriefingRecord]:
        """Return DeanBriefing records in security_interceptor where cohort_mean_sein >= threshold."""
        return [r for r in self._rps_sein_dean_b_registry.values() if r.cohort_mean_sein >= min_cohort_mean]

    def export_dean_briefing_snapshot_sein(self) -> str:
        """Serialize DeanBriefing security_interceptor registry state as JSON snapshot."""
        rps_sein_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_sein_stage,
                "cohort_mean": r.cohort_mean_sein,
                "score": r.compute_dean_briefing_score_sein(),
            }
            for r in self._rps_sein_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "security_interceptor", "entity": "DeanBriefing", "rows": rps_sein_dean_b_rows}, indent=2)

@dataclass
class ReportsSecurityInterceptorExportManifestRecord:
    """Security Boundary Interceptor record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_sein_stage: str = "REVIEWED"
    percentile_90_sein: float = 16.0
    rps_sein_export_tags: List[str] = field(default_factory=lambda: ["RPS", "sein", "export_manifest"])
    rps_sein_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_sein(self, weight: float = 1.41) -> float:
        """Evaluate sein weighted percentile_90 score for ExportManifest."""
        rps_sein_export_raw = (self.percentile_90_sein * weight) + 4.0
        rps_sein_export_clamped = max(12.0, min(126.0, rps_sein_export_raw))
        return round(rps_sein_export_clamped, 4)

    def validate_export_manifest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest security_interceptor invariants and percentile_90 bounds [12.0, 126.0]."""
        rps_sein_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_sein_export_issues.append("RPS-sein-06: missing export_manifest_id")
        if self.percentile_90_sein < 12.0 or self.percentile_90_sein > 126.0:
            rps_sein_export_issues.append(f"RPS-sein-06: percentile_90={self.percentile_90_sein} outside [12.0, 126.0]")
        if self.reports_sein_stage not in RPS_SECURITY_INTERCEPTOR_STATES:
            rps_sein_export_issues.append(f"RPS-sein-06: invalid stage {self.reports_sein_stage}")
        return len(rps_sein_export_issues) == 0, rps_sein_export_issues


class ReportsSecurityInterceptorExportManifestProcessor:
    """Security Boundary Interceptor processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 126
    RPS_EXPORT_MANIFEST_FACTOR = 1.41

    def __init__(self):
        self._rps_sein_export_registry: Dict[str, ReportsSecurityInterceptorExportManifestRecord] = {}
        self._rps_sein_export_audit: List[str] = []

    def upsert_export_manifest_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsSecurityInterceptorExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in security_interceptor."""
        rps_sein_export_rec = ReportsSecurityInterceptorExportManifestRecord(
            export_manifest_id=rec_id,
            reports_sein_stage=stage,
            percentile_90_sein=float(value),
        )
        self._rps_sein_export_registry[rec_id] = rps_sein_export_rec
        self._rps_sein_export_audit.append(f"RPS:sein:ExportManifest:{rec_id}={value:.2f}")
        return rps_sein_export_rec

    def entropy_export_manifest_buckets(self, rps_sein_export_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExportManifest."""
        if not rps_sein_export_points:
            return {"entity": "ExportManifest", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rps_sein_export_lo, rps_sein_export_hi = min(rps_sein_export_points), max(rps_sein_export_points)
        rps_sein_export_span = (rps_sein_export_hi - rps_sein_export_lo) or 1.0
        rps_sein_export_hist = [0] * bins
        for rps_sein_export_p in rps_sein_export_points:
            rps_sein_export_bi = min(bins - 1, int(((rps_sein_export_p - rps_sein_export_lo) / rps_sein_export_span) * bins))
            rps_sein_export_hist[rps_sein_export_bi] += 1
        rps_sein_export_tot = float(len(rps_sein_export_points))
        rps_sein_export_ent = -sum((c / rps_sein_export_tot) * math.log2(c / rps_sein_export_tot) for c in rps_sein_export_hist if c > 0)
        return {
            "entity": "ExportManifest",
            "bins": rps_sein_export_hist,
            "entropy": round(rps_sein_export_ent, 4),
        }

    def filter_export_manifest_above_sein(self, min_percentile_90: float = 29.5) -> List[ReportsSecurityInterceptorExportManifestRecord]:
        """Return ExportManifest records in security_interceptor where percentile_90_sein >= threshold."""
        return [r for r in self._rps_sein_export_registry.values() if r.percentile_90_sein >= min_percentile_90]

    def export_export_manifest_snapshot_sein(self) -> str:
        """Serialize ExportManifest security_interceptor registry state as JSON snapshot."""
        rps_sein_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_sein_stage,
                "percentile_90": r.percentile_90_sein,
                "score": r.compute_export_manifest_score_sein(),
            }
            for r in self._rps_sein_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "security_interceptor", "entity": "ExportManifest", "rows": rps_sein_export_rows}, indent=2)
