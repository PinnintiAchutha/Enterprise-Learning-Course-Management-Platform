"""Enterprise LMS Reports: Performance Telemetry Collector.

Domain Code: RPS | Module: reports.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
RPS_TELEMETRY_COLLECTOR_SEED = 367
RPS_TELEMETRY_COLLECTOR_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_TELEMETRY_COLLECTOR_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsTelemetryCollectorDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.42
    percentile_90: float = 1.35
    variance_val: float = 17.0
    page_count: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_telemetry_collector_367"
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

class ReportsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Reports (RPS)."""

    def __init__(self, window_limit: int = 267):
        self.window_limit = window_limit
        self._reports_samples: Dict[str, List[float]] = defaultdict(list)
        self._reports_counters: Dict[str, int] = defaultdict(int)

    def record_accreditation_pack_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._reports_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._reports_counters[operation] += 1

    def percentiles_cohort_summary(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for CohortSummary."""
        vals = sorted(self._reports_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class ReportsTelemetryCollectorAccreditationPackRecord:
    """Performance Telemetry Collector record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_teco_stage: str = "COMPILED"
    cohort_mean_teco: float = 20.0
    rps_teco_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "teco", "accreditation_pack"])
    rps_teco_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_teco(self, weight: float = 1.27) -> float:
        """Evaluate teco weighted cohort_mean score for AccreditationPack."""
        rps_teco_accred_raw = (self.cohort_mean_teco * weight) + 2.0
        rps_teco_accred_clamped = max(18.0, min(117.0, rps_teco_accred_raw))
        return round(rps_teco_accred_clamped, 4)

    def validate_accreditation_pack_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack telemetry_collector invariants and cohort_mean bounds [18.0, 117.0]."""
        rps_teco_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_teco_accred_issues.append("RPS-teco-01: missing accreditation_pack_id")
        if self.cohort_mean_teco < 18.0 or self.cohort_mean_teco > 117.0:
            rps_teco_accred_issues.append(f"RPS-teco-01: cohort_mean={self.cohort_mean_teco} outside [18.0, 117.0]")
        if self.reports_teco_stage not in RPS_TELEMETRY_COLLECTOR_STATES:
            rps_teco_accred_issues.append(f"RPS-teco-01: invalid stage {self.reports_teco_stage}")
        return len(rps_teco_accred_issues) == 0, rps_teco_accred_issues


class ReportsTelemetryCollectorAccreditationPackProcessor:
    """Performance Telemetry Collector processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 117
    RPS_ACCREDITATION_PACK_FACTOR = 1.27

    def __init__(self):
        self._rps_teco_accred_registry: Dict[str, ReportsTelemetryCollectorAccreditationPackRecord] = {}
        self._rps_teco_accred_audit: List[str] = []

    def upsert_accreditation_pack_teco(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsTelemetryCollectorAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in telemetry_collector."""
        rps_teco_accred_rec = ReportsTelemetryCollectorAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_teco_stage=stage,
            cohort_mean_teco=float(value),
        )
        self._rps_teco_accred_registry[rec_id] = rps_teco_accred_rec
        self._rps_teco_accred_audit.append(f"RPS:teco:AccreditationPack:{rec_id}={value:.2f}")
        return rps_teco_accred_rec

    def quantiles_accreditation_pack_band(self, rps_teco_accred_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AccreditationPack cohort_mean."""
        if not rps_teco_accred_values:
            return {"entity": "AccreditationPack", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_teco_accred_sorted = sorted(round(v * self.RPS_ACCREDITATION_PACK_FACTOR + 2.0, 4) for v in rps_teco_accred_values)
        rps_teco_accred_k = len(rps_teco_accred_sorted) - 1
        rps_teco_accred_p25 = rps_teco_accred_sorted[int(0.25 * rps_teco_accred_k)]
        rps_teco_accred_p50 = rps_teco_accred_sorted[int(0.50 * rps_teco_accred_k)]
        rps_teco_accred_p90 = rps_teco_accred_sorted[int(0.90 * rps_teco_accred_k)]
        return {
            "entity": "AccreditationPack",
            "metric": "cohort_mean",
            "p25": rps_teco_accred_p25,
            "p50": rps_teco_accred_p50,
            "p90": rps_teco_accred_p90,
        }

    def filter_accreditation_pack_above_teco(self, min_cohort_mean: float = 18.0) -> List[ReportsTelemetryCollectorAccreditationPackRecord]:
        """Return AccreditationPack records in telemetry_collector where cohort_mean_teco >= threshold."""
        return [r for r in self._rps_teco_accred_registry.values() if r.cohort_mean_teco >= min_cohort_mean]

    def export_accreditation_pack_snapshot_teco(self) -> str:
        """Serialize AccreditationPack telemetry_collector registry state as JSON snapshot."""
        rps_teco_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_teco_stage,
                "cohort_mean": r.cohort_mean_teco,
                "score": r.compute_accreditation_pack_score_teco(),
            }
            for r in self._rps_teco_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "telemetry_collector", "entity": "AccreditationPack", "rows": rps_teco_accred_rows}, indent=2)

@dataclass
class ReportsTelemetryCollectorCohortSummaryRecord:
    """Performance Telemetry Collector record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_teco_stage: str = "REVIEWED"
    percentile_90_teco: float = 5.1
    rps_teco_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "teco", "cohort_summary"])
    rps_teco_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_teco(self, weight: float = 1.44) -> float:
        """Evaluate teco weighted percentile_90 score for CohortSummary."""
        rps_teco_cohort_raw = (self.percentile_90_teco * weight) + 1.1
        rps_teco_cohort_clamped = max(4.0, min(146.0, rps_teco_cohort_raw))
        return round(rps_teco_cohort_clamped, 4)

    def validate_cohort_summary_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary telemetry_collector invariants and percentile_90 bounds [4.0, 146.0]."""
        rps_teco_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_teco_cohort_issues.append("RPS-teco-02: missing cohort_summary_id")
        if self.percentile_90_teco < 4.0 or self.percentile_90_teco > 146.0:
            rps_teco_cohort_issues.append(f"RPS-teco-02: percentile_90={self.percentile_90_teco} outside [4.0, 146.0]")
        if self.reports_teco_stage not in RPS_TELEMETRY_COLLECTOR_STATES:
            rps_teco_cohort_issues.append(f"RPS-teco-02: invalid stage {self.reports_teco_stage}")
        return len(rps_teco_cohort_issues) == 0, rps_teco_cohort_issues


class ReportsTelemetryCollectorCohortSummaryProcessor:
    """Performance Telemetry Collector processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 146
    RPS_COHORT_SUMMARY_FACTOR = 1.44

    def __init__(self):
        self._rps_teco_cohort_registry: Dict[str, ReportsTelemetryCollectorCohortSummaryRecord] = {}
        self._rps_teco_cohort_audit: List[str] = []

    def upsert_cohort_summary_teco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsTelemetryCollectorCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in telemetry_collector."""
        rps_teco_cohort_rec = ReportsTelemetryCollectorCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_teco_stage=stage,
            percentile_90_teco=float(value),
        )
        self._rps_teco_cohort_registry[rec_id] = rps_teco_cohort_rec
        self._rps_teco_cohort_audit.append(f"RPS:teco:CohortSummary:{rec_id}={value:.2f}")
        return rps_teco_cohort_rec

    def audit_cohort_summary_drift(self, rps_teco_cohort_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CohortSummary threshold drift and integrity digest."""
        rps_teco_cohort_breaches = [x for x in rps_teco_cohort_obs if x < 4.0 or x > 146.0]
        rps_teco_cohort_digest_src = f"RPS:teco:CohortSummary:{len(rps_teco_cohort_obs)}:{len(rps_teco_cohort_breaches)}"
        rps_teco_cohort_digest = hashlib.sha256(rps_teco_cohort_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_teco_cohort_ratio = round(len(rps_teco_cohort_breaches) / float(len(rps_teco_cohort_obs)), 4) if rps_teco_cohort_obs else 0.0
        return {
            "entity": "CohortSummary",
            "total": len(rps_teco_cohort_obs),
            "breaches": len(rps_teco_cohort_breaches),
            "breach_ratio": rps_teco_cohort_ratio,
            "digest": rps_teco_cohort_digest,
        }

    def filter_cohort_summary_above_teco(self, min_percentile_90: float = 7.5) -> List[ReportsTelemetryCollectorCohortSummaryRecord]:
        """Return CohortSummary records in telemetry_collector where percentile_90_teco >= threshold."""
        return [r for r in self._rps_teco_cohort_registry.values() if r.percentile_90_teco >= min_percentile_90]

    def export_cohort_summary_snapshot_teco(self) -> str:
        """Serialize CohortSummary telemetry_collector registry state as JSON snapshot."""
        rps_teco_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_teco_stage,
                "percentile_90": r.percentile_90_teco,
                "score": r.compute_cohort_summary_score_teco(),
            }
            for r in self._rps_teco_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "telemetry_collector", "entity": "CohortSummary", "rows": rps_teco_cohort_rows}, indent=2)

@dataclass
class ReportsTelemetryCollectorGradeHistogramRecord:
    """Performance Telemetry Collector record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_teco_stage: str = "SIGNED"
    variance_val_teco: float = 15.2
    rps_teco_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "teco", "grade_histogram"])
    rps_teco_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_teco(self, weight: float = 1.61) -> float:
        """Evaluate teco weighted variance_val score for GradeHistogram."""
        rps_teco_grade__raw = (self.variance_val_teco * weight) + 0.2
        rps_teco_grade__clamped = max(15.0, min(175.0, rps_teco_grade__raw))
        return round(rps_teco_grade__clamped, 4)

    def validate_grade_histogram_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram telemetry_collector invariants and variance_val bounds [15.0, 175.0]."""
        rps_teco_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_teco_grade__issues.append("RPS-teco-03: missing grade_histogram_id")
        if self.variance_val_teco < 15.0 or self.variance_val_teco > 175.0:
            rps_teco_grade__issues.append(f"RPS-teco-03: variance_val={self.variance_val_teco} outside [15.0, 175.0]")
        if self.reports_teco_stage not in RPS_TELEMETRY_COLLECTOR_STATES:
            rps_teco_grade__issues.append(f"RPS-teco-03: invalid stage {self.reports_teco_stage}")
        return len(rps_teco_grade__issues) == 0, rps_teco_grade__issues


class ReportsTelemetryCollectorGradeHistogramProcessor:
    """Performance Telemetry Collector processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 175
    RPS_GRADE_HISTOGRAM_FACTOR = 1.61

    def __init__(self):
        self._rps_teco_grade__registry: Dict[str, ReportsTelemetryCollectorGradeHistogramRecord] = {}
        self._rps_teco_grade__audit: List[str] = []

    def upsert_grade_histogram_teco(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsTelemetryCollectorGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in telemetry_collector."""
        rps_teco_grade__rec = ReportsTelemetryCollectorGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_teco_stage=stage,
            variance_val_teco=float(value),
        )
        self._rps_teco_grade__registry[rec_id] = rps_teco_grade__rec
        self._rps_teco_grade__audit.append(f"RPS:teco:GradeHistogram:{rec_id}={value:.2f}")
        return rps_teco_grade__rec

    def entropy_grade_histogram_buckets(self, rps_teco_grade__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for GradeHistogram."""
        if not rps_teco_grade__points:
            return {"entity": "GradeHistogram", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        rps_teco_grade__lo, rps_teco_grade__hi = min(rps_teco_grade__points), max(rps_teco_grade__points)
        rps_teco_grade__span = (rps_teco_grade__hi - rps_teco_grade__lo) or 1.0
        rps_teco_grade__hist = [0] * bins
        for rps_teco_grade__p in rps_teco_grade__points:
            rps_teco_grade__bi = min(bins - 1, int(((rps_teco_grade__p - rps_teco_grade__lo) / rps_teco_grade__span) * bins))
            rps_teco_grade__hist[rps_teco_grade__bi] += 1
        rps_teco_grade__tot = float(len(rps_teco_grade__points))
        rps_teco_grade__ent = -sum((c / rps_teco_grade__tot) * math.log2(c / rps_teco_grade__tot) for c in rps_teco_grade__hist if c > 0)
        return {
            "entity": "GradeHistogram",
            "bins": rps_teco_grade__hist,
            "entropy": round(rps_teco_grade__ent, 4),
        }

    def filter_grade_histogram_above_teco(self, min_variance_val: float = 22.0) -> List[ReportsTelemetryCollectorGradeHistogramRecord]:
        """Return GradeHistogram records in telemetry_collector where variance_val_teco >= threshold."""
        return [r for r in self._rps_teco_grade__registry.values() if r.variance_val_teco >= min_variance_val]

    def export_grade_histogram_snapshot_teco(self) -> str:
        """Serialize GradeHistogram telemetry_collector registry state as JSON snapshot."""
        rps_teco_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_teco_stage,
                "variance_val": r.variance_val_teco,
                "score": r.compute_grade_histogram_score_teco(),
            }
            for r in self._rps_teco_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "telemetry_collector", "entity": "GradeHistogram", "rows": rps_teco_grade__rows}, indent=2)

@dataclass
class ReportsTelemetryCollectorAuditDigestRecord:
    """Performance Telemetry Collector record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_teco_stage: str = "DISTRIBUTED"
    page_count_teco: float = 5.0
    rps_teco_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "teco", "audit_digest"])
    rps_teco_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_teco(self, weight: float = 1.78) -> float:
        """Evaluate teco weighted page_count score for AuditDigest."""
        rps_teco_audit__raw = (self.page_count_teco * weight) + 4.0
        rps_teco_audit__clamped = max(1.0, min(54.0, rps_teco_audit__raw))
        return round(rps_teco_audit__clamped, 4)

    def validate_audit_digest_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest telemetry_collector invariants and page_count bounds [1.0, 54.0]."""
        rps_teco_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_teco_audit__issues.append("RPS-teco-04: missing audit_digest_id")
        if self.page_count_teco < 1.0 or self.page_count_teco > 54.0:
            rps_teco_audit__issues.append(f"RPS-teco-04: page_count={self.page_count_teco} outside [1.0, 54.0]")
        if self.reports_teco_stage not in RPS_TELEMETRY_COLLECTOR_STATES:
            rps_teco_audit__issues.append(f"RPS-teco-04: invalid stage {self.reports_teco_stage}")
        return len(rps_teco_audit__issues) == 0, rps_teco_audit__issues


class ReportsTelemetryCollectorAuditDigestProcessor:
    """Performance Telemetry Collector processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 54
    RPS_AUDIT_DIGEST_FACTOR = 1.78

    def __init__(self):
        self._rps_teco_audit__registry: Dict[str, ReportsTelemetryCollectorAuditDigestRecord] = {}
        self._rps_teco_audit__audit: List[str] = []

    def upsert_audit_digest_teco(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsTelemetryCollectorAuditDigestRecord:
        """Create or update AuditDigest record with page_count in telemetry_collector."""
        rps_teco_audit__rec = ReportsTelemetryCollectorAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_teco_stage=stage,
            page_count_teco=float(value),
        )
        self._rps_teco_audit__registry[rec_id] = rps_teco_audit__rec
        self._rps_teco_audit__audit.append(f"RPS:teco:AuditDigest:{rec_id}={value:.2f}")
        return rps_teco_audit__rec

    def evaluate_audit_digest_cohort(self, rps_teco_audit__samples: List[float]) -> Dict[str, Any]:
        """Compute AuditDigest cohort dispersion and z-score outlier count."""
        if not rps_teco_audit__samples:
            return {"entity": "AuditDigest", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        rps_teco_audit__scaled = [round((v * self.RPS_AUDIT_DIGEST_FACTOR) + 4.0, 4) for v in rps_teco_audit__samples]
        rps_teco_audit__n = len(rps_teco_audit__scaled)
        rps_teco_audit__mean = sum(rps_teco_audit__scaled) / float(rps_teco_audit__n)
        rps_teco_audit__var = sum((x - rps_teco_audit__mean) ** 2 for x in rps_teco_audit__scaled) / float(rps_teco_audit__n)
        rps_teco_audit__std = math.sqrt(rps_teco_audit__var) or 1e-6
        rps_teco_audit__outliers = sum(1 for x in rps_teco_audit__scaled if abs(x - rps_teco_audit__mean) > 2.0 * rps_teco_audit__std)
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "count": rps_teco_audit__n,
            "mean": round(rps_teco_audit__mean, 4),
            "std_dev": round(rps_teco_audit__std, 4),
            "outliers": rps_teco_audit__outliers,
        }

    def filter_audit_digest_above_teco(self, min_page_count: float = 11.5) -> List[ReportsTelemetryCollectorAuditDigestRecord]:
        """Return AuditDigest records in telemetry_collector where page_count_teco >= threshold."""
        return [r for r in self._rps_teco_audit__registry.values() if r.page_count_teco >= min_page_count]

    def export_audit_digest_snapshot_teco(self) -> str:
        """Serialize AuditDigest telemetry_collector registry state as JSON snapshot."""
        rps_teco_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_teco_stage,
                "page_count": r.page_count_teco,
                "score": r.compute_audit_digest_score_teco(),
            }
            for r in self._rps_teco_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "telemetry_collector", "entity": "AuditDigest", "rows": rps_teco_audit__rows}, indent=2)

@dataclass
class ReportsTelemetryCollectorDeanBriefingRecord:
    """Performance Telemetry Collector record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_teco_stage: str = "COMPILED"
    cohort_mean_teco: float = 15.1
    rps_teco_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "teco", "dean_briefing"])
    rps_teco_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_teco(self, weight: float = 1.1) -> float:
        """Evaluate teco weighted cohort_mean score for DeanBriefing."""
        rps_teco_dean_b_raw = (self.cohort_mean_teco * weight) + 3.1
        rps_teco_dean_b_clamped = max(12.0, min(83.0, rps_teco_dean_b_raw))
        return round(rps_teco_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing telemetry_collector invariants and cohort_mean bounds [12.0, 83.0]."""
        rps_teco_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_teco_dean_b_issues.append("RPS-teco-05: missing dean_briefing_id")
        if self.cohort_mean_teco < 12.0 or self.cohort_mean_teco > 83.0:
            rps_teco_dean_b_issues.append(f"RPS-teco-05: cohort_mean={self.cohort_mean_teco} outside [12.0, 83.0]")
        if self.reports_teco_stage not in RPS_TELEMETRY_COLLECTOR_STATES:
            rps_teco_dean_b_issues.append(f"RPS-teco-05: invalid stage {self.reports_teco_stage}")
        return len(rps_teco_dean_b_issues) == 0, rps_teco_dean_b_issues


class ReportsTelemetryCollectorDeanBriefingProcessor:
    """Performance Telemetry Collector processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 83
    RPS_DEAN_BRIEFING_FACTOR = 1.1

    def __init__(self):
        self._rps_teco_dean_b_registry: Dict[str, ReportsTelemetryCollectorDeanBriefingRecord] = {}
        self._rps_teco_dean_b_audit: List[str] = []

    def upsert_dean_briefing_teco(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsTelemetryCollectorDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in telemetry_collector."""
        rps_teco_dean_b_rec = ReportsTelemetryCollectorDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_teco_stage=stage,
            cohort_mean_teco=float(value),
        )
        self._rps_teco_dean_b_registry[rec_id] = rps_teco_dean_b_rec
        self._rps_teco_dean_b_audit.append(f"RPS:teco:DeanBriefing:{rec_id}={value:.2f}")
        return rps_teco_dean_b_rec

    def smooth_dean_briefing_series(self, rps_teco_dean_b_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over DeanBriefing cohort_mean time series."""
        if not rps_teco_dean_b_series:
            return {"entity": "DeanBriefing", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        rps_teco_dean_b_ema = rps_teco_dean_b_series[0] * self.RPS_DEAN_BRIEFING_FACTOR
        rps_teco_dean_b_prev = rps_teco_dean_b_ema
        for rps_teco_dean_b_pt in rps_teco_dean_b_series[1:]:
            rps_teco_dean_b_prev = rps_teco_dean_b_ema
            rps_teco_dean_b_adj = (rps_teco_dean_b_pt * self.RPS_DEAN_BRIEFING_FACTOR) + 3.1
            rps_teco_dean_b_ema = (alpha * rps_teco_dean_b_adj) + ((1.0 - alpha) * rps_teco_dean_b_ema)
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "ema": round(rps_teco_dean_b_ema, 4),
            "slope": round(rps_teco_dean_b_ema - rps_teco_dean_b_prev, 4),
        }

    def filter_dean_briefing_above_teco(self, min_cohort_mean: float = 26.0) -> List[ReportsTelemetryCollectorDeanBriefingRecord]:
        """Return DeanBriefing records in telemetry_collector where cohort_mean_teco >= threshold."""
        return [r for r in self._rps_teco_dean_b_registry.values() if r.cohort_mean_teco >= min_cohort_mean]

    def export_dean_briefing_snapshot_teco(self) -> str:
        """Serialize DeanBriefing telemetry_collector registry state as JSON snapshot."""
        rps_teco_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_teco_stage,
                "cohort_mean": r.cohort_mean_teco,
                "score": r.compute_dean_briefing_score_teco(),
            }
            for r in self._rps_teco_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "telemetry_collector", "entity": "DeanBriefing", "rows": rps_teco_dean_b_rows}, indent=2)

@dataclass
class ReportsTelemetryCollectorExportManifestRecord:
    """Performance Telemetry Collector record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_teco_stage: str = "REVIEWED"
    percentile_90_teco: float = 25.2
    rps_teco_export_tags: List[str] = field(default_factory=lambda: ["RPS", "teco", "export_manifest"])
    rps_teco_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_teco(self, weight: float = 1.27) -> float:
        """Evaluate teco weighted percentile_90 score for ExportManifest."""
        rps_teco_export_raw = (self.percentile_90_teco * weight) + 2.2
        rps_teco_export_clamped = max(23.0, min(112.0, rps_teco_export_raw))
        return round(rps_teco_export_clamped, 4)

    def validate_export_manifest_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest telemetry_collector invariants and percentile_90 bounds [23.0, 112.0]."""
        rps_teco_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_teco_export_issues.append("RPS-teco-06: missing export_manifest_id")
        if self.percentile_90_teco < 23.0 or self.percentile_90_teco > 112.0:
            rps_teco_export_issues.append(f"RPS-teco-06: percentile_90={self.percentile_90_teco} outside [23.0, 112.0]")
        if self.reports_teco_stage not in RPS_TELEMETRY_COLLECTOR_STATES:
            rps_teco_export_issues.append(f"RPS-teco-06: invalid stage {self.reports_teco_stage}")
        return len(rps_teco_export_issues) == 0, rps_teco_export_issues


class ReportsTelemetryCollectorExportManifestProcessor:
    """Performance Telemetry Collector processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 112
    RPS_EXPORT_MANIFEST_FACTOR = 1.27

    def __init__(self):
        self._rps_teco_export_registry: Dict[str, ReportsTelemetryCollectorExportManifestRecord] = {}
        self._rps_teco_export_audit: List[str] = []

    def upsert_export_manifest_teco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsTelemetryCollectorExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in telemetry_collector."""
        rps_teco_export_rec = ReportsTelemetryCollectorExportManifestRecord(
            export_manifest_id=rec_id,
            reports_teco_stage=stage,
            percentile_90_teco=float(value),
        )
        self._rps_teco_export_registry[rec_id] = rps_teco_export_rec
        self._rps_teco_export_audit.append(f"RPS:teco:ExportManifest:{rec_id}={value:.2f}")
        return rps_teco_export_rec

    def quantiles_export_manifest_band(self, rps_teco_export_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExportManifest percentile_90."""
        if not rps_teco_export_values:
            return {"entity": "ExportManifest", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_teco_export_sorted = sorted(round(v * self.RPS_EXPORT_MANIFEST_FACTOR + 2.2, 4) for v in rps_teco_export_values)
        rps_teco_export_k = len(rps_teco_export_sorted) - 1
        rps_teco_export_p25 = rps_teco_export_sorted[int(0.25 * rps_teco_export_k)]
        rps_teco_export_p50 = rps_teco_export_sorted[int(0.50 * rps_teco_export_k)]
        rps_teco_export_p90 = rps_teco_export_sorted[int(0.90 * rps_teco_export_k)]
        return {
            "entity": "ExportManifest",
            "metric": "percentile_90",
            "p25": rps_teco_export_p25,
            "p50": rps_teco_export_p50,
            "p90": rps_teco_export_p90,
        }

    def filter_export_manifest_above_teco(self, min_percentile_90: float = 40.5) -> List[ReportsTelemetryCollectorExportManifestRecord]:
        """Return ExportManifest records in telemetry_collector where percentile_90_teco >= threshold."""
        return [r for r in self._rps_teco_export_registry.values() if r.percentile_90_teco >= min_percentile_90]

    def export_export_manifest_snapshot_teco(self) -> str:
        """Serialize ExportManifest telemetry_collector registry state as JSON snapshot."""
        rps_teco_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_teco_stage,
                "percentile_90": r.percentile_90_teco,
                "score": r.compute_export_manifest_score_teco(),
            }
            for r in self._rps_teco_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "telemetry_collector", "entity": "ExportManifest", "rows": rps_teco_export_rows}, indent=2)
