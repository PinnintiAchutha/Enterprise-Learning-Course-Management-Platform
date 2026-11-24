"""Enterprise LMS Reports: Business Intelligence Data Connector.

Domain Code: RPS | Module: reports.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_BI_CONNECTOR_VERSION = "2.6.9"
RPS_BI_CONNECTOR_SEED = 409
RPS_BI_CONNECTOR_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_BI_CONNECTOR_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsBiConnectorDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.34
    percentile_90: float = 1.95
    variance_val: float = 59.0
    page_count: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_bi_connector_409"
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

class ReportsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Reports (RPS)."""

    def __init__(self, capacity: int = 109):
        self.capacity = capacity
        self._reports_bi_connector_items: Dict[str, ReportsBiConnectorDescriptor] = {}
        self._reports_bi_connector_events: List[str] = []

    def register_accreditation_pack_rps(self, item: ReportsBiConnectorDescriptor) -> ReportsBiConnectorDescriptor:
        """Register AccreditationPack descriptor inside Reports bi_connector."""
        uid = item.reports_uid
        self._reports_bi_connector_items[uid] = item
        self._reports_bi_connector_events.append(f"RPS:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_cohort_summary_rps(self) -> Dict[str, Any]:
        """Summarize cohort_mean and percentile_90 across registered CohortSummary records."""
        items = list(self._reports_bi_connector_items.values())
        if not items:
            return {"domain": "reports", "archetype": "bi_connector", "count": 0, "cohort_mean_avg": 0.0}
        avg_m0 = sum(getattr(it, "cohort_mean", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "percentile_90", 0.0) for it in items) / len(items)
        return {
            "domain": "reports",
            "archetype": "bi_connector",
            "count": len(items),
            "cohort_mean_avg": round(avg_m0, 4),
            "percentile_90_avg": round(avg_m1, 4),
        }

@dataclass
class ReportsBiConnectorAccreditationPackRecord:
    """Business Intelligence Data Connector record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_bico_stage: str = "COMPILED"
    cohort_mean_bico: float = 10.5
    rps_bico_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "bico", "accreditation_pack"])
    rps_bico_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_bico(self, weight: float = 1.69) -> float:
        """Evaluate bico weighted cohort_mean score for AccreditationPack."""
        rps_bico_accred_raw = (self.cohort_mean_bico * weight) + 0.5
        rps_bico_accred_clamped = max(10.0, min(159.0, rps_bico_accred_raw))
        return round(rps_bico_accred_clamped, 4)

    def validate_accreditation_pack_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack bi_connector invariants and cohort_mean bounds [10.0, 159.0]."""
        rps_bico_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_bico_accred_issues.append("RPS-bico-01: missing accreditation_pack_id")
        if self.cohort_mean_bico < 10.0 or self.cohort_mean_bico > 159.0:
            rps_bico_accred_issues.append(f"RPS-bico-01: cohort_mean={self.cohort_mean_bico} outside [10.0, 159.0]")
        if self.reports_bico_stage not in RPS_BI_CONNECTOR_STATES:
            rps_bico_accred_issues.append(f"RPS-bico-01: invalid stage {self.reports_bico_stage}")
        return len(rps_bico_accred_issues) == 0, rps_bico_accred_issues


class ReportsBiConnectorAccreditationPackProcessor:
    """Business Intelligence Data Connector processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 159
    RPS_ACCREDITATION_PACK_FACTOR = 1.69

    def __init__(self):
        self._rps_bico_accred_registry: Dict[str, ReportsBiConnectorAccreditationPackRecord] = {}
        self._rps_bico_accred_audit: List[str] = []

    def upsert_accreditation_pack_bico(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsBiConnectorAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in bi_connector."""
        rps_bico_accred_rec = ReportsBiConnectorAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_bico_stage=stage,
            cohort_mean_bico=float(value),
        )
        self._rps_bico_accred_registry[rec_id] = rps_bico_accred_rec
        self._rps_bico_accred_audit.append(f"RPS:bico:AccreditationPack:{rec_id}={value:.2f}")
        return rps_bico_accred_rec

    def audit_accreditation_pack_drift(self, rps_bico_accred_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccreditationPack threshold drift and integrity digest."""
        rps_bico_accred_breaches = [x for x in rps_bico_accred_obs if x < 10.0 or x > 159.0]
        rps_bico_accred_digest_src = f"RPS:bico:AccreditationPack:{len(rps_bico_accred_obs)}:{len(rps_bico_accred_breaches)}"
        rps_bico_accred_digest = hashlib.sha256(rps_bico_accred_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_bico_accred_ratio = round(len(rps_bico_accred_breaches) / float(len(rps_bico_accred_obs)), 4) if rps_bico_accred_obs else 0.0
        return {
            "entity": "AccreditationPack",
            "total": len(rps_bico_accred_obs),
            "breaches": len(rps_bico_accred_breaches),
            "breach_ratio": rps_bico_accred_ratio,
            "digest": rps_bico_accred_digest,
        }

    def filter_accreditation_pack_above_bico(self, min_cohort_mean: float = 10.0) -> List[ReportsBiConnectorAccreditationPackRecord]:
        """Return AccreditationPack records in bi_connector where cohort_mean_bico >= threshold."""
        return [r for r in self._rps_bico_accred_registry.values() if r.cohort_mean_bico >= min_cohort_mean]

    def export_accreditation_pack_snapshot_bico(self) -> str:
        """Serialize AccreditationPack bi_connector registry state as JSON snapshot."""
        rps_bico_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_bico_stage,
                "cohort_mean": r.cohort_mean_bico,
                "score": r.compute_accreditation_pack_score_bico(),
            }
            for r in self._rps_bico_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "bi_connector", "entity": "AccreditationPack", "rows": rps_bico_accred_rows}, indent=2)

@dataclass
class ReportsBiConnectorCohortSummaryRecord:
    """Business Intelligence Data Connector record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_bico_stage: str = "REVIEWED"
    percentile_90_bico: float = 24.8
    rps_bico_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "bico", "cohort_summary"])
    rps_bico_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_bico(self, weight: float = 1.01) -> float:
        """Evaluate bico weighted percentile_90 score for CohortSummary."""
        rps_bico_cohort_raw = (self.percentile_90_bico * weight) + 3.8
        rps_bico_cohort_clamped = max(21.0, min(188.0, rps_bico_cohort_raw))
        return round(rps_bico_cohort_clamped, 4)

    def validate_cohort_summary_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary bi_connector invariants and percentile_90 bounds [21.0, 188.0]."""
        rps_bico_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_bico_cohort_issues.append("RPS-bico-02: missing cohort_summary_id")
        if self.percentile_90_bico < 21.0 or self.percentile_90_bico > 188.0:
            rps_bico_cohort_issues.append(f"RPS-bico-02: percentile_90={self.percentile_90_bico} outside [21.0, 188.0]")
        if self.reports_bico_stage not in RPS_BI_CONNECTOR_STATES:
            rps_bico_cohort_issues.append(f"RPS-bico-02: invalid stage {self.reports_bico_stage}")
        return len(rps_bico_cohort_issues) == 0, rps_bico_cohort_issues


class ReportsBiConnectorCohortSummaryProcessor:
    """Business Intelligence Data Connector processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 188
    RPS_COHORT_SUMMARY_FACTOR = 1.01

    def __init__(self):
        self._rps_bico_cohort_registry: Dict[str, ReportsBiConnectorCohortSummaryRecord] = {}
        self._rps_bico_cohort_audit: List[str] = []

    def upsert_cohort_summary_bico(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsBiConnectorCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in bi_connector."""
        rps_bico_cohort_rec = ReportsBiConnectorCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_bico_stage=stage,
            percentile_90_bico=float(value),
        )
        self._rps_bico_cohort_registry[rec_id] = rps_bico_cohort_rec
        self._rps_bico_cohort_audit.append(f"RPS:bico:CohortSummary:{rec_id}={value:.2f}")
        return rps_bico_cohort_rec

    def entropy_cohort_summary_buckets(self, rps_bico_cohort_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CohortSummary."""
        if not rps_bico_cohort_points:
            return {"entity": "CohortSummary", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        rps_bico_cohort_lo, rps_bico_cohort_hi = min(rps_bico_cohort_points), max(rps_bico_cohort_points)
        rps_bico_cohort_span = (rps_bico_cohort_hi - rps_bico_cohort_lo) or 1.0
        rps_bico_cohort_hist = [0] * bins
        for rps_bico_cohort_p in rps_bico_cohort_points:
            rps_bico_cohort_bi = min(bins - 1, int(((rps_bico_cohort_p - rps_bico_cohort_lo) / rps_bico_cohort_span) * bins))
            rps_bico_cohort_hist[rps_bico_cohort_bi] += 1
        rps_bico_cohort_tot = float(len(rps_bico_cohort_points))
        rps_bico_cohort_ent = -sum((c / rps_bico_cohort_tot) * math.log2(c / rps_bico_cohort_tot) for c in rps_bico_cohort_hist if c > 0)
        return {
            "entity": "CohortSummary",
            "bins": rps_bico_cohort_hist,
            "entropy": round(rps_bico_cohort_ent, 4),
        }

    def filter_cohort_summary_above_bico(self, min_percentile_90: float = 24.5) -> List[ReportsBiConnectorCohortSummaryRecord]:
        """Return CohortSummary records in bi_connector where percentile_90_bico >= threshold."""
        return [r for r in self._rps_bico_cohort_registry.values() if r.percentile_90_bico >= min_percentile_90]

    def export_cohort_summary_snapshot_bico(self) -> str:
        """Serialize CohortSummary bi_connector registry state as JSON snapshot."""
        rps_bico_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_bico_stage,
                "percentile_90": r.percentile_90_bico,
                "score": r.compute_cohort_summary_score_bico(),
            }
            for r in self._rps_bico_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "bi_connector", "entity": "CohortSummary", "rows": rps_bico_cohort_rows}, indent=2)

@dataclass
class ReportsBiConnectorGradeHistogramRecord:
    """Business Intelligence Data Connector record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_bico_stage: str = "SIGNED"
    variance_val_bico: float = 9.4
    rps_bico_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "bico", "grade_histogram"])
    rps_bico_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_bico(self, weight: float = 1.18) -> float:
        """Evaluate bico weighted variance_val score for GradeHistogram."""
        rps_bico_grade__raw = (self.variance_val_bico * weight) + 2.4
        rps_bico_grade__clamped = max(7.0, min(67.0, rps_bico_grade__raw))
        return round(rps_bico_grade__clamped, 4)

    def validate_grade_histogram_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram bi_connector invariants and variance_val bounds [7.0, 67.0]."""
        rps_bico_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_bico_grade__issues.append("RPS-bico-03: missing grade_histogram_id")
        if self.variance_val_bico < 7.0 or self.variance_val_bico > 67.0:
            rps_bico_grade__issues.append(f"RPS-bico-03: variance_val={self.variance_val_bico} outside [7.0, 67.0]")
        if self.reports_bico_stage not in RPS_BI_CONNECTOR_STATES:
            rps_bico_grade__issues.append(f"RPS-bico-03: invalid stage {self.reports_bico_stage}")
        return len(rps_bico_grade__issues) == 0, rps_bico_grade__issues


class ReportsBiConnectorGradeHistogramProcessor:
    """Business Intelligence Data Connector processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 67
    RPS_GRADE_HISTOGRAM_FACTOR = 1.18

    def __init__(self):
        self._rps_bico_grade__registry: Dict[str, ReportsBiConnectorGradeHistogramRecord] = {}
        self._rps_bico_grade__audit: List[str] = []

    def upsert_grade_histogram_bico(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsBiConnectorGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in bi_connector."""
        rps_bico_grade__rec = ReportsBiConnectorGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_bico_stage=stage,
            variance_val_bico=float(value),
        )
        self._rps_bico_grade__registry[rec_id] = rps_bico_grade__rec
        self._rps_bico_grade__audit.append(f"RPS:bico:GradeHistogram:{rec_id}={value:.2f}")
        return rps_bico_grade__rec

    def evaluate_grade_histogram_cohort(self, rps_bico_grade__samples: List[float]) -> Dict[str, Any]:
        """Compute GradeHistogram cohort dispersion and z-score outlier count."""
        if not rps_bico_grade__samples:
            return {"entity": "GradeHistogram", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        rps_bico_grade__scaled = [round((v * self.RPS_GRADE_HISTOGRAM_FACTOR) + 2.4, 4) for v in rps_bico_grade__samples]
        rps_bico_grade__n = len(rps_bico_grade__scaled)
        rps_bico_grade__mean = sum(rps_bico_grade__scaled) / float(rps_bico_grade__n)
        rps_bico_grade__var = sum((x - rps_bico_grade__mean) ** 2 for x in rps_bico_grade__scaled) / float(rps_bico_grade__n)
        rps_bico_grade__std = math.sqrt(rps_bico_grade__var) or 1e-6
        rps_bico_grade__outliers = sum(1 for x in rps_bico_grade__scaled if abs(x - rps_bico_grade__mean) > 2.0 * rps_bico_grade__std)
        return {
            "entity": "GradeHistogram",
            "metric": "variance_val",
            "count": rps_bico_grade__n,
            "mean": round(rps_bico_grade__mean, 4),
            "std_dev": round(rps_bico_grade__std, 4),
            "outliers": rps_bico_grade__outliers,
        }

    def filter_grade_histogram_above_bico(self, min_variance_val: float = 14.0) -> List[ReportsBiConnectorGradeHistogramRecord]:
        """Return GradeHistogram records in bi_connector where variance_val_bico >= threshold."""
        return [r for r in self._rps_bico_grade__registry.values() if r.variance_val_bico >= min_variance_val]

    def export_grade_histogram_snapshot_bico(self) -> str:
        """Serialize GradeHistogram bi_connector registry state as JSON snapshot."""
        rps_bico_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_bico_stage,
                "variance_val": r.variance_val_bico,
                "score": r.compute_grade_histogram_score_bico(),
            }
            for r in self._rps_bico_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "bi_connector", "entity": "GradeHistogram", "rows": rps_bico_grade__rows}, indent=2)

@dataclass
class ReportsBiConnectorAuditDigestRecord:
    """Business Intelligence Data Connector record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_bico_stage: str = "DISTRIBUTED"
    page_count_bico: float = 19.0
    rps_bico_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "bico", "audit_digest"])
    rps_bico_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_bico(self, weight: float = 1.35) -> float:
        """Evaluate bico weighted page_count score for AuditDigest."""
        rps_bico_audit__raw = (self.page_count_bico * weight) + 1.0
        rps_bico_audit__clamped = max(18.0, min(96.0, rps_bico_audit__raw))
        return round(rps_bico_audit__clamped, 4)

    def validate_audit_digest_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest bi_connector invariants and page_count bounds [18.0, 96.0]."""
        rps_bico_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_bico_audit__issues.append("RPS-bico-04: missing audit_digest_id")
        if self.page_count_bico < 18.0 or self.page_count_bico > 96.0:
            rps_bico_audit__issues.append(f"RPS-bico-04: page_count={self.page_count_bico} outside [18.0, 96.0]")
        if self.reports_bico_stage not in RPS_BI_CONNECTOR_STATES:
            rps_bico_audit__issues.append(f"RPS-bico-04: invalid stage {self.reports_bico_stage}")
        return len(rps_bico_audit__issues) == 0, rps_bico_audit__issues


class ReportsBiConnectorAuditDigestProcessor:
    """Business Intelligence Data Connector processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 96
    RPS_AUDIT_DIGEST_FACTOR = 1.35

    def __init__(self):
        self._rps_bico_audit__registry: Dict[str, ReportsBiConnectorAuditDigestRecord] = {}
        self._rps_bico_audit__audit: List[str] = []

    def upsert_audit_digest_bico(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsBiConnectorAuditDigestRecord:
        """Create or update AuditDigest record with page_count in bi_connector."""
        rps_bico_audit__rec = ReportsBiConnectorAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_bico_stage=stage,
            page_count_bico=float(value),
        )
        self._rps_bico_audit__registry[rec_id] = rps_bico_audit__rec
        self._rps_bico_audit__audit.append(f"RPS:bico:AuditDigest:{rec_id}={value:.2f}")
        return rps_bico_audit__rec

    def smooth_audit_digest_series(self, rps_bico_audit__series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over AuditDigest page_count time series."""
        if not rps_bico_audit__series:
            return {"entity": "AuditDigest", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        rps_bico_audit__ema = rps_bico_audit__series[0] * self.RPS_AUDIT_DIGEST_FACTOR
        rps_bico_audit__prev = rps_bico_audit__ema
        for rps_bico_audit__pt in rps_bico_audit__series[1:]:
            rps_bico_audit__prev = rps_bico_audit__ema
            rps_bico_audit__adj = (rps_bico_audit__pt * self.RPS_AUDIT_DIGEST_FACTOR) + 1.0
            rps_bico_audit__ema = (alpha * rps_bico_audit__adj) + ((1.0 - alpha) * rps_bico_audit__ema)
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "ema": round(rps_bico_audit__ema, 4),
            "slope": round(rps_bico_audit__ema - rps_bico_audit__prev, 4),
        }

    def filter_audit_digest_above_bico(self, min_page_count: float = 28.5) -> List[ReportsBiConnectorAuditDigestRecord]:
        """Return AuditDigest records in bi_connector where page_count_bico >= threshold."""
        return [r for r in self._rps_bico_audit__registry.values() if r.page_count_bico >= min_page_count]

    def export_audit_digest_snapshot_bico(self) -> str:
        """Serialize AuditDigest bi_connector registry state as JSON snapshot."""
        rps_bico_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_bico_stage,
                "page_count": r.page_count_bico,
                "score": r.compute_audit_digest_score_bico(),
            }
            for r in self._rps_bico_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "bi_connector", "entity": "AuditDigest", "rows": rps_bico_audit__rows}, indent=2)

@dataclass
class ReportsBiConnectorDeanBriefingRecord:
    """Business Intelligence Data Connector record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_bico_stage: str = "COMPILED"
    cohort_mean_bico: float = 8.3
    rps_bico_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "bico", "dean_briefing"])
    rps_bico_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_bico(self, weight: float = 1.52) -> float:
        """Evaluate bico weighted cohort_mean score for DeanBriefing."""
        rps_bico_dean_b_raw = (self.cohort_mean_bico * weight) + 4.3
        rps_bico_dean_b_clamped = max(4.0, min(125.0, rps_bico_dean_b_raw))
        return round(rps_bico_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing bi_connector invariants and cohort_mean bounds [4.0, 125.0]."""
        rps_bico_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_bico_dean_b_issues.append("RPS-bico-05: missing dean_briefing_id")
        if self.cohort_mean_bico < 4.0 or self.cohort_mean_bico > 125.0:
            rps_bico_dean_b_issues.append(f"RPS-bico-05: cohort_mean={self.cohort_mean_bico} outside [4.0, 125.0]")
        if self.reports_bico_stage not in RPS_BI_CONNECTOR_STATES:
            rps_bico_dean_b_issues.append(f"RPS-bico-05: invalid stage {self.reports_bico_stage}")
        return len(rps_bico_dean_b_issues) == 0, rps_bico_dean_b_issues


class ReportsBiConnectorDeanBriefingProcessor:
    """Business Intelligence Data Connector processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 125
    RPS_DEAN_BRIEFING_FACTOR = 1.52

    def __init__(self):
        self._rps_bico_dean_b_registry: Dict[str, ReportsBiConnectorDeanBriefingRecord] = {}
        self._rps_bico_dean_b_audit: List[str] = []

    def upsert_dean_briefing_bico(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsBiConnectorDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in bi_connector."""
        rps_bico_dean_b_rec = ReportsBiConnectorDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_bico_stage=stage,
            cohort_mean_bico=float(value),
        )
        self._rps_bico_dean_b_registry[rec_id] = rps_bico_dean_b_rec
        self._rps_bico_dean_b_audit.append(f"RPS:bico:DeanBriefing:{rec_id}={value:.2f}")
        return rps_bico_dean_b_rec

    def quantiles_dean_briefing_band(self, rps_bico_dean_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeanBriefing cohort_mean."""
        if not rps_bico_dean_b_values:
            return {"entity": "DeanBriefing", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_bico_dean_b_sorted = sorted(round(v * self.RPS_DEAN_BRIEFING_FACTOR + 4.3, 4) for v in rps_bico_dean_b_values)
        rps_bico_dean_b_k = len(rps_bico_dean_b_sorted) - 1
        rps_bico_dean_b_p25 = rps_bico_dean_b_sorted[int(0.25 * rps_bico_dean_b_k)]
        rps_bico_dean_b_p50 = rps_bico_dean_b_sorted[int(0.50 * rps_bico_dean_b_k)]
        rps_bico_dean_b_p90 = rps_bico_dean_b_sorted[int(0.90 * rps_bico_dean_b_k)]
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "p25": rps_bico_dean_b_p25,
            "p50": rps_bico_dean_b_p50,
            "p90": rps_bico_dean_b_p90,
        }

    def filter_dean_briefing_above_bico(self, min_cohort_mean: float = 18.0) -> List[ReportsBiConnectorDeanBriefingRecord]:
        """Return DeanBriefing records in bi_connector where cohort_mean_bico >= threshold."""
        return [r for r in self._rps_bico_dean_b_registry.values() if r.cohort_mean_bico >= min_cohort_mean]

    def export_dean_briefing_snapshot_bico(self) -> str:
        """Serialize DeanBriefing bi_connector registry state as JSON snapshot."""
        rps_bico_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_bico_stage,
                "cohort_mean": r.cohort_mean_bico,
                "score": r.compute_dean_briefing_score_bico(),
            }
            for r in self._rps_bico_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "bi_connector", "entity": "DeanBriefing", "rows": rps_bico_dean_b_rows}, indent=2)

@dataclass
class ReportsBiConnectorExportManifestRecord:
    """Business Intelligence Data Connector record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_bico_stage: str = "REVIEWED"
    percentile_90_bico: float = 17.9
    rps_bico_export_tags: List[str] = field(default_factory=lambda: ["RPS", "bico", "export_manifest"])
    rps_bico_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_bico(self, weight: float = 1.69) -> float:
        """Evaluate bico weighted percentile_90 score for ExportManifest."""
        rps_bico_export_raw = (self.percentile_90_bico * weight) + 2.9
        rps_bico_export_clamped = max(15.0, min(154.0, rps_bico_export_raw))
        return round(rps_bico_export_clamped, 4)

    def validate_export_manifest_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest bi_connector invariants and percentile_90 bounds [15.0, 154.0]."""
        rps_bico_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_bico_export_issues.append("RPS-bico-06: missing export_manifest_id")
        if self.percentile_90_bico < 15.0 or self.percentile_90_bico > 154.0:
            rps_bico_export_issues.append(f"RPS-bico-06: percentile_90={self.percentile_90_bico} outside [15.0, 154.0]")
        if self.reports_bico_stage not in RPS_BI_CONNECTOR_STATES:
            rps_bico_export_issues.append(f"RPS-bico-06: invalid stage {self.reports_bico_stage}")
        return len(rps_bico_export_issues) == 0, rps_bico_export_issues


class ReportsBiConnectorExportManifestProcessor:
    """Business Intelligence Data Connector processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 154
    RPS_EXPORT_MANIFEST_FACTOR = 1.69

    def __init__(self):
        self._rps_bico_export_registry: Dict[str, ReportsBiConnectorExportManifestRecord] = {}
        self._rps_bico_export_audit: List[str] = []

    def upsert_export_manifest_bico(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsBiConnectorExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in bi_connector."""
        rps_bico_export_rec = ReportsBiConnectorExportManifestRecord(
            export_manifest_id=rec_id,
            reports_bico_stage=stage,
            percentile_90_bico=float(value),
        )
        self._rps_bico_export_registry[rec_id] = rps_bico_export_rec
        self._rps_bico_export_audit.append(f"RPS:bico:ExportManifest:{rec_id}={value:.2f}")
        return rps_bico_export_rec

    def audit_export_manifest_drift(self, rps_bico_export_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExportManifest threshold drift and integrity digest."""
        rps_bico_export_breaches = [x for x in rps_bico_export_obs if x < 15.0 or x > 154.0]
        rps_bico_export_digest_src = f"RPS:bico:ExportManifest:{len(rps_bico_export_obs)}:{len(rps_bico_export_breaches)}"
        rps_bico_export_digest = hashlib.sha256(rps_bico_export_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_bico_export_ratio = round(len(rps_bico_export_breaches) / float(len(rps_bico_export_obs)), 4) if rps_bico_export_obs else 0.0
        return {
            "entity": "ExportManifest",
            "total": len(rps_bico_export_obs),
            "breaches": len(rps_bico_export_breaches),
            "breach_ratio": rps_bico_export_ratio,
            "digest": rps_bico_export_digest,
        }

    def filter_export_manifest_above_bico(self, min_percentile_90: float = 32.5) -> List[ReportsBiConnectorExportManifestRecord]:
        """Return ExportManifest records in bi_connector where percentile_90_bico >= threshold."""
        return [r for r in self._rps_bico_export_registry.values() if r.percentile_90_bico >= min_percentile_90]

    def export_export_manifest_snapshot_bico(self) -> str:
        """Serialize ExportManifest bi_connector registry state as JSON snapshot."""
        rps_bico_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_bico_stage,
                "percentile_90": r.percentile_90_bico,
                "score": r.compute_export_manifest_score_bico(),
            }
            for r in self._rps_bico_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "bi_connector", "entity": "ExportManifest", "rows": rps_bico_export_rows}, indent=2)
