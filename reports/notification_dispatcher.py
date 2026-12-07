"""Enterprise LMS Reports: Alert & Notification Dispatcher.

Domain Code: RPS | Module: reports.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
RPS_NOTIFICATION_DISPATCHER_SEED = 402
RPS_NOTIFICATION_DISPATCHER_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_NOTIFICATION_DISPATCHER_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsNotificationDispatcherDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.27
    percentile_90: float = 1.6
    variance_val: float = 52.0
    page_count: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_notification_dispatcher_402"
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

class ReportsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Reports (RPS)."""

    def __init__(self, capacity: int = 102):
        self.capacity = capacity
        self._reports_notification_dispatcher_items: Dict[str, ReportsNotificationDispatcherDescriptor] = {}
        self._reports_notification_dispatcher_events: List[str] = []

    def register_accreditation_pack_rps(self, item: ReportsNotificationDispatcherDescriptor) -> ReportsNotificationDispatcherDescriptor:
        """Register AccreditationPack descriptor inside Reports notification_dispatcher."""
        uid = item.reports_uid
        self._reports_notification_dispatcher_items[uid] = item
        self._reports_notification_dispatcher_events.append(f"RPS:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_cohort_summary_rps(self) -> Dict[str, Any]:
        """Summarize cohort_mean and percentile_90 across registered CohortSummary records."""
        items = list(self._reports_notification_dispatcher_items.values())
        if not items:
            return {"domain": "reports", "archetype": "notification_dispatcher", "count": 0, "cohort_mean_avg": 0.0}
        avg_m0 = sum(getattr(it, "cohort_mean", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "percentile_90", 0.0) for it in items) / len(items)
        return {
            "domain": "reports",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "cohort_mean_avg": round(avg_m0, 4),
            "percentile_90_avg": round(avg_m1, 4),
        }

@dataclass
class ReportsNotificationDispatcherAccreditationPackRecord:
    """Alert & Notification Dispatcher record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_nodi_stage: str = "COMPILED"
    cohort_mean_nodi: float = 6.1
    rps_nodi_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "nodi", "accreditation_pack"])
    rps_nodi_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_nodi(self, weight: float = 1.62) -> float:
        """Evaluate nodi weighted cohort_mean score for AccreditationPack."""
        rps_nodi_accred_raw = (self.cohort_mean_nodi * weight) + 3.1
        rps_nodi_accred_clamped = max(3.0, min(152.0, rps_nodi_accred_raw))
        return round(rps_nodi_accred_clamped, 4)

    def validate_accreditation_pack_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack notification_dispatcher invariants and cohort_mean bounds [3.0, 152.0]."""
        rps_nodi_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_nodi_accred_issues.append("RPS-nodi-01: missing accreditation_pack_id")
        if self.cohort_mean_nodi < 3.0 or self.cohort_mean_nodi > 152.0:
            rps_nodi_accred_issues.append(f"RPS-nodi-01: cohort_mean={self.cohort_mean_nodi} outside [3.0, 152.0]")
        if self.reports_nodi_stage not in RPS_NOTIFICATION_DISPATCHER_STATES:
            rps_nodi_accred_issues.append(f"RPS-nodi-01: invalid stage {self.reports_nodi_stage}")
        return len(rps_nodi_accred_issues) == 0, rps_nodi_accred_issues


class ReportsNotificationDispatcherAccreditationPackProcessor:
    """Alert & Notification Dispatcher processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 152
    RPS_ACCREDITATION_PACK_FACTOR = 1.62

    def __init__(self):
        self._rps_nodi_accred_registry: Dict[str, ReportsNotificationDispatcherAccreditationPackRecord] = {}
        self._rps_nodi_accred_audit: List[str] = []

    def upsert_accreditation_pack_nodi(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsNotificationDispatcherAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in notification_dispatcher."""
        rps_nodi_accred_rec = ReportsNotificationDispatcherAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_nodi_stage=stage,
            cohort_mean_nodi=float(value),
        )
        self._rps_nodi_accred_registry[rec_id] = rps_nodi_accred_rec
        self._rps_nodi_accred_audit.append(f"RPS:nodi:AccreditationPack:{rec_id}={value:.2f}")
        return rps_nodi_accred_rec

    def quantiles_accreditation_pack_band(self, rps_nodi_accred_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AccreditationPack cohort_mean."""
        if not rps_nodi_accred_values:
            return {"entity": "AccreditationPack", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_nodi_accred_sorted = sorted(round(v * self.RPS_ACCREDITATION_PACK_FACTOR + 3.1, 4) for v in rps_nodi_accred_values)
        rps_nodi_accred_k = len(rps_nodi_accred_sorted) - 1
        rps_nodi_accred_p25 = rps_nodi_accred_sorted[int(0.25 * rps_nodi_accred_k)]
        rps_nodi_accred_p50 = rps_nodi_accred_sorted[int(0.50 * rps_nodi_accred_k)]
        rps_nodi_accred_p90 = rps_nodi_accred_sorted[int(0.90 * rps_nodi_accred_k)]
        return {
            "entity": "AccreditationPack",
            "metric": "cohort_mean",
            "p25": rps_nodi_accred_p25,
            "p50": rps_nodi_accred_p50,
            "p90": rps_nodi_accred_p90,
        }

    def filter_accreditation_pack_above_nodi(self, min_cohort_mean: float = 3.0) -> List[ReportsNotificationDispatcherAccreditationPackRecord]:
        """Return AccreditationPack records in notification_dispatcher where cohort_mean_nodi >= threshold."""
        return [r for r in self._rps_nodi_accred_registry.values() if r.cohort_mean_nodi >= min_cohort_mean]

    def export_accreditation_pack_snapshot_nodi(self) -> str:
        """Serialize AccreditationPack notification_dispatcher registry state as JSON snapshot."""
        rps_nodi_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_nodi_stage,
                "cohort_mean": r.cohort_mean_nodi,
                "score": r.compute_accreditation_pack_score_nodi(),
            }
            for r in self._rps_nodi_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "notification_dispatcher", "entity": "AccreditationPack", "rows": rps_nodi_accred_rows}, indent=2)

@dataclass
class ReportsNotificationDispatcherCohortSummaryRecord:
    """Alert & Notification Dispatcher record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_nodi_stage: str = "REVIEWED"
    percentile_90_nodi: float = 15.0
    rps_nodi_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "nodi", "cohort_summary"])
    rps_nodi_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_nodi(self, weight: float = 1.79) -> float:
        """Evaluate nodi weighted percentile_90 score for CohortSummary."""
        rps_nodi_cohort_raw = (self.percentile_90_nodi * weight) + 1.0
        rps_nodi_cohort_clamped = max(14.0, min(181.0, rps_nodi_cohort_raw))
        return round(rps_nodi_cohort_clamped, 4)

    def validate_cohort_summary_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary notification_dispatcher invariants and percentile_90 bounds [14.0, 181.0]."""
        rps_nodi_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_nodi_cohort_issues.append("RPS-nodi-02: missing cohort_summary_id")
        if self.percentile_90_nodi < 14.0 or self.percentile_90_nodi > 181.0:
            rps_nodi_cohort_issues.append(f"RPS-nodi-02: percentile_90={self.percentile_90_nodi} outside [14.0, 181.0]")
        if self.reports_nodi_stage not in RPS_NOTIFICATION_DISPATCHER_STATES:
            rps_nodi_cohort_issues.append(f"RPS-nodi-02: invalid stage {self.reports_nodi_stage}")
        return len(rps_nodi_cohort_issues) == 0, rps_nodi_cohort_issues


class ReportsNotificationDispatcherCohortSummaryProcessor:
    """Alert & Notification Dispatcher processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 181
    RPS_COHORT_SUMMARY_FACTOR = 1.79

    def __init__(self):
        self._rps_nodi_cohort_registry: Dict[str, ReportsNotificationDispatcherCohortSummaryRecord] = {}
        self._rps_nodi_cohort_audit: List[str] = []

    def upsert_cohort_summary_nodi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsNotificationDispatcherCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in notification_dispatcher."""
        rps_nodi_cohort_rec = ReportsNotificationDispatcherCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_nodi_stage=stage,
            percentile_90_nodi=float(value),
        )
        self._rps_nodi_cohort_registry[rec_id] = rps_nodi_cohort_rec
        self._rps_nodi_cohort_audit.append(f"RPS:nodi:CohortSummary:{rec_id}={value:.2f}")
        return rps_nodi_cohort_rec

    def audit_cohort_summary_drift(self, rps_nodi_cohort_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CohortSummary threshold drift and integrity digest."""
        rps_nodi_cohort_breaches = [x for x in rps_nodi_cohort_obs if x < 14.0 or x > 181.0]
        rps_nodi_cohort_digest_src = f"RPS:nodi:CohortSummary:{len(rps_nodi_cohort_obs)}:{len(rps_nodi_cohort_breaches)}"
        rps_nodi_cohort_digest = hashlib.sha256(rps_nodi_cohort_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_nodi_cohort_ratio = round(len(rps_nodi_cohort_breaches) / float(len(rps_nodi_cohort_obs)), 4) if rps_nodi_cohort_obs else 0.0
        return {
            "entity": "CohortSummary",
            "total": len(rps_nodi_cohort_obs),
            "breaches": len(rps_nodi_cohort_breaches),
            "breach_ratio": rps_nodi_cohort_ratio,
            "digest": rps_nodi_cohort_digest,
        }

    def filter_cohort_summary_above_nodi(self, min_percentile_90: float = 17.5) -> List[ReportsNotificationDispatcherCohortSummaryRecord]:
        """Return CohortSummary records in notification_dispatcher where percentile_90_nodi >= threshold."""
        return [r for r in self._rps_nodi_cohort_registry.values() if r.percentile_90_nodi >= min_percentile_90]

    def export_cohort_summary_snapshot_nodi(self) -> str:
        """Serialize CohortSummary notification_dispatcher registry state as JSON snapshot."""
        rps_nodi_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_nodi_stage,
                "percentile_90": r.percentile_90_nodi,
                "score": r.compute_cohort_summary_score_nodi(),
            }
            for r in self._rps_nodi_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "notification_dispatcher", "entity": "CohortSummary", "rows": rps_nodi_cohort_rows}, indent=2)

@dataclass
class ReportsNotificationDispatcherGradeHistogramRecord:
    """Alert & Notification Dispatcher record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_nodi_stage: str = "SIGNED"
    variance_val_nodi: float = 28.6
    rps_nodi_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "nodi", "grade_histogram"])
    rps_nodi_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_nodi(self, weight: float = 1.11) -> float:
        """Evaluate nodi weighted variance_val score for GradeHistogram."""
        rps_nodi_grade__raw = (self.variance_val_nodi * weight) + 3.6
        rps_nodi_grade__clamped = max(25.0, min(60.0, rps_nodi_grade__raw))
        return round(rps_nodi_grade__clamped, 4)

    def validate_grade_histogram_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram notification_dispatcher invariants and variance_val bounds [25.0, 60.0]."""
        rps_nodi_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_nodi_grade__issues.append("RPS-nodi-03: missing grade_histogram_id")
        if self.variance_val_nodi < 25.0 or self.variance_val_nodi > 60.0:
            rps_nodi_grade__issues.append(f"RPS-nodi-03: variance_val={self.variance_val_nodi} outside [25.0, 60.0]")
        if self.reports_nodi_stage not in RPS_NOTIFICATION_DISPATCHER_STATES:
            rps_nodi_grade__issues.append(f"RPS-nodi-03: invalid stage {self.reports_nodi_stage}")
        return len(rps_nodi_grade__issues) == 0, rps_nodi_grade__issues


class ReportsNotificationDispatcherGradeHistogramProcessor:
    """Alert & Notification Dispatcher processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 60
    RPS_GRADE_HISTOGRAM_FACTOR = 1.11

    def __init__(self):
        self._rps_nodi_grade__registry: Dict[str, ReportsNotificationDispatcherGradeHistogramRecord] = {}
        self._rps_nodi_grade__audit: List[str] = []

    def upsert_grade_histogram_nodi(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsNotificationDispatcherGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in notification_dispatcher."""
        rps_nodi_grade__rec = ReportsNotificationDispatcherGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_nodi_stage=stage,
            variance_val_nodi=float(value),
        )
        self._rps_nodi_grade__registry[rec_id] = rps_nodi_grade__rec
        self._rps_nodi_grade__audit.append(f"RPS:nodi:GradeHistogram:{rec_id}={value:.2f}")
        return rps_nodi_grade__rec

    def entropy_grade_histogram_buckets(self, rps_nodi_grade__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for GradeHistogram."""
        if not rps_nodi_grade__points:
            return {"entity": "GradeHistogram", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        rps_nodi_grade__lo, rps_nodi_grade__hi = min(rps_nodi_grade__points), max(rps_nodi_grade__points)
        rps_nodi_grade__span = (rps_nodi_grade__hi - rps_nodi_grade__lo) or 1.0
        rps_nodi_grade__hist = [0] * bins
        for rps_nodi_grade__p in rps_nodi_grade__points:
            rps_nodi_grade__bi = min(bins - 1, int(((rps_nodi_grade__p - rps_nodi_grade__lo) / rps_nodi_grade__span) * bins))
            rps_nodi_grade__hist[rps_nodi_grade__bi] += 1
        rps_nodi_grade__tot = float(len(rps_nodi_grade__points))
        rps_nodi_grade__ent = -sum((c / rps_nodi_grade__tot) * math.log2(c / rps_nodi_grade__tot) for c in rps_nodi_grade__hist if c > 0)
        return {
            "entity": "GradeHistogram",
            "bins": rps_nodi_grade__hist,
            "entropy": round(rps_nodi_grade__ent, 4),
        }

    def filter_grade_histogram_above_nodi(self, min_variance_val: float = 32.0) -> List[ReportsNotificationDispatcherGradeHistogramRecord]:
        """Return GradeHistogram records in notification_dispatcher where variance_val_nodi >= threshold."""
        return [r for r in self._rps_nodi_grade__registry.values() if r.variance_val_nodi >= min_variance_val]

    def export_grade_histogram_snapshot_nodi(self) -> str:
        """Serialize GradeHistogram notification_dispatcher registry state as JSON snapshot."""
        rps_nodi_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_nodi_stage,
                "variance_val": r.variance_val_nodi,
                "score": r.compute_grade_histogram_score_nodi(),
            }
            for r in self._rps_nodi_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "notification_dispatcher", "entity": "GradeHistogram", "rows": rps_nodi_grade__rows}, indent=2)

@dataclass
class ReportsNotificationDispatcherAuditDigestRecord:
    """Alert & Notification Dispatcher record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_nodi_stage: str = "DISTRIBUTED"
    page_count_nodi: float = 12.5
    rps_nodi_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "nodi", "audit_digest"])
    rps_nodi_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_nodi(self, weight: float = 1.28) -> float:
        """Evaluate nodi weighted page_count score for AuditDigest."""
        rps_nodi_audit__raw = (self.page_count_nodi * weight) + 1.5
        rps_nodi_audit__clamped = max(11.0, min(89.0, rps_nodi_audit__raw))
        return round(rps_nodi_audit__clamped, 4)

    def validate_audit_digest_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest notification_dispatcher invariants and page_count bounds [11.0, 89.0]."""
        rps_nodi_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_nodi_audit__issues.append("RPS-nodi-04: missing audit_digest_id")
        if self.page_count_nodi < 11.0 or self.page_count_nodi > 89.0:
            rps_nodi_audit__issues.append(f"RPS-nodi-04: page_count={self.page_count_nodi} outside [11.0, 89.0]")
        if self.reports_nodi_stage not in RPS_NOTIFICATION_DISPATCHER_STATES:
            rps_nodi_audit__issues.append(f"RPS-nodi-04: invalid stage {self.reports_nodi_stage}")
        return len(rps_nodi_audit__issues) == 0, rps_nodi_audit__issues


class ReportsNotificationDispatcherAuditDigestProcessor:
    """Alert & Notification Dispatcher processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 89
    RPS_AUDIT_DIGEST_FACTOR = 1.28

    def __init__(self):
        self._rps_nodi_audit__registry: Dict[str, ReportsNotificationDispatcherAuditDigestRecord] = {}
        self._rps_nodi_audit__audit: List[str] = []

    def upsert_audit_digest_nodi(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsNotificationDispatcherAuditDigestRecord:
        """Create or update AuditDigest record with page_count in notification_dispatcher."""
        rps_nodi_audit__rec = ReportsNotificationDispatcherAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_nodi_stage=stage,
            page_count_nodi=float(value),
        )
        self._rps_nodi_audit__registry[rec_id] = rps_nodi_audit__rec
        self._rps_nodi_audit__audit.append(f"RPS:nodi:AuditDigest:{rec_id}={value:.2f}")
        return rps_nodi_audit__rec

    def evaluate_audit_digest_cohort(self, rps_nodi_audit__samples: List[float]) -> Dict[str, Any]:
        """Compute AuditDigest cohort dispersion and z-score outlier count."""
        if not rps_nodi_audit__samples:
            return {"entity": "AuditDigest", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        rps_nodi_audit__scaled = [round((v * self.RPS_AUDIT_DIGEST_FACTOR) + 1.5, 4) for v in rps_nodi_audit__samples]
        rps_nodi_audit__n = len(rps_nodi_audit__scaled)
        rps_nodi_audit__mean = sum(rps_nodi_audit__scaled) / float(rps_nodi_audit__n)
        rps_nodi_audit__var = sum((x - rps_nodi_audit__mean) ** 2 for x in rps_nodi_audit__scaled) / float(rps_nodi_audit__n)
        rps_nodi_audit__std = math.sqrt(rps_nodi_audit__var) or 1e-6
        rps_nodi_audit__outliers = sum(1 for x in rps_nodi_audit__scaled if abs(x - rps_nodi_audit__mean) > 2.0 * rps_nodi_audit__std)
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "count": rps_nodi_audit__n,
            "mean": round(rps_nodi_audit__mean, 4),
            "std_dev": round(rps_nodi_audit__std, 4),
            "outliers": rps_nodi_audit__outliers,
        }

    def filter_audit_digest_above_nodi(self, min_page_count: float = 21.5) -> List[ReportsNotificationDispatcherAuditDigestRecord]:
        """Return AuditDigest records in notification_dispatcher where page_count_nodi >= threshold."""
        return [r for r in self._rps_nodi_audit__registry.values() if r.page_count_nodi >= min_page_count]

    def export_audit_digest_snapshot_nodi(self) -> str:
        """Serialize AuditDigest notification_dispatcher registry state as JSON snapshot."""
        rps_nodi_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_nodi_stage,
                "page_count": r.page_count_nodi,
                "score": r.compute_audit_digest_score_nodi(),
            }
            for r in self._rps_nodi_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "notification_dispatcher", "entity": "AuditDigest", "rows": rps_nodi_audit__rows}, indent=2)

@dataclass
class ReportsNotificationDispatcherDeanBriefingRecord:
    """Alert & Notification Dispatcher record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_nodi_stage: str = "COMPILED"
    cohort_mean_nodi: float = 26.1
    rps_nodi_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "nodi", "dean_briefing"])
    rps_nodi_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_nodi(self, weight: float = 1.45) -> float:
        """Evaluate nodi weighted cohort_mean score for DeanBriefing."""
        rps_nodi_dean_b_raw = (self.cohort_mean_nodi * weight) + 4.1
        rps_nodi_dean_b_clamped = max(22.0, min(118.0, rps_nodi_dean_b_raw))
        return round(rps_nodi_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing notification_dispatcher invariants and cohort_mean bounds [22.0, 118.0]."""
        rps_nodi_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_nodi_dean_b_issues.append("RPS-nodi-05: missing dean_briefing_id")
        if self.cohort_mean_nodi < 22.0 or self.cohort_mean_nodi > 118.0:
            rps_nodi_dean_b_issues.append(f"RPS-nodi-05: cohort_mean={self.cohort_mean_nodi} outside [22.0, 118.0]")
        if self.reports_nodi_stage not in RPS_NOTIFICATION_DISPATCHER_STATES:
            rps_nodi_dean_b_issues.append(f"RPS-nodi-05: invalid stage {self.reports_nodi_stage}")
        return len(rps_nodi_dean_b_issues) == 0, rps_nodi_dean_b_issues


class ReportsNotificationDispatcherDeanBriefingProcessor:
    """Alert & Notification Dispatcher processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 118
    RPS_DEAN_BRIEFING_FACTOR = 1.45

    def __init__(self):
        self._rps_nodi_dean_b_registry: Dict[str, ReportsNotificationDispatcherDeanBriefingRecord] = {}
        self._rps_nodi_dean_b_audit: List[str] = []

    def upsert_dean_briefing_nodi(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsNotificationDispatcherDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in notification_dispatcher."""
        rps_nodi_dean_b_rec = ReportsNotificationDispatcherDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_nodi_stage=stage,
            cohort_mean_nodi=float(value),
        )
        self._rps_nodi_dean_b_registry[rec_id] = rps_nodi_dean_b_rec
        self._rps_nodi_dean_b_audit.append(f"RPS:nodi:DeanBriefing:{rec_id}={value:.2f}")
        return rps_nodi_dean_b_rec

    def smooth_dean_briefing_series(self, rps_nodi_dean_b_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over DeanBriefing cohort_mean time series."""
        if not rps_nodi_dean_b_series:
            return {"entity": "DeanBriefing", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        rps_nodi_dean_b_ema = rps_nodi_dean_b_series[0] * self.RPS_DEAN_BRIEFING_FACTOR
        rps_nodi_dean_b_prev = rps_nodi_dean_b_ema
        for rps_nodi_dean_b_pt in rps_nodi_dean_b_series[1:]:
            rps_nodi_dean_b_prev = rps_nodi_dean_b_ema
            rps_nodi_dean_b_adj = (rps_nodi_dean_b_pt * self.RPS_DEAN_BRIEFING_FACTOR) + 4.1
            rps_nodi_dean_b_ema = (alpha * rps_nodi_dean_b_adj) + ((1.0 - alpha) * rps_nodi_dean_b_ema)
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "ema": round(rps_nodi_dean_b_ema, 4),
            "slope": round(rps_nodi_dean_b_ema - rps_nodi_dean_b_prev, 4),
        }

    def filter_dean_briefing_above_nodi(self, min_cohort_mean: float = 36.0) -> List[ReportsNotificationDispatcherDeanBriefingRecord]:
        """Return DeanBriefing records in notification_dispatcher where cohort_mean_nodi >= threshold."""
        return [r for r in self._rps_nodi_dean_b_registry.values() if r.cohort_mean_nodi >= min_cohort_mean]

    def export_dean_briefing_snapshot_nodi(self) -> str:
        """Serialize DeanBriefing notification_dispatcher registry state as JSON snapshot."""
        rps_nodi_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_nodi_stage,
                "cohort_mean": r.cohort_mean_nodi,
                "score": r.compute_dean_briefing_score_nodi(),
            }
            for r in self._rps_nodi_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "notification_dispatcher", "entity": "DeanBriefing", "rows": rps_nodi_dean_b_rows}, indent=2)

@dataclass
class ReportsNotificationDispatcherExportManifestRecord:
    """Alert & Notification Dispatcher record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_nodi_stage: str = "REVIEWED"
    percentile_90_nodi: float = 10.0
    rps_nodi_export_tags: List[str] = field(default_factory=lambda: ["RPS", "nodi", "export_manifest"])
    rps_nodi_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_nodi(self, weight: float = 1.62) -> float:
        """Evaluate nodi weighted percentile_90 score for ExportManifest."""
        rps_nodi_export_raw = (self.percentile_90_nodi * weight) + 2.0
        rps_nodi_export_clamped = max(8.0, min(147.0, rps_nodi_export_raw))
        return round(rps_nodi_export_clamped, 4)

    def validate_export_manifest_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest notification_dispatcher invariants and percentile_90 bounds [8.0, 147.0]."""
        rps_nodi_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_nodi_export_issues.append("RPS-nodi-06: missing export_manifest_id")
        if self.percentile_90_nodi < 8.0 or self.percentile_90_nodi > 147.0:
            rps_nodi_export_issues.append(f"RPS-nodi-06: percentile_90={self.percentile_90_nodi} outside [8.0, 147.0]")
        if self.reports_nodi_stage not in RPS_NOTIFICATION_DISPATCHER_STATES:
            rps_nodi_export_issues.append(f"RPS-nodi-06: invalid stage {self.reports_nodi_stage}")
        return len(rps_nodi_export_issues) == 0, rps_nodi_export_issues


class ReportsNotificationDispatcherExportManifestProcessor:
    """Alert & Notification Dispatcher processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 147
    RPS_EXPORT_MANIFEST_FACTOR = 1.62

    def __init__(self):
        self._rps_nodi_export_registry: Dict[str, ReportsNotificationDispatcherExportManifestRecord] = {}
        self._rps_nodi_export_audit: List[str] = []

    def upsert_export_manifest_nodi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsNotificationDispatcherExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in notification_dispatcher."""
        rps_nodi_export_rec = ReportsNotificationDispatcherExportManifestRecord(
            export_manifest_id=rec_id,
            reports_nodi_stage=stage,
            percentile_90_nodi=float(value),
        )
        self._rps_nodi_export_registry[rec_id] = rps_nodi_export_rec
        self._rps_nodi_export_audit.append(f"RPS:nodi:ExportManifest:{rec_id}={value:.2f}")
        return rps_nodi_export_rec

    def quantiles_export_manifest_band(self, rps_nodi_export_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExportManifest percentile_90."""
        if not rps_nodi_export_values:
            return {"entity": "ExportManifest", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_nodi_export_sorted = sorted(round(v * self.RPS_EXPORT_MANIFEST_FACTOR + 2.0, 4) for v in rps_nodi_export_values)
        rps_nodi_export_k = len(rps_nodi_export_sorted) - 1
        rps_nodi_export_p25 = rps_nodi_export_sorted[int(0.25 * rps_nodi_export_k)]
        rps_nodi_export_p50 = rps_nodi_export_sorted[int(0.50 * rps_nodi_export_k)]
        rps_nodi_export_p90 = rps_nodi_export_sorted[int(0.90 * rps_nodi_export_k)]
        return {
            "entity": "ExportManifest",
            "metric": "percentile_90",
            "p25": rps_nodi_export_p25,
            "p50": rps_nodi_export_p50,
            "p90": rps_nodi_export_p90,
        }

    def filter_export_manifest_above_nodi(self, min_percentile_90: float = 25.5) -> List[ReportsNotificationDispatcherExportManifestRecord]:
        """Return ExportManifest records in notification_dispatcher where percentile_90_nodi >= threshold."""
        return [r for r in self._rps_nodi_export_registry.values() if r.percentile_90_nodi >= min_percentile_90]

    def export_export_manifest_snapshot_nodi(self) -> str:
        """Serialize ExportManifest notification_dispatcher registry state as JSON snapshot."""
        rps_nodi_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_nodi_stage,
                "percentile_90": r.percentile_90_nodi,
                "score": r.compute_export_manifest_score_nodi(),
            }
            for r in self._rps_nodi_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "notification_dispatcher", "entity": "ExportManifest", "rows": rps_nodi_export_rows}, indent=2)
