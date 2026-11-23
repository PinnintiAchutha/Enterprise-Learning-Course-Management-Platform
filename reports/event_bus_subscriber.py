"""Enterprise LMS Reports: Domain Event Bus Subscriber.

Domain Code: RPS | Module: reports.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for AccreditationPack, CohortSummary, and GradeHistogram.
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

RPS_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
RPS_EVENT_BUS_SUBSCRIBER_SEED = 304
RPS_EVENT_BUS_SUBSCRIBER_STATES = ('COMPILED', 'REVIEWED', 'SIGNED', 'DISTRIBUTED')
RPS_EVENT_BUS_SUBSCRIBER_METRICS = ('cohort_mean', 'percentile_90', 'variance_val', 'page_count')


@dataclass
class ReportsEventBusSubscriberDescriptor:
    """Typed descriptor for Reports AccreditationPack (RPS)."""
    reports_uid: str = field(default_factory=lambda: f"RPS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccreditationPack"
    lifecycle_state: str = "COMPILED"
    cohort_mean: float = 0.29
    percentile_90: float = 1.2
    variance_val: float = 44.0
    page_count: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["reports", "rps", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rps(self) -> str:
        """Generate deterministic SHA-256 signature for AccreditationPack."""
        raw_str = f"{self.reports_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cohort_mean:.4f}|rps_event_bus_subscriber_304"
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

class ReportsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Reports (RPS)."""

    def __init__(self, capacity: int = 404):
        self.capacity = capacity
        self._reports_event_bus_subscriber_items: Dict[str, ReportsEventBusSubscriberDescriptor] = {}
        self._reports_event_bus_subscriber_events: List[str] = []

    def register_accreditation_pack_rps(self, item: ReportsEventBusSubscriberDescriptor) -> ReportsEventBusSubscriberDescriptor:
        """Register AccreditationPack descriptor inside Reports event_bus_subscriber."""
        uid = item.reports_uid
        self._reports_event_bus_subscriber_items[uid] = item
        self._reports_event_bus_subscriber_events.append(f"RPS:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_cohort_summary_rps(self) -> Dict[str, Any]:
        """Summarize cohort_mean and percentile_90 across registered CohortSummary records."""
        items = list(self._reports_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "reports", "archetype": "event_bus_subscriber", "count": 0, "cohort_mean_avg": 0.0}
        avg_m0 = sum(getattr(it, "cohort_mean", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "percentile_90", 0.0) for it in items) / len(items)
        return {
            "domain": "reports",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "cohort_mean_avg": round(avg_m0, 4),
            "percentile_90_avg": round(avg_m1, 4),
        }

@dataclass
class ReportsEventBusSubscriberAccreditationPackRecord:
    """Domain Event Bus Subscriber record for AccreditationPack in Reports (RPS)."""
    accreditation_pack_id: str
    reports_evbusu_stage: str = "COMPILED"
    cohort_mean_evbusu: float = 6.9
    rps_evbusu_accred_tags: List[str] = field(default_factory=lambda: ["RPS", "evbusu", "accreditation_pack"])
    rps_evbusu_accred_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_accreditation_pack_score_evbusu(self, weight: float = 1.49) -> float:
        """Evaluate evbusu weighted cohort_mean score for AccreditationPack."""
        rps_evbusu_accred_raw = (self.cohort_mean_evbusu * weight) + 1.9
        rps_evbusu_accred_clamped = max(5.0, min(54.0, rps_evbusu_accred_raw))
        return round(rps_evbusu_accred_clamped, 4)

    def validate_accreditation_pack_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AccreditationPack event_bus_subscriber invariants and cohort_mean bounds [5.0, 54.0]."""
        rps_evbusu_accred_issues: List[str] = []
        if not self.accreditation_pack_id:
            rps_evbusu_accred_issues.append("RPS-evbusu-01: missing accreditation_pack_id")
        if self.cohort_mean_evbusu < 5.0 or self.cohort_mean_evbusu > 54.0:
            rps_evbusu_accred_issues.append(f"RPS-evbusu-01: cohort_mean={self.cohort_mean_evbusu} outside [5.0, 54.0]")
        if self.reports_evbusu_stage not in RPS_EVENT_BUS_SUBSCRIBER_STATES:
            rps_evbusu_accred_issues.append(f"RPS-evbusu-01: invalid stage {self.reports_evbusu_stage}")
        return len(rps_evbusu_accred_issues) == 0, rps_evbusu_accred_issues


class ReportsEventBusSubscriberAccreditationPackProcessor:
    """Domain Event Bus Subscriber processor for AccreditationPack within Reports (RPS)."""

    RPS_ACCREDITATION_PACK_LIMIT = 54
    RPS_ACCREDITATION_PACK_FACTOR = 1.49

    def __init__(self):
        self._rps_evbusu_accred_registry: Dict[str, ReportsEventBusSubscriberAccreditationPackRecord] = {}
        self._rps_evbusu_accred_audit: List[str] = []

    def upsert_accreditation_pack_evbusu(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsEventBusSubscriberAccreditationPackRecord:
        """Create or update AccreditationPack record with cohort_mean in event_bus_subscriber."""
        rps_evbusu_accred_rec = ReportsEventBusSubscriberAccreditationPackRecord(
            accreditation_pack_id=rec_id,
            reports_evbusu_stage=stage,
            cohort_mean_evbusu=float(value),
        )
        self._rps_evbusu_accred_registry[rec_id] = rps_evbusu_accred_rec
        self._rps_evbusu_accred_audit.append(f"RPS:evbusu:AccreditationPack:{rec_id}={value:.2f}")
        return rps_evbusu_accred_rec

    def audit_accreditation_pack_drift(self, rps_evbusu_accred_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccreditationPack threshold drift and integrity digest."""
        rps_evbusu_accred_breaches = [x for x in rps_evbusu_accred_obs if x < 5.0 or x > 54.0]
        rps_evbusu_accred_digest_src = f"RPS:evbusu:AccreditationPack:{len(rps_evbusu_accred_obs)}:{len(rps_evbusu_accred_breaches)}"
        rps_evbusu_accred_digest = hashlib.sha256(rps_evbusu_accred_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_evbusu_accred_ratio = round(len(rps_evbusu_accred_breaches) / float(len(rps_evbusu_accred_obs)), 4) if rps_evbusu_accred_obs else 0.0
        return {
            "entity": "AccreditationPack",
            "total": len(rps_evbusu_accred_obs),
            "breaches": len(rps_evbusu_accred_breaches),
            "breach_ratio": rps_evbusu_accred_ratio,
            "digest": rps_evbusu_accred_digest,
        }

    def filter_accreditation_pack_above_evbusu(self, min_cohort_mean: float = 5.0) -> List[ReportsEventBusSubscriberAccreditationPackRecord]:
        """Return AccreditationPack records in event_bus_subscriber where cohort_mean_evbusu >= threshold."""
        return [r for r in self._rps_evbusu_accred_registry.values() if r.cohort_mean_evbusu >= min_cohort_mean]

    def export_accreditation_pack_snapshot_evbusu(self) -> str:
        """Serialize AccreditationPack event_bus_subscriber registry state as JSON snapshot."""
        rps_evbusu_accred_rows = [
            {
                "id": r.accreditation_pack_id,
                "stage": r.reports_evbusu_stage,
                "cohort_mean": r.cohort_mean_evbusu,
                "score": r.compute_accreditation_pack_score_evbusu(),
            }
            for r in self._rps_evbusu_accred_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "event_bus_subscriber", "entity": "AccreditationPack", "rows": rps_evbusu_accred_rows}, indent=2)

@dataclass
class ReportsEventBusSubscriberCohortSummaryRecord:
    """Domain Event Bus Subscriber record for CohortSummary in Reports (RPS)."""
    cohort_summary_id: str
    reports_evbusu_stage: str = "REVIEWED"
    percentile_90_evbusu: float = 20.1
    rps_evbusu_cohort_tags: List[str] = field(default_factory=lambda: ["RPS", "evbusu", "cohort_summary"])
    rps_evbusu_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_summary_score_evbusu(self, weight: float = 1.66) -> float:
        """Evaluate evbusu weighted percentile_90 score for CohortSummary."""
        rps_evbusu_cohort_raw = (self.percentile_90_evbusu * weight) + 4.1
        rps_evbusu_cohort_clamped = max(16.0, min(83.0, rps_evbusu_cohort_raw))
        return round(rps_evbusu_cohort_clamped, 4)

    def validate_cohort_summary_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CohortSummary event_bus_subscriber invariants and percentile_90 bounds [16.0, 83.0]."""
        rps_evbusu_cohort_issues: List[str] = []
        if not self.cohort_summary_id:
            rps_evbusu_cohort_issues.append("RPS-evbusu-02: missing cohort_summary_id")
        if self.percentile_90_evbusu < 16.0 or self.percentile_90_evbusu > 83.0:
            rps_evbusu_cohort_issues.append(f"RPS-evbusu-02: percentile_90={self.percentile_90_evbusu} outside [16.0, 83.0]")
        if self.reports_evbusu_stage not in RPS_EVENT_BUS_SUBSCRIBER_STATES:
            rps_evbusu_cohort_issues.append(f"RPS-evbusu-02: invalid stage {self.reports_evbusu_stage}")
        return len(rps_evbusu_cohort_issues) == 0, rps_evbusu_cohort_issues


class ReportsEventBusSubscriberCohortSummaryProcessor:
    """Domain Event Bus Subscriber processor for CohortSummary within Reports (RPS)."""

    RPS_COHORT_SUMMARY_LIMIT = 83
    RPS_COHORT_SUMMARY_FACTOR = 1.66

    def __init__(self):
        self._rps_evbusu_cohort_registry: Dict[str, ReportsEventBusSubscriberCohortSummaryRecord] = {}
        self._rps_evbusu_cohort_audit: List[str] = []

    def upsert_cohort_summary_evbusu(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsEventBusSubscriberCohortSummaryRecord:
        """Create or update CohortSummary record with percentile_90 in event_bus_subscriber."""
        rps_evbusu_cohort_rec = ReportsEventBusSubscriberCohortSummaryRecord(
            cohort_summary_id=rec_id,
            reports_evbusu_stage=stage,
            percentile_90_evbusu=float(value),
        )
        self._rps_evbusu_cohort_registry[rec_id] = rps_evbusu_cohort_rec
        self._rps_evbusu_cohort_audit.append(f"RPS:evbusu:CohortSummary:{rec_id}={value:.2f}")
        return rps_evbusu_cohort_rec

    def entropy_cohort_summary_buckets(self, rps_evbusu_cohort_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CohortSummary."""
        if not rps_evbusu_cohort_points:
            return {"entity": "CohortSummary", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        rps_evbusu_cohort_lo, rps_evbusu_cohort_hi = min(rps_evbusu_cohort_points), max(rps_evbusu_cohort_points)
        rps_evbusu_cohort_span = (rps_evbusu_cohort_hi - rps_evbusu_cohort_lo) or 1.0
        rps_evbusu_cohort_hist = [0] * bins
        for rps_evbusu_cohort_p in rps_evbusu_cohort_points:
            rps_evbusu_cohort_bi = min(bins - 1, int(((rps_evbusu_cohort_p - rps_evbusu_cohort_lo) / rps_evbusu_cohort_span) * bins))
            rps_evbusu_cohort_hist[rps_evbusu_cohort_bi] += 1
        rps_evbusu_cohort_tot = float(len(rps_evbusu_cohort_points))
        rps_evbusu_cohort_ent = -sum((c / rps_evbusu_cohort_tot) * math.log2(c / rps_evbusu_cohort_tot) for c in rps_evbusu_cohort_hist if c > 0)
        return {
            "entity": "CohortSummary",
            "bins": rps_evbusu_cohort_hist,
            "entropy": round(rps_evbusu_cohort_ent, 4),
        }

    def filter_cohort_summary_above_evbusu(self, min_percentile_90: float = 19.5) -> List[ReportsEventBusSubscriberCohortSummaryRecord]:
        """Return CohortSummary records in event_bus_subscriber where percentile_90_evbusu >= threshold."""
        return [r for r in self._rps_evbusu_cohort_registry.values() if r.percentile_90_evbusu >= min_percentile_90]

    def export_cohort_summary_snapshot_evbusu(self) -> str:
        """Serialize CohortSummary event_bus_subscriber registry state as JSON snapshot."""
        rps_evbusu_cohort_rows = [
            {
                "id": r.cohort_summary_id,
                "stage": r.reports_evbusu_stage,
                "percentile_90": r.percentile_90_evbusu,
                "score": r.compute_cohort_summary_score_evbusu(),
            }
            for r in self._rps_evbusu_cohort_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "event_bus_subscriber", "entity": "CohortSummary", "rows": rps_evbusu_cohort_rows}, indent=2)

@dataclass
class ReportsEventBusSubscriberGradeHistogramRecord:
    """Domain Event Bus Subscriber record for GradeHistogram in Reports (RPS)."""
    grade_histogram_id: str
    reports_evbusu_stage: str = "SIGNED"
    variance_val_evbusu: float = 3.6
    rps_evbusu_grade__tags: List[str] = field(default_factory=lambda: ["RPS", "evbusu", "grade_histogram"])
    rps_evbusu_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_histogram_score_evbusu(self, weight: float = 1.83) -> float:
        """Evaluate evbusu weighted variance_val score for GradeHistogram."""
        rps_evbusu_grade__raw = (self.variance_val_evbusu * weight) + 1.6
        rps_evbusu_grade__clamped = max(2.0, min(112.0, rps_evbusu_grade__raw))
        return round(rps_evbusu_grade__clamped, 4)

    def validate_grade_histogram_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify GradeHistogram event_bus_subscriber invariants and variance_val bounds [2.0, 112.0]."""
        rps_evbusu_grade__issues: List[str] = []
        if not self.grade_histogram_id:
            rps_evbusu_grade__issues.append("RPS-evbusu-03: missing grade_histogram_id")
        if self.variance_val_evbusu < 2.0 or self.variance_val_evbusu > 112.0:
            rps_evbusu_grade__issues.append(f"RPS-evbusu-03: variance_val={self.variance_val_evbusu} outside [2.0, 112.0]")
        if self.reports_evbusu_stage not in RPS_EVENT_BUS_SUBSCRIBER_STATES:
            rps_evbusu_grade__issues.append(f"RPS-evbusu-03: invalid stage {self.reports_evbusu_stage}")
        return len(rps_evbusu_grade__issues) == 0, rps_evbusu_grade__issues


class ReportsEventBusSubscriberGradeHistogramProcessor:
    """Domain Event Bus Subscriber processor for GradeHistogram within Reports (RPS)."""

    RPS_GRADE_HISTOGRAM_LIMIT = 112
    RPS_GRADE_HISTOGRAM_FACTOR = 1.83

    def __init__(self):
        self._rps_evbusu_grade__registry: Dict[str, ReportsEventBusSubscriberGradeHistogramRecord] = {}
        self._rps_evbusu_grade__audit: List[str] = []

    def upsert_grade_histogram_evbusu(self, rec_id: str, value: float, stage: str = "SIGNED") -> ReportsEventBusSubscriberGradeHistogramRecord:
        """Create or update GradeHistogram record with variance_val in event_bus_subscriber."""
        rps_evbusu_grade__rec = ReportsEventBusSubscriberGradeHistogramRecord(
            grade_histogram_id=rec_id,
            reports_evbusu_stage=stage,
            variance_val_evbusu=float(value),
        )
        self._rps_evbusu_grade__registry[rec_id] = rps_evbusu_grade__rec
        self._rps_evbusu_grade__audit.append(f"RPS:evbusu:GradeHistogram:{rec_id}={value:.2f}")
        return rps_evbusu_grade__rec

    def evaluate_grade_histogram_cohort(self, rps_evbusu_grade__samples: List[float]) -> Dict[str, Any]:
        """Compute GradeHistogram cohort dispersion and z-score outlier count."""
        if not rps_evbusu_grade__samples:
            return {"entity": "GradeHistogram", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        rps_evbusu_grade__scaled = [round((v * self.RPS_GRADE_HISTOGRAM_FACTOR) + 1.6, 4) for v in rps_evbusu_grade__samples]
        rps_evbusu_grade__n = len(rps_evbusu_grade__scaled)
        rps_evbusu_grade__mean = sum(rps_evbusu_grade__scaled) / float(rps_evbusu_grade__n)
        rps_evbusu_grade__var = sum((x - rps_evbusu_grade__mean) ** 2 for x in rps_evbusu_grade__scaled) / float(rps_evbusu_grade__n)
        rps_evbusu_grade__std = math.sqrt(rps_evbusu_grade__var) or 1e-6
        rps_evbusu_grade__outliers = sum(1 for x in rps_evbusu_grade__scaled if abs(x - rps_evbusu_grade__mean) > 2.0 * rps_evbusu_grade__std)
        return {
            "entity": "GradeHistogram",
            "metric": "variance_val",
            "count": rps_evbusu_grade__n,
            "mean": round(rps_evbusu_grade__mean, 4),
            "std_dev": round(rps_evbusu_grade__std, 4),
            "outliers": rps_evbusu_grade__outliers,
        }

    def filter_grade_histogram_above_evbusu(self, min_variance_val: float = 9.0) -> List[ReportsEventBusSubscriberGradeHistogramRecord]:
        """Return GradeHistogram records in event_bus_subscriber where variance_val_evbusu >= threshold."""
        return [r for r in self._rps_evbusu_grade__registry.values() if r.variance_val_evbusu >= min_variance_val]

    def export_grade_histogram_snapshot_evbusu(self) -> str:
        """Serialize GradeHistogram event_bus_subscriber registry state as JSON snapshot."""
        rps_evbusu_grade__rows = [
            {
                "id": r.grade_histogram_id,
                "stage": r.reports_evbusu_stage,
                "variance_val": r.variance_val_evbusu,
                "score": r.compute_grade_histogram_score_evbusu(),
            }
            for r in self._rps_evbusu_grade__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "event_bus_subscriber", "entity": "GradeHistogram", "rows": rps_evbusu_grade__rows}, indent=2)

@dataclass
class ReportsEventBusSubscriberAuditDigestRecord:
    """Domain Event Bus Subscriber record for AuditDigest in Reports (RPS)."""
    audit_digest_id: str
    reports_evbusu_stage: str = "DISTRIBUTED"
    page_count_evbusu: float = 16.8
    rps_evbusu_audit__tags: List[str] = field(default_factory=lambda: ["RPS", "evbusu", "audit_digest"])
    rps_evbusu_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_digest_score_evbusu(self, weight: float = 1.15) -> float:
        """Evaluate evbusu weighted page_count score for AuditDigest."""
        rps_evbusu_audit__raw = (self.page_count_evbusu * weight) + 3.8
        rps_evbusu_audit__clamped = max(13.0, min(141.0, rps_evbusu_audit__raw))
        return round(rps_evbusu_audit__clamped, 4)

    def validate_audit_digest_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AuditDigest event_bus_subscriber invariants and page_count bounds [13.0, 141.0]."""
        rps_evbusu_audit__issues: List[str] = []
        if not self.audit_digest_id:
            rps_evbusu_audit__issues.append("RPS-evbusu-04: missing audit_digest_id")
        if self.page_count_evbusu < 13.0 or self.page_count_evbusu > 141.0:
            rps_evbusu_audit__issues.append(f"RPS-evbusu-04: page_count={self.page_count_evbusu} outside [13.0, 141.0]")
        if self.reports_evbusu_stage not in RPS_EVENT_BUS_SUBSCRIBER_STATES:
            rps_evbusu_audit__issues.append(f"RPS-evbusu-04: invalid stage {self.reports_evbusu_stage}")
        return len(rps_evbusu_audit__issues) == 0, rps_evbusu_audit__issues


class ReportsEventBusSubscriberAuditDigestProcessor:
    """Domain Event Bus Subscriber processor for AuditDigest within Reports (RPS)."""

    RPS_AUDIT_DIGEST_LIMIT = 141
    RPS_AUDIT_DIGEST_FACTOR = 1.15

    def __init__(self):
        self._rps_evbusu_audit__registry: Dict[str, ReportsEventBusSubscriberAuditDigestRecord] = {}
        self._rps_evbusu_audit__audit: List[str] = []

    def upsert_audit_digest_evbusu(self, rec_id: str, value: float, stage: str = "DISTRIBUTED") -> ReportsEventBusSubscriberAuditDigestRecord:
        """Create or update AuditDigest record with page_count in event_bus_subscriber."""
        rps_evbusu_audit__rec = ReportsEventBusSubscriberAuditDigestRecord(
            audit_digest_id=rec_id,
            reports_evbusu_stage=stage,
            page_count_evbusu=float(value),
        )
        self._rps_evbusu_audit__registry[rec_id] = rps_evbusu_audit__rec
        self._rps_evbusu_audit__audit.append(f"RPS:evbusu:AuditDigest:{rec_id}={value:.2f}")
        return rps_evbusu_audit__rec

    def smooth_audit_digest_series(self, rps_evbusu_audit__series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over AuditDigest page_count time series."""
        if not rps_evbusu_audit__series:
            return {"entity": "AuditDigest", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        rps_evbusu_audit__ema = rps_evbusu_audit__series[0] * self.RPS_AUDIT_DIGEST_FACTOR
        rps_evbusu_audit__prev = rps_evbusu_audit__ema
        for rps_evbusu_audit__pt in rps_evbusu_audit__series[1:]:
            rps_evbusu_audit__prev = rps_evbusu_audit__ema
            rps_evbusu_audit__adj = (rps_evbusu_audit__pt * self.RPS_AUDIT_DIGEST_FACTOR) + 3.8
            rps_evbusu_audit__ema = (alpha * rps_evbusu_audit__adj) + ((1.0 - alpha) * rps_evbusu_audit__ema)
        return {
            "entity": "AuditDigest",
            "metric": "page_count",
            "ema": round(rps_evbusu_audit__ema, 4),
            "slope": round(rps_evbusu_audit__ema - rps_evbusu_audit__prev, 4),
        }

    def filter_audit_digest_above_evbusu(self, min_page_count: float = 23.5) -> List[ReportsEventBusSubscriberAuditDigestRecord]:
        """Return AuditDigest records in event_bus_subscriber where page_count_evbusu >= threshold."""
        return [r for r in self._rps_evbusu_audit__registry.values() if r.page_count_evbusu >= min_page_count]

    def export_audit_digest_snapshot_evbusu(self) -> str:
        """Serialize AuditDigest event_bus_subscriber registry state as JSON snapshot."""
        rps_evbusu_audit__rows = [
            {
                "id": r.audit_digest_id,
                "stage": r.reports_evbusu_stage,
                "page_count": r.page_count_evbusu,
                "score": r.compute_audit_digest_score_evbusu(),
            }
            for r in self._rps_evbusu_audit__registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "event_bus_subscriber", "entity": "AuditDigest", "rows": rps_evbusu_audit__rows}, indent=2)

@dataclass
class ReportsEventBusSubscriberDeanBriefingRecord:
    """Domain Event Bus Subscriber record for DeanBriefing in Reports (RPS)."""
    dean_briefing_id: str
    reports_evbusu_stage: str = "COMPILED"
    cohort_mean_evbusu: float = 25.3
    rps_evbusu_dean_b_tags: List[str] = field(default_factory=lambda: ["RPS", "evbusu", "dean_briefing"])
    rps_evbusu_dean_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_dean_briefing_score_evbusu(self, weight: float = 1.32) -> float:
        """Evaluate evbusu weighted cohort_mean score for DeanBriefing."""
        rps_evbusu_dean_b_raw = (self.cohort_mean_evbusu * weight) + 1.3
        rps_evbusu_dean_b_clamped = max(24.0, min(170.0, rps_evbusu_dean_b_raw))
        return round(rps_evbusu_dean_b_clamped, 4)

    def validate_dean_briefing_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DeanBriefing event_bus_subscriber invariants and cohort_mean bounds [24.0, 170.0]."""
        rps_evbusu_dean_b_issues: List[str] = []
        if not self.dean_briefing_id:
            rps_evbusu_dean_b_issues.append("RPS-evbusu-05: missing dean_briefing_id")
        if self.cohort_mean_evbusu < 24.0 or self.cohort_mean_evbusu > 170.0:
            rps_evbusu_dean_b_issues.append(f"RPS-evbusu-05: cohort_mean={self.cohort_mean_evbusu} outside [24.0, 170.0]")
        if self.reports_evbusu_stage not in RPS_EVENT_BUS_SUBSCRIBER_STATES:
            rps_evbusu_dean_b_issues.append(f"RPS-evbusu-05: invalid stage {self.reports_evbusu_stage}")
        return len(rps_evbusu_dean_b_issues) == 0, rps_evbusu_dean_b_issues


class ReportsEventBusSubscriberDeanBriefingProcessor:
    """Domain Event Bus Subscriber processor for DeanBriefing within Reports (RPS)."""

    RPS_DEAN_BRIEFING_LIMIT = 170
    RPS_DEAN_BRIEFING_FACTOR = 1.32

    def __init__(self):
        self._rps_evbusu_dean_b_registry: Dict[str, ReportsEventBusSubscriberDeanBriefingRecord] = {}
        self._rps_evbusu_dean_b_audit: List[str] = []

    def upsert_dean_briefing_evbusu(self, rec_id: str, value: float, stage: str = "COMPILED") -> ReportsEventBusSubscriberDeanBriefingRecord:
        """Create or update DeanBriefing record with cohort_mean in event_bus_subscriber."""
        rps_evbusu_dean_b_rec = ReportsEventBusSubscriberDeanBriefingRecord(
            dean_briefing_id=rec_id,
            reports_evbusu_stage=stage,
            cohort_mean_evbusu=float(value),
        )
        self._rps_evbusu_dean_b_registry[rec_id] = rps_evbusu_dean_b_rec
        self._rps_evbusu_dean_b_audit.append(f"RPS:evbusu:DeanBriefing:{rec_id}={value:.2f}")
        return rps_evbusu_dean_b_rec

    def quantiles_dean_briefing_band(self, rps_evbusu_dean_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeanBriefing cohort_mean."""
        if not rps_evbusu_dean_b_values:
            return {"entity": "DeanBriefing", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rps_evbusu_dean_b_sorted = sorted(round(v * self.RPS_DEAN_BRIEFING_FACTOR + 1.3, 4) for v in rps_evbusu_dean_b_values)
        rps_evbusu_dean_b_k = len(rps_evbusu_dean_b_sorted) - 1
        rps_evbusu_dean_b_p25 = rps_evbusu_dean_b_sorted[int(0.25 * rps_evbusu_dean_b_k)]
        rps_evbusu_dean_b_p50 = rps_evbusu_dean_b_sorted[int(0.50 * rps_evbusu_dean_b_k)]
        rps_evbusu_dean_b_p90 = rps_evbusu_dean_b_sorted[int(0.90 * rps_evbusu_dean_b_k)]
        return {
            "entity": "DeanBriefing",
            "metric": "cohort_mean",
            "p25": rps_evbusu_dean_b_p25,
            "p50": rps_evbusu_dean_b_p50,
            "p90": rps_evbusu_dean_b_p90,
        }

    def filter_dean_briefing_above_evbusu(self, min_cohort_mean: float = 38.0) -> List[ReportsEventBusSubscriberDeanBriefingRecord]:
        """Return DeanBriefing records in event_bus_subscriber where cohort_mean_evbusu >= threshold."""
        return [r for r in self._rps_evbusu_dean_b_registry.values() if r.cohort_mean_evbusu >= min_cohort_mean]

    def export_dean_briefing_snapshot_evbusu(self) -> str:
        """Serialize DeanBriefing event_bus_subscriber registry state as JSON snapshot."""
        rps_evbusu_dean_b_rows = [
            {
                "id": r.dean_briefing_id,
                "stage": r.reports_evbusu_stage,
                "cohort_mean": r.cohort_mean_evbusu,
                "score": r.compute_dean_briefing_score_evbusu(),
            }
            for r in self._rps_evbusu_dean_b_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "event_bus_subscriber", "entity": "DeanBriefing", "rows": rps_evbusu_dean_b_rows}, indent=2)

@dataclass
class ReportsEventBusSubscriberExportManifestRecord:
    """Domain Event Bus Subscriber record for ExportManifest in Reports (RPS)."""
    export_manifest_id: str
    reports_evbusu_stage: str = "REVIEWED"
    percentile_90_evbusu: float = 13.5
    rps_evbusu_export_tags: List[str] = field(default_factory=lambda: ["RPS", "evbusu", "export_manifest"])
    rps_evbusu_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_manifest_score_evbusu(self, weight: float = 1.49) -> float:
        """Evaluate evbusu weighted percentile_90 score for ExportManifest."""
        rps_evbusu_export_raw = (self.percentile_90_evbusu * weight) + 3.5
        rps_evbusu_export_clamped = max(10.0, min(199.0, rps_evbusu_export_raw))
        return round(rps_evbusu_export_clamped, 4)

    def validate_export_manifest_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ExportManifest event_bus_subscriber invariants and percentile_90 bounds [10.0, 199.0]."""
        rps_evbusu_export_issues: List[str] = []
        if not self.export_manifest_id:
            rps_evbusu_export_issues.append("RPS-evbusu-06: missing export_manifest_id")
        if self.percentile_90_evbusu < 10.0 or self.percentile_90_evbusu > 199.0:
            rps_evbusu_export_issues.append(f"RPS-evbusu-06: percentile_90={self.percentile_90_evbusu} outside [10.0, 199.0]")
        if self.reports_evbusu_stage not in RPS_EVENT_BUS_SUBSCRIBER_STATES:
            rps_evbusu_export_issues.append(f"RPS-evbusu-06: invalid stage {self.reports_evbusu_stage}")
        return len(rps_evbusu_export_issues) == 0, rps_evbusu_export_issues


class ReportsEventBusSubscriberExportManifestProcessor:
    """Domain Event Bus Subscriber processor for ExportManifest within Reports (RPS)."""

    RPS_EXPORT_MANIFEST_LIMIT = 199
    RPS_EXPORT_MANIFEST_FACTOR = 1.49

    def __init__(self):
        self._rps_evbusu_export_registry: Dict[str, ReportsEventBusSubscriberExportManifestRecord] = {}
        self._rps_evbusu_export_audit: List[str] = []

    def upsert_export_manifest_evbusu(self, rec_id: str, value: float, stage: str = "REVIEWED") -> ReportsEventBusSubscriberExportManifestRecord:
        """Create or update ExportManifest record with percentile_90 in event_bus_subscriber."""
        rps_evbusu_export_rec = ReportsEventBusSubscriberExportManifestRecord(
            export_manifest_id=rec_id,
            reports_evbusu_stage=stage,
            percentile_90_evbusu=float(value),
        )
        self._rps_evbusu_export_registry[rec_id] = rps_evbusu_export_rec
        self._rps_evbusu_export_audit.append(f"RPS:evbusu:ExportManifest:{rec_id}={value:.2f}")
        return rps_evbusu_export_rec

    def audit_export_manifest_drift(self, rps_evbusu_export_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExportManifest threshold drift and integrity digest."""
        rps_evbusu_export_breaches = [x for x in rps_evbusu_export_obs if x < 10.0 or x > 199.0]
        rps_evbusu_export_digest_src = f"RPS:evbusu:ExportManifest:{len(rps_evbusu_export_obs)}:{len(rps_evbusu_export_breaches)}"
        rps_evbusu_export_digest = hashlib.sha256(rps_evbusu_export_digest_src.encode("utf-8")).hexdigest()[:16]
        rps_evbusu_export_ratio = round(len(rps_evbusu_export_breaches) / float(len(rps_evbusu_export_obs)), 4) if rps_evbusu_export_obs else 0.0
        return {
            "entity": "ExportManifest",
            "total": len(rps_evbusu_export_obs),
            "breaches": len(rps_evbusu_export_breaches),
            "breach_ratio": rps_evbusu_export_ratio,
            "digest": rps_evbusu_export_digest,
        }

    def filter_export_manifest_above_evbusu(self, min_percentile_90: float = 27.5) -> List[ReportsEventBusSubscriberExportManifestRecord]:
        """Return ExportManifest records in event_bus_subscriber where percentile_90_evbusu >= threshold."""
        return [r for r in self._rps_evbusu_export_registry.values() if r.percentile_90_evbusu >= min_percentile_90]

    def export_export_manifest_snapshot_evbusu(self) -> str:
        """Serialize ExportManifest event_bus_subscriber registry state as JSON snapshot."""
        rps_evbusu_export_rows = [
            {
                "id": r.export_manifest_id,
                "stage": r.reports_evbusu_stage,
                "percentile_90": r.percentile_90_evbusu,
                "score": r.compute_export_manifest_score_evbusu(),
            }
            for r in self._rps_evbusu_export_registry.values()
        ]
        return json.dumps({"domain": "reports", "module": "event_bus_subscriber", "entity": "ExportManifest", "rows": rps_evbusu_export_rows}, indent=2)
