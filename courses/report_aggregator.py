"""Enterprise LMS Courses: Analytical Report Aggregator.

Domain Code: CRS | Module: courses.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for CourseCatalog, PrereqEdge, and SyllabusDraft.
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

CRS_REPORT_AGGREGATOR_VERSION = "2.6.9"
CRS_REPORT_AGGREGATOR_SEED = 209
CRS_REPORT_AGGREGATOR_STATES = ('PROPOSED', 'APPROVED', 'PUBLISHED', 'RETIRED')
CRS_REPORT_AGGREGATOR_METRICS = ('credit_hours', 'seat_fill_pct', 'prereq_depth', 'completion_pct')


@dataclass
class CoursesReportAggregatorDescriptor:
    """Typed descriptor for Courses CourseCatalog (CRS)."""
    courses_uid: str = field(default_factory=lambda: f"CRS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CourseCatalog"
    lifecycle_state: str = "PROPOSED"
    credit_hours: float = 0.34
    seat_fill_pct: float = 2.45
    prereq_depth: float = 39.0
    completion_pct: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["courses", "crs", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crs(self) -> str:
        """Generate deterministic SHA-256 signature for CourseCatalog."""
        raw_str = f"{self.courses_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.credit_hours:.4f}|crs_report_aggregator_209"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_crs_map(self) -> Dict[str, Any]:
        """Convert CourseCatalog descriptor to canonical dictionary."""
        return {
            "courses_uid": self.courses_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "credit_hours": self.credit_hours,
            "seat_fill_pct": self.seat_fill_pct,
            "prereq_depth": self.prereq_depth,
            "completion_pct": self.completion_pct,
            "signature": self.signature_crs(),
        }

class CoursesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Courses (CRS)."""

    def __init__(self, capacity: int = 309):
        self.capacity = capacity
        self._courses_report_aggregator_items: Dict[str, CoursesReportAggregatorDescriptor] = {}
        self._courses_report_aggregator_events: List[str] = []

    def register_course_catalog_crs(self, item: CoursesReportAggregatorDescriptor) -> CoursesReportAggregatorDescriptor:
        """Register CourseCatalog descriptor inside Courses report_aggregator."""
        uid = item.courses_uid
        self._courses_report_aggregator_items[uid] = item
        self._courses_report_aggregator_events.append(f"CRS:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_prereq_edge_crs(self) -> Dict[str, Any]:
        """Summarize credit_hours and seat_fill_pct across registered PrereqEdge records."""
        items = list(self._courses_report_aggregator_items.values())
        if not items:
            return {"domain": "courses", "archetype": "report_aggregator", "count": 0, "credit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "credit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "seat_fill_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "courses",
            "archetype": "report_aggregator",
            "count": len(items),
            "credit_hours_avg": round(avg_m0, 4),
            "seat_fill_pct_avg": round(avg_m1, 4),
        }

@dataclass
class CoursesReportAggregatorCourseCatalogRecord:
    """Analytical Report Aggregator record for CourseCatalog in Courses (CRS)."""
    course_catalog_id: str
    courses_reag_stage: str = "PROPOSED"
    credit_hours_reag: float = 11.6
    crs_reag_course_tags: List[str] = field(default_factory=lambda: ["CRS", "reag", "course_catalog"])
    crs_reag_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_catalog_score_reag(self, weight: float = 1.39) -> float:
        """Evaluate reag weighted credit_hours score for CourseCatalog."""
        crs_reag_course_raw = (self.credit_hours_reag * weight) + 1.6
        crs_reag_course_clamped = max(10.0, min(109.0, crs_reag_course_raw))
        return round(crs_reag_course_clamped, 4)

    def validate_course_catalog_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CourseCatalog report_aggregator invariants and credit_hours bounds [10.0, 109.0]."""
        crs_reag_course_issues: List[str] = []
        if not self.course_catalog_id:
            crs_reag_course_issues.append("CRS-reag-01: missing course_catalog_id")
        if self.credit_hours_reag < 10.0 or self.credit_hours_reag > 109.0:
            crs_reag_course_issues.append(f"CRS-reag-01: credit_hours={self.credit_hours_reag} outside [10.0, 109.0]")
        if self.courses_reag_stage not in CRS_REPORT_AGGREGATOR_STATES:
            crs_reag_course_issues.append(f"CRS-reag-01: invalid stage {self.courses_reag_stage}")
        return len(crs_reag_course_issues) == 0, crs_reag_course_issues


class CoursesReportAggregatorCourseCatalogProcessor:
    """Analytical Report Aggregator processor for CourseCatalog within Courses (CRS)."""

    CRS_COURSE_CATALOG_LIMIT = 109
    CRS_COURSE_CATALOG_FACTOR = 1.39

    def __init__(self):
        self._crs_reag_course_registry: Dict[str, CoursesReportAggregatorCourseCatalogRecord] = {}
        self._crs_reag_course_audit: List[str] = []

    def upsert_course_catalog_reag(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesReportAggregatorCourseCatalogRecord:
        """Create or update CourseCatalog record with credit_hours in report_aggregator."""
        crs_reag_course_rec = CoursesReportAggregatorCourseCatalogRecord(
            course_catalog_id=rec_id,
            courses_reag_stage=stage,
            credit_hours_reag=float(value),
        )
        self._crs_reag_course_registry[rec_id] = crs_reag_course_rec
        self._crs_reag_course_audit.append(f"CRS:reag:CourseCatalog:{rec_id}={value:.2f}")
        return crs_reag_course_rec

    def smooth_course_catalog_series(self, crs_reag_course_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over CourseCatalog credit_hours time series."""
        if not crs_reag_course_series:
            return {"entity": "CourseCatalog", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        crs_reag_course_ema = crs_reag_course_series[0] * self.CRS_COURSE_CATALOG_FACTOR
        crs_reag_course_prev = crs_reag_course_ema
        for crs_reag_course_pt in crs_reag_course_series[1:]:
            crs_reag_course_prev = crs_reag_course_ema
            crs_reag_course_adj = (crs_reag_course_pt * self.CRS_COURSE_CATALOG_FACTOR) + 1.6
            crs_reag_course_ema = (alpha * crs_reag_course_adj) + ((1.0 - alpha) * crs_reag_course_ema)
        return {
            "entity": "CourseCatalog",
            "metric": "credit_hours",
            "ema": round(crs_reag_course_ema, 4),
            "slope": round(crs_reag_course_ema - crs_reag_course_prev, 4),
        }

    def filter_course_catalog_above_reag(self, min_credit_hours: float = 10.0) -> List[CoursesReportAggregatorCourseCatalogRecord]:
        """Return CourseCatalog records in report_aggregator where credit_hours_reag >= threshold."""
        return [r for r in self._crs_reag_course_registry.values() if r.credit_hours_reag >= min_credit_hours]

    def export_course_catalog_snapshot_reag(self) -> str:
        """Serialize CourseCatalog report_aggregator registry state as JSON snapshot."""
        crs_reag_course_rows = [
            {
                "id": r.course_catalog_id,
                "stage": r.courses_reag_stage,
                "credit_hours": r.credit_hours_reag,
                "score": r.compute_course_catalog_score_reag(),
            }
            for r in self._crs_reag_course_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "report_aggregator", "entity": "CourseCatalog", "rows": crs_reag_course_rows}, indent=2)

@dataclass
class CoursesReportAggregatorPrereqEdgeRecord:
    """Analytical Report Aggregator record for PrereqEdge in Courses (CRS)."""
    prereq_edge_id: str
    courses_reag_stage: str = "APPROVED"
    seat_fill_pct_reag: float = 24.7
    crs_reag_prereq_tags: List[str] = field(default_factory=lambda: ["CRS", "reag", "prereq_edge"])
    crs_reag_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_edge_score_reag(self, weight: float = 1.56) -> float:
        """Evaluate reag weighted seat_fill_pct score for PrereqEdge."""
        crs_reag_prereq_raw = (self.seat_fill_pct_reag * weight) + 3.7
        crs_reag_prereq_clamped = max(21.0, min(138.0, crs_reag_prereq_raw))
        return round(crs_reag_prereq_clamped, 4)

    def validate_prereq_edge_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PrereqEdge report_aggregator invariants and seat_fill_pct bounds [21.0, 138.0]."""
        crs_reag_prereq_issues: List[str] = []
        if not self.prereq_edge_id:
            crs_reag_prereq_issues.append("CRS-reag-02: missing prereq_edge_id")
        if self.seat_fill_pct_reag < 21.0 or self.seat_fill_pct_reag > 138.0:
            crs_reag_prereq_issues.append(f"CRS-reag-02: seat_fill_pct={self.seat_fill_pct_reag} outside [21.0, 138.0]")
        if self.courses_reag_stage not in CRS_REPORT_AGGREGATOR_STATES:
            crs_reag_prereq_issues.append(f"CRS-reag-02: invalid stage {self.courses_reag_stage}")
        return len(crs_reag_prereq_issues) == 0, crs_reag_prereq_issues


class CoursesReportAggregatorPrereqEdgeProcessor:
    """Analytical Report Aggregator processor for PrereqEdge within Courses (CRS)."""

    CRS_PREREQ_EDGE_LIMIT = 138
    CRS_PREREQ_EDGE_FACTOR = 1.56

    def __init__(self):
        self._crs_reag_prereq_registry: Dict[str, CoursesReportAggregatorPrereqEdgeRecord] = {}
        self._crs_reag_prereq_audit: List[str] = []

    def upsert_prereq_edge_reag(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesReportAggregatorPrereqEdgeRecord:
        """Create or update PrereqEdge record with seat_fill_pct in report_aggregator."""
        crs_reag_prereq_rec = CoursesReportAggregatorPrereqEdgeRecord(
            prereq_edge_id=rec_id,
            courses_reag_stage=stage,
            seat_fill_pct_reag=float(value),
        )
        self._crs_reag_prereq_registry[rec_id] = crs_reag_prereq_rec
        self._crs_reag_prereq_audit.append(f"CRS:reag:PrereqEdge:{rec_id}={value:.2f}")
        return crs_reag_prereq_rec

    def quantiles_prereq_edge_band(self, crs_reag_prereq_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PrereqEdge seat_fill_pct."""
        if not crs_reag_prereq_values:
            return {"entity": "PrereqEdge", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_reag_prereq_sorted = sorted(round(v * self.CRS_PREREQ_EDGE_FACTOR + 3.7, 4) for v in crs_reag_prereq_values)
        crs_reag_prereq_k = len(crs_reag_prereq_sorted) - 1
        crs_reag_prereq_p25 = crs_reag_prereq_sorted[int(0.25 * crs_reag_prereq_k)]
        crs_reag_prereq_p50 = crs_reag_prereq_sorted[int(0.50 * crs_reag_prereq_k)]
        crs_reag_prereq_p90 = crs_reag_prereq_sorted[int(0.90 * crs_reag_prereq_k)]
        return {
            "entity": "PrereqEdge",
            "metric": "seat_fill_pct",
            "p25": crs_reag_prereq_p25,
            "p50": crs_reag_prereq_p50,
            "p90": crs_reag_prereq_p90,
        }

    def filter_prereq_edge_above_reag(self, min_seat_fill_pct: float = 24.5) -> List[CoursesReportAggregatorPrereqEdgeRecord]:
        """Return PrereqEdge records in report_aggregator where seat_fill_pct_reag >= threshold."""
        return [r for r in self._crs_reag_prereq_registry.values() if r.seat_fill_pct_reag >= min_seat_fill_pct]

    def export_prereq_edge_snapshot_reag(self) -> str:
        """Serialize PrereqEdge report_aggregator registry state as JSON snapshot."""
        crs_reag_prereq_rows = [
            {
                "id": r.prereq_edge_id,
                "stage": r.courses_reag_stage,
                "seat_fill_pct": r.seat_fill_pct_reag,
                "score": r.compute_prereq_edge_score_reag(),
            }
            for r in self._crs_reag_prereq_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "report_aggregator", "entity": "PrereqEdge", "rows": crs_reag_prereq_rows}, indent=2)

@dataclass
class CoursesReportAggregatorSyllabusDraftRecord:
    """Analytical Report Aggregator record for SyllabusDraft in Courses (CRS)."""
    syllabus_draft_id: str
    courses_reag_stage: str = "PUBLISHED"
    prereq_depth_reag: float = 8.1
    crs_reag_syllab_tags: List[str] = field(default_factory=lambda: ["CRS", "reag", "syllabus_draft"])
    crs_reag_syllab_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_syllabus_draft_score_reag(self, weight: float = 1.73) -> float:
        """Evaluate reag weighted prereq_depth score for SyllabusDraft."""
        crs_reag_syllab_raw = (self.prereq_depth_reag * weight) + 1.1
        crs_reag_syllab_clamped = max(7.0, min(167.0, crs_reag_syllab_raw))
        return round(crs_reag_syllab_clamped, 4)

    def validate_syllabus_draft_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SyllabusDraft report_aggregator invariants and prereq_depth bounds [7.0, 167.0]."""
        crs_reag_syllab_issues: List[str] = []
        if not self.syllabus_draft_id:
            crs_reag_syllab_issues.append("CRS-reag-03: missing syllabus_draft_id")
        if self.prereq_depth_reag < 7.0 or self.prereq_depth_reag > 167.0:
            crs_reag_syllab_issues.append(f"CRS-reag-03: prereq_depth={self.prereq_depth_reag} outside [7.0, 167.0]")
        if self.courses_reag_stage not in CRS_REPORT_AGGREGATOR_STATES:
            crs_reag_syllab_issues.append(f"CRS-reag-03: invalid stage {self.courses_reag_stage}")
        return len(crs_reag_syllab_issues) == 0, crs_reag_syllab_issues


class CoursesReportAggregatorSyllabusDraftProcessor:
    """Analytical Report Aggregator processor for SyllabusDraft within Courses (CRS)."""

    CRS_SYLLABUS_DRAFT_LIMIT = 167
    CRS_SYLLABUS_DRAFT_FACTOR = 1.73

    def __init__(self):
        self._crs_reag_syllab_registry: Dict[str, CoursesReportAggregatorSyllabusDraftRecord] = {}
        self._crs_reag_syllab_audit: List[str] = []

    def upsert_syllabus_draft_reag(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> CoursesReportAggregatorSyllabusDraftRecord:
        """Create or update SyllabusDraft record with prereq_depth in report_aggregator."""
        crs_reag_syllab_rec = CoursesReportAggregatorSyllabusDraftRecord(
            syllabus_draft_id=rec_id,
            courses_reag_stage=stage,
            prereq_depth_reag=float(value),
        )
        self._crs_reag_syllab_registry[rec_id] = crs_reag_syllab_rec
        self._crs_reag_syllab_audit.append(f"CRS:reag:SyllabusDraft:{rec_id}={value:.2f}")
        return crs_reag_syllab_rec

    def audit_syllabus_draft_drift(self, crs_reag_syllab_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SyllabusDraft threshold drift and integrity digest."""
        crs_reag_syllab_breaches = [x for x in crs_reag_syllab_obs if x < 7.0 or x > 167.0]
        crs_reag_syllab_digest_src = f"CRS:reag:SyllabusDraft:{len(crs_reag_syllab_obs)}:{len(crs_reag_syllab_breaches)}"
        crs_reag_syllab_digest = hashlib.sha256(crs_reag_syllab_digest_src.encode("utf-8")).hexdigest()[:16]
        crs_reag_syllab_ratio = round(len(crs_reag_syllab_breaches) / float(len(crs_reag_syllab_obs)), 4) if crs_reag_syllab_obs else 0.0
        return {
            "entity": "SyllabusDraft",
            "total": len(crs_reag_syllab_obs),
            "breaches": len(crs_reag_syllab_breaches),
            "breach_ratio": crs_reag_syllab_ratio,
            "digest": crs_reag_syllab_digest,
        }

    def filter_syllabus_draft_above_reag(self, min_prereq_depth: float = 14.0) -> List[CoursesReportAggregatorSyllabusDraftRecord]:
        """Return SyllabusDraft records in report_aggregator where prereq_depth_reag >= threshold."""
        return [r for r in self._crs_reag_syllab_registry.values() if r.prereq_depth_reag >= min_prereq_depth]

    def export_syllabus_draft_snapshot_reag(self) -> str:
        """Serialize SyllabusDraft report_aggregator registry state as JSON snapshot."""
        crs_reag_syllab_rows = [
            {
                "id": r.syllabus_draft_id,
                "stage": r.courses_reag_stage,
                "prereq_depth": r.prereq_depth_reag,
                "score": r.compute_syllabus_draft_score_reag(),
            }
            for r in self._crs_reag_syllab_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "report_aggregator", "entity": "SyllabusDraft", "rows": crs_reag_syllab_rows}, indent=2)

@dataclass
class CoursesReportAggregatorTermOfferingRecord:
    """Analytical Report Aggregator record for TermOffering in Courses (CRS)."""
    term_offering_id: str
    courses_reag_stage: str = "RETIRED"
    completion_pct_reag: float = 21.2
    crs_reag_term_o_tags: List[str] = field(default_factory=lambda: ["CRS", "reag", "term_offering"])
    crs_reag_term_o_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_offering_score_reag(self, weight: float = 1.05) -> float:
        """Evaluate reag weighted completion_pct score for TermOffering."""
        crs_reag_term_o_raw = (self.completion_pct_reag * weight) + 3.2
        crs_reag_term_o_clamped = max(18.0, min(196.0, crs_reag_term_o_raw))
        return round(crs_reag_term_o_clamped, 4)

    def validate_term_offering_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TermOffering report_aggregator invariants and completion_pct bounds [18.0, 196.0]."""
        crs_reag_term_o_issues: List[str] = []
        if not self.term_offering_id:
            crs_reag_term_o_issues.append("CRS-reag-04: missing term_offering_id")
        if self.completion_pct_reag < 18.0 or self.completion_pct_reag > 196.0:
            crs_reag_term_o_issues.append(f"CRS-reag-04: completion_pct={self.completion_pct_reag} outside [18.0, 196.0]")
        if self.courses_reag_stage not in CRS_REPORT_AGGREGATOR_STATES:
            crs_reag_term_o_issues.append(f"CRS-reag-04: invalid stage {self.courses_reag_stage}")
        return len(crs_reag_term_o_issues) == 0, crs_reag_term_o_issues


class CoursesReportAggregatorTermOfferingProcessor:
    """Analytical Report Aggregator processor for TermOffering within Courses (CRS)."""

    CRS_TERM_OFFERING_LIMIT = 196
    CRS_TERM_OFFERING_FACTOR = 1.05

    def __init__(self):
        self._crs_reag_term_o_registry: Dict[str, CoursesReportAggregatorTermOfferingRecord] = {}
        self._crs_reag_term_o_audit: List[str] = []

    def upsert_term_offering_reag(self, rec_id: str, value: float, stage: str = "RETIRED") -> CoursesReportAggregatorTermOfferingRecord:
        """Create or update TermOffering record with completion_pct in report_aggregator."""
        crs_reag_term_o_rec = CoursesReportAggregatorTermOfferingRecord(
            term_offering_id=rec_id,
            courses_reag_stage=stage,
            completion_pct_reag=float(value),
        )
        self._crs_reag_term_o_registry[rec_id] = crs_reag_term_o_rec
        self._crs_reag_term_o_audit.append(f"CRS:reag:TermOffering:{rec_id}={value:.2f}")
        return crs_reag_term_o_rec

    def entropy_term_offering_buckets(self, crs_reag_term_o_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TermOffering."""
        if not crs_reag_term_o_points:
            return {"entity": "TermOffering", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        crs_reag_term_o_lo, crs_reag_term_o_hi = min(crs_reag_term_o_points), max(crs_reag_term_o_points)
        crs_reag_term_o_span = (crs_reag_term_o_hi - crs_reag_term_o_lo) or 1.0
        crs_reag_term_o_hist = [0] * bins
        for crs_reag_term_o_p in crs_reag_term_o_points:
            crs_reag_term_o_bi = min(bins - 1, int(((crs_reag_term_o_p - crs_reag_term_o_lo) / crs_reag_term_o_span) * bins))
            crs_reag_term_o_hist[crs_reag_term_o_bi] += 1
        crs_reag_term_o_tot = float(len(crs_reag_term_o_points))
        crs_reag_term_o_ent = -sum((c / crs_reag_term_o_tot) * math.log2(c / crs_reag_term_o_tot) for c in crs_reag_term_o_hist if c > 0)
        return {
            "entity": "TermOffering",
            "bins": crs_reag_term_o_hist,
            "entropy": round(crs_reag_term_o_ent, 4),
        }

    def filter_term_offering_above_reag(self, min_completion_pct: float = 28.5) -> List[CoursesReportAggregatorTermOfferingRecord]:
        """Return TermOffering records in report_aggregator where completion_pct_reag >= threshold."""
        return [r for r in self._crs_reag_term_o_registry.values() if r.completion_pct_reag >= min_completion_pct]

    def export_term_offering_snapshot_reag(self) -> str:
        """Serialize TermOffering report_aggregator registry state as JSON snapshot."""
        crs_reag_term_o_rows = [
            {
                "id": r.term_offering_id,
                "stage": r.courses_reag_stage,
                "completion_pct": r.completion_pct_reag,
                "score": r.compute_term_offering_score_reag(),
            }
            for r in self._crs_reag_term_o_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "report_aggregator", "entity": "TermOffering", "rows": crs_reag_term_o_rows}, indent=2)

@dataclass
class CoursesReportAggregatorCloneSnapshotRecord:
    """Analytical Report Aggregator record for CloneSnapshot in Courses (CRS)."""
    clone_snapshot_id: str
    courses_reag_stage: str = "PROPOSED"
    credit_hours_reag: float = 4.6
    crs_reag_clone__tags: List[str] = field(default_factory=lambda: ["CRS", "reag", "clone_snapshot"])
    crs_reag_clone__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clone_snapshot_score_reag(self, weight: float = 1.22) -> float:
        """Evaluate reag weighted credit_hours score for CloneSnapshot."""
        crs_reag_clone__raw = (self.credit_hours_reag * weight) + 0.6
        crs_reag_clone__clamped = max(4.0, min(75.0, crs_reag_clone__raw))
        return round(crs_reag_clone__clamped, 4)

    def validate_clone_snapshot_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CloneSnapshot report_aggregator invariants and credit_hours bounds [4.0, 75.0]."""
        crs_reag_clone__issues: List[str] = []
        if not self.clone_snapshot_id:
            crs_reag_clone__issues.append("CRS-reag-05: missing clone_snapshot_id")
        if self.credit_hours_reag < 4.0 or self.credit_hours_reag > 75.0:
            crs_reag_clone__issues.append(f"CRS-reag-05: credit_hours={self.credit_hours_reag} outside [4.0, 75.0]")
        if self.courses_reag_stage not in CRS_REPORT_AGGREGATOR_STATES:
            crs_reag_clone__issues.append(f"CRS-reag-05: invalid stage {self.courses_reag_stage}")
        return len(crs_reag_clone__issues) == 0, crs_reag_clone__issues


class CoursesReportAggregatorCloneSnapshotProcessor:
    """Analytical Report Aggregator processor for CloneSnapshot within Courses (CRS)."""

    CRS_CLONE_SNAPSHOT_LIMIT = 75
    CRS_CLONE_SNAPSHOT_FACTOR = 1.22

    def __init__(self):
        self._crs_reag_clone__registry: Dict[str, CoursesReportAggregatorCloneSnapshotRecord] = {}
        self._crs_reag_clone__audit: List[str] = []

    def upsert_clone_snapshot_reag(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesReportAggregatorCloneSnapshotRecord:
        """Create or update CloneSnapshot record with credit_hours in report_aggregator."""
        crs_reag_clone__rec = CoursesReportAggregatorCloneSnapshotRecord(
            clone_snapshot_id=rec_id,
            courses_reag_stage=stage,
            credit_hours_reag=float(value),
        )
        self._crs_reag_clone__registry[rec_id] = crs_reag_clone__rec
        self._crs_reag_clone__audit.append(f"CRS:reag:CloneSnapshot:{rec_id}={value:.2f}")
        return crs_reag_clone__rec

    def evaluate_clone_snapshot_cohort(self, crs_reag_clone__samples: List[float]) -> Dict[str, Any]:
        """Compute CloneSnapshot cohort dispersion and z-score outlier count."""
        if not crs_reag_clone__samples:
            return {"entity": "CloneSnapshot", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        crs_reag_clone__scaled = [round((v * self.CRS_CLONE_SNAPSHOT_FACTOR) + 0.6, 4) for v in crs_reag_clone__samples]
        crs_reag_clone__n = len(crs_reag_clone__scaled)
        crs_reag_clone__mean = sum(crs_reag_clone__scaled) / float(crs_reag_clone__n)
        crs_reag_clone__var = sum((x - crs_reag_clone__mean) ** 2 for x in crs_reag_clone__scaled) / float(crs_reag_clone__n)
        crs_reag_clone__std = math.sqrt(crs_reag_clone__var) or 1e-6
        crs_reag_clone__outliers = sum(1 for x in crs_reag_clone__scaled if abs(x - crs_reag_clone__mean) > 2.0 * crs_reag_clone__std)
        return {
            "entity": "CloneSnapshot",
            "metric": "credit_hours",
            "count": crs_reag_clone__n,
            "mean": round(crs_reag_clone__mean, 4),
            "std_dev": round(crs_reag_clone__std, 4),
            "outliers": crs_reag_clone__outliers,
        }

    def filter_clone_snapshot_above_reag(self, min_credit_hours: float = 18.0) -> List[CoursesReportAggregatorCloneSnapshotRecord]:
        """Return CloneSnapshot records in report_aggregator where credit_hours_reag >= threshold."""
        return [r for r in self._crs_reag_clone__registry.values() if r.credit_hours_reag >= min_credit_hours]

    def export_clone_snapshot_snapshot_reag(self) -> str:
        """Serialize CloneSnapshot report_aggregator registry state as JSON snapshot."""
        crs_reag_clone__rows = [
            {
                "id": r.clone_snapshot_id,
                "stage": r.courses_reag_stage,
                "credit_hours": r.credit_hours_reag,
                "score": r.compute_clone_snapshot_score_reag(),
            }
            for r in self._crs_reag_clone__registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "report_aggregator", "entity": "CloneSnapshot", "rows": crs_reag_clone__rows}, indent=2)

@dataclass
class CoursesReportAggregatorApprovalGateRecord:
    """Analytical Report Aggregator record for ApprovalGate in Courses (CRS)."""
    approval_gate_id: str
    courses_reag_stage: str = "APPROVED"
    seat_fill_pct_reag: float = 17.7
    crs_reag_approv_tags: List[str] = field(default_factory=lambda: ["CRS", "reag", "approval_gate"])
    crs_reag_approv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_approval_gate_score_reag(self, weight: float = 1.39) -> float:
        """Evaluate reag weighted seat_fill_pct score for ApprovalGate."""
        crs_reag_approv_raw = (self.seat_fill_pct_reag * weight) + 2.7
        crs_reag_approv_clamped = max(15.0, min(104.0, crs_reag_approv_raw))
        return round(crs_reag_approv_clamped, 4)

    def validate_approval_gate_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ApprovalGate report_aggregator invariants and seat_fill_pct bounds [15.0, 104.0]."""
        crs_reag_approv_issues: List[str] = []
        if not self.approval_gate_id:
            crs_reag_approv_issues.append("CRS-reag-06: missing approval_gate_id")
        if self.seat_fill_pct_reag < 15.0 or self.seat_fill_pct_reag > 104.0:
            crs_reag_approv_issues.append(f"CRS-reag-06: seat_fill_pct={self.seat_fill_pct_reag} outside [15.0, 104.0]")
        if self.courses_reag_stage not in CRS_REPORT_AGGREGATOR_STATES:
            crs_reag_approv_issues.append(f"CRS-reag-06: invalid stage {self.courses_reag_stage}")
        return len(crs_reag_approv_issues) == 0, crs_reag_approv_issues


class CoursesReportAggregatorApprovalGateProcessor:
    """Analytical Report Aggregator processor for ApprovalGate within Courses (CRS)."""

    CRS_APPROVAL_GATE_LIMIT = 104
    CRS_APPROVAL_GATE_FACTOR = 1.39

    def __init__(self):
        self._crs_reag_approv_registry: Dict[str, CoursesReportAggregatorApprovalGateRecord] = {}
        self._crs_reag_approv_audit: List[str] = []

    def upsert_approval_gate_reag(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesReportAggregatorApprovalGateRecord:
        """Create or update ApprovalGate record with seat_fill_pct in report_aggregator."""
        crs_reag_approv_rec = CoursesReportAggregatorApprovalGateRecord(
            approval_gate_id=rec_id,
            courses_reag_stage=stage,
            seat_fill_pct_reag=float(value),
        )
        self._crs_reag_approv_registry[rec_id] = crs_reag_approv_rec
        self._crs_reag_approv_audit.append(f"CRS:reag:ApprovalGate:{rec_id}={value:.2f}")
        return crs_reag_approv_rec

    def smooth_approval_gate_series(self, crs_reag_approv_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over ApprovalGate seat_fill_pct time series."""
        if not crs_reag_approv_series:
            return {"entity": "ApprovalGate", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        crs_reag_approv_ema = crs_reag_approv_series[0] * self.CRS_APPROVAL_GATE_FACTOR
        crs_reag_approv_prev = crs_reag_approv_ema
        for crs_reag_approv_pt in crs_reag_approv_series[1:]:
            crs_reag_approv_prev = crs_reag_approv_ema
            crs_reag_approv_adj = (crs_reag_approv_pt * self.CRS_APPROVAL_GATE_FACTOR) + 2.7
            crs_reag_approv_ema = (alpha * crs_reag_approv_adj) + ((1.0 - alpha) * crs_reag_approv_ema)
        return {
            "entity": "ApprovalGate",
            "metric": "seat_fill_pct",
            "ema": round(crs_reag_approv_ema, 4),
            "slope": round(crs_reag_approv_ema - crs_reag_approv_prev, 4),
        }

    def filter_approval_gate_above_reag(self, min_seat_fill_pct: float = 32.5) -> List[CoursesReportAggregatorApprovalGateRecord]:
        """Return ApprovalGate records in report_aggregator where seat_fill_pct_reag >= threshold."""
        return [r for r in self._crs_reag_approv_registry.values() if r.seat_fill_pct_reag >= min_seat_fill_pct]

    def export_approval_gate_snapshot_reag(self) -> str:
        """Serialize ApprovalGate report_aggregator registry state as JSON snapshot."""
        crs_reag_approv_rows = [
            {
                "id": r.approval_gate_id,
                "stage": r.courses_reag_stage,
                "seat_fill_pct": r.seat_fill_pct_reag,
                "score": r.compute_approval_gate_score_reag(),
            }
            for r in self._crs_reag_approv_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "report_aggregator", "entity": "ApprovalGate", "rows": crs_reag_approv_rows}, indent=2)
