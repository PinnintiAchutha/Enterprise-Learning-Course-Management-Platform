"""Enterprise LMS Courses: Business Invariant Validator.

Domain Code: CRS | Module: courses.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for CourseCatalog, PrereqEdge, and SyllabusDraft.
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

CRS_VALIDATION_PIPELINE_VERSION = "2.6.5"
CRS_VALIDATION_PIPELINE_SEED = 195
CRS_VALIDATION_PIPELINE_STATES = ('PROPOSED', 'APPROVED', 'PUBLISHED', 'RETIRED')
CRS_VALIDATION_PIPELINE_METRICS = ('credit_hours', 'seat_fill_pct', 'prereq_depth', 'completion_pct')


@dataclass
class CoursesValidationPipelineDescriptor:
    """Typed descriptor for Courses CourseCatalog (CRS)."""
    courses_uid: str = field(default_factory=lambda: f"CRS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CourseCatalog"
    lifecycle_state: str = "PROPOSED"
    credit_hours: float = 0.7
    seat_fill_pct: float = 1.75
    prereq_depth: float = 25.0
    completion_pct: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["courses", "crs", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crs(self) -> str:
        """Generate deterministic SHA-256 signature for CourseCatalog."""
        raw_str = f"{self.courses_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.credit_hours:.4f}|crs_validation_pipeline_195"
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

class CoursesValidationPipelineService:
    """Specialized Business Invariant Validator controller for Courses (CRS)."""

    def __init__(self, capacity: int = 295):
        self.capacity = capacity
        self._courses_validation_pipeline_items: Dict[str, CoursesValidationPipelineDescriptor] = {}
        self._courses_validation_pipeline_events: List[str] = []

    def register_course_catalog_crs(self, item: CoursesValidationPipelineDescriptor) -> CoursesValidationPipelineDescriptor:
        """Register CourseCatalog descriptor inside Courses validation_pipeline."""
        uid = item.courses_uid
        self._courses_validation_pipeline_items[uid] = item
        self._courses_validation_pipeline_events.append(f"CRS:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_prereq_edge_crs(self) -> Dict[str, Any]:
        """Summarize credit_hours and seat_fill_pct across registered PrereqEdge records."""
        items = list(self._courses_validation_pipeline_items.values())
        if not items:
            return {"domain": "courses", "archetype": "validation_pipeline", "count": 0, "credit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "credit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "seat_fill_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "courses",
            "archetype": "validation_pipeline",
            "count": len(items),
            "credit_hours_avg": round(avg_m0, 4),
            "seat_fill_pct_avg": round(avg_m1, 4),
        }

@dataclass
class CoursesValidationPipelineCourseCatalogRecord:
    """Business Invariant Validator record for CourseCatalog in Courses (CRS)."""
    course_catalog_id: str
    courses_vapi_stage: str = "PROPOSED"
    credit_hours_vapi: float = 23.1
    crs_vapi_course_tags: List[str] = field(default_factory=lambda: ["CRS", "vapi", "course_catalog"])
    crs_vapi_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_catalog_score_vapi(self, weight: float = 1.25) -> float:
        """Evaluate vapi weighted credit_hours score for CourseCatalog."""
        crs_vapi_course_raw = (self.credit_hours_vapi * weight) + 2.1
        crs_vapi_course_clamped = max(21.0, min(95.0, crs_vapi_course_raw))
        return round(crs_vapi_course_clamped, 4)

    def validate_course_catalog_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CourseCatalog validation_pipeline invariants and credit_hours bounds [21.0, 95.0]."""
        crs_vapi_course_issues: List[str] = []
        if not self.course_catalog_id:
            crs_vapi_course_issues.append("CRS-vapi-01: missing course_catalog_id")
        if self.credit_hours_vapi < 21.0 or self.credit_hours_vapi > 95.0:
            crs_vapi_course_issues.append(f"CRS-vapi-01: credit_hours={self.credit_hours_vapi} outside [21.0, 95.0]")
        if self.courses_vapi_stage not in CRS_VALIDATION_PIPELINE_STATES:
            crs_vapi_course_issues.append(f"CRS-vapi-01: invalid stage {self.courses_vapi_stage}")
        return len(crs_vapi_course_issues) == 0, crs_vapi_course_issues


class CoursesValidationPipelineCourseCatalogProcessor:
    """Business Invariant Validator processor for CourseCatalog within Courses (CRS)."""

    CRS_COURSE_CATALOG_LIMIT = 95
    CRS_COURSE_CATALOG_FACTOR = 1.25

    def __init__(self):
        self._crs_vapi_course_registry: Dict[str, CoursesValidationPipelineCourseCatalogRecord] = {}
        self._crs_vapi_course_audit: List[str] = []

    def upsert_course_catalog_vapi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesValidationPipelineCourseCatalogRecord:
        """Create or update CourseCatalog record with credit_hours in validation_pipeline."""
        crs_vapi_course_rec = CoursesValidationPipelineCourseCatalogRecord(
            course_catalog_id=rec_id,
            courses_vapi_stage=stage,
            credit_hours_vapi=float(value),
        )
        self._crs_vapi_course_registry[rec_id] = crs_vapi_course_rec
        self._crs_vapi_course_audit.append(f"CRS:vapi:CourseCatalog:{rec_id}={value:.2f}")
        return crs_vapi_course_rec

    def entropy_course_catalog_buckets(self, crs_vapi_course_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CourseCatalog."""
        if not crs_vapi_course_points:
            return {"entity": "CourseCatalog", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        crs_vapi_course_lo, crs_vapi_course_hi = min(crs_vapi_course_points), max(crs_vapi_course_points)
        crs_vapi_course_span = (crs_vapi_course_hi - crs_vapi_course_lo) or 1.0
        crs_vapi_course_hist = [0] * bins
        for crs_vapi_course_p in crs_vapi_course_points:
            crs_vapi_course_bi = min(bins - 1, int(((crs_vapi_course_p - crs_vapi_course_lo) / crs_vapi_course_span) * bins))
            crs_vapi_course_hist[crs_vapi_course_bi] += 1
        crs_vapi_course_tot = float(len(crs_vapi_course_points))
        crs_vapi_course_ent = -sum((c / crs_vapi_course_tot) * math.log2(c / crs_vapi_course_tot) for c in crs_vapi_course_hist if c > 0)
        return {
            "entity": "CourseCatalog",
            "bins": crs_vapi_course_hist,
            "entropy": round(crs_vapi_course_ent, 4),
        }

    def filter_course_catalog_above_vapi(self, min_credit_hours: float = 21.0) -> List[CoursesValidationPipelineCourseCatalogRecord]:
        """Return CourseCatalog records in validation_pipeline where credit_hours_vapi >= threshold."""
        return [r for r in self._crs_vapi_course_registry.values() if r.credit_hours_vapi >= min_credit_hours]

    def export_course_catalog_snapshot_vapi(self) -> str:
        """Serialize CourseCatalog validation_pipeline registry state as JSON snapshot."""
        crs_vapi_course_rows = [
            {
                "id": r.course_catalog_id,
                "stage": r.courses_vapi_stage,
                "credit_hours": r.credit_hours_vapi,
                "score": r.compute_course_catalog_score_vapi(),
            }
            for r in self._crs_vapi_course_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "validation_pipeline", "entity": "CourseCatalog", "rows": crs_vapi_course_rows}, indent=2)

@dataclass
class CoursesValidationPipelinePrereqEdgeRecord:
    """Business Invariant Validator record for PrereqEdge in Courses (CRS)."""
    prereq_edge_id: str
    courses_vapi_stage: str = "APPROVED"
    seat_fill_pct_vapi: float = 9.8
    crs_vapi_prereq_tags: List[str] = field(default_factory=lambda: ["CRS", "vapi", "prereq_edge"])
    crs_vapi_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_edge_score_vapi(self, weight: float = 1.42) -> float:
        """Evaluate vapi weighted seat_fill_pct score for PrereqEdge."""
        crs_vapi_prereq_raw = (self.seat_fill_pct_vapi * weight) + 2.8
        crs_vapi_prereq_clamped = max(7.0, min(124.0, crs_vapi_prereq_raw))
        return round(crs_vapi_prereq_clamped, 4)

    def validate_prereq_edge_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PrereqEdge validation_pipeline invariants and seat_fill_pct bounds [7.0, 124.0]."""
        crs_vapi_prereq_issues: List[str] = []
        if not self.prereq_edge_id:
            crs_vapi_prereq_issues.append("CRS-vapi-02: missing prereq_edge_id")
        if self.seat_fill_pct_vapi < 7.0 or self.seat_fill_pct_vapi > 124.0:
            crs_vapi_prereq_issues.append(f"CRS-vapi-02: seat_fill_pct={self.seat_fill_pct_vapi} outside [7.0, 124.0]")
        if self.courses_vapi_stage not in CRS_VALIDATION_PIPELINE_STATES:
            crs_vapi_prereq_issues.append(f"CRS-vapi-02: invalid stage {self.courses_vapi_stage}")
        return len(crs_vapi_prereq_issues) == 0, crs_vapi_prereq_issues


class CoursesValidationPipelinePrereqEdgeProcessor:
    """Business Invariant Validator processor for PrereqEdge within Courses (CRS)."""

    CRS_PREREQ_EDGE_LIMIT = 124
    CRS_PREREQ_EDGE_FACTOR = 1.42

    def __init__(self):
        self._crs_vapi_prereq_registry: Dict[str, CoursesValidationPipelinePrereqEdgeRecord] = {}
        self._crs_vapi_prereq_audit: List[str] = []

    def upsert_prereq_edge_vapi(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesValidationPipelinePrereqEdgeRecord:
        """Create or update PrereqEdge record with seat_fill_pct in validation_pipeline."""
        crs_vapi_prereq_rec = CoursesValidationPipelinePrereqEdgeRecord(
            prereq_edge_id=rec_id,
            courses_vapi_stage=stage,
            seat_fill_pct_vapi=float(value),
        )
        self._crs_vapi_prereq_registry[rec_id] = crs_vapi_prereq_rec
        self._crs_vapi_prereq_audit.append(f"CRS:vapi:PrereqEdge:{rec_id}={value:.2f}")
        return crs_vapi_prereq_rec

    def evaluate_prereq_edge_cohort(self, crs_vapi_prereq_samples: List[float]) -> Dict[str, Any]:
        """Compute PrereqEdge cohort dispersion and z-score outlier count."""
        if not crs_vapi_prereq_samples:
            return {"entity": "PrereqEdge", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        crs_vapi_prereq_scaled = [round((v * self.CRS_PREREQ_EDGE_FACTOR) + 2.8, 4) for v in crs_vapi_prereq_samples]
        crs_vapi_prereq_n = len(crs_vapi_prereq_scaled)
        crs_vapi_prereq_mean = sum(crs_vapi_prereq_scaled) / float(crs_vapi_prereq_n)
        crs_vapi_prereq_var = sum((x - crs_vapi_prereq_mean) ** 2 for x in crs_vapi_prereq_scaled) / float(crs_vapi_prereq_n)
        crs_vapi_prereq_std = math.sqrt(crs_vapi_prereq_var) or 1e-6
        crs_vapi_prereq_outliers = sum(1 for x in crs_vapi_prereq_scaled if abs(x - crs_vapi_prereq_mean) > 2.0 * crs_vapi_prereq_std)
        return {
            "entity": "PrereqEdge",
            "metric": "seat_fill_pct",
            "count": crs_vapi_prereq_n,
            "mean": round(crs_vapi_prereq_mean, 4),
            "std_dev": round(crs_vapi_prereq_std, 4),
            "outliers": crs_vapi_prereq_outliers,
        }

    def filter_prereq_edge_above_vapi(self, min_seat_fill_pct: float = 10.5) -> List[CoursesValidationPipelinePrereqEdgeRecord]:
        """Return PrereqEdge records in validation_pipeline where seat_fill_pct_vapi >= threshold."""
        return [r for r in self._crs_vapi_prereq_registry.values() if r.seat_fill_pct_vapi >= min_seat_fill_pct]

    def export_prereq_edge_snapshot_vapi(self) -> str:
        """Serialize PrereqEdge validation_pipeline registry state as JSON snapshot."""
        crs_vapi_prereq_rows = [
            {
                "id": r.prereq_edge_id,
                "stage": r.courses_vapi_stage,
                "seat_fill_pct": r.seat_fill_pct_vapi,
                "score": r.compute_prereq_edge_score_vapi(),
            }
            for r in self._crs_vapi_prereq_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "validation_pipeline", "entity": "PrereqEdge", "rows": crs_vapi_prereq_rows}, indent=2)

@dataclass
class CoursesValidationPipelineSyllabusDraftRecord:
    """Business Invariant Validator record for SyllabusDraft in Courses (CRS)."""
    syllabus_draft_id: str
    courses_vapi_stage: str = "PUBLISHED"
    prereq_depth_vapi: float = 21.5
    crs_vapi_syllab_tags: List[str] = field(default_factory=lambda: ["CRS", "vapi", "syllabus_draft"])
    crs_vapi_syllab_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_syllabus_draft_score_vapi(self, weight: float = 1.59) -> float:
        """Evaluate vapi weighted prereq_depth score for SyllabusDraft."""
        crs_vapi_syllab_raw = (self.prereq_depth_vapi * weight) + 3.5
        crs_vapi_syllab_clamped = max(18.0, min(153.0, crs_vapi_syllab_raw))
        return round(crs_vapi_syllab_clamped, 4)

    def validate_syllabus_draft_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SyllabusDraft validation_pipeline invariants and prereq_depth bounds [18.0, 153.0]."""
        crs_vapi_syllab_issues: List[str] = []
        if not self.syllabus_draft_id:
            crs_vapi_syllab_issues.append("CRS-vapi-03: missing syllabus_draft_id")
        if self.prereq_depth_vapi < 18.0 or self.prereq_depth_vapi > 153.0:
            crs_vapi_syllab_issues.append(f"CRS-vapi-03: prereq_depth={self.prereq_depth_vapi} outside [18.0, 153.0]")
        if self.courses_vapi_stage not in CRS_VALIDATION_PIPELINE_STATES:
            crs_vapi_syllab_issues.append(f"CRS-vapi-03: invalid stage {self.courses_vapi_stage}")
        return len(crs_vapi_syllab_issues) == 0, crs_vapi_syllab_issues


class CoursesValidationPipelineSyllabusDraftProcessor:
    """Business Invariant Validator processor for SyllabusDraft within Courses (CRS)."""

    CRS_SYLLABUS_DRAFT_LIMIT = 153
    CRS_SYLLABUS_DRAFT_FACTOR = 1.59

    def __init__(self):
        self._crs_vapi_syllab_registry: Dict[str, CoursesValidationPipelineSyllabusDraftRecord] = {}
        self._crs_vapi_syllab_audit: List[str] = []

    def upsert_syllabus_draft_vapi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> CoursesValidationPipelineSyllabusDraftRecord:
        """Create or update SyllabusDraft record with prereq_depth in validation_pipeline."""
        crs_vapi_syllab_rec = CoursesValidationPipelineSyllabusDraftRecord(
            syllabus_draft_id=rec_id,
            courses_vapi_stage=stage,
            prereq_depth_vapi=float(value),
        )
        self._crs_vapi_syllab_registry[rec_id] = crs_vapi_syllab_rec
        self._crs_vapi_syllab_audit.append(f"CRS:vapi:SyllabusDraft:{rec_id}={value:.2f}")
        return crs_vapi_syllab_rec

    def smooth_syllabus_draft_series(self, crs_vapi_syllab_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over SyllabusDraft prereq_depth time series."""
        if not crs_vapi_syllab_series:
            return {"entity": "SyllabusDraft", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        crs_vapi_syllab_ema = crs_vapi_syllab_series[0] * self.CRS_SYLLABUS_DRAFT_FACTOR
        crs_vapi_syllab_prev = crs_vapi_syllab_ema
        for crs_vapi_syllab_pt in crs_vapi_syllab_series[1:]:
            crs_vapi_syllab_prev = crs_vapi_syllab_ema
            crs_vapi_syllab_adj = (crs_vapi_syllab_pt * self.CRS_SYLLABUS_DRAFT_FACTOR) + 3.5
            crs_vapi_syllab_ema = (alpha * crs_vapi_syllab_adj) + ((1.0 - alpha) * crs_vapi_syllab_ema)
        return {
            "entity": "SyllabusDraft",
            "metric": "prereq_depth",
            "ema": round(crs_vapi_syllab_ema, 4),
            "slope": round(crs_vapi_syllab_ema - crs_vapi_syllab_prev, 4),
        }

    def filter_syllabus_draft_above_vapi(self, min_prereq_depth: float = 25.0) -> List[CoursesValidationPipelineSyllabusDraftRecord]:
        """Return SyllabusDraft records in validation_pipeline where prereq_depth_vapi >= threshold."""
        return [r for r in self._crs_vapi_syllab_registry.values() if r.prereq_depth_vapi >= min_prereq_depth]

    def export_syllabus_draft_snapshot_vapi(self) -> str:
        """Serialize SyllabusDraft validation_pipeline registry state as JSON snapshot."""
        crs_vapi_syllab_rows = [
            {
                "id": r.syllabus_draft_id,
                "stage": r.courses_vapi_stage,
                "prereq_depth": r.prereq_depth_vapi,
                "score": r.compute_syllabus_draft_score_vapi(),
            }
            for r in self._crs_vapi_syllab_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "validation_pipeline", "entity": "SyllabusDraft", "rows": crs_vapi_syllab_rows}, indent=2)

@dataclass
class CoursesValidationPipelineTermOfferingRecord:
    """Business Invariant Validator record for TermOffering in Courses (CRS)."""
    term_offering_id: str
    courses_vapi_stage: str = "RETIRED"
    completion_pct_vapi: float = 8.2
    crs_vapi_term_o_tags: List[str] = field(default_factory=lambda: ["CRS", "vapi", "term_offering"])
    crs_vapi_term_o_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_offering_score_vapi(self, weight: float = 1.76) -> float:
        """Evaluate vapi weighted completion_pct score for TermOffering."""
        crs_vapi_term_o_raw = (self.completion_pct_vapi * weight) + 4.2
        crs_vapi_term_o_clamped = max(4.0, min(182.0, crs_vapi_term_o_raw))
        return round(crs_vapi_term_o_clamped, 4)

    def validate_term_offering_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TermOffering validation_pipeline invariants and completion_pct bounds [4.0, 182.0]."""
        crs_vapi_term_o_issues: List[str] = []
        if not self.term_offering_id:
            crs_vapi_term_o_issues.append("CRS-vapi-04: missing term_offering_id")
        if self.completion_pct_vapi < 4.0 or self.completion_pct_vapi > 182.0:
            crs_vapi_term_o_issues.append(f"CRS-vapi-04: completion_pct={self.completion_pct_vapi} outside [4.0, 182.0]")
        if self.courses_vapi_stage not in CRS_VALIDATION_PIPELINE_STATES:
            crs_vapi_term_o_issues.append(f"CRS-vapi-04: invalid stage {self.courses_vapi_stage}")
        return len(crs_vapi_term_o_issues) == 0, crs_vapi_term_o_issues


class CoursesValidationPipelineTermOfferingProcessor:
    """Business Invariant Validator processor for TermOffering within Courses (CRS)."""

    CRS_TERM_OFFERING_LIMIT = 182
    CRS_TERM_OFFERING_FACTOR = 1.76

    def __init__(self):
        self._crs_vapi_term_o_registry: Dict[str, CoursesValidationPipelineTermOfferingRecord] = {}
        self._crs_vapi_term_o_audit: List[str] = []

    def upsert_term_offering_vapi(self, rec_id: str, value: float, stage: str = "RETIRED") -> CoursesValidationPipelineTermOfferingRecord:
        """Create or update TermOffering record with completion_pct in validation_pipeline."""
        crs_vapi_term_o_rec = CoursesValidationPipelineTermOfferingRecord(
            term_offering_id=rec_id,
            courses_vapi_stage=stage,
            completion_pct_vapi=float(value),
        )
        self._crs_vapi_term_o_registry[rec_id] = crs_vapi_term_o_rec
        self._crs_vapi_term_o_audit.append(f"CRS:vapi:TermOffering:{rec_id}={value:.2f}")
        return crs_vapi_term_o_rec

    def quantiles_term_offering_band(self, crs_vapi_term_o_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TermOffering completion_pct."""
        if not crs_vapi_term_o_values:
            return {"entity": "TermOffering", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_vapi_term_o_sorted = sorted(round(v * self.CRS_TERM_OFFERING_FACTOR + 4.2, 4) for v in crs_vapi_term_o_values)
        crs_vapi_term_o_k = len(crs_vapi_term_o_sorted) - 1
        crs_vapi_term_o_p25 = crs_vapi_term_o_sorted[int(0.25 * crs_vapi_term_o_k)]
        crs_vapi_term_o_p50 = crs_vapi_term_o_sorted[int(0.50 * crs_vapi_term_o_k)]
        crs_vapi_term_o_p90 = crs_vapi_term_o_sorted[int(0.90 * crs_vapi_term_o_k)]
        return {
            "entity": "TermOffering",
            "metric": "completion_pct",
            "p25": crs_vapi_term_o_p25,
            "p50": crs_vapi_term_o_p50,
            "p90": crs_vapi_term_o_p90,
        }

    def filter_term_offering_above_vapi(self, min_completion_pct: float = 14.5) -> List[CoursesValidationPipelineTermOfferingRecord]:
        """Return TermOffering records in validation_pipeline where completion_pct_vapi >= threshold."""
        return [r for r in self._crs_vapi_term_o_registry.values() if r.completion_pct_vapi >= min_completion_pct]

    def export_term_offering_snapshot_vapi(self) -> str:
        """Serialize TermOffering validation_pipeline registry state as JSON snapshot."""
        crs_vapi_term_o_rows = [
            {
                "id": r.term_offering_id,
                "stage": r.courses_vapi_stage,
                "completion_pct": r.completion_pct_vapi,
                "score": r.compute_term_offering_score_vapi(),
            }
            for r in self._crs_vapi_term_o_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "validation_pipeline", "entity": "TermOffering", "rows": crs_vapi_term_o_rows}, indent=2)

@dataclass
class CoursesValidationPipelineCloneSnapshotRecord:
    """Business Invariant Validator record for CloneSnapshot in Courses (CRS)."""
    clone_snapshot_id: str
    courses_vapi_stage: str = "PROPOSED"
    credit_hours_vapi: float = 15.2
    crs_vapi_clone__tags: List[str] = field(default_factory=lambda: ["CRS", "vapi", "clone_snapshot"])
    crs_vapi_clone__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clone_snapshot_score_vapi(self, weight: float = 1.08) -> float:
        """Evaluate vapi weighted credit_hours score for CloneSnapshot."""
        crs_vapi_clone__raw = (self.credit_hours_vapi * weight) + 0.2
        crs_vapi_clone__clamped = max(15.0, min(61.0, crs_vapi_clone__raw))
        return round(crs_vapi_clone__clamped, 4)

    def validate_clone_snapshot_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CloneSnapshot validation_pipeline invariants and credit_hours bounds [15.0, 61.0]."""
        crs_vapi_clone__issues: List[str] = []
        if not self.clone_snapshot_id:
            crs_vapi_clone__issues.append("CRS-vapi-05: missing clone_snapshot_id")
        if self.credit_hours_vapi < 15.0 or self.credit_hours_vapi > 61.0:
            crs_vapi_clone__issues.append(f"CRS-vapi-05: credit_hours={self.credit_hours_vapi} outside [15.0, 61.0]")
        if self.courses_vapi_stage not in CRS_VALIDATION_PIPELINE_STATES:
            crs_vapi_clone__issues.append(f"CRS-vapi-05: invalid stage {self.courses_vapi_stage}")
        return len(crs_vapi_clone__issues) == 0, crs_vapi_clone__issues


class CoursesValidationPipelineCloneSnapshotProcessor:
    """Business Invariant Validator processor for CloneSnapshot within Courses (CRS)."""

    CRS_CLONE_SNAPSHOT_LIMIT = 61
    CRS_CLONE_SNAPSHOT_FACTOR = 1.08

    def __init__(self):
        self._crs_vapi_clone__registry: Dict[str, CoursesValidationPipelineCloneSnapshotRecord] = {}
        self._crs_vapi_clone__audit: List[str] = []

    def upsert_clone_snapshot_vapi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesValidationPipelineCloneSnapshotRecord:
        """Create or update CloneSnapshot record with credit_hours in validation_pipeline."""
        crs_vapi_clone__rec = CoursesValidationPipelineCloneSnapshotRecord(
            clone_snapshot_id=rec_id,
            courses_vapi_stage=stage,
            credit_hours_vapi=float(value),
        )
        self._crs_vapi_clone__registry[rec_id] = crs_vapi_clone__rec
        self._crs_vapi_clone__audit.append(f"CRS:vapi:CloneSnapshot:{rec_id}={value:.2f}")
        return crs_vapi_clone__rec

    def audit_clone_snapshot_drift(self, crs_vapi_clone__obs: List[float]) -> Dict[str, Any]:
        """Evaluate CloneSnapshot threshold drift and integrity digest."""
        crs_vapi_clone__breaches = [x for x in crs_vapi_clone__obs if x < 15.0 or x > 61.0]
        crs_vapi_clone__digest_src = f"CRS:vapi:CloneSnapshot:{len(crs_vapi_clone__obs)}:{len(crs_vapi_clone__breaches)}"
        crs_vapi_clone__digest = hashlib.sha256(crs_vapi_clone__digest_src.encode("utf-8")).hexdigest()[:16]
        crs_vapi_clone__ratio = round(len(crs_vapi_clone__breaches) / float(len(crs_vapi_clone__obs)), 4) if crs_vapi_clone__obs else 0.0
        return {
            "entity": "CloneSnapshot",
            "total": len(crs_vapi_clone__obs),
            "breaches": len(crs_vapi_clone__breaches),
            "breach_ratio": crs_vapi_clone__ratio,
            "digest": crs_vapi_clone__digest,
        }

    def filter_clone_snapshot_above_vapi(self, min_credit_hours: float = 29.0) -> List[CoursesValidationPipelineCloneSnapshotRecord]:
        """Return CloneSnapshot records in validation_pipeline where credit_hours_vapi >= threshold."""
        return [r for r in self._crs_vapi_clone__registry.values() if r.credit_hours_vapi >= min_credit_hours]

    def export_clone_snapshot_snapshot_vapi(self) -> str:
        """Serialize CloneSnapshot validation_pipeline registry state as JSON snapshot."""
        crs_vapi_clone__rows = [
            {
                "id": r.clone_snapshot_id,
                "stage": r.courses_vapi_stage,
                "credit_hours": r.credit_hours_vapi,
                "score": r.compute_clone_snapshot_score_vapi(),
            }
            for r in self._crs_vapi_clone__registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "validation_pipeline", "entity": "CloneSnapshot", "rows": crs_vapi_clone__rows}, indent=2)

@dataclass
class CoursesValidationPipelineApprovalGateRecord:
    """Business Invariant Validator record for ApprovalGate in Courses (CRS)."""
    approval_gate_id: str
    courses_vapi_stage: str = "APPROVED"
    seat_fill_pct_vapi: float = 1.9
    crs_vapi_approv_tags: List[str] = field(default_factory=lambda: ["CRS", "vapi", "approval_gate"])
    crs_vapi_approv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_approval_gate_score_vapi(self, weight: float = 1.25) -> float:
        """Evaluate vapi weighted seat_fill_pct score for ApprovalGate."""
        crs_vapi_approv_raw = (self.seat_fill_pct_vapi * weight) + 0.9
        crs_vapi_approv_clamped = max(1.0, min(90.0, crs_vapi_approv_raw))
        return round(crs_vapi_approv_clamped, 4)

    def validate_approval_gate_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ApprovalGate validation_pipeline invariants and seat_fill_pct bounds [1.0, 90.0]."""
        crs_vapi_approv_issues: List[str] = []
        if not self.approval_gate_id:
            crs_vapi_approv_issues.append("CRS-vapi-06: missing approval_gate_id")
        if self.seat_fill_pct_vapi < 1.0 or self.seat_fill_pct_vapi > 90.0:
            crs_vapi_approv_issues.append(f"CRS-vapi-06: seat_fill_pct={self.seat_fill_pct_vapi} outside [1.0, 90.0]")
        if self.courses_vapi_stage not in CRS_VALIDATION_PIPELINE_STATES:
            crs_vapi_approv_issues.append(f"CRS-vapi-06: invalid stage {self.courses_vapi_stage}")
        return len(crs_vapi_approv_issues) == 0, crs_vapi_approv_issues


class CoursesValidationPipelineApprovalGateProcessor:
    """Business Invariant Validator processor for ApprovalGate within Courses (CRS)."""

    CRS_APPROVAL_GATE_LIMIT = 90
    CRS_APPROVAL_GATE_FACTOR = 1.25

    def __init__(self):
        self._crs_vapi_approv_registry: Dict[str, CoursesValidationPipelineApprovalGateRecord] = {}
        self._crs_vapi_approv_audit: List[str] = []

    def upsert_approval_gate_vapi(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesValidationPipelineApprovalGateRecord:
        """Create or update ApprovalGate record with seat_fill_pct in validation_pipeline."""
        crs_vapi_approv_rec = CoursesValidationPipelineApprovalGateRecord(
            approval_gate_id=rec_id,
            courses_vapi_stage=stage,
            seat_fill_pct_vapi=float(value),
        )
        self._crs_vapi_approv_registry[rec_id] = crs_vapi_approv_rec
        self._crs_vapi_approv_audit.append(f"CRS:vapi:ApprovalGate:{rec_id}={value:.2f}")
        return crs_vapi_approv_rec

    def entropy_approval_gate_buckets(self, crs_vapi_approv_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ApprovalGate."""
        if not crs_vapi_approv_points:
            return {"entity": "ApprovalGate", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        crs_vapi_approv_lo, crs_vapi_approv_hi = min(crs_vapi_approv_points), max(crs_vapi_approv_points)
        crs_vapi_approv_span = (crs_vapi_approv_hi - crs_vapi_approv_lo) or 1.0
        crs_vapi_approv_hist = [0] * bins
        for crs_vapi_approv_p in crs_vapi_approv_points:
            crs_vapi_approv_bi = min(bins - 1, int(((crs_vapi_approv_p - crs_vapi_approv_lo) / crs_vapi_approv_span) * bins))
            crs_vapi_approv_hist[crs_vapi_approv_bi] += 1
        crs_vapi_approv_tot = float(len(crs_vapi_approv_points))
        crs_vapi_approv_ent = -sum((c / crs_vapi_approv_tot) * math.log2(c / crs_vapi_approv_tot) for c in crs_vapi_approv_hist if c > 0)
        return {
            "entity": "ApprovalGate",
            "bins": crs_vapi_approv_hist,
            "entropy": round(crs_vapi_approv_ent, 4),
        }

    def filter_approval_gate_above_vapi(self, min_seat_fill_pct: float = 18.5) -> List[CoursesValidationPipelineApprovalGateRecord]:
        """Return ApprovalGate records in validation_pipeline where seat_fill_pct_vapi >= threshold."""
        return [r for r in self._crs_vapi_approv_registry.values() if r.seat_fill_pct_vapi >= min_seat_fill_pct]

    def export_approval_gate_snapshot_vapi(self) -> str:
        """Serialize ApprovalGate validation_pipeline registry state as JSON snapshot."""
        crs_vapi_approv_rows = [
            {
                "id": r.approval_gate_id,
                "stage": r.courses_vapi_stage,
                "seat_fill_pct": r.seat_fill_pct_vapi,
                "score": r.compute_approval_gate_score_vapi(),
            }
            for r in self._crs_vapi_approv_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "validation_pipeline", "entity": "ApprovalGate", "rows": crs_vapi_approv_rows}, indent=2)
