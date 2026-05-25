"""Enterprise LMS Courses: Security Boundary Interceptor.

Domain Code: CRS | Module: courses.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for CourseCatalog, PrereqEdge, and SyllabusDraft.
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

CRS_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
CRS_SECURITY_INTERCEPTOR_SEED = 265
CRS_SECURITY_INTERCEPTOR_STATES = ('PROPOSED', 'APPROVED', 'PUBLISHED', 'RETIRED')
CRS_SECURITY_INTERCEPTOR_METRICS = ('credit_hours', 'seat_fill_pct', 'prereq_depth', 'completion_pct')


@dataclass
class CoursesSecurityInterceptorDescriptor:
    """Typed descriptor for Courses CourseCatalog (CRS)."""
    courses_uid: str = field(default_factory=lambda: f"CRS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CourseCatalog"
    lifecycle_state: str = "PROPOSED"
    credit_hours: float = 0.4
    seat_fill_pct: float = 2.25
    prereq_depth: float = 95.0
    completion_pct: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["courses", "crs", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crs(self) -> str:
        """Generate deterministic SHA-256 signature for CourseCatalog."""
        raw_str = f"{self.courses_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.credit_hours:.4f}|crs_security_interceptor_265"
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

class CoursesSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Courses (CRS)."""

    def __init__(self, capacity: float = 45.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._courses_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_course_catalog_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for CourseCatalog actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._courses_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._courses_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._courses_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_prereq_edge_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from PrereqEdge input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class CoursesSecurityInterceptorCourseCatalogRecord:
    """Security Boundary Interceptor record for CourseCatalog in Courses (CRS)."""
    course_catalog_id: str
    courses_sein_stage: str = "PROPOSED"
    credit_hours_sein: float = 20.3
    crs_sein_course_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "course_catalog"])
    crs_sein_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_catalog_score_sein(self, weight: float = 1.1) -> float:
        """Evaluate sein weighted credit_hours score for CourseCatalog."""
        crs_sein_course_raw = (self.credit_hours_sein * weight) + 4.3
        crs_sein_course_clamped = max(16.0, min(165.0, crs_sein_course_raw))
        return round(crs_sein_course_clamped, 4)

    def validate_course_catalog_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CourseCatalog security_interceptor invariants and credit_hours bounds [16.0, 165.0]."""
        crs_sein_course_issues: List[str] = []
        if not self.course_catalog_id:
            crs_sein_course_issues.append("CRS-sein-01: missing course_catalog_id")
        if self.credit_hours_sein < 16.0 or self.credit_hours_sein > 165.0:
            crs_sein_course_issues.append(f"CRS-sein-01: credit_hours={self.credit_hours_sein} outside [16.0, 165.0]")
        if self.courses_sein_stage not in CRS_SECURITY_INTERCEPTOR_STATES:
            crs_sein_course_issues.append(f"CRS-sein-01: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_course_issues) == 0, crs_sein_course_issues


class CoursesSecurityInterceptorCourseCatalogProcessor:
    """Security Boundary Interceptor processor for CourseCatalog within Courses (CRS)."""

    CRS_COURSE_CATALOG_LIMIT = 165
    CRS_COURSE_CATALOG_FACTOR = 1.1

    def __init__(self):
        self._crs_sein_course_registry: Dict[str, CoursesSecurityInterceptorCourseCatalogRecord] = {}
        self._crs_sein_course_audit: List[str] = []

    def upsert_course_catalog_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesSecurityInterceptorCourseCatalogRecord:
        """Create or update CourseCatalog record with credit_hours in security_interceptor."""
        crs_sein_course_rec = CoursesSecurityInterceptorCourseCatalogRecord(
            course_catalog_id=rec_id,
            courses_sein_stage=stage,
            credit_hours_sein=float(value),
        )
        self._crs_sein_course_registry[rec_id] = crs_sein_course_rec
        self._crs_sein_course_audit.append(f"CRS:sein:CourseCatalog:{rec_id}={value:.2f}")
        return crs_sein_course_rec

    def entropy_course_catalog_buckets(self, crs_sein_course_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CourseCatalog."""
        if not crs_sein_course_points:
            return {"entity": "CourseCatalog", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        crs_sein_course_lo, crs_sein_course_hi = min(crs_sein_course_points), max(crs_sein_course_points)
        crs_sein_course_span = (crs_sein_course_hi - crs_sein_course_lo) or 1.0
        crs_sein_course_hist = [0] * bins
        for crs_sein_course_p in crs_sein_course_points:
            crs_sein_course_bi = min(bins - 1, int(((crs_sein_course_p - crs_sein_course_lo) / crs_sein_course_span) * bins))
            crs_sein_course_hist[crs_sein_course_bi] += 1
        crs_sein_course_tot = float(len(crs_sein_course_points))
        crs_sein_course_ent = -sum((c / crs_sein_course_tot) * math.log2(c / crs_sein_course_tot) for c in crs_sein_course_hist if c > 0)
        return {
            "entity": "CourseCatalog",
            "bins": crs_sein_course_hist,
            "entropy": round(crs_sein_course_ent, 4),
        }

    def filter_course_catalog_above_sein(self, min_credit_hours: float = 16.0) -> List[CoursesSecurityInterceptorCourseCatalogRecord]:
        """Return CourseCatalog records in security_interceptor where credit_hours_sein >= threshold."""
        return [r for r in self._crs_sein_course_registry.values() if r.credit_hours_sein >= min_credit_hours]

    def export_course_catalog_snapshot_sein(self) -> str:
        """Serialize CourseCatalog security_interceptor registry state as JSON snapshot."""
        crs_sein_course_rows = [
            {
                "id": r.course_catalog_id,
                "stage": r.courses_sein_stage,
                "credit_hours": r.credit_hours_sein,
                "score": r.compute_course_catalog_score_sein(),
            }
            for r in self._crs_sein_course_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "security_interceptor", "entity": "CourseCatalog", "rows": crs_sein_course_rows}, indent=2)

@dataclass
class CoursesSecurityInterceptorPrereqEdgeRecord:
    """Security Boundary Interceptor record for PrereqEdge in Courses (CRS)."""
    prereq_edge_id: str
    courses_sein_stage: str = "APPROVED"
    seat_fill_pct_sein: float = 4.6
    crs_sein_prereq_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "prereq_edge"])
    crs_sein_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_edge_score_sein(self, weight: float = 1.27) -> float:
        """Evaluate sein weighted seat_fill_pct score for PrereqEdge."""
        crs_sein_prereq_raw = (self.seat_fill_pct_sein * weight) + 2.6
        crs_sein_prereq_clamped = max(2.0, min(194.0, crs_sein_prereq_raw))
        return round(crs_sein_prereq_clamped, 4)

    def validate_prereq_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PrereqEdge security_interceptor invariants and seat_fill_pct bounds [2.0, 194.0]."""
        crs_sein_prereq_issues: List[str] = []
        if not self.prereq_edge_id:
            crs_sein_prereq_issues.append("CRS-sein-02: missing prereq_edge_id")
        if self.seat_fill_pct_sein < 2.0 or self.seat_fill_pct_sein > 194.0:
            crs_sein_prereq_issues.append(f"CRS-sein-02: seat_fill_pct={self.seat_fill_pct_sein} outside [2.0, 194.0]")
        if self.courses_sein_stage not in CRS_SECURITY_INTERCEPTOR_STATES:
            crs_sein_prereq_issues.append(f"CRS-sein-02: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_prereq_issues) == 0, crs_sein_prereq_issues


class CoursesSecurityInterceptorPrereqEdgeProcessor:
    """Security Boundary Interceptor processor for PrereqEdge within Courses (CRS)."""

    CRS_PREREQ_EDGE_LIMIT = 194
    CRS_PREREQ_EDGE_FACTOR = 1.27

    def __init__(self):
        self._crs_sein_prereq_registry: Dict[str, CoursesSecurityInterceptorPrereqEdgeRecord] = {}
        self._crs_sein_prereq_audit: List[str] = []

    def upsert_prereq_edge_sein(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesSecurityInterceptorPrereqEdgeRecord:
        """Create or update PrereqEdge record with seat_fill_pct in security_interceptor."""
        crs_sein_prereq_rec = CoursesSecurityInterceptorPrereqEdgeRecord(
            prereq_edge_id=rec_id,
            courses_sein_stage=stage,
            seat_fill_pct_sein=float(value),
        )
        self._crs_sein_prereq_registry[rec_id] = crs_sein_prereq_rec
        self._crs_sein_prereq_audit.append(f"CRS:sein:PrereqEdge:{rec_id}={value:.2f}")
        return crs_sein_prereq_rec

    def evaluate_prereq_edge_cohort(self, crs_sein_prereq_samples: List[float]) -> Dict[str, Any]:
        """Compute PrereqEdge cohort dispersion and z-score outlier count."""
        if not crs_sein_prereq_samples:
            return {"entity": "PrereqEdge", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        crs_sein_prereq_scaled = [round((v * self.CRS_PREREQ_EDGE_FACTOR) + 2.6, 4) for v in crs_sein_prereq_samples]
        crs_sein_prereq_n = len(crs_sein_prereq_scaled)
        crs_sein_prereq_mean = sum(crs_sein_prereq_scaled) / float(crs_sein_prereq_n)
        crs_sein_prereq_var = sum((x - crs_sein_prereq_mean) ** 2 for x in crs_sein_prereq_scaled) / float(crs_sein_prereq_n)
        crs_sein_prereq_std = math.sqrt(crs_sein_prereq_var) or 1e-6
        crs_sein_prereq_outliers = sum(1 for x in crs_sein_prereq_scaled if abs(x - crs_sein_prereq_mean) > 2.0 * crs_sein_prereq_std)
        return {
            "entity": "PrereqEdge",
            "metric": "seat_fill_pct",
            "count": crs_sein_prereq_n,
            "mean": round(crs_sein_prereq_mean, 4),
            "std_dev": round(crs_sein_prereq_std, 4),
            "outliers": crs_sein_prereq_outliers,
        }

    def filter_prereq_edge_above_sein(self, min_seat_fill_pct: float = 5.5) -> List[CoursesSecurityInterceptorPrereqEdgeRecord]:
        """Return PrereqEdge records in security_interceptor where seat_fill_pct_sein >= threshold."""
        return [r for r in self._crs_sein_prereq_registry.values() if r.seat_fill_pct_sein >= min_seat_fill_pct]

    def export_prereq_edge_snapshot_sein(self) -> str:
        """Serialize PrereqEdge security_interceptor registry state as JSON snapshot."""
        crs_sein_prereq_rows = [
            {
                "id": r.prereq_edge_id,
                "stage": r.courses_sein_stage,
                "seat_fill_pct": r.seat_fill_pct_sein,
                "score": r.compute_prereq_edge_score_sein(),
            }
            for r in self._crs_sein_prereq_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "security_interceptor", "entity": "PrereqEdge", "rows": crs_sein_prereq_rows}, indent=2)

@dataclass
class CoursesSecurityInterceptorSyllabusDraftRecord:
    """Security Boundary Interceptor record for SyllabusDraft in Courses (CRS)."""
    syllabus_draft_id: str
    courses_sein_stage: str = "PUBLISHED"
    prereq_depth_sein: float = 13.9
    crs_sein_syllab_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "syllabus_draft"])
    crs_sein_syllab_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_syllabus_draft_score_sein(self, weight: float = 1.44) -> float:
        """Evaluate sein weighted prereq_depth score for SyllabusDraft."""
        crs_sein_syllab_raw = (self.prereq_depth_sein * weight) + 0.9
        crs_sein_syllab_clamped = max(13.0, min(73.0, crs_sein_syllab_raw))
        return round(crs_sein_syllab_clamped, 4)

    def validate_syllabus_draft_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SyllabusDraft security_interceptor invariants and prereq_depth bounds [13.0, 73.0]."""
        crs_sein_syllab_issues: List[str] = []
        if not self.syllabus_draft_id:
            crs_sein_syllab_issues.append("CRS-sein-03: missing syllabus_draft_id")
        if self.prereq_depth_sein < 13.0 or self.prereq_depth_sein > 73.0:
            crs_sein_syllab_issues.append(f"CRS-sein-03: prereq_depth={self.prereq_depth_sein} outside [13.0, 73.0]")
        if self.courses_sein_stage not in CRS_SECURITY_INTERCEPTOR_STATES:
            crs_sein_syllab_issues.append(f"CRS-sein-03: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_syllab_issues) == 0, crs_sein_syllab_issues


class CoursesSecurityInterceptorSyllabusDraftProcessor:
    """Security Boundary Interceptor processor for SyllabusDraft within Courses (CRS)."""

    CRS_SYLLABUS_DRAFT_LIMIT = 73
    CRS_SYLLABUS_DRAFT_FACTOR = 1.44

    def __init__(self):
        self._crs_sein_syllab_registry: Dict[str, CoursesSecurityInterceptorSyllabusDraftRecord] = {}
        self._crs_sein_syllab_audit: List[str] = []

    def upsert_syllabus_draft_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> CoursesSecurityInterceptorSyllabusDraftRecord:
        """Create or update SyllabusDraft record with prereq_depth in security_interceptor."""
        crs_sein_syllab_rec = CoursesSecurityInterceptorSyllabusDraftRecord(
            syllabus_draft_id=rec_id,
            courses_sein_stage=stage,
            prereq_depth_sein=float(value),
        )
        self._crs_sein_syllab_registry[rec_id] = crs_sein_syllab_rec
        self._crs_sein_syllab_audit.append(f"CRS:sein:SyllabusDraft:{rec_id}={value:.2f}")
        return crs_sein_syllab_rec

    def smooth_syllabus_draft_series(self, crs_sein_syllab_series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over SyllabusDraft prereq_depth time series."""
        if not crs_sein_syllab_series:
            return {"entity": "SyllabusDraft", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        crs_sein_syllab_ema = crs_sein_syllab_series[0] * self.CRS_SYLLABUS_DRAFT_FACTOR
        crs_sein_syllab_prev = crs_sein_syllab_ema
        for crs_sein_syllab_pt in crs_sein_syllab_series[1:]:
            crs_sein_syllab_prev = crs_sein_syllab_ema
            crs_sein_syllab_adj = (crs_sein_syllab_pt * self.CRS_SYLLABUS_DRAFT_FACTOR) + 0.9
            crs_sein_syllab_ema = (alpha * crs_sein_syllab_adj) + ((1.0 - alpha) * crs_sein_syllab_ema)
        return {
            "entity": "SyllabusDraft",
            "metric": "prereq_depth",
            "ema": round(crs_sein_syllab_ema, 4),
            "slope": round(crs_sein_syllab_ema - crs_sein_syllab_prev, 4),
        }

    def filter_syllabus_draft_above_sein(self, min_prereq_depth: float = 20.0) -> List[CoursesSecurityInterceptorSyllabusDraftRecord]:
        """Return SyllabusDraft records in security_interceptor where prereq_depth_sein >= threshold."""
        return [r for r in self._crs_sein_syllab_registry.values() if r.prereq_depth_sein >= min_prereq_depth]

    def export_syllabus_draft_snapshot_sein(self) -> str:
        """Serialize SyllabusDraft security_interceptor registry state as JSON snapshot."""
        crs_sein_syllab_rows = [
            {
                "id": r.syllabus_draft_id,
                "stage": r.courses_sein_stage,
                "prereq_depth": r.prereq_depth_sein,
                "score": r.compute_syllabus_draft_score_sein(),
            }
            for r in self._crs_sein_syllab_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "security_interceptor", "entity": "SyllabusDraft", "rows": crs_sein_syllab_rows}, indent=2)

@dataclass
class CoursesSecurityInterceptorTermOfferingRecord:
    """Security Boundary Interceptor record for TermOffering in Courses (CRS)."""
    term_offering_id: str
    courses_sein_stage: str = "RETIRED"
    completion_pct_sein: float = 27.9
    crs_sein_term_o_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "term_offering"])
    crs_sein_term_o_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_offering_score_sein(self, weight: float = 1.61) -> float:
        """Evaluate sein weighted completion_pct score for TermOffering."""
        crs_sein_term_o_raw = (self.completion_pct_sein * weight) + 3.9
        crs_sein_term_o_clamped = max(24.0, min(102.0, crs_sein_term_o_raw))
        return round(crs_sein_term_o_clamped, 4)

    def validate_term_offering_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TermOffering security_interceptor invariants and completion_pct bounds [24.0, 102.0]."""
        crs_sein_term_o_issues: List[str] = []
        if not self.term_offering_id:
            crs_sein_term_o_issues.append("CRS-sein-04: missing term_offering_id")
        if self.completion_pct_sein < 24.0 or self.completion_pct_sein > 102.0:
            crs_sein_term_o_issues.append(f"CRS-sein-04: completion_pct={self.completion_pct_sein} outside [24.0, 102.0]")
        if self.courses_sein_stage not in CRS_SECURITY_INTERCEPTOR_STATES:
            crs_sein_term_o_issues.append(f"CRS-sein-04: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_term_o_issues) == 0, crs_sein_term_o_issues


class CoursesSecurityInterceptorTermOfferingProcessor:
    """Security Boundary Interceptor processor for TermOffering within Courses (CRS)."""

    CRS_TERM_OFFERING_LIMIT = 102
    CRS_TERM_OFFERING_FACTOR = 1.61

    def __init__(self):
        self._crs_sein_term_o_registry: Dict[str, CoursesSecurityInterceptorTermOfferingRecord] = {}
        self._crs_sein_term_o_audit: List[str] = []

    def upsert_term_offering_sein(self, rec_id: str, value: float, stage: str = "RETIRED") -> CoursesSecurityInterceptorTermOfferingRecord:
        """Create or update TermOffering record with completion_pct in security_interceptor."""
        crs_sein_term_o_rec = CoursesSecurityInterceptorTermOfferingRecord(
            term_offering_id=rec_id,
            courses_sein_stage=stage,
            completion_pct_sein=float(value),
        )
        self._crs_sein_term_o_registry[rec_id] = crs_sein_term_o_rec
        self._crs_sein_term_o_audit.append(f"CRS:sein:TermOffering:{rec_id}={value:.2f}")
        return crs_sein_term_o_rec

    def quantiles_term_offering_band(self, crs_sein_term_o_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TermOffering completion_pct."""
        if not crs_sein_term_o_values:
            return {"entity": "TermOffering", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_sein_term_o_sorted = sorted(round(v * self.CRS_TERM_OFFERING_FACTOR + 3.9, 4) for v in crs_sein_term_o_values)
        crs_sein_term_o_k = len(crs_sein_term_o_sorted) - 1
        crs_sein_term_o_p25 = crs_sein_term_o_sorted[int(0.25 * crs_sein_term_o_k)]
        crs_sein_term_o_p50 = crs_sein_term_o_sorted[int(0.50 * crs_sein_term_o_k)]
        crs_sein_term_o_p90 = crs_sein_term_o_sorted[int(0.90 * crs_sein_term_o_k)]
        return {
            "entity": "TermOffering",
            "metric": "completion_pct",
            "p25": crs_sein_term_o_p25,
            "p50": crs_sein_term_o_p50,
            "p90": crs_sein_term_o_p90,
        }

    def filter_term_offering_above_sein(self, min_completion_pct: float = 34.5) -> List[CoursesSecurityInterceptorTermOfferingRecord]:
        """Return TermOffering records in security_interceptor where completion_pct_sein >= threshold."""
        return [r for r in self._crs_sein_term_o_registry.values() if r.completion_pct_sein >= min_completion_pct]

    def export_term_offering_snapshot_sein(self) -> str:
        """Serialize TermOffering security_interceptor registry state as JSON snapshot."""
        crs_sein_term_o_rows = [
            {
                "id": r.term_offering_id,
                "stage": r.courses_sein_stage,
                "completion_pct": r.completion_pct_sein,
                "score": r.compute_term_offering_score_sein(),
            }
            for r in self._crs_sein_term_o_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "security_interceptor", "entity": "TermOffering", "rows": crs_sein_term_o_rows}, indent=2)

@dataclass
class CoursesSecurityInterceptorCloneSnapshotRecord:
    """Security Boundary Interceptor record for CloneSnapshot in Courses (CRS)."""
    clone_snapshot_id: str
    courses_sein_stage: str = "PROPOSED"
    credit_hours_sein: float = 12.2
    crs_sein_clone__tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "clone_snapshot"])
    crs_sein_clone__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clone_snapshot_score_sein(self, weight: float = 1.78) -> float:
        """Evaluate sein weighted credit_hours score for CloneSnapshot."""
        crs_sein_clone__raw = (self.credit_hours_sein * weight) + 2.2
        crs_sein_clone__clamped = max(10.0, min(131.0, crs_sein_clone__raw))
        return round(crs_sein_clone__clamped, 4)

    def validate_clone_snapshot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CloneSnapshot security_interceptor invariants and credit_hours bounds [10.0, 131.0]."""
        crs_sein_clone__issues: List[str] = []
        if not self.clone_snapshot_id:
            crs_sein_clone__issues.append("CRS-sein-05: missing clone_snapshot_id")
        if self.credit_hours_sein < 10.0 or self.credit_hours_sein > 131.0:
            crs_sein_clone__issues.append(f"CRS-sein-05: credit_hours={self.credit_hours_sein} outside [10.0, 131.0]")
        if self.courses_sein_stage not in CRS_SECURITY_INTERCEPTOR_STATES:
            crs_sein_clone__issues.append(f"CRS-sein-05: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_clone__issues) == 0, crs_sein_clone__issues


class CoursesSecurityInterceptorCloneSnapshotProcessor:
    """Security Boundary Interceptor processor for CloneSnapshot within Courses (CRS)."""

    CRS_CLONE_SNAPSHOT_LIMIT = 131
    CRS_CLONE_SNAPSHOT_FACTOR = 1.78

    def __init__(self):
        self._crs_sein_clone__registry: Dict[str, CoursesSecurityInterceptorCloneSnapshotRecord] = {}
        self._crs_sein_clone__audit: List[str] = []

    def upsert_clone_snapshot_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesSecurityInterceptorCloneSnapshotRecord:
        """Create or update CloneSnapshot record with credit_hours in security_interceptor."""
        crs_sein_clone__rec = CoursesSecurityInterceptorCloneSnapshotRecord(
            clone_snapshot_id=rec_id,
            courses_sein_stage=stage,
            credit_hours_sein=float(value),
        )
        self._crs_sein_clone__registry[rec_id] = crs_sein_clone__rec
        self._crs_sein_clone__audit.append(f"CRS:sein:CloneSnapshot:{rec_id}={value:.2f}")
        return crs_sein_clone__rec

    def audit_clone_snapshot_drift(self, crs_sein_clone__obs: List[float]) -> Dict[str, Any]:
        """Evaluate CloneSnapshot threshold drift and integrity digest."""
        crs_sein_clone__breaches = [x for x in crs_sein_clone__obs if x < 10.0 or x > 131.0]
        crs_sein_clone__digest_src = f"CRS:sein:CloneSnapshot:{len(crs_sein_clone__obs)}:{len(crs_sein_clone__breaches)}"
        crs_sein_clone__digest = hashlib.sha256(crs_sein_clone__digest_src.encode("utf-8")).hexdigest()[:16]
        crs_sein_clone__ratio = round(len(crs_sein_clone__breaches) / float(len(crs_sein_clone__obs)), 4) if crs_sein_clone__obs else 0.0
        return {
            "entity": "CloneSnapshot",
            "total": len(crs_sein_clone__obs),
            "breaches": len(crs_sein_clone__breaches),
            "breach_ratio": crs_sein_clone__ratio,
            "digest": crs_sein_clone__digest,
        }

    def filter_clone_snapshot_above_sein(self, min_credit_hours: float = 24.0) -> List[CoursesSecurityInterceptorCloneSnapshotRecord]:
        """Return CloneSnapshot records in security_interceptor where credit_hours_sein >= threshold."""
        return [r for r in self._crs_sein_clone__registry.values() if r.credit_hours_sein >= min_credit_hours]

    def export_clone_snapshot_snapshot_sein(self) -> str:
        """Serialize CloneSnapshot security_interceptor registry state as JSON snapshot."""
        crs_sein_clone__rows = [
            {
                "id": r.clone_snapshot_id,
                "stage": r.courses_sein_stage,
                "credit_hours": r.credit_hours_sein,
                "score": r.compute_clone_snapshot_score_sein(),
            }
            for r in self._crs_sein_clone__registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "security_interceptor", "entity": "CloneSnapshot", "rows": crs_sein_clone__rows}, indent=2)

@dataclass
class CoursesSecurityInterceptorApprovalGateRecord:
    """Security Boundary Interceptor record for ApprovalGate in Courses (CRS)."""
    approval_gate_id: str
    courses_sein_stage: str = "APPROVED"
    seat_fill_pct_sein: float = 21.5
    crs_sein_approv_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "approval_gate"])
    crs_sein_approv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_approval_gate_score_sein(self, weight: float = 1.1) -> float:
        """Evaluate sein weighted seat_fill_pct score for ApprovalGate."""
        crs_sein_approv_raw = (self.seat_fill_pct_sein * weight) + 0.5
        crs_sein_approv_clamped = max(21.0, min(160.0, crs_sein_approv_raw))
        return round(crs_sein_approv_clamped, 4)

    def validate_approval_gate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ApprovalGate security_interceptor invariants and seat_fill_pct bounds [21.0, 160.0]."""
        crs_sein_approv_issues: List[str] = []
        if not self.approval_gate_id:
            crs_sein_approv_issues.append("CRS-sein-06: missing approval_gate_id")
        if self.seat_fill_pct_sein < 21.0 or self.seat_fill_pct_sein > 160.0:
            crs_sein_approv_issues.append(f"CRS-sein-06: seat_fill_pct={self.seat_fill_pct_sein} outside [21.0, 160.0]")
        if self.courses_sein_stage not in CRS_SECURITY_INTERCEPTOR_STATES:
            crs_sein_approv_issues.append(f"CRS-sein-06: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_approv_issues) == 0, crs_sein_approv_issues


class CoursesSecurityInterceptorApprovalGateProcessor:
    """Security Boundary Interceptor processor for ApprovalGate within Courses (CRS)."""

    CRS_APPROVAL_GATE_LIMIT = 160
    CRS_APPROVAL_GATE_FACTOR = 1.1

    def __init__(self):
        self._crs_sein_approv_registry: Dict[str, CoursesSecurityInterceptorApprovalGateRecord] = {}
        self._crs_sein_approv_audit: List[str] = []

    def upsert_approval_gate_sein(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesSecurityInterceptorApprovalGateRecord:
        """Create or update ApprovalGate record with seat_fill_pct in security_interceptor."""
        crs_sein_approv_rec = CoursesSecurityInterceptorApprovalGateRecord(
            approval_gate_id=rec_id,
            courses_sein_stage=stage,
            seat_fill_pct_sein=float(value),
        )
        self._crs_sein_approv_registry[rec_id] = crs_sein_approv_rec
        self._crs_sein_approv_audit.append(f"CRS:sein:ApprovalGate:{rec_id}={value:.2f}")
        return crs_sein_approv_rec

    def entropy_approval_gate_buckets(self, crs_sein_approv_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ApprovalGate."""
        if not crs_sein_approv_points:
            return {"entity": "ApprovalGate", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        crs_sein_approv_lo, crs_sein_approv_hi = min(crs_sein_approv_points), max(crs_sein_approv_points)
        crs_sein_approv_span = (crs_sein_approv_hi - crs_sein_approv_lo) or 1.0
        crs_sein_approv_hist = [0] * bins
        for crs_sein_approv_p in crs_sein_approv_points:
            crs_sein_approv_bi = min(bins - 1, int(((crs_sein_approv_p - crs_sein_approv_lo) / crs_sein_approv_span) * bins))
            crs_sein_approv_hist[crs_sein_approv_bi] += 1
        crs_sein_approv_tot = float(len(crs_sein_approv_points))
        crs_sein_approv_ent = -sum((c / crs_sein_approv_tot) * math.log2(c / crs_sein_approv_tot) for c in crs_sein_approv_hist if c > 0)
        return {
            "entity": "ApprovalGate",
            "bins": crs_sein_approv_hist,
            "entropy": round(crs_sein_approv_ent, 4),
        }

    def filter_approval_gate_above_sein(self, min_seat_fill_pct: float = 38.5) -> List[CoursesSecurityInterceptorApprovalGateRecord]:
        """Return ApprovalGate records in security_interceptor where seat_fill_pct_sein >= threshold."""
        return [r for r in self._crs_sein_approv_registry.values() if r.seat_fill_pct_sein >= min_seat_fill_pct]

    def export_approval_gate_snapshot_sein(self) -> str:
        """Serialize ApprovalGate security_interceptor registry state as JSON snapshot."""
        crs_sein_approv_rows = [
            {
                "id": r.approval_gate_id,
                "stage": r.courses_sein_stage,
                "seat_fill_pct": r.seat_fill_pct_sein,
                "score": r.compute_approval_gate_score_sein(),
            }
            for r in self._crs_sein_approv_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "security_interceptor", "entity": "ApprovalGate", "rows": crs_sein_approv_rows}, indent=2)
