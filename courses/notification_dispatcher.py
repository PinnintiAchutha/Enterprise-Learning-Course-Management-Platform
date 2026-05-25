"""Enterprise LMS Courses: Alert & Notification Dispatcher.

Domain Code: CRS | Module: courses.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for CourseCatalog, PrereqEdge, and SyllabusDraft.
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

CRS_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
CRS_NOTIFICATION_DISPATCHER_SEED = 286
CRS_NOTIFICATION_DISPATCHER_STATES = ('PROPOSED', 'APPROVED', 'PUBLISHED', 'RETIRED')
CRS_NOTIFICATION_DISPATCHER_METRICS = ('credit_hours', 'seat_fill_pct', 'prereq_depth', 'completion_pct')


@dataclass
class CoursesNotificationDispatcherDescriptor:
    """Typed descriptor for Courses CourseCatalog (CRS)."""
    courses_uid: str = field(default_factory=lambda: f"CRS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CourseCatalog"
    lifecycle_state: str = "PROPOSED"
    credit_hours: float = 0.61
    seat_fill_pct: float = 1.8
    prereq_depth: float = 26.0
    completion_pct: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["courses", "crs", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crs(self) -> str:
        """Generate deterministic SHA-256 signature for CourseCatalog."""
        raw_str = f"{self.courses_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.credit_hours:.4f}|crs_notification_dispatcher_286"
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

class CoursesNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Courses (CRS)."""

    def __init__(self, capacity: int = 386):
        self.capacity = capacity
        self._courses_notification_dispatcher_items: Dict[str, CoursesNotificationDispatcherDescriptor] = {}
        self._courses_notification_dispatcher_events: List[str] = []

    def register_course_catalog_crs(self, item: CoursesNotificationDispatcherDescriptor) -> CoursesNotificationDispatcherDescriptor:
        """Register CourseCatalog descriptor inside Courses notification_dispatcher."""
        uid = item.courses_uid
        self._courses_notification_dispatcher_items[uid] = item
        self._courses_notification_dispatcher_events.append(f"CRS:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_prereq_edge_crs(self) -> Dict[str, Any]:
        """Summarize credit_hours and seat_fill_pct across registered PrereqEdge records."""
        items = list(self._courses_notification_dispatcher_items.values())
        if not items:
            return {"domain": "courses", "archetype": "notification_dispatcher", "count": 0, "credit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "credit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "seat_fill_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "courses",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "credit_hours_avg": round(avg_m0, 4),
            "seat_fill_pct_avg": round(avg_m1, 4),
        }

@dataclass
class CoursesNotificationDispatcherCourseCatalogRecord:
    """Alert & Notification Dispatcher record for CourseCatalog in Courses (CRS)."""
    course_catalog_id: str
    courses_nodi_stage: str = "PROPOSED"
    credit_hours_nodi: float = 13.2
    crs_nodi_course_tags: List[str] = field(default_factory=lambda: ["CRS", "nodi", "course_catalog"])
    crs_nodi_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_catalog_score_nodi(self, weight: float = 1.31) -> float:
        """Evaluate nodi weighted credit_hours score for CourseCatalog."""
        crs_nodi_course_raw = (self.credit_hours_nodi * weight) + 1.2
        crs_nodi_course_clamped = max(12.0, min(186.0, crs_nodi_course_raw))
        return round(crs_nodi_course_clamped, 4)

    def validate_course_catalog_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CourseCatalog notification_dispatcher invariants and credit_hours bounds [12.0, 186.0]."""
        crs_nodi_course_issues: List[str] = []
        if not self.course_catalog_id:
            crs_nodi_course_issues.append("CRS-nodi-01: missing course_catalog_id")
        if self.credit_hours_nodi < 12.0 or self.credit_hours_nodi > 186.0:
            crs_nodi_course_issues.append(f"CRS-nodi-01: credit_hours={self.credit_hours_nodi} outside [12.0, 186.0]")
        if self.courses_nodi_stage not in CRS_NOTIFICATION_DISPATCHER_STATES:
            crs_nodi_course_issues.append(f"CRS-nodi-01: invalid stage {self.courses_nodi_stage}")
        return len(crs_nodi_course_issues) == 0, crs_nodi_course_issues


class CoursesNotificationDispatcherCourseCatalogProcessor:
    """Alert & Notification Dispatcher processor for CourseCatalog within Courses (CRS)."""

    CRS_COURSE_CATALOG_LIMIT = 186
    CRS_COURSE_CATALOG_FACTOR = 1.31

    def __init__(self):
        self._crs_nodi_course_registry: Dict[str, CoursesNotificationDispatcherCourseCatalogRecord] = {}
        self._crs_nodi_course_audit: List[str] = []

    def upsert_course_catalog_nodi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesNotificationDispatcherCourseCatalogRecord:
        """Create or update CourseCatalog record with credit_hours in notification_dispatcher."""
        crs_nodi_course_rec = CoursesNotificationDispatcherCourseCatalogRecord(
            course_catalog_id=rec_id,
            courses_nodi_stage=stage,
            credit_hours_nodi=float(value),
        )
        self._crs_nodi_course_registry[rec_id] = crs_nodi_course_rec
        self._crs_nodi_course_audit.append(f"CRS:nodi:CourseCatalog:{rec_id}={value:.2f}")
        return crs_nodi_course_rec

    def quantiles_course_catalog_band(self, crs_nodi_course_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CourseCatalog credit_hours."""
        if not crs_nodi_course_values:
            return {"entity": "CourseCatalog", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_nodi_course_sorted = sorted(round(v * self.CRS_COURSE_CATALOG_FACTOR + 1.2, 4) for v in crs_nodi_course_values)
        crs_nodi_course_k = len(crs_nodi_course_sorted) - 1
        crs_nodi_course_p25 = crs_nodi_course_sorted[int(0.25 * crs_nodi_course_k)]
        crs_nodi_course_p50 = crs_nodi_course_sorted[int(0.50 * crs_nodi_course_k)]
        crs_nodi_course_p90 = crs_nodi_course_sorted[int(0.90 * crs_nodi_course_k)]
        return {
            "entity": "CourseCatalog",
            "metric": "credit_hours",
            "p25": crs_nodi_course_p25,
            "p50": crs_nodi_course_p50,
            "p90": crs_nodi_course_p90,
        }

    def filter_course_catalog_above_nodi(self, min_credit_hours: float = 12.0) -> List[CoursesNotificationDispatcherCourseCatalogRecord]:
        """Return CourseCatalog records in notification_dispatcher where credit_hours_nodi >= threshold."""
        return [r for r in self._crs_nodi_course_registry.values() if r.credit_hours_nodi >= min_credit_hours]

    def export_course_catalog_snapshot_nodi(self) -> str:
        """Serialize CourseCatalog notification_dispatcher registry state as JSON snapshot."""
        crs_nodi_course_rows = [
            {
                "id": r.course_catalog_id,
                "stage": r.courses_nodi_stage,
                "credit_hours": r.credit_hours_nodi,
                "score": r.compute_course_catalog_score_nodi(),
            }
            for r in self._crs_nodi_course_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "notification_dispatcher", "entity": "CourseCatalog", "rows": crs_nodi_course_rows}, indent=2)

@dataclass
class CoursesNotificationDispatcherPrereqEdgeRecord:
    """Alert & Notification Dispatcher record for PrereqEdge in Courses (CRS)."""
    prereq_edge_id: str
    courses_nodi_stage: str = "APPROVED"
    seat_fill_pct_nodi: float = 24.6
    crs_nodi_prereq_tags: List[str] = field(default_factory=lambda: ["CRS", "nodi", "prereq_edge"])
    crs_nodi_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_edge_score_nodi(self, weight: float = 1.48) -> float:
        """Evaluate nodi weighted seat_fill_pct score for PrereqEdge."""
        crs_nodi_prereq_raw = (self.seat_fill_pct_nodi * weight) + 1.6
        crs_nodi_prereq_clamped = max(23.0, min(65.0, crs_nodi_prereq_raw))
        return round(crs_nodi_prereq_clamped, 4)

    def validate_prereq_edge_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PrereqEdge notification_dispatcher invariants and seat_fill_pct bounds [23.0, 65.0]."""
        crs_nodi_prereq_issues: List[str] = []
        if not self.prereq_edge_id:
            crs_nodi_prereq_issues.append("CRS-nodi-02: missing prereq_edge_id")
        if self.seat_fill_pct_nodi < 23.0 or self.seat_fill_pct_nodi > 65.0:
            crs_nodi_prereq_issues.append(f"CRS-nodi-02: seat_fill_pct={self.seat_fill_pct_nodi} outside [23.0, 65.0]")
        if self.courses_nodi_stage not in CRS_NOTIFICATION_DISPATCHER_STATES:
            crs_nodi_prereq_issues.append(f"CRS-nodi-02: invalid stage {self.courses_nodi_stage}")
        return len(crs_nodi_prereq_issues) == 0, crs_nodi_prereq_issues


class CoursesNotificationDispatcherPrereqEdgeProcessor:
    """Alert & Notification Dispatcher processor for PrereqEdge within Courses (CRS)."""

    CRS_PREREQ_EDGE_LIMIT = 65
    CRS_PREREQ_EDGE_FACTOR = 1.48

    def __init__(self):
        self._crs_nodi_prereq_registry: Dict[str, CoursesNotificationDispatcherPrereqEdgeRecord] = {}
        self._crs_nodi_prereq_audit: List[str] = []

    def upsert_prereq_edge_nodi(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesNotificationDispatcherPrereqEdgeRecord:
        """Create or update PrereqEdge record with seat_fill_pct in notification_dispatcher."""
        crs_nodi_prereq_rec = CoursesNotificationDispatcherPrereqEdgeRecord(
            prereq_edge_id=rec_id,
            courses_nodi_stage=stage,
            seat_fill_pct_nodi=float(value),
        )
        self._crs_nodi_prereq_registry[rec_id] = crs_nodi_prereq_rec
        self._crs_nodi_prereq_audit.append(f"CRS:nodi:PrereqEdge:{rec_id}={value:.2f}")
        return crs_nodi_prereq_rec

    def audit_prereq_edge_drift(self, crs_nodi_prereq_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PrereqEdge threshold drift and integrity digest."""
        crs_nodi_prereq_breaches = [x for x in crs_nodi_prereq_obs if x < 23.0 or x > 65.0]
        crs_nodi_prereq_digest_src = f"CRS:nodi:PrereqEdge:{len(crs_nodi_prereq_obs)}:{len(crs_nodi_prereq_breaches)}"
        crs_nodi_prereq_digest = hashlib.sha256(crs_nodi_prereq_digest_src.encode("utf-8")).hexdigest()[:16]
        crs_nodi_prereq_ratio = round(len(crs_nodi_prereq_breaches) / float(len(crs_nodi_prereq_obs)), 4) if crs_nodi_prereq_obs else 0.0
        return {
            "entity": "PrereqEdge",
            "total": len(crs_nodi_prereq_obs),
            "breaches": len(crs_nodi_prereq_breaches),
            "breach_ratio": crs_nodi_prereq_ratio,
            "digest": crs_nodi_prereq_digest,
        }

    def filter_prereq_edge_above_nodi(self, min_seat_fill_pct: float = 26.5) -> List[CoursesNotificationDispatcherPrereqEdgeRecord]:
        """Return PrereqEdge records in notification_dispatcher where seat_fill_pct_nodi >= threshold."""
        return [r for r in self._crs_nodi_prereq_registry.values() if r.seat_fill_pct_nodi >= min_seat_fill_pct]

    def export_prereq_edge_snapshot_nodi(self) -> str:
        """Serialize PrereqEdge notification_dispatcher registry state as JSON snapshot."""
        crs_nodi_prereq_rows = [
            {
                "id": r.prereq_edge_id,
                "stage": r.courses_nodi_stage,
                "seat_fill_pct": r.seat_fill_pct_nodi,
                "score": r.compute_prereq_edge_score_nodi(),
            }
            for r in self._crs_nodi_prereq_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "notification_dispatcher", "entity": "PrereqEdge", "rows": crs_nodi_prereq_rows}, indent=2)

@dataclass
class CoursesNotificationDispatcherSyllabusDraftRecord:
    """Alert & Notification Dispatcher record for SyllabusDraft in Courses (CRS)."""
    syllabus_draft_id: str
    courses_nodi_stage: str = "PUBLISHED"
    prereq_depth_nodi: float = 11.0
    crs_nodi_syllab_tags: List[str] = field(default_factory=lambda: ["CRS", "nodi", "syllabus_draft"])
    crs_nodi_syllab_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_syllabus_draft_score_nodi(self, weight: float = 1.65) -> float:
        """Evaluate nodi weighted prereq_depth score for SyllabusDraft."""
        crs_nodi_syllab_raw = (self.prereq_depth_nodi * weight) + 2.0
        crs_nodi_syllab_clamped = max(9.0, min(94.0, crs_nodi_syllab_raw))
        return round(crs_nodi_syllab_clamped, 4)

    def validate_syllabus_draft_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SyllabusDraft notification_dispatcher invariants and prereq_depth bounds [9.0, 94.0]."""
        crs_nodi_syllab_issues: List[str] = []
        if not self.syllabus_draft_id:
            crs_nodi_syllab_issues.append("CRS-nodi-03: missing syllabus_draft_id")
        if self.prereq_depth_nodi < 9.0 or self.prereq_depth_nodi > 94.0:
            crs_nodi_syllab_issues.append(f"CRS-nodi-03: prereq_depth={self.prereq_depth_nodi} outside [9.0, 94.0]")
        if self.courses_nodi_stage not in CRS_NOTIFICATION_DISPATCHER_STATES:
            crs_nodi_syllab_issues.append(f"CRS-nodi-03: invalid stage {self.courses_nodi_stage}")
        return len(crs_nodi_syllab_issues) == 0, crs_nodi_syllab_issues


class CoursesNotificationDispatcherSyllabusDraftProcessor:
    """Alert & Notification Dispatcher processor for SyllabusDraft within Courses (CRS)."""

    CRS_SYLLABUS_DRAFT_LIMIT = 94
    CRS_SYLLABUS_DRAFT_FACTOR = 1.65

    def __init__(self):
        self._crs_nodi_syllab_registry: Dict[str, CoursesNotificationDispatcherSyllabusDraftRecord] = {}
        self._crs_nodi_syllab_audit: List[str] = []

    def upsert_syllabus_draft_nodi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> CoursesNotificationDispatcherSyllabusDraftRecord:
        """Create or update SyllabusDraft record with prereq_depth in notification_dispatcher."""
        crs_nodi_syllab_rec = CoursesNotificationDispatcherSyllabusDraftRecord(
            syllabus_draft_id=rec_id,
            courses_nodi_stage=stage,
            prereq_depth_nodi=float(value),
        )
        self._crs_nodi_syllab_registry[rec_id] = crs_nodi_syllab_rec
        self._crs_nodi_syllab_audit.append(f"CRS:nodi:SyllabusDraft:{rec_id}={value:.2f}")
        return crs_nodi_syllab_rec

    def entropy_syllabus_draft_buckets(self, crs_nodi_syllab_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SyllabusDraft."""
        if not crs_nodi_syllab_points:
            return {"entity": "SyllabusDraft", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        crs_nodi_syllab_lo, crs_nodi_syllab_hi = min(crs_nodi_syllab_points), max(crs_nodi_syllab_points)
        crs_nodi_syllab_span = (crs_nodi_syllab_hi - crs_nodi_syllab_lo) or 1.0
        crs_nodi_syllab_hist = [0] * bins
        for crs_nodi_syllab_p in crs_nodi_syllab_points:
            crs_nodi_syllab_bi = min(bins - 1, int(((crs_nodi_syllab_p - crs_nodi_syllab_lo) / crs_nodi_syllab_span) * bins))
            crs_nodi_syllab_hist[crs_nodi_syllab_bi] += 1
        crs_nodi_syllab_tot = float(len(crs_nodi_syllab_points))
        crs_nodi_syllab_ent = -sum((c / crs_nodi_syllab_tot) * math.log2(c / crs_nodi_syllab_tot) for c in crs_nodi_syllab_hist if c > 0)
        return {
            "entity": "SyllabusDraft",
            "bins": crs_nodi_syllab_hist,
            "entropy": round(crs_nodi_syllab_ent, 4),
        }

    def filter_syllabus_draft_above_nodi(self, min_prereq_depth: float = 16.0) -> List[CoursesNotificationDispatcherSyllabusDraftRecord]:
        """Return SyllabusDraft records in notification_dispatcher where prereq_depth_nodi >= threshold."""
        return [r for r in self._crs_nodi_syllab_registry.values() if r.prereq_depth_nodi >= min_prereq_depth]

    def export_syllabus_draft_snapshot_nodi(self) -> str:
        """Serialize SyllabusDraft notification_dispatcher registry state as JSON snapshot."""
        crs_nodi_syllab_rows = [
            {
                "id": r.syllabus_draft_id,
                "stage": r.courses_nodi_stage,
                "prereq_depth": r.prereq_depth_nodi,
                "score": r.compute_syllabus_draft_score_nodi(),
            }
            for r in self._crs_nodi_syllab_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "notification_dispatcher", "entity": "SyllabusDraft", "rows": crs_nodi_syllab_rows}, indent=2)

@dataclass
class CoursesNotificationDispatcherTermOfferingRecord:
    """Alert & Notification Dispatcher record for TermOffering in Courses (CRS)."""
    term_offering_id: str
    courses_nodi_stage: str = "RETIRED"
    completion_pct_nodi: float = 22.4
    crs_nodi_term_o_tags: List[str] = field(default_factory=lambda: ["CRS", "nodi", "term_offering"])
    crs_nodi_term_o_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_offering_score_nodi(self, weight: float = 1.82) -> float:
        """Evaluate nodi weighted completion_pct score for TermOffering."""
        crs_nodi_term_o_raw = (self.completion_pct_nodi * weight) + 2.4
        crs_nodi_term_o_clamped = max(20.0, min(123.0, crs_nodi_term_o_raw))
        return round(crs_nodi_term_o_clamped, 4)

    def validate_term_offering_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TermOffering notification_dispatcher invariants and completion_pct bounds [20.0, 123.0]."""
        crs_nodi_term_o_issues: List[str] = []
        if not self.term_offering_id:
            crs_nodi_term_o_issues.append("CRS-nodi-04: missing term_offering_id")
        if self.completion_pct_nodi < 20.0 or self.completion_pct_nodi > 123.0:
            crs_nodi_term_o_issues.append(f"CRS-nodi-04: completion_pct={self.completion_pct_nodi} outside [20.0, 123.0]")
        if self.courses_nodi_stage not in CRS_NOTIFICATION_DISPATCHER_STATES:
            crs_nodi_term_o_issues.append(f"CRS-nodi-04: invalid stage {self.courses_nodi_stage}")
        return len(crs_nodi_term_o_issues) == 0, crs_nodi_term_o_issues


class CoursesNotificationDispatcherTermOfferingProcessor:
    """Alert & Notification Dispatcher processor for TermOffering within Courses (CRS)."""

    CRS_TERM_OFFERING_LIMIT = 123
    CRS_TERM_OFFERING_FACTOR = 1.82

    def __init__(self):
        self._crs_nodi_term_o_registry: Dict[str, CoursesNotificationDispatcherTermOfferingRecord] = {}
        self._crs_nodi_term_o_audit: List[str] = []

    def upsert_term_offering_nodi(self, rec_id: str, value: float, stage: str = "RETIRED") -> CoursesNotificationDispatcherTermOfferingRecord:
        """Create or update TermOffering record with completion_pct in notification_dispatcher."""
        crs_nodi_term_o_rec = CoursesNotificationDispatcherTermOfferingRecord(
            term_offering_id=rec_id,
            courses_nodi_stage=stage,
            completion_pct_nodi=float(value),
        )
        self._crs_nodi_term_o_registry[rec_id] = crs_nodi_term_o_rec
        self._crs_nodi_term_o_audit.append(f"CRS:nodi:TermOffering:{rec_id}={value:.2f}")
        return crs_nodi_term_o_rec

    def evaluate_term_offering_cohort(self, crs_nodi_term_o_samples: List[float]) -> Dict[str, Any]:
        """Compute TermOffering cohort dispersion and z-score outlier count."""
        if not crs_nodi_term_o_samples:
            return {"entity": "TermOffering", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        crs_nodi_term_o_scaled = [round((v * self.CRS_TERM_OFFERING_FACTOR) + 2.4, 4) for v in crs_nodi_term_o_samples]
        crs_nodi_term_o_n = len(crs_nodi_term_o_scaled)
        crs_nodi_term_o_mean = sum(crs_nodi_term_o_scaled) / float(crs_nodi_term_o_n)
        crs_nodi_term_o_var = sum((x - crs_nodi_term_o_mean) ** 2 for x in crs_nodi_term_o_scaled) / float(crs_nodi_term_o_n)
        crs_nodi_term_o_std = math.sqrt(crs_nodi_term_o_var) or 1e-6
        crs_nodi_term_o_outliers = sum(1 for x in crs_nodi_term_o_scaled if abs(x - crs_nodi_term_o_mean) > 2.0 * crs_nodi_term_o_std)
        return {
            "entity": "TermOffering",
            "metric": "completion_pct",
            "count": crs_nodi_term_o_n,
            "mean": round(crs_nodi_term_o_mean, 4),
            "std_dev": round(crs_nodi_term_o_std, 4),
            "outliers": crs_nodi_term_o_outliers,
        }

    def filter_term_offering_above_nodi(self, min_completion_pct: float = 30.5) -> List[CoursesNotificationDispatcherTermOfferingRecord]:
        """Return TermOffering records in notification_dispatcher where completion_pct_nodi >= threshold."""
        return [r for r in self._crs_nodi_term_o_registry.values() if r.completion_pct_nodi >= min_completion_pct]

    def export_term_offering_snapshot_nodi(self) -> str:
        """Serialize TermOffering notification_dispatcher registry state as JSON snapshot."""
        crs_nodi_term_o_rows = [
            {
                "id": r.term_offering_id,
                "stage": r.courses_nodi_stage,
                "completion_pct": r.completion_pct_nodi,
                "score": r.compute_term_offering_score_nodi(),
            }
            for r in self._crs_nodi_term_o_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "notification_dispatcher", "entity": "TermOffering", "rows": crs_nodi_term_o_rows}, indent=2)

@dataclass
class CoursesNotificationDispatcherCloneSnapshotRecord:
    """Alert & Notification Dispatcher record for CloneSnapshot in Courses (CRS)."""
    clone_snapshot_id: str
    courses_nodi_stage: str = "PROPOSED"
    credit_hours_nodi: float = 8.8
    crs_nodi_clone__tags: List[str] = field(default_factory=lambda: ["CRS", "nodi", "clone_snapshot"])
    crs_nodi_clone__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clone_snapshot_score_nodi(self, weight: float = 1.14) -> float:
        """Evaluate nodi weighted credit_hours score for CloneSnapshot."""
        crs_nodi_clone__raw = (self.credit_hours_nodi * weight) + 2.8
        crs_nodi_clone__clamped = max(6.0, min(152.0, crs_nodi_clone__raw))
        return round(crs_nodi_clone__clamped, 4)

    def validate_clone_snapshot_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CloneSnapshot notification_dispatcher invariants and credit_hours bounds [6.0, 152.0]."""
        crs_nodi_clone__issues: List[str] = []
        if not self.clone_snapshot_id:
            crs_nodi_clone__issues.append("CRS-nodi-05: missing clone_snapshot_id")
        if self.credit_hours_nodi < 6.0 or self.credit_hours_nodi > 152.0:
            crs_nodi_clone__issues.append(f"CRS-nodi-05: credit_hours={self.credit_hours_nodi} outside [6.0, 152.0]")
        if self.courses_nodi_stage not in CRS_NOTIFICATION_DISPATCHER_STATES:
            crs_nodi_clone__issues.append(f"CRS-nodi-05: invalid stage {self.courses_nodi_stage}")
        return len(crs_nodi_clone__issues) == 0, crs_nodi_clone__issues


class CoursesNotificationDispatcherCloneSnapshotProcessor:
    """Alert & Notification Dispatcher processor for CloneSnapshot within Courses (CRS)."""

    CRS_CLONE_SNAPSHOT_LIMIT = 152
    CRS_CLONE_SNAPSHOT_FACTOR = 1.14

    def __init__(self):
        self._crs_nodi_clone__registry: Dict[str, CoursesNotificationDispatcherCloneSnapshotRecord] = {}
        self._crs_nodi_clone__audit: List[str] = []

    def upsert_clone_snapshot_nodi(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesNotificationDispatcherCloneSnapshotRecord:
        """Create or update CloneSnapshot record with credit_hours in notification_dispatcher."""
        crs_nodi_clone__rec = CoursesNotificationDispatcherCloneSnapshotRecord(
            clone_snapshot_id=rec_id,
            courses_nodi_stage=stage,
            credit_hours_nodi=float(value),
        )
        self._crs_nodi_clone__registry[rec_id] = crs_nodi_clone__rec
        self._crs_nodi_clone__audit.append(f"CRS:nodi:CloneSnapshot:{rec_id}={value:.2f}")
        return crs_nodi_clone__rec

    def smooth_clone_snapshot_series(self, crs_nodi_clone__series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over CloneSnapshot credit_hours time series."""
        if not crs_nodi_clone__series:
            return {"entity": "CloneSnapshot", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        crs_nodi_clone__ema = crs_nodi_clone__series[0] * self.CRS_CLONE_SNAPSHOT_FACTOR
        crs_nodi_clone__prev = crs_nodi_clone__ema
        for crs_nodi_clone__pt in crs_nodi_clone__series[1:]:
            crs_nodi_clone__prev = crs_nodi_clone__ema
            crs_nodi_clone__adj = (crs_nodi_clone__pt * self.CRS_CLONE_SNAPSHOT_FACTOR) + 2.8
            crs_nodi_clone__ema = (alpha * crs_nodi_clone__adj) + ((1.0 - alpha) * crs_nodi_clone__ema)
        return {
            "entity": "CloneSnapshot",
            "metric": "credit_hours",
            "ema": round(crs_nodi_clone__ema, 4),
            "slope": round(crs_nodi_clone__ema - crs_nodi_clone__prev, 4),
        }

    def filter_clone_snapshot_above_nodi(self, min_credit_hours: float = 20.0) -> List[CoursesNotificationDispatcherCloneSnapshotRecord]:
        """Return CloneSnapshot records in notification_dispatcher where credit_hours_nodi >= threshold."""
        return [r for r in self._crs_nodi_clone__registry.values() if r.credit_hours_nodi >= min_credit_hours]

    def export_clone_snapshot_snapshot_nodi(self) -> str:
        """Serialize CloneSnapshot notification_dispatcher registry state as JSON snapshot."""
        crs_nodi_clone__rows = [
            {
                "id": r.clone_snapshot_id,
                "stage": r.courses_nodi_stage,
                "credit_hours": r.credit_hours_nodi,
                "score": r.compute_clone_snapshot_score_nodi(),
            }
            for r in self._crs_nodi_clone__registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "notification_dispatcher", "entity": "CloneSnapshot", "rows": crs_nodi_clone__rows}, indent=2)

@dataclass
class CoursesNotificationDispatcherApprovalGateRecord:
    """Alert & Notification Dispatcher record for ApprovalGate in Courses (CRS)."""
    approval_gate_id: str
    courses_nodi_stage: str = "APPROVED"
    seat_fill_pct_nodi: float = 20.2
    crs_nodi_approv_tags: List[str] = field(default_factory=lambda: ["CRS", "nodi", "approval_gate"])
    crs_nodi_approv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_approval_gate_score_nodi(self, weight: float = 1.31) -> float:
        """Evaluate nodi weighted seat_fill_pct score for ApprovalGate."""
        crs_nodi_approv_raw = (self.seat_fill_pct_nodi * weight) + 3.2
        crs_nodi_approv_clamped = max(17.0, min(181.0, crs_nodi_approv_raw))
        return round(crs_nodi_approv_clamped, 4)

    def validate_approval_gate_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ApprovalGate notification_dispatcher invariants and seat_fill_pct bounds [17.0, 181.0]."""
        crs_nodi_approv_issues: List[str] = []
        if not self.approval_gate_id:
            crs_nodi_approv_issues.append("CRS-nodi-06: missing approval_gate_id")
        if self.seat_fill_pct_nodi < 17.0 or self.seat_fill_pct_nodi > 181.0:
            crs_nodi_approv_issues.append(f"CRS-nodi-06: seat_fill_pct={self.seat_fill_pct_nodi} outside [17.0, 181.0]")
        if self.courses_nodi_stage not in CRS_NOTIFICATION_DISPATCHER_STATES:
            crs_nodi_approv_issues.append(f"CRS-nodi-06: invalid stage {self.courses_nodi_stage}")
        return len(crs_nodi_approv_issues) == 0, crs_nodi_approv_issues


class CoursesNotificationDispatcherApprovalGateProcessor:
    """Alert & Notification Dispatcher processor for ApprovalGate within Courses (CRS)."""

    CRS_APPROVAL_GATE_LIMIT = 181
    CRS_APPROVAL_GATE_FACTOR = 1.31

    def __init__(self):
        self._crs_nodi_approv_registry: Dict[str, CoursesNotificationDispatcherApprovalGateRecord] = {}
        self._crs_nodi_approv_audit: List[str] = []

    def upsert_approval_gate_nodi(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesNotificationDispatcherApprovalGateRecord:
        """Create or update ApprovalGate record with seat_fill_pct in notification_dispatcher."""
        crs_nodi_approv_rec = CoursesNotificationDispatcherApprovalGateRecord(
            approval_gate_id=rec_id,
            courses_nodi_stage=stage,
            seat_fill_pct_nodi=float(value),
        )
        self._crs_nodi_approv_registry[rec_id] = crs_nodi_approv_rec
        self._crs_nodi_approv_audit.append(f"CRS:nodi:ApprovalGate:{rec_id}={value:.2f}")
        return crs_nodi_approv_rec

    def quantiles_approval_gate_band(self, crs_nodi_approv_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ApprovalGate seat_fill_pct."""
        if not crs_nodi_approv_values:
            return {"entity": "ApprovalGate", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_nodi_approv_sorted = sorted(round(v * self.CRS_APPROVAL_GATE_FACTOR + 3.2, 4) for v in crs_nodi_approv_values)
        crs_nodi_approv_k = len(crs_nodi_approv_sorted) - 1
        crs_nodi_approv_p25 = crs_nodi_approv_sorted[int(0.25 * crs_nodi_approv_k)]
        crs_nodi_approv_p50 = crs_nodi_approv_sorted[int(0.50 * crs_nodi_approv_k)]
        crs_nodi_approv_p90 = crs_nodi_approv_sorted[int(0.90 * crs_nodi_approv_k)]
        return {
            "entity": "ApprovalGate",
            "metric": "seat_fill_pct",
            "p25": crs_nodi_approv_p25,
            "p50": crs_nodi_approv_p50,
            "p90": crs_nodi_approv_p90,
        }

    def filter_approval_gate_above_nodi(self, min_seat_fill_pct: float = 34.5) -> List[CoursesNotificationDispatcherApprovalGateRecord]:
        """Return ApprovalGate records in notification_dispatcher where seat_fill_pct_nodi >= threshold."""
        return [r for r in self._crs_nodi_approv_registry.values() if r.seat_fill_pct_nodi >= min_seat_fill_pct]

    def export_approval_gate_snapshot_nodi(self) -> str:
        """Serialize ApprovalGate notification_dispatcher registry state as JSON snapshot."""
        crs_nodi_approv_rows = [
            {
                "id": r.approval_gate_id,
                "stage": r.courses_nodi_stage,
                "seat_fill_pct": r.seat_fill_pct_nodi,
                "score": r.compute_approval_gate_score_nodi(),
            }
            for r in self._crs_nodi_approv_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "notification_dispatcher", "entity": "ApprovalGate", "rows": crs_nodi_approv_rows}, indent=2)
