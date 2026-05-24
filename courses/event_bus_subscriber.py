"""Enterprise LMS Courses: Domain Event Bus Subscriber.

Domain Code: CRS | Module: courses.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for CourseCatalog, PrereqEdge, and SyllabusDraft.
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

CRS_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
CRS_EVENT_BUS_SUBSCRIBER_SEED = 188
CRS_EVENT_BUS_SUBSCRIBER_STATES = ('PROPOSED', 'APPROVED', 'PUBLISHED', 'RETIRED')
CRS_EVENT_BUS_SUBSCRIBER_METRICS = ('credit_hours', 'seat_fill_pct', 'prereq_depth', 'completion_pct')


@dataclass
class CoursesEventBusSubscriberDescriptor:
    """Typed descriptor for Courses CourseCatalog (CRS)."""
    courses_uid: str = field(default_factory=lambda: f"CRS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CourseCatalog"
    lifecycle_state: str = "PROPOSED"
    credit_hours: float = 0.63
    seat_fill_pct: float = 1.4
    prereq_depth: float = 18.0
    completion_pct: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["courses", "crs", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crs(self) -> str:
        """Generate deterministic SHA-256 signature for CourseCatalog."""
        raw_str = f"{self.courses_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.credit_hours:.4f}|crs_event_bus_subscriber_188"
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

class CoursesEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Courses (CRS)."""

    def __init__(self, capacity: int = 288):
        self.capacity = capacity
        self._courses_event_bus_subscriber_items: Dict[str, CoursesEventBusSubscriberDescriptor] = {}
        self._courses_event_bus_subscriber_events: List[str] = []

    def register_course_catalog_crs(self, item: CoursesEventBusSubscriberDescriptor) -> CoursesEventBusSubscriberDescriptor:
        """Register CourseCatalog descriptor inside Courses event_bus_subscriber."""
        uid = item.courses_uid
        self._courses_event_bus_subscriber_items[uid] = item
        self._courses_event_bus_subscriber_events.append(f"CRS:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_prereq_edge_crs(self) -> Dict[str, Any]:
        """Summarize credit_hours and seat_fill_pct across registered PrereqEdge records."""
        items = list(self._courses_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "courses", "archetype": "event_bus_subscriber", "count": 0, "credit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "credit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "seat_fill_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "courses",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "credit_hours_avg": round(avg_m0, 4),
            "seat_fill_pct_avg": round(avg_m1, 4),
        }

@dataclass
class CoursesEventBusSubscriberCourseCatalogRecord:
    """Domain Event Bus Subscriber record for CourseCatalog in Courses (CRS)."""
    course_catalog_id: str
    courses_evbusu_stage: str = "PROPOSED"
    credit_hours_evbusu: float = 14.0
    crs_evbusu_course_tags: List[str] = field(default_factory=lambda: ["CRS", "evbusu", "course_catalog"])
    crs_evbusu_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_catalog_score_evbusu(self, weight: float = 1.18) -> float:
        """Evaluate evbusu weighted credit_hours score for CourseCatalog."""
        crs_evbusu_course_raw = (self.credit_hours_evbusu * weight) + 0.0
        crs_evbusu_course_clamped = max(14.0, min(88.0, crs_evbusu_course_raw))
        return round(crs_evbusu_course_clamped, 4)

    def validate_course_catalog_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CourseCatalog event_bus_subscriber invariants and credit_hours bounds [14.0, 88.0]."""
        crs_evbusu_course_issues: List[str] = []
        if not self.course_catalog_id:
            crs_evbusu_course_issues.append("CRS-evbusu-01: missing course_catalog_id")
        if self.credit_hours_evbusu < 14.0 or self.credit_hours_evbusu > 88.0:
            crs_evbusu_course_issues.append(f"CRS-evbusu-01: credit_hours={self.credit_hours_evbusu} outside [14.0, 88.0]")
        if self.courses_evbusu_stage not in CRS_EVENT_BUS_SUBSCRIBER_STATES:
            crs_evbusu_course_issues.append(f"CRS-evbusu-01: invalid stage {self.courses_evbusu_stage}")
        return len(crs_evbusu_course_issues) == 0, crs_evbusu_course_issues


class CoursesEventBusSubscriberCourseCatalogProcessor:
    """Domain Event Bus Subscriber processor for CourseCatalog within Courses (CRS)."""

    CRS_COURSE_CATALOG_LIMIT = 88
    CRS_COURSE_CATALOG_FACTOR = 1.18

    def __init__(self):
        self._crs_evbusu_course_registry: Dict[str, CoursesEventBusSubscriberCourseCatalogRecord] = {}
        self._crs_evbusu_course_audit: List[str] = []

    def upsert_course_catalog_evbusu(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesEventBusSubscriberCourseCatalogRecord:
        """Create or update CourseCatalog record with credit_hours in event_bus_subscriber."""
        crs_evbusu_course_rec = CoursesEventBusSubscriberCourseCatalogRecord(
            course_catalog_id=rec_id,
            courses_evbusu_stage=stage,
            credit_hours_evbusu=float(value),
        )
        self._crs_evbusu_course_registry[rec_id] = crs_evbusu_course_rec
        self._crs_evbusu_course_audit.append(f"CRS:evbusu:CourseCatalog:{rec_id}={value:.2f}")
        return crs_evbusu_course_rec

    def audit_course_catalog_drift(self, crs_evbusu_course_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CourseCatalog threshold drift and integrity digest."""
        crs_evbusu_course_breaches = [x for x in crs_evbusu_course_obs if x < 14.0 or x > 88.0]
        crs_evbusu_course_digest_src = f"CRS:evbusu:CourseCatalog:{len(crs_evbusu_course_obs)}:{len(crs_evbusu_course_breaches)}"
        crs_evbusu_course_digest = hashlib.sha256(crs_evbusu_course_digest_src.encode("utf-8")).hexdigest()[:16]
        crs_evbusu_course_ratio = round(len(crs_evbusu_course_breaches) / float(len(crs_evbusu_course_obs)), 4) if crs_evbusu_course_obs else 0.0
        return {
            "entity": "CourseCatalog",
            "total": len(crs_evbusu_course_obs),
            "breaches": len(crs_evbusu_course_breaches),
            "breach_ratio": crs_evbusu_course_ratio,
            "digest": crs_evbusu_course_digest,
        }

    def filter_course_catalog_above_evbusu(self, min_credit_hours: float = 14.0) -> List[CoursesEventBusSubscriberCourseCatalogRecord]:
        """Return CourseCatalog records in event_bus_subscriber where credit_hours_evbusu >= threshold."""
        return [r for r in self._crs_evbusu_course_registry.values() if r.credit_hours_evbusu >= min_credit_hours]

    def export_course_catalog_snapshot_evbusu(self) -> str:
        """Serialize CourseCatalog event_bus_subscriber registry state as JSON snapshot."""
        crs_evbusu_course_rows = [
            {
                "id": r.course_catalog_id,
                "stage": r.courses_evbusu_stage,
                "credit_hours": r.credit_hours_evbusu,
                "score": r.compute_course_catalog_score_evbusu(),
            }
            for r in self._crs_evbusu_course_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "event_bus_subscriber", "entity": "CourseCatalog", "rows": crs_evbusu_course_rows}, indent=2)

@dataclass
class CoursesEventBusSubscriberPrereqEdgeRecord:
    """Domain Event Bus Subscriber record for PrereqEdge in Courses (CRS)."""
    prereq_edge_id: str
    courses_evbusu_stage: str = "APPROVED"
    seat_fill_pct_evbusu: float = 25.0
    crs_evbusu_prereq_tags: List[str] = field(default_factory=lambda: ["CRS", "evbusu", "prereq_edge"])
    crs_evbusu_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_edge_score_evbusu(self, weight: float = 1.35) -> float:
        """Evaluate evbusu weighted seat_fill_pct score for PrereqEdge."""
        crs_evbusu_prereq_raw = (self.seat_fill_pct_evbusu * weight) + 0.0
        crs_evbusu_prereq_clamped = max(25.0, min(117.0, crs_evbusu_prereq_raw))
        return round(crs_evbusu_prereq_clamped, 4)

    def validate_prereq_edge_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PrereqEdge event_bus_subscriber invariants and seat_fill_pct bounds [25.0, 117.0]."""
        crs_evbusu_prereq_issues: List[str] = []
        if not self.prereq_edge_id:
            crs_evbusu_prereq_issues.append("CRS-evbusu-02: missing prereq_edge_id")
        if self.seat_fill_pct_evbusu < 25.0 or self.seat_fill_pct_evbusu > 117.0:
            crs_evbusu_prereq_issues.append(f"CRS-evbusu-02: seat_fill_pct={self.seat_fill_pct_evbusu} outside [25.0, 117.0]")
        if self.courses_evbusu_stage not in CRS_EVENT_BUS_SUBSCRIBER_STATES:
            crs_evbusu_prereq_issues.append(f"CRS-evbusu-02: invalid stage {self.courses_evbusu_stage}")
        return len(crs_evbusu_prereq_issues) == 0, crs_evbusu_prereq_issues


class CoursesEventBusSubscriberPrereqEdgeProcessor:
    """Domain Event Bus Subscriber processor for PrereqEdge within Courses (CRS)."""

    CRS_PREREQ_EDGE_LIMIT = 117
    CRS_PREREQ_EDGE_FACTOR = 1.35

    def __init__(self):
        self._crs_evbusu_prereq_registry: Dict[str, CoursesEventBusSubscriberPrereqEdgeRecord] = {}
        self._crs_evbusu_prereq_audit: List[str] = []

    def upsert_prereq_edge_evbusu(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesEventBusSubscriberPrereqEdgeRecord:
        """Create or update PrereqEdge record with seat_fill_pct in event_bus_subscriber."""
        crs_evbusu_prereq_rec = CoursesEventBusSubscriberPrereqEdgeRecord(
            prereq_edge_id=rec_id,
            courses_evbusu_stage=stage,
            seat_fill_pct_evbusu=float(value),
        )
        self._crs_evbusu_prereq_registry[rec_id] = crs_evbusu_prereq_rec
        self._crs_evbusu_prereq_audit.append(f"CRS:evbusu:PrereqEdge:{rec_id}={value:.2f}")
        return crs_evbusu_prereq_rec

    def entropy_prereq_edge_buckets(self, crs_evbusu_prereq_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PrereqEdge."""
        if not crs_evbusu_prereq_points:
            return {"entity": "PrereqEdge", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        crs_evbusu_prereq_lo, crs_evbusu_prereq_hi = min(crs_evbusu_prereq_points), max(crs_evbusu_prereq_points)
        crs_evbusu_prereq_span = (crs_evbusu_prereq_hi - crs_evbusu_prereq_lo) or 1.0
        crs_evbusu_prereq_hist = [0] * bins
        for crs_evbusu_prereq_p in crs_evbusu_prereq_points:
            crs_evbusu_prereq_bi = min(bins - 1, int(((crs_evbusu_prereq_p - crs_evbusu_prereq_lo) / crs_evbusu_prereq_span) * bins))
            crs_evbusu_prereq_hist[crs_evbusu_prereq_bi] += 1
        crs_evbusu_prereq_tot = float(len(crs_evbusu_prereq_points))
        crs_evbusu_prereq_ent = -sum((c / crs_evbusu_prereq_tot) * math.log2(c / crs_evbusu_prereq_tot) for c in crs_evbusu_prereq_hist if c > 0)
        return {
            "entity": "PrereqEdge",
            "bins": crs_evbusu_prereq_hist,
            "entropy": round(crs_evbusu_prereq_ent, 4),
        }

    def filter_prereq_edge_above_evbusu(self, min_seat_fill_pct: float = 28.5) -> List[CoursesEventBusSubscriberPrereqEdgeRecord]:
        """Return PrereqEdge records in event_bus_subscriber where seat_fill_pct_evbusu >= threshold."""
        return [r for r in self._crs_evbusu_prereq_registry.values() if r.seat_fill_pct_evbusu >= min_seat_fill_pct]

    def export_prereq_edge_snapshot_evbusu(self) -> str:
        """Serialize PrereqEdge event_bus_subscriber registry state as JSON snapshot."""
        crs_evbusu_prereq_rows = [
            {
                "id": r.prereq_edge_id,
                "stage": r.courses_evbusu_stage,
                "seat_fill_pct": r.seat_fill_pct_evbusu,
                "score": r.compute_prereq_edge_score_evbusu(),
            }
            for r in self._crs_evbusu_prereq_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "event_bus_subscriber", "entity": "PrereqEdge", "rows": crs_evbusu_prereq_rows}, indent=2)

@dataclass
class CoursesEventBusSubscriberSyllabusDraftRecord:
    """Domain Event Bus Subscriber record for SyllabusDraft in Courses (CRS)."""
    syllabus_draft_id: str
    courses_evbusu_stage: str = "PUBLISHED"
    prereq_depth_evbusu: float = 11.0
    crs_evbusu_syllab_tags: List[str] = field(default_factory=lambda: ["CRS", "evbusu", "syllabus_draft"])
    crs_evbusu_syllab_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_syllabus_draft_score_evbusu(self, weight: float = 1.52) -> float:
        """Evaluate evbusu weighted prereq_depth score for SyllabusDraft."""
        crs_evbusu_syllab_raw = (self.prereq_depth_evbusu * weight) + 0.0
        crs_evbusu_syllab_clamped = max(11.0, min(146.0, crs_evbusu_syllab_raw))
        return round(crs_evbusu_syllab_clamped, 4)

    def validate_syllabus_draft_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SyllabusDraft event_bus_subscriber invariants and prereq_depth bounds [11.0, 146.0]."""
        crs_evbusu_syllab_issues: List[str] = []
        if not self.syllabus_draft_id:
            crs_evbusu_syllab_issues.append("CRS-evbusu-03: missing syllabus_draft_id")
        if self.prereq_depth_evbusu < 11.0 or self.prereq_depth_evbusu > 146.0:
            crs_evbusu_syllab_issues.append(f"CRS-evbusu-03: prereq_depth={self.prereq_depth_evbusu} outside [11.0, 146.0]")
        if self.courses_evbusu_stage not in CRS_EVENT_BUS_SUBSCRIBER_STATES:
            crs_evbusu_syllab_issues.append(f"CRS-evbusu-03: invalid stage {self.courses_evbusu_stage}")
        return len(crs_evbusu_syllab_issues) == 0, crs_evbusu_syllab_issues


class CoursesEventBusSubscriberSyllabusDraftProcessor:
    """Domain Event Bus Subscriber processor for SyllabusDraft within Courses (CRS)."""

    CRS_SYLLABUS_DRAFT_LIMIT = 146
    CRS_SYLLABUS_DRAFT_FACTOR = 1.52

    def __init__(self):
        self._crs_evbusu_syllab_registry: Dict[str, CoursesEventBusSubscriberSyllabusDraftRecord] = {}
        self._crs_evbusu_syllab_audit: List[str] = []

    def upsert_syllabus_draft_evbusu(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> CoursesEventBusSubscriberSyllabusDraftRecord:
        """Create or update SyllabusDraft record with prereq_depth in event_bus_subscriber."""
        crs_evbusu_syllab_rec = CoursesEventBusSubscriberSyllabusDraftRecord(
            syllabus_draft_id=rec_id,
            courses_evbusu_stage=stage,
            prereq_depth_evbusu=float(value),
        )
        self._crs_evbusu_syllab_registry[rec_id] = crs_evbusu_syllab_rec
        self._crs_evbusu_syllab_audit.append(f"CRS:evbusu:SyllabusDraft:{rec_id}={value:.2f}")
        return crs_evbusu_syllab_rec

    def evaluate_syllabus_draft_cohort(self, crs_evbusu_syllab_samples: List[float]) -> Dict[str, Any]:
        """Compute SyllabusDraft cohort dispersion and z-score outlier count."""
        if not crs_evbusu_syllab_samples:
            return {"entity": "SyllabusDraft", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        crs_evbusu_syllab_scaled = [round((v * self.CRS_SYLLABUS_DRAFT_FACTOR) + 0.0, 4) for v in crs_evbusu_syllab_samples]
        crs_evbusu_syllab_n = len(crs_evbusu_syllab_scaled)
        crs_evbusu_syllab_mean = sum(crs_evbusu_syllab_scaled) / float(crs_evbusu_syllab_n)
        crs_evbusu_syllab_var = sum((x - crs_evbusu_syllab_mean) ** 2 for x in crs_evbusu_syllab_scaled) / float(crs_evbusu_syllab_n)
        crs_evbusu_syllab_std = math.sqrt(crs_evbusu_syllab_var) or 1e-6
        crs_evbusu_syllab_outliers = sum(1 for x in crs_evbusu_syllab_scaled if abs(x - crs_evbusu_syllab_mean) > 2.0 * crs_evbusu_syllab_std)
        return {
            "entity": "SyllabusDraft",
            "metric": "prereq_depth",
            "count": crs_evbusu_syllab_n,
            "mean": round(crs_evbusu_syllab_mean, 4),
            "std_dev": round(crs_evbusu_syllab_std, 4),
            "outliers": crs_evbusu_syllab_outliers,
        }

    def filter_syllabus_draft_above_evbusu(self, min_prereq_depth: float = 18.0) -> List[CoursesEventBusSubscriberSyllabusDraftRecord]:
        """Return SyllabusDraft records in event_bus_subscriber where prereq_depth_evbusu >= threshold."""
        return [r for r in self._crs_evbusu_syllab_registry.values() if r.prereq_depth_evbusu >= min_prereq_depth]

    def export_syllabus_draft_snapshot_evbusu(self) -> str:
        """Serialize SyllabusDraft event_bus_subscriber registry state as JSON snapshot."""
        crs_evbusu_syllab_rows = [
            {
                "id": r.syllabus_draft_id,
                "stage": r.courses_evbusu_stage,
                "prereq_depth": r.prereq_depth_evbusu,
                "score": r.compute_syllabus_draft_score_evbusu(),
            }
            for r in self._crs_evbusu_syllab_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "event_bus_subscriber", "entity": "SyllabusDraft", "rows": crs_evbusu_syllab_rows}, indent=2)

@dataclass
class CoursesEventBusSubscriberTermOfferingRecord:
    """Domain Event Bus Subscriber record for TermOffering in Courses (CRS)."""
    term_offering_id: str
    courses_evbusu_stage: str = "RETIRED"
    completion_pct_evbusu: float = 22.0
    crs_evbusu_term_o_tags: List[str] = field(default_factory=lambda: ["CRS", "evbusu", "term_offering"])
    crs_evbusu_term_o_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_offering_score_evbusu(self, weight: float = 1.69) -> float:
        """Evaluate evbusu weighted completion_pct score for TermOffering."""
        crs_evbusu_term_o_raw = (self.completion_pct_evbusu * weight) + 0.0
        crs_evbusu_term_o_clamped = max(22.0, min(175.0, crs_evbusu_term_o_raw))
        return round(crs_evbusu_term_o_clamped, 4)

    def validate_term_offering_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TermOffering event_bus_subscriber invariants and completion_pct bounds [22.0, 175.0]."""
        crs_evbusu_term_o_issues: List[str] = []
        if not self.term_offering_id:
            crs_evbusu_term_o_issues.append("CRS-evbusu-04: missing term_offering_id")
        if self.completion_pct_evbusu < 22.0 or self.completion_pct_evbusu > 175.0:
            crs_evbusu_term_o_issues.append(f"CRS-evbusu-04: completion_pct={self.completion_pct_evbusu} outside [22.0, 175.0]")
        if self.courses_evbusu_stage not in CRS_EVENT_BUS_SUBSCRIBER_STATES:
            crs_evbusu_term_o_issues.append(f"CRS-evbusu-04: invalid stage {self.courses_evbusu_stage}")
        return len(crs_evbusu_term_o_issues) == 0, crs_evbusu_term_o_issues


class CoursesEventBusSubscriberTermOfferingProcessor:
    """Domain Event Bus Subscriber processor for TermOffering within Courses (CRS)."""

    CRS_TERM_OFFERING_LIMIT = 175
    CRS_TERM_OFFERING_FACTOR = 1.69

    def __init__(self):
        self._crs_evbusu_term_o_registry: Dict[str, CoursesEventBusSubscriberTermOfferingRecord] = {}
        self._crs_evbusu_term_o_audit: List[str] = []

    def upsert_term_offering_evbusu(self, rec_id: str, value: float, stage: str = "RETIRED") -> CoursesEventBusSubscriberTermOfferingRecord:
        """Create or update TermOffering record with completion_pct in event_bus_subscriber."""
        crs_evbusu_term_o_rec = CoursesEventBusSubscriberTermOfferingRecord(
            term_offering_id=rec_id,
            courses_evbusu_stage=stage,
            completion_pct_evbusu=float(value),
        )
        self._crs_evbusu_term_o_registry[rec_id] = crs_evbusu_term_o_rec
        self._crs_evbusu_term_o_audit.append(f"CRS:evbusu:TermOffering:{rec_id}={value:.2f}")
        return crs_evbusu_term_o_rec

    def smooth_term_offering_series(self, crs_evbusu_term_o_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over TermOffering completion_pct time series."""
        if not crs_evbusu_term_o_series:
            return {"entity": "TermOffering", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        crs_evbusu_term_o_ema = crs_evbusu_term_o_series[0] * self.CRS_TERM_OFFERING_FACTOR
        crs_evbusu_term_o_prev = crs_evbusu_term_o_ema
        for crs_evbusu_term_o_pt in crs_evbusu_term_o_series[1:]:
            crs_evbusu_term_o_prev = crs_evbusu_term_o_ema
            crs_evbusu_term_o_adj = (crs_evbusu_term_o_pt * self.CRS_TERM_OFFERING_FACTOR) + 0.0
            crs_evbusu_term_o_ema = (alpha * crs_evbusu_term_o_adj) + ((1.0 - alpha) * crs_evbusu_term_o_ema)
        return {
            "entity": "TermOffering",
            "metric": "completion_pct",
            "ema": round(crs_evbusu_term_o_ema, 4),
            "slope": round(crs_evbusu_term_o_ema - crs_evbusu_term_o_prev, 4),
        }

    def filter_term_offering_above_evbusu(self, min_completion_pct: float = 32.5) -> List[CoursesEventBusSubscriberTermOfferingRecord]:
        """Return TermOffering records in event_bus_subscriber where completion_pct_evbusu >= threshold."""
        return [r for r in self._crs_evbusu_term_o_registry.values() if r.completion_pct_evbusu >= min_completion_pct]

    def export_term_offering_snapshot_evbusu(self) -> str:
        """Serialize TermOffering event_bus_subscriber registry state as JSON snapshot."""
        crs_evbusu_term_o_rows = [
            {
                "id": r.term_offering_id,
                "stage": r.courses_evbusu_stage,
                "completion_pct": r.completion_pct_evbusu,
                "score": r.compute_term_offering_score_evbusu(),
            }
            for r in self._crs_evbusu_term_o_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "event_bus_subscriber", "entity": "TermOffering", "rows": crs_evbusu_term_o_rows}, indent=2)

@dataclass
class CoursesEventBusSubscriberCloneSnapshotRecord:
    """Domain Event Bus Subscriber record for CloneSnapshot in Courses (CRS)."""
    clone_snapshot_id: str
    courses_evbusu_stage: str = "PROPOSED"
    credit_hours_evbusu: float = 8.0
    crs_evbusu_clone__tags: List[str] = field(default_factory=lambda: ["CRS", "evbusu", "clone_snapshot"])
    crs_evbusu_clone__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clone_snapshot_score_evbusu(self, weight: float = 1.01) -> float:
        """Evaluate evbusu weighted credit_hours score for CloneSnapshot."""
        crs_evbusu_clone__raw = (self.credit_hours_evbusu * weight) + 0.0
        crs_evbusu_clone__clamped = max(8.0, min(54.0, crs_evbusu_clone__raw))
        return round(crs_evbusu_clone__clamped, 4)

    def validate_clone_snapshot_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CloneSnapshot event_bus_subscriber invariants and credit_hours bounds [8.0, 54.0]."""
        crs_evbusu_clone__issues: List[str] = []
        if not self.clone_snapshot_id:
            crs_evbusu_clone__issues.append("CRS-evbusu-05: missing clone_snapshot_id")
        if self.credit_hours_evbusu < 8.0 or self.credit_hours_evbusu > 54.0:
            crs_evbusu_clone__issues.append(f"CRS-evbusu-05: credit_hours={self.credit_hours_evbusu} outside [8.0, 54.0]")
        if self.courses_evbusu_stage not in CRS_EVENT_BUS_SUBSCRIBER_STATES:
            crs_evbusu_clone__issues.append(f"CRS-evbusu-05: invalid stage {self.courses_evbusu_stage}")
        return len(crs_evbusu_clone__issues) == 0, crs_evbusu_clone__issues


class CoursesEventBusSubscriberCloneSnapshotProcessor:
    """Domain Event Bus Subscriber processor for CloneSnapshot within Courses (CRS)."""

    CRS_CLONE_SNAPSHOT_LIMIT = 54
    CRS_CLONE_SNAPSHOT_FACTOR = 1.01

    def __init__(self):
        self._crs_evbusu_clone__registry: Dict[str, CoursesEventBusSubscriberCloneSnapshotRecord] = {}
        self._crs_evbusu_clone__audit: List[str] = []

    def upsert_clone_snapshot_evbusu(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesEventBusSubscriberCloneSnapshotRecord:
        """Create or update CloneSnapshot record with credit_hours in event_bus_subscriber."""
        crs_evbusu_clone__rec = CoursesEventBusSubscriberCloneSnapshotRecord(
            clone_snapshot_id=rec_id,
            courses_evbusu_stage=stage,
            credit_hours_evbusu=float(value),
        )
        self._crs_evbusu_clone__registry[rec_id] = crs_evbusu_clone__rec
        self._crs_evbusu_clone__audit.append(f"CRS:evbusu:CloneSnapshot:{rec_id}={value:.2f}")
        return crs_evbusu_clone__rec

    def quantiles_clone_snapshot_band(self, crs_evbusu_clone__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CloneSnapshot credit_hours."""
        if not crs_evbusu_clone__values:
            return {"entity": "CloneSnapshot", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_evbusu_clone__sorted = sorted(round(v * self.CRS_CLONE_SNAPSHOT_FACTOR + 0.0, 4) for v in crs_evbusu_clone__values)
        crs_evbusu_clone__k = len(crs_evbusu_clone__sorted) - 1
        crs_evbusu_clone__p25 = crs_evbusu_clone__sorted[int(0.25 * crs_evbusu_clone__k)]
        crs_evbusu_clone__p50 = crs_evbusu_clone__sorted[int(0.50 * crs_evbusu_clone__k)]
        crs_evbusu_clone__p90 = crs_evbusu_clone__sorted[int(0.90 * crs_evbusu_clone__k)]
        return {
            "entity": "CloneSnapshot",
            "metric": "credit_hours",
            "p25": crs_evbusu_clone__p25,
            "p50": crs_evbusu_clone__p50,
            "p90": crs_evbusu_clone__p90,
        }

    def filter_clone_snapshot_above_evbusu(self, min_credit_hours: float = 22.0) -> List[CoursesEventBusSubscriberCloneSnapshotRecord]:
        """Return CloneSnapshot records in event_bus_subscriber where credit_hours_evbusu >= threshold."""
        return [r for r in self._crs_evbusu_clone__registry.values() if r.credit_hours_evbusu >= min_credit_hours]

    def export_clone_snapshot_snapshot_evbusu(self) -> str:
        """Serialize CloneSnapshot event_bus_subscriber registry state as JSON snapshot."""
        crs_evbusu_clone__rows = [
            {
                "id": r.clone_snapshot_id,
                "stage": r.courses_evbusu_stage,
                "credit_hours": r.credit_hours_evbusu,
                "score": r.compute_clone_snapshot_score_evbusu(),
            }
            for r in self._crs_evbusu_clone__registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "event_bus_subscriber", "entity": "CloneSnapshot", "rows": crs_evbusu_clone__rows}, indent=2)

@dataclass
class CoursesEventBusSubscriberApprovalGateRecord:
    """Domain Event Bus Subscriber record for ApprovalGate in Courses (CRS)."""
    approval_gate_id: str
    courses_evbusu_stage: str = "APPROVED"
    seat_fill_pct_evbusu: float = 19.0
    crs_evbusu_approv_tags: List[str] = field(default_factory=lambda: ["CRS", "evbusu", "approval_gate"])
    crs_evbusu_approv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_approval_gate_score_evbusu(self, weight: float = 1.18) -> float:
        """Evaluate evbusu weighted seat_fill_pct score for ApprovalGate."""
        crs_evbusu_approv_raw = (self.seat_fill_pct_evbusu * weight) + 0.0
        crs_evbusu_approv_clamped = max(19.0, min(83.0, crs_evbusu_approv_raw))
        return round(crs_evbusu_approv_clamped, 4)

    def validate_approval_gate_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ApprovalGate event_bus_subscriber invariants and seat_fill_pct bounds [19.0, 83.0]."""
        crs_evbusu_approv_issues: List[str] = []
        if not self.approval_gate_id:
            crs_evbusu_approv_issues.append("CRS-evbusu-06: missing approval_gate_id")
        if self.seat_fill_pct_evbusu < 19.0 or self.seat_fill_pct_evbusu > 83.0:
            crs_evbusu_approv_issues.append(f"CRS-evbusu-06: seat_fill_pct={self.seat_fill_pct_evbusu} outside [19.0, 83.0]")
        if self.courses_evbusu_stage not in CRS_EVENT_BUS_SUBSCRIBER_STATES:
            crs_evbusu_approv_issues.append(f"CRS-evbusu-06: invalid stage {self.courses_evbusu_stage}")
        return len(crs_evbusu_approv_issues) == 0, crs_evbusu_approv_issues


class CoursesEventBusSubscriberApprovalGateProcessor:
    """Domain Event Bus Subscriber processor for ApprovalGate within Courses (CRS)."""

    CRS_APPROVAL_GATE_LIMIT = 83
    CRS_APPROVAL_GATE_FACTOR = 1.18

    def __init__(self):
        self._crs_evbusu_approv_registry: Dict[str, CoursesEventBusSubscriberApprovalGateRecord] = {}
        self._crs_evbusu_approv_audit: List[str] = []

    def upsert_approval_gate_evbusu(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesEventBusSubscriberApprovalGateRecord:
        """Create or update ApprovalGate record with seat_fill_pct in event_bus_subscriber."""
        crs_evbusu_approv_rec = CoursesEventBusSubscriberApprovalGateRecord(
            approval_gate_id=rec_id,
            courses_evbusu_stage=stage,
            seat_fill_pct_evbusu=float(value),
        )
        self._crs_evbusu_approv_registry[rec_id] = crs_evbusu_approv_rec
        self._crs_evbusu_approv_audit.append(f"CRS:evbusu:ApprovalGate:{rec_id}={value:.2f}")
        return crs_evbusu_approv_rec

    def audit_approval_gate_drift(self, crs_evbusu_approv_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ApprovalGate threshold drift and integrity digest."""
        crs_evbusu_approv_breaches = [x for x in crs_evbusu_approv_obs if x < 19.0 or x > 83.0]
        crs_evbusu_approv_digest_src = f"CRS:evbusu:ApprovalGate:{len(crs_evbusu_approv_obs)}:{len(crs_evbusu_approv_breaches)}"
        crs_evbusu_approv_digest = hashlib.sha256(crs_evbusu_approv_digest_src.encode("utf-8")).hexdigest()[:16]
        crs_evbusu_approv_ratio = round(len(crs_evbusu_approv_breaches) / float(len(crs_evbusu_approv_obs)), 4) if crs_evbusu_approv_obs else 0.0
        return {
            "entity": "ApprovalGate",
            "total": len(crs_evbusu_approv_obs),
            "breaches": len(crs_evbusu_approv_breaches),
            "breach_ratio": crs_evbusu_approv_ratio,
            "digest": crs_evbusu_approv_digest,
        }

    def filter_approval_gate_above_evbusu(self, min_seat_fill_pct: float = 36.5) -> List[CoursesEventBusSubscriberApprovalGateRecord]:
        """Return ApprovalGate records in event_bus_subscriber where seat_fill_pct_evbusu >= threshold."""
        return [r for r in self._crs_evbusu_approv_registry.values() if r.seat_fill_pct_evbusu >= min_seat_fill_pct]

    def export_approval_gate_snapshot_evbusu(self) -> str:
        """Serialize ApprovalGate event_bus_subscriber registry state as JSON snapshot."""
        crs_evbusu_approv_rows = [
            {
                "id": r.approval_gate_id,
                "stage": r.courses_evbusu_stage,
                "seat_fill_pct": r.seat_fill_pct_evbusu,
                "score": r.compute_approval_gate_score_evbusu(),
            }
            for r in self._crs_evbusu_approv_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "event_bus_subscriber", "entity": "ApprovalGate", "rows": crs_evbusu_approv_rows}, indent=2)
