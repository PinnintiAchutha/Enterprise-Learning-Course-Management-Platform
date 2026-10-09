"""Enterprise LMS Courses: Finite State Machine Engine.

Domain Code: CRS | Module: courses.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for CourseCatalog, PrereqEdge, and SyllabusDraft.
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

CRS_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
CRS_WORKFLOW_STATE_MACHINE_SEED = 279
CRS_WORKFLOW_STATE_MACHINE_STATES = ('PROPOSED', 'APPROVED', 'PUBLISHED', 'RETIRED')
CRS_WORKFLOW_STATE_MACHINE_METRICS = ('credit_hours', 'seat_fill_pct', 'prereq_depth', 'completion_pct')


@dataclass
class CoursesWorkflowStateMachineDescriptor:
    """Typed descriptor for Courses CourseCatalog (CRS)."""
    courses_uid: str = field(default_factory=lambda: f"CRS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CourseCatalog"
    lifecycle_state: str = "PROPOSED"
    credit_hours: float = 0.54
    seat_fill_pct: float = 1.45
    prereq_depth: float = 19.0
    completion_pct: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["courses", "crs", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crs(self) -> str:
        """Generate deterministic SHA-256 signature for CourseCatalog."""
        raw_str = f"{self.courses_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.credit_hours:.4f}|crs_workflow_state_machine_279"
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

class CoursesWorkflowStateMachineMachine:
    """Deterministic finite state machine for Courses (CRS)."""

    TRANSITIONS_CRS: Dict[str, Set[str]] = {
        "PROPOSED": {"APPROVED", "RETIRED"},
        "APPROVED": {"PUBLISHED", "RETIRED"},
        "PUBLISHED": {"RETIRED", "APPROVED"},
        "RETIRED": set(),
    }

    def __init__(self):
        self._courses_states: Dict[str, str] = {}
        self._courses_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_course_catalog_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_prereq_edge(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for PrereqEdge to target_state."""
        current = self._courses_states.get(entity_id, "PROPOSED")
        allowed = self.TRANSITIONS_CRS.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed courses transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked courses transition {current} -> {target_state}"
        self._courses_states[entity_id] = target_state
        self._courses_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CoursesWorkflowStateMachineCourseCatalogRecord:
    """Finite State Machine Engine record for CourseCatalog in Courses (CRS)."""
    course_catalog_id: str
    courses_wostma_stage: str = "PROPOSED"
    credit_hours_wostma: float = 8.8
    crs_wostma_course_tags: List[str] = field(default_factory=lambda: ["CRS", "wostma", "course_catalog"])
    crs_wostma_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_catalog_score_wostma(self, weight: float = 1.24) -> float:
        """Evaluate wostma weighted credit_hours score for CourseCatalog."""
        crs_wostma_course_raw = (self.credit_hours_wostma * weight) + 3.8
        crs_wostma_course_clamped = max(5.0, min(179.0, crs_wostma_course_raw))
        return round(crs_wostma_course_clamped, 4)

    def validate_course_catalog_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CourseCatalog workflow_state_machine invariants and credit_hours bounds [5.0, 179.0]."""
        crs_wostma_course_issues: List[str] = []
        if not self.course_catalog_id:
            crs_wostma_course_issues.append("CRS-wostma-01: missing course_catalog_id")
        if self.credit_hours_wostma < 5.0 or self.credit_hours_wostma > 179.0:
            crs_wostma_course_issues.append(f"CRS-wostma-01: credit_hours={self.credit_hours_wostma} outside [5.0, 179.0]")
        if self.courses_wostma_stage not in CRS_WORKFLOW_STATE_MACHINE_STATES:
            crs_wostma_course_issues.append(f"CRS-wostma-01: invalid stage {self.courses_wostma_stage}")
        return len(crs_wostma_course_issues) == 0, crs_wostma_course_issues


class CoursesWorkflowStateMachineCourseCatalogProcessor:
    """Finite State Machine Engine processor for CourseCatalog within Courses (CRS)."""

    CRS_COURSE_CATALOG_LIMIT = 179
    CRS_COURSE_CATALOG_FACTOR = 1.24

    def __init__(self):
        self._crs_wostma_course_registry: Dict[str, CoursesWorkflowStateMachineCourseCatalogRecord] = {}
        self._crs_wostma_course_audit: List[str] = []

    def upsert_course_catalog_wostma(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesWorkflowStateMachineCourseCatalogRecord:
        """Create or update CourseCatalog record with credit_hours in workflow_state_machine."""
        crs_wostma_course_rec = CoursesWorkflowStateMachineCourseCatalogRecord(
            course_catalog_id=rec_id,
            courses_wostma_stage=stage,
            credit_hours_wostma=float(value),
        )
        self._crs_wostma_course_registry[rec_id] = crs_wostma_course_rec
        self._crs_wostma_course_audit.append(f"CRS:wostma:CourseCatalog:{rec_id}={value:.2f}")
        return crs_wostma_course_rec

    def smooth_course_catalog_series(self, crs_wostma_course_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over CourseCatalog credit_hours time series."""
        if not crs_wostma_course_series:
            return {"entity": "CourseCatalog", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        crs_wostma_course_ema = crs_wostma_course_series[0] * self.CRS_COURSE_CATALOG_FACTOR
        crs_wostma_course_prev = crs_wostma_course_ema
        for crs_wostma_course_pt in crs_wostma_course_series[1:]:
            crs_wostma_course_prev = crs_wostma_course_ema
            crs_wostma_course_adj = (crs_wostma_course_pt * self.CRS_COURSE_CATALOG_FACTOR) + 3.8
            crs_wostma_course_ema = (alpha * crs_wostma_course_adj) + ((1.0 - alpha) * crs_wostma_course_ema)
        return {
            "entity": "CourseCatalog",
            "metric": "credit_hours",
            "ema": round(crs_wostma_course_ema, 4),
            "slope": round(crs_wostma_course_ema - crs_wostma_course_prev, 4),
        }

    def filter_course_catalog_above_wostma(self, min_credit_hours: float = 5.0) -> List[CoursesWorkflowStateMachineCourseCatalogRecord]:
        """Return CourseCatalog records in workflow_state_machine where credit_hours_wostma >= threshold."""
        return [r for r in self._crs_wostma_course_registry.values() if r.credit_hours_wostma >= min_credit_hours]

    def export_course_catalog_snapshot_wostma(self) -> str:
        """Serialize CourseCatalog workflow_state_machine registry state as JSON snapshot."""
        crs_wostma_course_rows = [
            {
                "id": r.course_catalog_id,
                "stage": r.courses_wostma_stage,
                "credit_hours": r.credit_hours_wostma,
                "score": r.compute_course_catalog_score_wostma(),
            }
            for r in self._crs_wostma_course_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "workflow_state_machine", "entity": "CourseCatalog", "rows": crs_wostma_course_rows}, indent=2)

@dataclass
class CoursesWorkflowStateMachinePrereqEdgeRecord:
    """Finite State Machine Engine record for PrereqEdge in Courses (CRS)."""
    prereq_edge_id: str
    courses_wostma_stage: str = "APPROVED"
    seat_fill_pct_wostma: float = 19.5
    crs_wostma_prereq_tags: List[str] = field(default_factory=lambda: ["CRS", "wostma", "prereq_edge"])
    crs_wostma_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_edge_score_wostma(self, weight: float = 1.41) -> float:
        """Evaluate wostma weighted seat_fill_pct score for PrereqEdge."""
        crs_wostma_prereq_raw = (self.seat_fill_pct_wostma * weight) + 3.5
        crs_wostma_prereq_clamped = max(16.0, min(58.0, crs_wostma_prereq_raw))
        return round(crs_wostma_prereq_clamped, 4)

    def validate_prereq_edge_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PrereqEdge workflow_state_machine invariants and seat_fill_pct bounds [16.0, 58.0]."""
        crs_wostma_prereq_issues: List[str] = []
        if not self.prereq_edge_id:
            crs_wostma_prereq_issues.append("CRS-wostma-02: missing prereq_edge_id")
        if self.seat_fill_pct_wostma < 16.0 or self.seat_fill_pct_wostma > 58.0:
            crs_wostma_prereq_issues.append(f"CRS-wostma-02: seat_fill_pct={self.seat_fill_pct_wostma} outside [16.0, 58.0]")
        if self.courses_wostma_stage not in CRS_WORKFLOW_STATE_MACHINE_STATES:
            crs_wostma_prereq_issues.append(f"CRS-wostma-02: invalid stage {self.courses_wostma_stage}")
        return len(crs_wostma_prereq_issues) == 0, crs_wostma_prereq_issues


class CoursesWorkflowStateMachinePrereqEdgeProcessor:
    """Finite State Machine Engine processor for PrereqEdge within Courses (CRS)."""

    CRS_PREREQ_EDGE_LIMIT = 58
    CRS_PREREQ_EDGE_FACTOR = 1.41

    def __init__(self):
        self._crs_wostma_prereq_registry: Dict[str, CoursesWorkflowStateMachinePrereqEdgeRecord] = {}
        self._crs_wostma_prereq_audit: List[str] = []

    def upsert_prereq_edge_wostma(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesWorkflowStateMachinePrereqEdgeRecord:
        """Create or update PrereqEdge record with seat_fill_pct in workflow_state_machine."""
        crs_wostma_prereq_rec = CoursesWorkflowStateMachinePrereqEdgeRecord(
            prereq_edge_id=rec_id,
            courses_wostma_stage=stage,
            seat_fill_pct_wostma=float(value),
        )
        self._crs_wostma_prereq_registry[rec_id] = crs_wostma_prereq_rec
        self._crs_wostma_prereq_audit.append(f"CRS:wostma:PrereqEdge:{rec_id}={value:.2f}")
        return crs_wostma_prereq_rec

    def quantiles_prereq_edge_band(self, crs_wostma_prereq_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PrereqEdge seat_fill_pct."""
        if not crs_wostma_prereq_values:
            return {"entity": "PrereqEdge", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_wostma_prereq_sorted = sorted(round(v * self.CRS_PREREQ_EDGE_FACTOR + 3.5, 4) for v in crs_wostma_prereq_values)
        crs_wostma_prereq_k = len(crs_wostma_prereq_sorted) - 1
        crs_wostma_prereq_p25 = crs_wostma_prereq_sorted[int(0.25 * crs_wostma_prereq_k)]
        crs_wostma_prereq_p50 = crs_wostma_prereq_sorted[int(0.50 * crs_wostma_prereq_k)]
        crs_wostma_prereq_p90 = crs_wostma_prereq_sorted[int(0.90 * crs_wostma_prereq_k)]
        return {
            "entity": "PrereqEdge",
            "metric": "seat_fill_pct",
            "p25": crs_wostma_prereq_p25,
            "p50": crs_wostma_prereq_p50,
            "p90": crs_wostma_prereq_p90,
        }

    def filter_prereq_edge_above_wostma(self, min_seat_fill_pct: float = 19.5) -> List[CoursesWorkflowStateMachinePrereqEdgeRecord]:
        """Return PrereqEdge records in workflow_state_machine where seat_fill_pct_wostma >= threshold."""
        return [r for r in self._crs_wostma_prereq_registry.values() if r.seat_fill_pct_wostma >= min_seat_fill_pct]

    def export_prereq_edge_snapshot_wostma(self) -> str:
        """Serialize PrereqEdge workflow_state_machine registry state as JSON snapshot."""
        crs_wostma_prereq_rows = [
            {
                "id": r.prereq_edge_id,
                "stage": r.courses_wostma_stage,
                "seat_fill_pct": r.seat_fill_pct_wostma,
                "score": r.compute_prereq_edge_score_wostma(),
            }
            for r in self._crs_wostma_prereq_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "workflow_state_machine", "entity": "PrereqEdge", "rows": crs_wostma_prereq_rows}, indent=2)

@dataclass
class CoursesWorkflowStateMachineSyllabusDraftRecord:
    """Finite State Machine Engine record for SyllabusDraft in Courses (CRS)."""
    syllabus_draft_id: str
    courses_wostma_stage: str = "PUBLISHED"
    prereq_depth_wostma: float = 5.2
    crs_wostma_syllab_tags: List[str] = field(default_factory=lambda: ["CRS", "wostma", "syllabus_draft"])
    crs_wostma_syllab_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_syllabus_draft_score_wostma(self, weight: float = 1.58) -> float:
        """Evaluate wostma weighted prereq_depth score for SyllabusDraft."""
        crs_wostma_syllab_raw = (self.prereq_depth_wostma * weight) + 3.2
        crs_wostma_syllab_clamped = max(2.0, min(87.0, crs_wostma_syllab_raw))
        return round(crs_wostma_syllab_clamped, 4)

    def validate_syllabus_draft_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SyllabusDraft workflow_state_machine invariants and prereq_depth bounds [2.0, 87.0]."""
        crs_wostma_syllab_issues: List[str] = []
        if not self.syllabus_draft_id:
            crs_wostma_syllab_issues.append("CRS-wostma-03: missing syllabus_draft_id")
        if self.prereq_depth_wostma < 2.0 or self.prereq_depth_wostma > 87.0:
            crs_wostma_syllab_issues.append(f"CRS-wostma-03: prereq_depth={self.prereq_depth_wostma} outside [2.0, 87.0]")
        if self.courses_wostma_stage not in CRS_WORKFLOW_STATE_MACHINE_STATES:
            crs_wostma_syllab_issues.append(f"CRS-wostma-03: invalid stage {self.courses_wostma_stage}")
        return len(crs_wostma_syllab_issues) == 0, crs_wostma_syllab_issues


class CoursesWorkflowStateMachineSyllabusDraftProcessor:
    """Finite State Machine Engine processor for SyllabusDraft within Courses (CRS)."""

    CRS_SYLLABUS_DRAFT_LIMIT = 87
    CRS_SYLLABUS_DRAFT_FACTOR = 1.58

    def __init__(self):
        self._crs_wostma_syllab_registry: Dict[str, CoursesWorkflowStateMachineSyllabusDraftRecord] = {}
        self._crs_wostma_syllab_audit: List[str] = []

    def upsert_syllabus_draft_wostma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> CoursesWorkflowStateMachineSyllabusDraftRecord:
        """Create or update SyllabusDraft record with prereq_depth in workflow_state_machine."""
        crs_wostma_syllab_rec = CoursesWorkflowStateMachineSyllabusDraftRecord(
            syllabus_draft_id=rec_id,
            courses_wostma_stage=stage,
            prereq_depth_wostma=float(value),
        )
        self._crs_wostma_syllab_registry[rec_id] = crs_wostma_syllab_rec
        self._crs_wostma_syllab_audit.append(f"CRS:wostma:SyllabusDraft:{rec_id}={value:.2f}")
        return crs_wostma_syllab_rec

    def audit_syllabus_draft_drift(self, crs_wostma_syllab_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SyllabusDraft threshold drift and integrity digest."""
        crs_wostma_syllab_breaches = [x for x in crs_wostma_syllab_obs if x < 2.0 or x > 87.0]
        crs_wostma_syllab_digest_src = f"CRS:wostma:SyllabusDraft:{len(crs_wostma_syllab_obs)}:{len(crs_wostma_syllab_breaches)}"
        crs_wostma_syllab_digest = hashlib.sha256(crs_wostma_syllab_digest_src.encode("utf-8")).hexdigest()[:16]
        crs_wostma_syllab_ratio = round(len(crs_wostma_syllab_breaches) / float(len(crs_wostma_syllab_obs)), 4) if crs_wostma_syllab_obs else 0.0
        return {
            "entity": "SyllabusDraft",
            "total": len(crs_wostma_syllab_obs),
            "breaches": len(crs_wostma_syllab_breaches),
            "breach_ratio": crs_wostma_syllab_ratio,
            "digest": crs_wostma_syllab_digest,
        }

    def filter_syllabus_draft_above_wostma(self, min_prereq_depth: float = 9.0) -> List[CoursesWorkflowStateMachineSyllabusDraftRecord]:
        """Return SyllabusDraft records in workflow_state_machine where prereq_depth_wostma >= threshold."""
        return [r for r in self._crs_wostma_syllab_registry.values() if r.prereq_depth_wostma >= min_prereq_depth]

    def export_syllabus_draft_snapshot_wostma(self) -> str:
        """Serialize SyllabusDraft workflow_state_machine registry state as JSON snapshot."""
        crs_wostma_syllab_rows = [
            {
                "id": r.syllabus_draft_id,
                "stage": r.courses_wostma_stage,
                "prereq_depth": r.prereq_depth_wostma,
                "score": r.compute_syllabus_draft_score_wostma(),
            }
            for r in self._crs_wostma_syllab_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "workflow_state_machine", "entity": "SyllabusDraft", "rows": crs_wostma_syllab_rows}, indent=2)

@dataclass
class CoursesWorkflowStateMachineTermOfferingRecord:
    """Finite State Machine Engine record for TermOffering in Courses (CRS)."""
    term_offering_id: str
    courses_wostma_stage: str = "RETIRED"
    completion_pct_wostma: float = 15.9
    crs_wostma_term_o_tags: List[str] = field(default_factory=lambda: ["CRS", "wostma", "term_offering"])
    crs_wostma_term_o_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_offering_score_wostma(self, weight: float = 1.75) -> float:
        """Evaluate wostma weighted completion_pct score for TermOffering."""
        crs_wostma_term_o_raw = (self.completion_pct_wostma * weight) + 2.9
        crs_wostma_term_o_clamped = max(13.0, min(116.0, crs_wostma_term_o_raw))
        return round(crs_wostma_term_o_clamped, 4)

    def validate_term_offering_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TermOffering workflow_state_machine invariants and completion_pct bounds [13.0, 116.0]."""
        crs_wostma_term_o_issues: List[str] = []
        if not self.term_offering_id:
            crs_wostma_term_o_issues.append("CRS-wostma-04: missing term_offering_id")
        if self.completion_pct_wostma < 13.0 or self.completion_pct_wostma > 116.0:
            crs_wostma_term_o_issues.append(f"CRS-wostma-04: completion_pct={self.completion_pct_wostma} outside [13.0, 116.0]")
        if self.courses_wostma_stage not in CRS_WORKFLOW_STATE_MACHINE_STATES:
            crs_wostma_term_o_issues.append(f"CRS-wostma-04: invalid stage {self.courses_wostma_stage}")
        return len(crs_wostma_term_o_issues) == 0, crs_wostma_term_o_issues


class CoursesWorkflowStateMachineTermOfferingProcessor:
    """Finite State Machine Engine processor for TermOffering within Courses (CRS)."""

    CRS_TERM_OFFERING_LIMIT = 116
    CRS_TERM_OFFERING_FACTOR = 1.75

    def __init__(self):
        self._crs_wostma_term_o_registry: Dict[str, CoursesWorkflowStateMachineTermOfferingRecord] = {}
        self._crs_wostma_term_o_audit: List[str] = []

    def upsert_term_offering_wostma(self, rec_id: str, value: float, stage: str = "RETIRED") -> CoursesWorkflowStateMachineTermOfferingRecord:
        """Create or update TermOffering record with completion_pct in workflow_state_machine."""
        crs_wostma_term_o_rec = CoursesWorkflowStateMachineTermOfferingRecord(
            term_offering_id=rec_id,
            courses_wostma_stage=stage,
            completion_pct_wostma=float(value),
        )
        self._crs_wostma_term_o_registry[rec_id] = crs_wostma_term_o_rec
        self._crs_wostma_term_o_audit.append(f"CRS:wostma:TermOffering:{rec_id}={value:.2f}")
        return crs_wostma_term_o_rec

    def entropy_term_offering_buckets(self, crs_wostma_term_o_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TermOffering."""
        if not crs_wostma_term_o_points:
            return {"entity": "TermOffering", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        crs_wostma_term_o_lo, crs_wostma_term_o_hi = min(crs_wostma_term_o_points), max(crs_wostma_term_o_points)
        crs_wostma_term_o_span = (crs_wostma_term_o_hi - crs_wostma_term_o_lo) or 1.0
        crs_wostma_term_o_hist = [0] * bins
        for crs_wostma_term_o_p in crs_wostma_term_o_points:
            crs_wostma_term_o_bi = min(bins - 1, int(((crs_wostma_term_o_p - crs_wostma_term_o_lo) / crs_wostma_term_o_span) * bins))
            crs_wostma_term_o_hist[crs_wostma_term_o_bi] += 1
        crs_wostma_term_o_tot = float(len(crs_wostma_term_o_points))
        crs_wostma_term_o_ent = -sum((c / crs_wostma_term_o_tot) * math.log2(c / crs_wostma_term_o_tot) for c in crs_wostma_term_o_hist if c > 0)
        return {
            "entity": "TermOffering",
            "bins": crs_wostma_term_o_hist,
            "entropy": round(crs_wostma_term_o_ent, 4),
        }

    def filter_term_offering_above_wostma(self, min_completion_pct: float = 23.5) -> List[CoursesWorkflowStateMachineTermOfferingRecord]:
        """Return TermOffering records in workflow_state_machine where completion_pct_wostma >= threshold."""
        return [r for r in self._crs_wostma_term_o_registry.values() if r.completion_pct_wostma >= min_completion_pct]

    def export_term_offering_snapshot_wostma(self) -> str:
        """Serialize TermOffering workflow_state_machine registry state as JSON snapshot."""
        crs_wostma_term_o_rows = [
            {
                "id": r.term_offering_id,
                "stage": r.courses_wostma_stage,
                "completion_pct": r.completion_pct_wostma,
                "score": r.compute_term_offering_score_wostma(),
            }
            for r in self._crs_wostma_term_o_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "workflow_state_machine", "entity": "TermOffering", "rows": crs_wostma_term_o_rows}, indent=2)

@dataclass
class CoursesWorkflowStateMachineCloneSnapshotRecord:
    """Finite State Machine Engine record for CloneSnapshot in Courses (CRS)."""
    clone_snapshot_id: str
    courses_wostma_stage: str = "PROPOSED"
    credit_hours_wostma: float = 26.6
    crs_wostma_clone__tags: List[str] = field(default_factory=lambda: ["CRS", "wostma", "clone_snapshot"])
    crs_wostma_clone__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clone_snapshot_score_wostma(self, weight: float = 1.07) -> float:
        """Evaluate wostma weighted credit_hours score for CloneSnapshot."""
        crs_wostma_clone__raw = (self.credit_hours_wostma * weight) + 2.6
        crs_wostma_clone__clamped = max(24.0, min(145.0, crs_wostma_clone__raw))
        return round(crs_wostma_clone__clamped, 4)

    def validate_clone_snapshot_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CloneSnapshot workflow_state_machine invariants and credit_hours bounds [24.0, 145.0]."""
        crs_wostma_clone__issues: List[str] = []
        if not self.clone_snapshot_id:
            crs_wostma_clone__issues.append("CRS-wostma-05: missing clone_snapshot_id")
        if self.credit_hours_wostma < 24.0 or self.credit_hours_wostma > 145.0:
            crs_wostma_clone__issues.append(f"CRS-wostma-05: credit_hours={self.credit_hours_wostma} outside [24.0, 145.0]")
        if self.courses_wostma_stage not in CRS_WORKFLOW_STATE_MACHINE_STATES:
            crs_wostma_clone__issues.append(f"CRS-wostma-05: invalid stage {self.courses_wostma_stage}")
        return len(crs_wostma_clone__issues) == 0, crs_wostma_clone__issues


class CoursesWorkflowStateMachineCloneSnapshotProcessor:
    """Finite State Machine Engine processor for CloneSnapshot within Courses (CRS)."""

    CRS_CLONE_SNAPSHOT_LIMIT = 145
    CRS_CLONE_SNAPSHOT_FACTOR = 1.07

    def __init__(self):
        self._crs_wostma_clone__registry: Dict[str, CoursesWorkflowStateMachineCloneSnapshotRecord] = {}
        self._crs_wostma_clone__audit: List[str] = []

    def upsert_clone_snapshot_wostma(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesWorkflowStateMachineCloneSnapshotRecord:
        """Create or update CloneSnapshot record with credit_hours in workflow_state_machine."""
        crs_wostma_clone__rec = CoursesWorkflowStateMachineCloneSnapshotRecord(
            clone_snapshot_id=rec_id,
            courses_wostma_stage=stage,
            credit_hours_wostma=float(value),
        )
        self._crs_wostma_clone__registry[rec_id] = crs_wostma_clone__rec
        self._crs_wostma_clone__audit.append(f"CRS:wostma:CloneSnapshot:{rec_id}={value:.2f}")
        return crs_wostma_clone__rec

    def evaluate_clone_snapshot_cohort(self, crs_wostma_clone__samples: List[float]) -> Dict[str, Any]:
        """Compute CloneSnapshot cohort dispersion and z-score outlier count."""
        if not crs_wostma_clone__samples:
            return {"entity": "CloneSnapshot", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        crs_wostma_clone__scaled = [round((v * self.CRS_CLONE_SNAPSHOT_FACTOR) + 2.6, 4) for v in crs_wostma_clone__samples]
        crs_wostma_clone__n = len(crs_wostma_clone__scaled)
        crs_wostma_clone__mean = sum(crs_wostma_clone__scaled) / float(crs_wostma_clone__n)
        crs_wostma_clone__var = sum((x - crs_wostma_clone__mean) ** 2 for x in crs_wostma_clone__scaled) / float(crs_wostma_clone__n)
        crs_wostma_clone__std = math.sqrt(crs_wostma_clone__var) or 1e-6
        crs_wostma_clone__outliers = sum(1 for x in crs_wostma_clone__scaled if abs(x - crs_wostma_clone__mean) > 2.0 * crs_wostma_clone__std)
        return {
            "entity": "CloneSnapshot",
            "metric": "credit_hours",
            "count": crs_wostma_clone__n,
            "mean": round(crs_wostma_clone__mean, 4),
            "std_dev": round(crs_wostma_clone__std, 4),
            "outliers": crs_wostma_clone__outliers,
        }

    def filter_clone_snapshot_above_wostma(self, min_credit_hours: float = 38.0) -> List[CoursesWorkflowStateMachineCloneSnapshotRecord]:
        """Return CloneSnapshot records in workflow_state_machine where credit_hours_wostma >= threshold."""
        return [r for r in self._crs_wostma_clone__registry.values() if r.credit_hours_wostma >= min_credit_hours]

    def export_clone_snapshot_snapshot_wostma(self) -> str:
        """Serialize CloneSnapshot workflow_state_machine registry state as JSON snapshot."""
        crs_wostma_clone__rows = [
            {
                "id": r.clone_snapshot_id,
                "stage": r.courses_wostma_stage,
                "credit_hours": r.credit_hours_wostma,
                "score": r.compute_clone_snapshot_score_wostma(),
            }
            for r in self._crs_wostma_clone__registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "workflow_state_machine", "entity": "CloneSnapshot", "rows": crs_wostma_clone__rows}, indent=2)

@dataclass
class CoursesWorkflowStateMachineApprovalGateRecord:
    """Finite State Machine Engine record for ApprovalGate in Courses (CRS)."""
    approval_gate_id: str
    courses_wostma_stage: str = "APPROVED"
    seat_fill_pct_wostma: float = 12.3
    crs_wostma_approv_tags: List[str] = field(default_factory=lambda: ["CRS", "wostma", "approval_gate"])
    crs_wostma_approv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_approval_gate_score_wostma(self, weight: float = 1.24) -> float:
        """Evaluate wostma weighted seat_fill_pct score for ApprovalGate."""
        crs_wostma_approv_raw = (self.seat_fill_pct_wostma * weight) + 2.3
        crs_wostma_approv_clamped = max(10.0, min(174.0, crs_wostma_approv_raw))
        return round(crs_wostma_approv_clamped, 4)

    def validate_approval_gate_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ApprovalGate workflow_state_machine invariants and seat_fill_pct bounds [10.0, 174.0]."""
        crs_wostma_approv_issues: List[str] = []
        if not self.approval_gate_id:
            crs_wostma_approv_issues.append("CRS-wostma-06: missing approval_gate_id")
        if self.seat_fill_pct_wostma < 10.0 or self.seat_fill_pct_wostma > 174.0:
            crs_wostma_approv_issues.append(f"CRS-wostma-06: seat_fill_pct={self.seat_fill_pct_wostma} outside [10.0, 174.0]")
        if self.courses_wostma_stage not in CRS_WORKFLOW_STATE_MACHINE_STATES:
            crs_wostma_approv_issues.append(f"CRS-wostma-06: invalid stage {self.courses_wostma_stage}")
        return len(crs_wostma_approv_issues) == 0, crs_wostma_approv_issues


class CoursesWorkflowStateMachineApprovalGateProcessor:
    """Finite State Machine Engine processor for ApprovalGate within Courses (CRS)."""

    CRS_APPROVAL_GATE_LIMIT = 174
    CRS_APPROVAL_GATE_FACTOR = 1.24

    def __init__(self):
        self._crs_wostma_approv_registry: Dict[str, CoursesWorkflowStateMachineApprovalGateRecord] = {}
        self._crs_wostma_approv_audit: List[str] = []

    def upsert_approval_gate_wostma(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesWorkflowStateMachineApprovalGateRecord:
        """Create or update ApprovalGate record with seat_fill_pct in workflow_state_machine."""
        crs_wostma_approv_rec = CoursesWorkflowStateMachineApprovalGateRecord(
            approval_gate_id=rec_id,
            courses_wostma_stage=stage,
            seat_fill_pct_wostma=float(value),
        )
        self._crs_wostma_approv_registry[rec_id] = crs_wostma_approv_rec
        self._crs_wostma_approv_audit.append(f"CRS:wostma:ApprovalGate:{rec_id}={value:.2f}")
        return crs_wostma_approv_rec

    def smooth_approval_gate_series(self, crs_wostma_approv_series: List[float], alpha: float = 0.59) -> Dict[str, Any]:
        """Apply exponential smoothing over ApprovalGate seat_fill_pct time series."""
        if not crs_wostma_approv_series:
            return {"entity": "ApprovalGate", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        crs_wostma_approv_ema = crs_wostma_approv_series[0] * self.CRS_APPROVAL_GATE_FACTOR
        crs_wostma_approv_prev = crs_wostma_approv_ema
        for crs_wostma_approv_pt in crs_wostma_approv_series[1:]:
            crs_wostma_approv_prev = crs_wostma_approv_ema
            crs_wostma_approv_adj = (crs_wostma_approv_pt * self.CRS_APPROVAL_GATE_FACTOR) + 2.3
            crs_wostma_approv_ema = (alpha * crs_wostma_approv_adj) + ((1.0 - alpha) * crs_wostma_approv_ema)
        return {
            "entity": "ApprovalGate",
            "metric": "seat_fill_pct",
            "ema": round(crs_wostma_approv_ema, 4),
            "slope": round(crs_wostma_approv_ema - crs_wostma_approv_prev, 4),
        }

    def filter_approval_gate_above_wostma(self, min_seat_fill_pct: float = 27.5) -> List[CoursesWorkflowStateMachineApprovalGateRecord]:
        """Return ApprovalGate records in workflow_state_machine where seat_fill_pct_wostma >= threshold."""
        return [r for r in self._crs_wostma_approv_registry.values() if r.seat_fill_pct_wostma >= min_seat_fill_pct]

    def export_approval_gate_snapshot_wostma(self) -> str:
        """Serialize ApprovalGate workflow_state_machine registry state as JSON snapshot."""
        crs_wostma_approv_rows = [
            {
                "id": r.approval_gate_id,
                "stage": r.courses_wostma_stage,
                "seat_fill_pct": r.seat_fill_pct_wostma,
                "score": r.compute_approval_gate_score_wostma(),
            }
            for r in self._crs_wostma_approv_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "workflow_state_machine", "entity": "ApprovalGate", "rows": crs_wostma_approv_rows}, indent=2)
