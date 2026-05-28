"""Enterprise LMS Curriculum: Finite State Machine Engine.

Domain Code: CUR | Module: curriculum.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
CUR_WORKFLOW_STATE_MACHINE_SEED = 285
CUR_WORKFLOW_STATE_MACHINE_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_WORKFLOW_STATE_MACHINE_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumWorkflowStateMachineDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.6
    depth_level: float = 1.75
    coverage_ratio: float = 25.0
    sequence_gap: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_workflow_state_machine_285"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cur_map(self) -> Dict[str, Any]:
        """Convert ModuleTree descriptor to canonical dictionary."""
        return {
            "curriculum_uid": self.curriculum_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "unit_hours": self.unit_hours,
            "depth_level": self.depth_level,
            "coverage_ratio": self.coverage_ratio,
            "sequence_gap": self.sequence_gap,
            "signature": self.signature_cur(),
        }

class CurriculumWorkflowStateMachineMachine:
    """Deterministic finite state machine for Curriculum (CUR)."""

    TRANSITIONS_CUR: Dict[str, Set[str]] = {
        "OUTLINED": {"STRUCTURED", "ACTIVE"},
        "STRUCTURED": {"VALIDATED", "ACTIVE"},
        "VALIDATED": {"ACTIVE", "STRUCTURED"},
        "ACTIVE": set(),
    }

    def __init__(self):
        self._curriculum_states: Dict[str, str] = {}
        self._curriculum_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_module_tree_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_lesson_sequence(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for LessonSequence to target_state."""
        current = self._curriculum_states.get(entity_id, "OUTLINED")
        allowed = self.TRANSITIONS_CUR.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed curriculum transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked curriculum transition {current} -> {target_state}"
        self._curriculum_states[entity_id] = target_state
        self._curriculum_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CurriculumWorkflowStateMachineModuleTreeRecord:
    """Finite State Machine Engine record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_wostma_stage: str = "OUTLINED"
    unit_hours_wostma: float = 11.9
    cur_wostma_module_tags: List[str] = field(default_factory=lambda: ["CUR", "wostma", "module_tree"])
    cur_wostma_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_wostma(self, weight: float = 1.3) -> float:
        """Evaluate wostma weighted unit_hours score for ModuleTree."""
        cur_wostma_module_raw = (self.unit_hours_wostma * weight) + 0.9
        cur_wostma_module_clamped = max(11.0, min(185.0, cur_wostma_module_raw))
        return round(cur_wostma_module_clamped, 4)

    def validate_module_tree_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree workflow_state_machine invariants and unit_hours bounds [11.0, 185.0]."""
        cur_wostma_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_wostma_module_issues.append("CUR-wostma-01: missing module_tree_id")
        if self.unit_hours_wostma < 11.0 or self.unit_hours_wostma > 185.0:
            cur_wostma_module_issues.append(f"CUR-wostma-01: unit_hours={self.unit_hours_wostma} outside [11.0, 185.0]")
        if self.curriculum_wostma_stage not in CUR_WORKFLOW_STATE_MACHINE_STATES:
            cur_wostma_module_issues.append(f"CUR-wostma-01: invalid stage {self.curriculum_wostma_stage}")
        return len(cur_wostma_module_issues) == 0, cur_wostma_module_issues


class CurriculumWorkflowStateMachineModuleTreeProcessor:
    """Finite State Machine Engine processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 185
    CUR_MODULE_TREE_FACTOR = 1.3

    def __init__(self):
        self._cur_wostma_module_registry: Dict[str, CurriculumWorkflowStateMachineModuleTreeRecord] = {}
        self._cur_wostma_module_audit: List[str] = []

    def upsert_module_tree_wostma(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumWorkflowStateMachineModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in workflow_state_machine."""
        cur_wostma_module_rec = CurriculumWorkflowStateMachineModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_wostma_stage=stage,
            unit_hours_wostma=float(value),
        )
        self._cur_wostma_module_registry[rec_id] = cur_wostma_module_rec
        self._cur_wostma_module_audit.append(f"CUR:wostma:ModuleTree:{rec_id}={value:.2f}")
        return cur_wostma_module_rec

    def smooth_module_tree_series(self, cur_wostma_module_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over ModuleTree unit_hours time series."""
        if not cur_wostma_module_series:
            return {"entity": "ModuleTree", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cur_wostma_module_ema = cur_wostma_module_series[0] * self.CUR_MODULE_TREE_FACTOR
        cur_wostma_module_prev = cur_wostma_module_ema
        for cur_wostma_module_pt in cur_wostma_module_series[1:]:
            cur_wostma_module_prev = cur_wostma_module_ema
            cur_wostma_module_adj = (cur_wostma_module_pt * self.CUR_MODULE_TREE_FACTOR) + 0.9
            cur_wostma_module_ema = (alpha * cur_wostma_module_adj) + ((1.0 - alpha) * cur_wostma_module_ema)
        return {
            "entity": "ModuleTree",
            "metric": "unit_hours",
            "ema": round(cur_wostma_module_ema, 4),
            "slope": round(cur_wostma_module_ema - cur_wostma_module_prev, 4),
        }

    def filter_module_tree_above_wostma(self, min_unit_hours: float = 11.0) -> List[CurriculumWorkflowStateMachineModuleTreeRecord]:
        """Return ModuleTree records in workflow_state_machine where unit_hours_wostma >= threshold."""
        return [r for r in self._cur_wostma_module_registry.values() if r.unit_hours_wostma >= min_unit_hours]

    def export_module_tree_snapshot_wostma(self) -> str:
        """Serialize ModuleTree workflow_state_machine registry state as JSON snapshot."""
        cur_wostma_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_wostma_stage,
                "unit_hours": r.unit_hours_wostma,
                "score": r.compute_module_tree_score_wostma(),
            }
            for r in self._cur_wostma_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "workflow_state_machine", "entity": "ModuleTree", "rows": cur_wostma_module_rows}, indent=2)

@dataclass
class CurriculumWorkflowStateMachineLessonSequenceRecord:
    """Finite State Machine Engine record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_wostma_stage: str = "STRUCTURED"
    depth_level_wostma: float = 23.2
    cur_wostma_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "wostma", "lesson_sequence"])
    cur_wostma_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_wostma(self, weight: float = 1.47) -> float:
        """Evaluate wostma weighted depth_level score for LessonSequence."""
        cur_wostma_lesson_raw = (self.depth_level_wostma * weight) + 1.2
        cur_wostma_lesson_clamped = max(22.0, min(64.0, cur_wostma_lesson_raw))
        return round(cur_wostma_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence workflow_state_machine invariants and depth_level bounds [22.0, 64.0]."""
        cur_wostma_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_wostma_lesson_issues.append("CUR-wostma-02: missing lesson_sequence_id")
        if self.depth_level_wostma < 22.0 or self.depth_level_wostma > 64.0:
            cur_wostma_lesson_issues.append(f"CUR-wostma-02: depth_level={self.depth_level_wostma} outside [22.0, 64.0]")
        if self.curriculum_wostma_stage not in CUR_WORKFLOW_STATE_MACHINE_STATES:
            cur_wostma_lesson_issues.append(f"CUR-wostma-02: invalid stage {self.curriculum_wostma_stage}")
        return len(cur_wostma_lesson_issues) == 0, cur_wostma_lesson_issues


class CurriculumWorkflowStateMachineLessonSequenceProcessor:
    """Finite State Machine Engine processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 64
    CUR_LESSON_SEQUENCE_FACTOR = 1.47

    def __init__(self):
        self._cur_wostma_lesson_registry: Dict[str, CurriculumWorkflowStateMachineLessonSequenceRecord] = {}
        self._cur_wostma_lesson_audit: List[str] = []

    def upsert_lesson_sequence_wostma(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumWorkflowStateMachineLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in workflow_state_machine."""
        cur_wostma_lesson_rec = CurriculumWorkflowStateMachineLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_wostma_stage=stage,
            depth_level_wostma=float(value),
        )
        self._cur_wostma_lesson_registry[rec_id] = cur_wostma_lesson_rec
        self._cur_wostma_lesson_audit.append(f"CUR:wostma:LessonSequence:{rec_id}={value:.2f}")
        return cur_wostma_lesson_rec

    def quantiles_lesson_sequence_band(self, cur_wostma_lesson_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LessonSequence depth_level."""
        if not cur_wostma_lesson_values:
            return {"entity": "LessonSequence", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_wostma_lesson_sorted = sorted(round(v * self.CUR_LESSON_SEQUENCE_FACTOR + 1.2, 4) for v in cur_wostma_lesson_values)
        cur_wostma_lesson_k = len(cur_wostma_lesson_sorted) - 1
        cur_wostma_lesson_p25 = cur_wostma_lesson_sorted[int(0.25 * cur_wostma_lesson_k)]
        cur_wostma_lesson_p50 = cur_wostma_lesson_sorted[int(0.50 * cur_wostma_lesson_k)]
        cur_wostma_lesson_p90 = cur_wostma_lesson_sorted[int(0.90 * cur_wostma_lesson_k)]
        return {
            "entity": "LessonSequence",
            "metric": "depth_level",
            "p25": cur_wostma_lesson_p25,
            "p50": cur_wostma_lesson_p50,
            "p90": cur_wostma_lesson_p90,
        }

    def filter_lesson_sequence_above_wostma(self, min_depth_level: float = 25.5) -> List[CurriculumWorkflowStateMachineLessonSequenceRecord]:
        """Return LessonSequence records in workflow_state_machine where depth_level_wostma >= threshold."""
        return [r for r in self._cur_wostma_lesson_registry.values() if r.depth_level_wostma >= min_depth_level]

    def export_lesson_sequence_snapshot_wostma(self) -> str:
        """Serialize LessonSequence workflow_state_machine registry state as JSON snapshot."""
        cur_wostma_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_wostma_stage,
                "depth_level": r.depth_level_wostma,
                "score": r.compute_lesson_sequence_score_wostma(),
            }
            for r in self._cur_wostma_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "workflow_state_machine", "entity": "LessonSequence", "rows": cur_wostma_lesson_rows}, indent=2)

@dataclass
class CurriculumWorkflowStateMachineObjectiveMapRecord:
    """Finite State Machine Engine record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_wostma_stage: str = "VALIDATED"
    coverage_ratio_wostma: float = 9.5
    cur_wostma_object_tags: List[str] = field(default_factory=lambda: ["CUR", "wostma", "objective_map"])
    cur_wostma_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_wostma(self, weight: float = 1.64) -> float:
        """Evaluate wostma weighted coverage_ratio score for ObjectiveMap."""
        cur_wostma_object_raw = (self.coverage_ratio_wostma * weight) + 1.5
        cur_wostma_object_clamped = max(8.0, min(93.0, cur_wostma_object_raw))
        return round(cur_wostma_object_clamped, 4)

    def validate_objective_map_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap workflow_state_machine invariants and coverage_ratio bounds [8.0, 93.0]."""
        cur_wostma_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_wostma_object_issues.append("CUR-wostma-03: missing objective_map_id")
        if self.coverage_ratio_wostma < 8.0 or self.coverage_ratio_wostma > 93.0:
            cur_wostma_object_issues.append(f"CUR-wostma-03: coverage_ratio={self.coverage_ratio_wostma} outside [8.0, 93.0]")
        if self.curriculum_wostma_stage not in CUR_WORKFLOW_STATE_MACHINE_STATES:
            cur_wostma_object_issues.append(f"CUR-wostma-03: invalid stage {self.curriculum_wostma_stage}")
        return len(cur_wostma_object_issues) == 0, cur_wostma_object_issues


class CurriculumWorkflowStateMachineObjectiveMapProcessor:
    """Finite State Machine Engine processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 93
    CUR_OBJECTIVE_MAP_FACTOR = 1.64

    def __init__(self):
        self._cur_wostma_object_registry: Dict[str, CurriculumWorkflowStateMachineObjectiveMapRecord] = {}
        self._cur_wostma_object_audit: List[str] = []

    def upsert_objective_map_wostma(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumWorkflowStateMachineObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in workflow_state_machine."""
        cur_wostma_object_rec = CurriculumWorkflowStateMachineObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_wostma_stage=stage,
            coverage_ratio_wostma=float(value),
        )
        self._cur_wostma_object_registry[rec_id] = cur_wostma_object_rec
        self._cur_wostma_object_audit.append(f"CUR:wostma:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_wostma_object_rec

    def audit_objective_map_drift(self, cur_wostma_object_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ObjectiveMap threshold drift and integrity digest."""
        cur_wostma_object_breaches = [x for x in cur_wostma_object_obs if x < 8.0 or x > 93.0]
        cur_wostma_object_digest_src = f"CUR:wostma:ObjectiveMap:{len(cur_wostma_object_obs)}:{len(cur_wostma_object_breaches)}"
        cur_wostma_object_digest = hashlib.sha256(cur_wostma_object_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_wostma_object_ratio = round(len(cur_wostma_object_breaches) / float(len(cur_wostma_object_obs)), 4) if cur_wostma_object_obs else 0.0
        return {
            "entity": "ObjectiveMap",
            "total": len(cur_wostma_object_obs),
            "breaches": len(cur_wostma_object_breaches),
            "breach_ratio": cur_wostma_object_ratio,
            "digest": cur_wostma_object_digest,
        }

    def filter_objective_map_above_wostma(self, min_coverage_ratio: float = 15.0) -> List[CurriculumWorkflowStateMachineObjectiveMapRecord]:
        """Return ObjectiveMap records in workflow_state_machine where coverage_ratio_wostma >= threshold."""
        return [r for r in self._cur_wostma_object_registry.values() if r.coverage_ratio_wostma >= min_coverage_ratio]

    def export_objective_map_snapshot_wostma(self) -> str:
        """Serialize ObjectiveMap workflow_state_machine registry state as JSON snapshot."""
        cur_wostma_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_wostma_stage,
                "coverage_ratio": r.coverage_ratio_wostma,
                "score": r.compute_objective_map_score_wostma(),
            }
            for r in self._cur_wostma_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "workflow_state_machine", "entity": "ObjectiveMap", "rows": cur_wostma_object_rows}, indent=2)

@dataclass
class CurriculumWorkflowStateMachinePacingGuideRecord:
    """Finite State Machine Engine record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_wostma_stage: str = "ACTIVE"
    sequence_gap_wostma: float = 20.8
    cur_wostma_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "wostma", "pacing_guide"])
    cur_wostma_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_wostma(self, weight: float = 1.81) -> float:
        """Evaluate wostma weighted sequence_gap score for PacingGuide."""
        cur_wostma_pacing_raw = (self.sequence_gap_wostma * weight) + 1.8
        cur_wostma_pacing_clamped = max(19.0, min(122.0, cur_wostma_pacing_raw))
        return round(cur_wostma_pacing_clamped, 4)

    def validate_pacing_guide_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide workflow_state_machine invariants and sequence_gap bounds [19.0, 122.0]."""
        cur_wostma_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_wostma_pacing_issues.append("CUR-wostma-04: missing pacing_guide_id")
        if self.sequence_gap_wostma < 19.0 or self.sequence_gap_wostma > 122.0:
            cur_wostma_pacing_issues.append(f"CUR-wostma-04: sequence_gap={self.sequence_gap_wostma} outside [19.0, 122.0]")
        if self.curriculum_wostma_stage not in CUR_WORKFLOW_STATE_MACHINE_STATES:
            cur_wostma_pacing_issues.append(f"CUR-wostma-04: invalid stage {self.curriculum_wostma_stage}")
        return len(cur_wostma_pacing_issues) == 0, cur_wostma_pacing_issues


class CurriculumWorkflowStateMachinePacingGuideProcessor:
    """Finite State Machine Engine processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 122
    CUR_PACING_GUIDE_FACTOR = 1.81

    def __init__(self):
        self._cur_wostma_pacing_registry: Dict[str, CurriculumWorkflowStateMachinePacingGuideRecord] = {}
        self._cur_wostma_pacing_audit: List[str] = []

    def upsert_pacing_guide_wostma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumWorkflowStateMachinePacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in workflow_state_machine."""
        cur_wostma_pacing_rec = CurriculumWorkflowStateMachinePacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_wostma_stage=stage,
            sequence_gap_wostma=float(value),
        )
        self._cur_wostma_pacing_registry[rec_id] = cur_wostma_pacing_rec
        self._cur_wostma_pacing_audit.append(f"CUR:wostma:PacingGuide:{rec_id}={value:.2f}")
        return cur_wostma_pacing_rec

    def entropy_pacing_guide_buckets(self, cur_wostma_pacing_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PacingGuide."""
        if not cur_wostma_pacing_points:
            return {"entity": "PacingGuide", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        cur_wostma_pacing_lo, cur_wostma_pacing_hi = min(cur_wostma_pacing_points), max(cur_wostma_pacing_points)
        cur_wostma_pacing_span = (cur_wostma_pacing_hi - cur_wostma_pacing_lo) or 1.0
        cur_wostma_pacing_hist = [0] * bins
        for cur_wostma_pacing_p in cur_wostma_pacing_points:
            cur_wostma_pacing_bi = min(bins - 1, int(((cur_wostma_pacing_p - cur_wostma_pacing_lo) / cur_wostma_pacing_span) * bins))
            cur_wostma_pacing_hist[cur_wostma_pacing_bi] += 1
        cur_wostma_pacing_tot = float(len(cur_wostma_pacing_points))
        cur_wostma_pacing_ent = -sum((c / cur_wostma_pacing_tot) * math.log2(c / cur_wostma_pacing_tot) for c in cur_wostma_pacing_hist if c > 0)
        return {
            "entity": "PacingGuide",
            "bins": cur_wostma_pacing_hist,
            "entropy": round(cur_wostma_pacing_ent, 4),
        }

    def filter_pacing_guide_above_wostma(self, min_sequence_gap: float = 29.5) -> List[CurriculumWorkflowStateMachinePacingGuideRecord]:
        """Return PacingGuide records in workflow_state_machine where sequence_gap_wostma >= threshold."""
        return [r for r in self._cur_wostma_pacing_registry.values() if r.sequence_gap_wostma >= min_sequence_gap]

    def export_pacing_guide_snapshot_wostma(self) -> str:
        """Serialize PacingGuide workflow_state_machine registry state as JSON snapshot."""
        cur_wostma_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_wostma_stage,
                "sequence_gap": r.sequence_gap_wostma,
                "score": r.compute_pacing_guide_score_wostma(),
            }
            for r in self._cur_wostma_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "workflow_state_machine", "entity": "PacingGuide", "rows": cur_wostma_pacing_rows}, indent=2)

@dataclass
class CurriculumWorkflowStateMachineTopicClusterRecord:
    """Finite State Machine Engine record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_wostma_stage: str = "OUTLINED"
    unit_hours_wostma: float = 7.1
    cur_wostma_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "wostma", "topic_cluster"])
    cur_wostma_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_wostma(self, weight: float = 1.13) -> float:
        """Evaluate wostma weighted unit_hours score for TopicCluster."""
        cur_wostma_topic__raw = (self.unit_hours_wostma * weight) + 2.1
        cur_wostma_topic__clamped = max(5.0, min(151.0, cur_wostma_topic__raw))
        return round(cur_wostma_topic__clamped, 4)

    def validate_topic_cluster_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster workflow_state_machine invariants and unit_hours bounds [5.0, 151.0]."""
        cur_wostma_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_wostma_topic__issues.append("CUR-wostma-05: missing topic_cluster_id")
        if self.unit_hours_wostma < 5.0 or self.unit_hours_wostma > 151.0:
            cur_wostma_topic__issues.append(f"CUR-wostma-05: unit_hours={self.unit_hours_wostma} outside [5.0, 151.0]")
        if self.curriculum_wostma_stage not in CUR_WORKFLOW_STATE_MACHINE_STATES:
            cur_wostma_topic__issues.append(f"CUR-wostma-05: invalid stage {self.curriculum_wostma_stage}")
        return len(cur_wostma_topic__issues) == 0, cur_wostma_topic__issues


class CurriculumWorkflowStateMachineTopicClusterProcessor:
    """Finite State Machine Engine processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 151
    CUR_TOPIC_CLUSTER_FACTOR = 1.13

    def __init__(self):
        self._cur_wostma_topic__registry: Dict[str, CurriculumWorkflowStateMachineTopicClusterRecord] = {}
        self._cur_wostma_topic__audit: List[str] = []

    def upsert_topic_cluster_wostma(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumWorkflowStateMachineTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in workflow_state_machine."""
        cur_wostma_topic__rec = CurriculumWorkflowStateMachineTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_wostma_stage=stage,
            unit_hours_wostma=float(value),
        )
        self._cur_wostma_topic__registry[rec_id] = cur_wostma_topic__rec
        self._cur_wostma_topic__audit.append(f"CUR:wostma:TopicCluster:{rec_id}={value:.2f}")
        return cur_wostma_topic__rec

    def evaluate_topic_cluster_cohort(self, cur_wostma_topic__samples: List[float]) -> Dict[str, Any]:
        """Compute TopicCluster cohort dispersion and z-score outlier count."""
        if not cur_wostma_topic__samples:
            return {"entity": "TopicCluster", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        cur_wostma_topic__scaled = [round((v * self.CUR_TOPIC_CLUSTER_FACTOR) + 2.1, 4) for v in cur_wostma_topic__samples]
        cur_wostma_topic__n = len(cur_wostma_topic__scaled)
        cur_wostma_topic__mean = sum(cur_wostma_topic__scaled) / float(cur_wostma_topic__n)
        cur_wostma_topic__var = sum((x - cur_wostma_topic__mean) ** 2 for x in cur_wostma_topic__scaled) / float(cur_wostma_topic__n)
        cur_wostma_topic__std = math.sqrt(cur_wostma_topic__var) or 1e-6
        cur_wostma_topic__outliers = sum(1 for x in cur_wostma_topic__scaled if abs(x - cur_wostma_topic__mean) > 2.0 * cur_wostma_topic__std)
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "count": cur_wostma_topic__n,
            "mean": round(cur_wostma_topic__mean, 4),
            "std_dev": round(cur_wostma_topic__std, 4),
            "outliers": cur_wostma_topic__outliers,
        }

    def filter_topic_cluster_above_wostma(self, min_unit_hours: float = 19.0) -> List[CurriculumWorkflowStateMachineTopicClusterRecord]:
        """Return TopicCluster records in workflow_state_machine where unit_hours_wostma >= threshold."""
        return [r for r in self._cur_wostma_topic__registry.values() if r.unit_hours_wostma >= min_unit_hours]

    def export_topic_cluster_snapshot_wostma(self) -> str:
        """Serialize TopicCluster workflow_state_machine registry state as JSON snapshot."""
        cur_wostma_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_wostma_stage,
                "unit_hours": r.unit_hours_wostma,
                "score": r.compute_topic_cluster_score_wostma(),
            }
            for r in self._cur_wostma_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "workflow_state_machine", "entity": "TopicCluster", "rows": cur_wostma_topic__rows}, indent=2)

@dataclass
class CurriculumWorkflowStateMachineCreditWeightRecord:
    """Finite State Machine Engine record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_wostma_stage: str = "STRUCTURED"
    depth_level_wostma: float = 18.4
    cur_wostma_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "wostma", "credit_weight"])
    cur_wostma_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_wostma(self, weight: float = 1.3) -> float:
        """Evaluate wostma weighted depth_level score for CreditWeight."""
        cur_wostma_credit_raw = (self.depth_level_wostma * weight) + 2.4
        cur_wostma_credit_clamped = max(16.0, min(180.0, cur_wostma_credit_raw))
        return round(cur_wostma_credit_clamped, 4)

    def validate_credit_weight_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight workflow_state_machine invariants and depth_level bounds [16.0, 180.0]."""
        cur_wostma_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_wostma_credit_issues.append("CUR-wostma-06: missing credit_weight_id")
        if self.depth_level_wostma < 16.0 or self.depth_level_wostma > 180.0:
            cur_wostma_credit_issues.append(f"CUR-wostma-06: depth_level={self.depth_level_wostma} outside [16.0, 180.0]")
        if self.curriculum_wostma_stage not in CUR_WORKFLOW_STATE_MACHINE_STATES:
            cur_wostma_credit_issues.append(f"CUR-wostma-06: invalid stage {self.curriculum_wostma_stage}")
        return len(cur_wostma_credit_issues) == 0, cur_wostma_credit_issues


class CurriculumWorkflowStateMachineCreditWeightProcessor:
    """Finite State Machine Engine processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 180
    CUR_CREDIT_WEIGHT_FACTOR = 1.3

    def __init__(self):
        self._cur_wostma_credit_registry: Dict[str, CurriculumWorkflowStateMachineCreditWeightRecord] = {}
        self._cur_wostma_credit_audit: List[str] = []

    def upsert_credit_weight_wostma(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumWorkflowStateMachineCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in workflow_state_machine."""
        cur_wostma_credit_rec = CurriculumWorkflowStateMachineCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_wostma_stage=stage,
            depth_level_wostma=float(value),
        )
        self._cur_wostma_credit_registry[rec_id] = cur_wostma_credit_rec
        self._cur_wostma_credit_audit.append(f"CUR:wostma:CreditWeight:{rec_id}={value:.2f}")
        return cur_wostma_credit_rec

    def smooth_credit_weight_series(self, cur_wostma_credit_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over CreditWeight depth_level time series."""
        if not cur_wostma_credit_series:
            return {"entity": "CreditWeight", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cur_wostma_credit_ema = cur_wostma_credit_series[0] * self.CUR_CREDIT_WEIGHT_FACTOR
        cur_wostma_credit_prev = cur_wostma_credit_ema
        for cur_wostma_credit_pt in cur_wostma_credit_series[1:]:
            cur_wostma_credit_prev = cur_wostma_credit_ema
            cur_wostma_credit_adj = (cur_wostma_credit_pt * self.CUR_CREDIT_WEIGHT_FACTOR) + 2.4
            cur_wostma_credit_ema = (alpha * cur_wostma_credit_adj) + ((1.0 - alpha) * cur_wostma_credit_ema)
        return {
            "entity": "CreditWeight",
            "metric": "depth_level",
            "ema": round(cur_wostma_credit_ema, 4),
            "slope": round(cur_wostma_credit_ema - cur_wostma_credit_prev, 4),
        }

    def filter_credit_weight_above_wostma(self, min_depth_level: float = 33.5) -> List[CurriculumWorkflowStateMachineCreditWeightRecord]:
        """Return CreditWeight records in workflow_state_machine where depth_level_wostma >= threshold."""
        return [r for r in self._cur_wostma_credit_registry.values() if r.depth_level_wostma >= min_depth_level]

    def export_credit_weight_snapshot_wostma(self) -> str:
        """Serialize CreditWeight workflow_state_machine registry state as JSON snapshot."""
        cur_wostma_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_wostma_stage,
                "depth_level": r.depth_level_wostma,
                "score": r.compute_credit_weight_score_wostma(),
            }
            for r in self._cur_wostma_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "workflow_state_machine", "entity": "CreditWeight", "rows": cur_wostma_credit_rows}, indent=2)
