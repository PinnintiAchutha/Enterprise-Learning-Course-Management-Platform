"""Enterprise LMS Curriculum: Institutional Policy Evaluator.

Domain Code: CUR | Module: curriculum.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_POLICY_EVALUATOR_VERSION = "2.6.0"
CUR_POLICY_EVALUATOR_SEED = 250
CUR_POLICY_EVALUATOR_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_POLICY_EVALUATOR_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumPolicyEvaluatorDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.25
    depth_level: float = 1.5
    coverage_ratio: float = 80.0
    sequence_gap: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_policy_evaluator_250"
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

class CurriculumPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Curriculum (CUR)."""

    def __init__(self, capacity: int = 350):
        self.capacity = capacity
        self._curriculum_policy_evaluator_items: Dict[str, CurriculumPolicyEvaluatorDescriptor] = {}
        self._curriculum_policy_evaluator_events: List[str] = []

    def register_module_tree_cur(self, item: CurriculumPolicyEvaluatorDescriptor) -> CurriculumPolicyEvaluatorDescriptor:
        """Register ModuleTree descriptor inside Curriculum policy_evaluator."""
        uid = item.curriculum_uid
        self._curriculum_policy_evaluator_items[uid] = item
        self._curriculum_policy_evaluator_events.append(f"CUR:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_lesson_sequence_cur(self) -> Dict[str, Any]:
        """Summarize unit_hours and depth_level across registered LessonSequence records."""
        items = list(self._curriculum_policy_evaluator_items.values())
        if not items:
            return {"domain": "curriculum", "archetype": "policy_evaluator", "count": 0, "unit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "unit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "depth_level", 0.0) for it in items) / len(items)
        return {
            "domain": "curriculum",
            "archetype": "policy_evaluator",
            "count": len(items),
            "unit_hours_avg": round(avg_m0, 4),
            "depth_level_avg": round(avg_m1, 4),
        }

@dataclass
class CurriculumPolicyEvaluatorModuleTreeRecord:
    """Institutional Policy Evaluator record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_poev_stage: str = "OUTLINED"
    unit_hours_poev: float = 5.5
    cur_poev_module_tags: List[str] = field(default_factory=lambda: ["CUR", "poev", "module_tree"])
    cur_poev_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_poev(self, weight: float = 1.8) -> float:
        """Evaluate poev weighted unit_hours score for ModuleTree."""
        cur_poev_module_raw = (self.unit_hours_poev * weight) + 4.5
        cur_poev_module_clamped = max(1.0, min(150.0, cur_poev_module_raw))
        return round(cur_poev_module_clamped, 4)

    def validate_module_tree_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree policy_evaluator invariants and unit_hours bounds [1.0, 150.0]."""
        cur_poev_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_poev_module_issues.append("CUR-poev-01: missing module_tree_id")
        if self.unit_hours_poev < 1.0 or self.unit_hours_poev > 150.0:
            cur_poev_module_issues.append(f"CUR-poev-01: unit_hours={self.unit_hours_poev} outside [1.0, 150.0]")
        if self.curriculum_poev_stage not in CUR_POLICY_EVALUATOR_STATES:
            cur_poev_module_issues.append(f"CUR-poev-01: invalid stage {self.curriculum_poev_stage}")
        return len(cur_poev_module_issues) == 0, cur_poev_module_issues


class CurriculumPolicyEvaluatorModuleTreeProcessor:
    """Institutional Policy Evaluator processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 150
    CUR_MODULE_TREE_FACTOR = 1.8

    def __init__(self):
        self._cur_poev_module_registry: Dict[str, CurriculumPolicyEvaluatorModuleTreeRecord] = {}
        self._cur_poev_module_audit: List[str] = []

    def upsert_module_tree_poev(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumPolicyEvaluatorModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in policy_evaluator."""
        cur_poev_module_rec = CurriculumPolicyEvaluatorModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_poev_stage=stage,
            unit_hours_poev=float(value),
        )
        self._cur_poev_module_registry[rec_id] = cur_poev_module_rec
        self._cur_poev_module_audit.append(f"CUR:poev:ModuleTree:{rec_id}={value:.2f}")
        return cur_poev_module_rec

    def smooth_module_tree_series(self, cur_poev_module_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over ModuleTree unit_hours time series."""
        if not cur_poev_module_series:
            return {"entity": "ModuleTree", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cur_poev_module_ema = cur_poev_module_series[0] * self.CUR_MODULE_TREE_FACTOR
        cur_poev_module_prev = cur_poev_module_ema
        for cur_poev_module_pt in cur_poev_module_series[1:]:
            cur_poev_module_prev = cur_poev_module_ema
            cur_poev_module_adj = (cur_poev_module_pt * self.CUR_MODULE_TREE_FACTOR) + 4.5
            cur_poev_module_ema = (alpha * cur_poev_module_adj) + ((1.0 - alpha) * cur_poev_module_ema)
        return {
            "entity": "ModuleTree",
            "metric": "unit_hours",
            "ema": round(cur_poev_module_ema, 4),
            "slope": round(cur_poev_module_ema - cur_poev_module_prev, 4),
        }

    def filter_module_tree_above_poev(self, min_unit_hours: float = 1.0) -> List[CurriculumPolicyEvaluatorModuleTreeRecord]:
        """Return ModuleTree records in policy_evaluator where unit_hours_poev >= threshold."""
        return [r for r in self._cur_poev_module_registry.values() if r.unit_hours_poev >= min_unit_hours]

    def export_module_tree_snapshot_poev(self) -> str:
        """Serialize ModuleTree policy_evaluator registry state as JSON snapshot."""
        cur_poev_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_poev_stage,
                "unit_hours": r.unit_hours_poev,
                "score": r.compute_module_tree_score_poev(),
            }
            for r in self._cur_poev_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "policy_evaluator", "entity": "ModuleTree", "rows": cur_poev_module_rows}, indent=2)

@dataclass
class CurriculumPolicyEvaluatorLessonSequenceRecord:
    """Institutional Policy Evaluator record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_poev_stage: str = "STRUCTURED"
    depth_level_poev: float = 13.3
    cur_poev_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "poev", "lesson_sequence"])
    cur_poev_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_poev(self, weight: float = 1.12) -> float:
        """Evaluate poev weighted depth_level score for LessonSequence."""
        cur_poev_lesson_raw = (self.depth_level_poev * weight) + 1.3
        cur_poev_lesson_clamped = max(12.0, min(179.0, cur_poev_lesson_raw))
        return round(cur_poev_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence policy_evaluator invariants and depth_level bounds [12.0, 179.0]."""
        cur_poev_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_poev_lesson_issues.append("CUR-poev-02: missing lesson_sequence_id")
        if self.depth_level_poev < 12.0 or self.depth_level_poev > 179.0:
            cur_poev_lesson_issues.append(f"CUR-poev-02: depth_level={self.depth_level_poev} outside [12.0, 179.0]")
        if self.curriculum_poev_stage not in CUR_POLICY_EVALUATOR_STATES:
            cur_poev_lesson_issues.append(f"CUR-poev-02: invalid stage {self.curriculum_poev_stage}")
        return len(cur_poev_lesson_issues) == 0, cur_poev_lesson_issues


class CurriculumPolicyEvaluatorLessonSequenceProcessor:
    """Institutional Policy Evaluator processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 179
    CUR_LESSON_SEQUENCE_FACTOR = 1.12

    def __init__(self):
        self._cur_poev_lesson_registry: Dict[str, CurriculumPolicyEvaluatorLessonSequenceRecord] = {}
        self._cur_poev_lesson_audit: List[str] = []

    def upsert_lesson_sequence_poev(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumPolicyEvaluatorLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in policy_evaluator."""
        cur_poev_lesson_rec = CurriculumPolicyEvaluatorLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_poev_stage=stage,
            depth_level_poev=float(value),
        )
        self._cur_poev_lesson_registry[rec_id] = cur_poev_lesson_rec
        self._cur_poev_lesson_audit.append(f"CUR:poev:LessonSequence:{rec_id}={value:.2f}")
        return cur_poev_lesson_rec

    def quantiles_lesson_sequence_band(self, cur_poev_lesson_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LessonSequence depth_level."""
        if not cur_poev_lesson_values:
            return {"entity": "LessonSequence", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_poev_lesson_sorted = sorted(round(v * self.CUR_LESSON_SEQUENCE_FACTOR + 1.3, 4) for v in cur_poev_lesson_values)
        cur_poev_lesson_k = len(cur_poev_lesson_sorted) - 1
        cur_poev_lesson_p25 = cur_poev_lesson_sorted[int(0.25 * cur_poev_lesson_k)]
        cur_poev_lesson_p50 = cur_poev_lesson_sorted[int(0.50 * cur_poev_lesson_k)]
        cur_poev_lesson_p90 = cur_poev_lesson_sorted[int(0.90 * cur_poev_lesson_k)]
        return {
            "entity": "LessonSequence",
            "metric": "depth_level",
            "p25": cur_poev_lesson_p25,
            "p50": cur_poev_lesson_p50,
            "p90": cur_poev_lesson_p90,
        }

    def filter_lesson_sequence_above_poev(self, min_depth_level: float = 15.5) -> List[CurriculumPolicyEvaluatorLessonSequenceRecord]:
        """Return LessonSequence records in policy_evaluator where depth_level_poev >= threshold."""
        return [r for r in self._cur_poev_lesson_registry.values() if r.depth_level_poev >= min_depth_level]

    def export_lesson_sequence_snapshot_poev(self) -> str:
        """Serialize LessonSequence policy_evaluator registry state as JSON snapshot."""
        cur_poev_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_poev_stage,
                "depth_level": r.depth_level_poev,
                "score": r.compute_lesson_sequence_score_poev(),
            }
            for r in self._cur_poev_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "policy_evaluator", "entity": "LessonSequence", "rows": cur_poev_lesson_rows}, indent=2)

@dataclass
class CurriculumPolicyEvaluatorObjectiveMapRecord:
    """Institutional Policy Evaluator record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_poev_stage: str = "VALIDATED"
    coverage_ratio_poev: float = 25.8
    cur_poev_object_tags: List[str] = field(default_factory=lambda: ["CUR", "poev", "objective_map"])
    cur_poev_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_poev(self, weight: float = 1.29) -> float:
        """Evaluate poev weighted coverage_ratio score for ObjectiveMap."""
        cur_poev_object_raw = (self.coverage_ratio_poev * weight) + 2.8
        cur_poev_object_clamped = max(23.0, min(58.0, cur_poev_object_raw))
        return round(cur_poev_object_clamped, 4)

    def validate_objective_map_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap policy_evaluator invariants and coverage_ratio bounds [23.0, 58.0]."""
        cur_poev_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_poev_object_issues.append("CUR-poev-03: missing objective_map_id")
        if self.coverage_ratio_poev < 23.0 or self.coverage_ratio_poev > 58.0:
            cur_poev_object_issues.append(f"CUR-poev-03: coverage_ratio={self.coverage_ratio_poev} outside [23.0, 58.0]")
        if self.curriculum_poev_stage not in CUR_POLICY_EVALUATOR_STATES:
            cur_poev_object_issues.append(f"CUR-poev-03: invalid stage {self.curriculum_poev_stage}")
        return len(cur_poev_object_issues) == 0, cur_poev_object_issues


class CurriculumPolicyEvaluatorObjectiveMapProcessor:
    """Institutional Policy Evaluator processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 58
    CUR_OBJECTIVE_MAP_FACTOR = 1.29

    def __init__(self):
        self._cur_poev_object_registry: Dict[str, CurriculumPolicyEvaluatorObjectiveMapRecord] = {}
        self._cur_poev_object_audit: List[str] = []

    def upsert_objective_map_poev(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumPolicyEvaluatorObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in policy_evaluator."""
        cur_poev_object_rec = CurriculumPolicyEvaluatorObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_poev_stage=stage,
            coverage_ratio_poev=float(value),
        )
        self._cur_poev_object_registry[rec_id] = cur_poev_object_rec
        self._cur_poev_object_audit.append(f"CUR:poev:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_poev_object_rec

    def audit_objective_map_drift(self, cur_poev_object_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ObjectiveMap threshold drift and integrity digest."""
        cur_poev_object_breaches = [x for x in cur_poev_object_obs if x < 23.0 or x > 58.0]
        cur_poev_object_digest_src = f"CUR:poev:ObjectiveMap:{len(cur_poev_object_obs)}:{len(cur_poev_object_breaches)}"
        cur_poev_object_digest = hashlib.sha256(cur_poev_object_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_poev_object_ratio = round(len(cur_poev_object_breaches) / float(len(cur_poev_object_obs)), 4) if cur_poev_object_obs else 0.0
        return {
            "entity": "ObjectiveMap",
            "total": len(cur_poev_object_obs),
            "breaches": len(cur_poev_object_breaches),
            "breach_ratio": cur_poev_object_ratio,
            "digest": cur_poev_object_digest,
        }

    def filter_objective_map_above_poev(self, min_coverage_ratio: float = 30.0) -> List[CurriculumPolicyEvaluatorObjectiveMapRecord]:
        """Return ObjectiveMap records in policy_evaluator where coverage_ratio_poev >= threshold."""
        return [r for r in self._cur_poev_object_registry.values() if r.coverage_ratio_poev >= min_coverage_ratio]

    def export_objective_map_snapshot_poev(self) -> str:
        """Serialize ObjectiveMap policy_evaluator registry state as JSON snapshot."""
        cur_poev_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_poev_stage,
                "coverage_ratio": r.coverage_ratio_poev,
                "score": r.compute_objective_map_score_poev(),
            }
            for r in self._cur_poev_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "policy_evaluator", "entity": "ObjectiveMap", "rows": cur_poev_object_rows}, indent=2)

@dataclass
class CurriculumPolicyEvaluatorPacingGuideRecord:
    """Institutional Policy Evaluator record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_poev_stage: str = "ACTIVE"
    sequence_gap_poev: float = 13.3
    cur_poev_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "poev", "pacing_guide"])
    cur_poev_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_poev(self, weight: float = 1.46) -> float:
        """Evaluate poev weighted sequence_gap score for PacingGuide."""
        cur_poev_pacing_raw = (self.sequence_gap_poev * weight) + 4.3
        cur_poev_pacing_clamped = max(9.0, min(87.0, cur_poev_pacing_raw))
        return round(cur_poev_pacing_clamped, 4)

    def validate_pacing_guide_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide policy_evaluator invariants and sequence_gap bounds [9.0, 87.0]."""
        cur_poev_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_poev_pacing_issues.append("CUR-poev-04: missing pacing_guide_id")
        if self.sequence_gap_poev < 9.0 or self.sequence_gap_poev > 87.0:
            cur_poev_pacing_issues.append(f"CUR-poev-04: sequence_gap={self.sequence_gap_poev} outside [9.0, 87.0]")
        if self.curriculum_poev_stage not in CUR_POLICY_EVALUATOR_STATES:
            cur_poev_pacing_issues.append(f"CUR-poev-04: invalid stage {self.curriculum_poev_stage}")
        return len(cur_poev_pacing_issues) == 0, cur_poev_pacing_issues


class CurriculumPolicyEvaluatorPacingGuideProcessor:
    """Institutional Policy Evaluator processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 87
    CUR_PACING_GUIDE_FACTOR = 1.46

    def __init__(self):
        self._cur_poev_pacing_registry: Dict[str, CurriculumPolicyEvaluatorPacingGuideRecord] = {}
        self._cur_poev_pacing_audit: List[str] = []

    def upsert_pacing_guide_poev(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumPolicyEvaluatorPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in policy_evaluator."""
        cur_poev_pacing_rec = CurriculumPolicyEvaluatorPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_poev_stage=stage,
            sequence_gap_poev=float(value),
        )
        self._cur_poev_pacing_registry[rec_id] = cur_poev_pacing_rec
        self._cur_poev_pacing_audit.append(f"CUR:poev:PacingGuide:{rec_id}={value:.2f}")
        return cur_poev_pacing_rec

    def entropy_pacing_guide_buckets(self, cur_poev_pacing_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PacingGuide."""
        if not cur_poev_pacing_points:
            return {"entity": "PacingGuide", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        cur_poev_pacing_lo, cur_poev_pacing_hi = min(cur_poev_pacing_points), max(cur_poev_pacing_points)
        cur_poev_pacing_span = (cur_poev_pacing_hi - cur_poev_pacing_lo) or 1.0
        cur_poev_pacing_hist = [0] * bins
        for cur_poev_pacing_p in cur_poev_pacing_points:
            cur_poev_pacing_bi = min(bins - 1, int(((cur_poev_pacing_p - cur_poev_pacing_lo) / cur_poev_pacing_span) * bins))
            cur_poev_pacing_hist[cur_poev_pacing_bi] += 1
        cur_poev_pacing_tot = float(len(cur_poev_pacing_points))
        cur_poev_pacing_ent = -sum((c / cur_poev_pacing_tot) * math.log2(c / cur_poev_pacing_tot) for c in cur_poev_pacing_hist if c > 0)
        return {
            "entity": "PacingGuide",
            "bins": cur_poev_pacing_hist,
            "entropy": round(cur_poev_pacing_ent, 4),
        }

    def filter_pacing_guide_above_poev(self, min_sequence_gap: float = 19.5) -> List[CurriculumPolicyEvaluatorPacingGuideRecord]:
        """Return PacingGuide records in policy_evaluator where sequence_gap_poev >= threshold."""
        return [r for r in self._cur_poev_pacing_registry.values() if r.sequence_gap_poev >= min_sequence_gap]

    def export_pacing_guide_snapshot_poev(self) -> str:
        """Serialize PacingGuide policy_evaluator registry state as JSON snapshot."""
        cur_poev_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_poev_stage,
                "sequence_gap": r.sequence_gap_poev,
                "score": r.compute_pacing_guide_score_poev(),
            }
            for r in self._cur_poev_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "policy_evaluator", "entity": "PacingGuide", "rows": cur_poev_pacing_rows}, indent=2)

@dataclass
class CurriculumPolicyEvaluatorTopicClusterRecord:
    """Institutional Policy Evaluator record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_poev_stage: str = "OUTLINED"
    unit_hours_poev: float = 21.1
    cur_poev_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "poev", "topic_cluster"])
    cur_poev_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_poev(self, weight: float = 1.63) -> float:
        """Evaluate poev weighted unit_hours score for TopicCluster."""
        cur_poev_topic__raw = (self.unit_hours_poev * weight) + 1.1
        cur_poev_topic__clamped = max(20.0, min(116.0, cur_poev_topic__raw))
        return round(cur_poev_topic__clamped, 4)

    def validate_topic_cluster_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster policy_evaluator invariants and unit_hours bounds [20.0, 116.0]."""
        cur_poev_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_poev_topic__issues.append("CUR-poev-05: missing topic_cluster_id")
        if self.unit_hours_poev < 20.0 or self.unit_hours_poev > 116.0:
            cur_poev_topic__issues.append(f"CUR-poev-05: unit_hours={self.unit_hours_poev} outside [20.0, 116.0]")
        if self.curriculum_poev_stage not in CUR_POLICY_EVALUATOR_STATES:
            cur_poev_topic__issues.append(f"CUR-poev-05: invalid stage {self.curriculum_poev_stage}")
        return len(cur_poev_topic__issues) == 0, cur_poev_topic__issues


class CurriculumPolicyEvaluatorTopicClusterProcessor:
    """Institutional Policy Evaluator processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 116
    CUR_TOPIC_CLUSTER_FACTOR = 1.63

    def __init__(self):
        self._cur_poev_topic__registry: Dict[str, CurriculumPolicyEvaluatorTopicClusterRecord] = {}
        self._cur_poev_topic__audit: List[str] = []

    def upsert_topic_cluster_poev(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumPolicyEvaluatorTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in policy_evaluator."""
        cur_poev_topic__rec = CurriculumPolicyEvaluatorTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_poev_stage=stage,
            unit_hours_poev=float(value),
        )
        self._cur_poev_topic__registry[rec_id] = cur_poev_topic__rec
        self._cur_poev_topic__audit.append(f"CUR:poev:TopicCluster:{rec_id}={value:.2f}")
        return cur_poev_topic__rec

    def evaluate_topic_cluster_cohort(self, cur_poev_topic__samples: List[float]) -> Dict[str, Any]:
        """Compute TopicCluster cohort dispersion and z-score outlier count."""
        if not cur_poev_topic__samples:
            return {"entity": "TopicCluster", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        cur_poev_topic__scaled = [round((v * self.CUR_TOPIC_CLUSTER_FACTOR) + 1.1, 4) for v in cur_poev_topic__samples]
        cur_poev_topic__n = len(cur_poev_topic__scaled)
        cur_poev_topic__mean = sum(cur_poev_topic__scaled) / float(cur_poev_topic__n)
        cur_poev_topic__var = sum((x - cur_poev_topic__mean) ** 2 for x in cur_poev_topic__scaled) / float(cur_poev_topic__n)
        cur_poev_topic__std = math.sqrt(cur_poev_topic__var) or 1e-6
        cur_poev_topic__outliers = sum(1 for x in cur_poev_topic__scaled if abs(x - cur_poev_topic__mean) > 2.0 * cur_poev_topic__std)
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "count": cur_poev_topic__n,
            "mean": round(cur_poev_topic__mean, 4),
            "std_dev": round(cur_poev_topic__std, 4),
            "outliers": cur_poev_topic__outliers,
        }

    def filter_topic_cluster_above_poev(self, min_unit_hours: float = 34.0) -> List[CurriculumPolicyEvaluatorTopicClusterRecord]:
        """Return TopicCluster records in policy_evaluator where unit_hours_poev >= threshold."""
        return [r for r in self._cur_poev_topic__registry.values() if r.unit_hours_poev >= min_unit_hours]

    def export_topic_cluster_snapshot_poev(self) -> str:
        """Serialize TopicCluster policy_evaluator registry state as JSON snapshot."""
        cur_poev_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_poev_stage,
                "unit_hours": r.unit_hours_poev,
                "score": r.compute_topic_cluster_score_poev(),
            }
            for r in self._cur_poev_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "policy_evaluator", "entity": "TopicCluster", "rows": cur_poev_topic__rows}, indent=2)

@dataclass
class CurriculumPolicyEvaluatorCreditWeightRecord:
    """Institutional Policy Evaluator record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_poev_stage: str = "STRUCTURED"
    depth_level_poev: float = 8.6
    cur_poev_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "poev", "credit_weight"])
    cur_poev_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_poev(self, weight: float = 1.8) -> float:
        """Evaluate poev weighted depth_level score for CreditWeight."""
        cur_poev_credit_raw = (self.depth_level_poev * weight) + 2.6
        cur_poev_credit_clamped = max(6.0, min(145.0, cur_poev_credit_raw))
        return round(cur_poev_credit_clamped, 4)

    def validate_credit_weight_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight policy_evaluator invariants and depth_level bounds [6.0, 145.0]."""
        cur_poev_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_poev_credit_issues.append("CUR-poev-06: missing credit_weight_id")
        if self.depth_level_poev < 6.0 or self.depth_level_poev > 145.0:
            cur_poev_credit_issues.append(f"CUR-poev-06: depth_level={self.depth_level_poev} outside [6.0, 145.0]")
        if self.curriculum_poev_stage not in CUR_POLICY_EVALUATOR_STATES:
            cur_poev_credit_issues.append(f"CUR-poev-06: invalid stage {self.curriculum_poev_stage}")
        return len(cur_poev_credit_issues) == 0, cur_poev_credit_issues


class CurriculumPolicyEvaluatorCreditWeightProcessor:
    """Institutional Policy Evaluator processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 145
    CUR_CREDIT_WEIGHT_FACTOR = 1.8

    def __init__(self):
        self._cur_poev_credit_registry: Dict[str, CurriculumPolicyEvaluatorCreditWeightRecord] = {}
        self._cur_poev_credit_audit: List[str] = []

    def upsert_credit_weight_poev(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumPolicyEvaluatorCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in policy_evaluator."""
        cur_poev_credit_rec = CurriculumPolicyEvaluatorCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_poev_stage=stage,
            depth_level_poev=float(value),
        )
        self._cur_poev_credit_registry[rec_id] = cur_poev_credit_rec
        self._cur_poev_credit_audit.append(f"CUR:poev:CreditWeight:{rec_id}={value:.2f}")
        return cur_poev_credit_rec

    def smooth_credit_weight_series(self, cur_poev_credit_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over CreditWeight depth_level time series."""
        if not cur_poev_credit_series:
            return {"entity": "CreditWeight", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cur_poev_credit_ema = cur_poev_credit_series[0] * self.CUR_CREDIT_WEIGHT_FACTOR
        cur_poev_credit_prev = cur_poev_credit_ema
        for cur_poev_credit_pt in cur_poev_credit_series[1:]:
            cur_poev_credit_prev = cur_poev_credit_ema
            cur_poev_credit_adj = (cur_poev_credit_pt * self.CUR_CREDIT_WEIGHT_FACTOR) + 2.6
            cur_poev_credit_ema = (alpha * cur_poev_credit_adj) + ((1.0 - alpha) * cur_poev_credit_ema)
        return {
            "entity": "CreditWeight",
            "metric": "depth_level",
            "ema": round(cur_poev_credit_ema, 4),
            "slope": round(cur_poev_credit_ema - cur_poev_credit_prev, 4),
        }

    def filter_credit_weight_above_poev(self, min_depth_level: float = 23.5) -> List[CurriculumPolicyEvaluatorCreditWeightRecord]:
        """Return CreditWeight records in policy_evaluator where depth_level_poev >= threshold."""
        return [r for r in self._cur_poev_credit_registry.values() if r.depth_level_poev >= min_depth_level]

    def export_credit_weight_snapshot_poev(self) -> str:
        """Serialize CreditWeight policy_evaluator registry state as JSON snapshot."""
        cur_poev_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_poev_stage,
                "depth_level": r.depth_level_poev,
                "score": r.compute_credit_weight_score_poev(),
            }
            for r in self._cur_poev_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "policy_evaluator", "entity": "CreditWeight", "rows": cur_poev_credit_rows}, indent=2)
