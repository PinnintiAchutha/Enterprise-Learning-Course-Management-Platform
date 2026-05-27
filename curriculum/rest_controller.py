"""Enterprise LMS Curriculum: REST API Endpoint Controller.

Domain Code: CUR | Module: curriculum.rest_controller
Implements request validation, route dispatch, and structured response envelopes for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_REST_CONTROLLER_VERSION = "2.6.6"
CUR_REST_CONTROLLER_SEED = 236
CUR_REST_CONTROLLER_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_REST_CONTROLLER_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumRestControllerDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.61
    depth_level: float = 2.3
    coverage_ratio: float = 66.0
    sequence_gap: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_rest_controller_236"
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

class CurriculumRestControllerService:
    """Specialized REST API Endpoint Controller controller for Curriculum (CUR)."""

    def __init__(self, capacity: int = 336):
        self.capacity = capacity
        self._curriculum_rest_controller_items: Dict[str, CurriculumRestControllerDescriptor] = {}
        self._curriculum_rest_controller_events: List[str] = []

    def register_module_tree_cur(self, item: CurriculumRestControllerDescriptor) -> CurriculumRestControllerDescriptor:
        """Register ModuleTree descriptor inside Curriculum rest_controller."""
        uid = item.curriculum_uid
        self._curriculum_rest_controller_items[uid] = item
        self._curriculum_rest_controller_events.append(f"CUR:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_lesson_sequence_cur(self) -> Dict[str, Any]:
        """Summarize unit_hours and depth_level across registered LessonSequence records."""
        items = list(self._curriculum_rest_controller_items.values())
        if not items:
            return {"domain": "curriculum", "archetype": "rest_controller", "count": 0, "unit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "unit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "depth_level", 0.0) for it in items) / len(items)
        return {
            "domain": "curriculum",
            "archetype": "rest_controller",
            "count": len(items),
            "unit_hours_avg": round(avg_m0, 4),
            "depth_level_avg": round(avg_m1, 4),
        }

@dataclass
class CurriculumRestControllerModuleTreeRecord:
    """REST API Endpoint Controller record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_reco_stage: str = "OUTLINED"
    unit_hours_reco: float = 12.3
    cur_reco_module_tags: List[str] = field(default_factory=lambda: ["CUR", "reco", "module_tree"])
    cur_reco_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_reco(self, weight: float = 1.66) -> float:
        """Evaluate reco weighted unit_hours score for ModuleTree."""
        cur_reco_module_raw = (self.unit_hours_reco * weight) + 0.3
        cur_reco_module_clamped = max(12.0, min(136.0, cur_reco_module_raw))
        return round(cur_reco_module_clamped, 4)

    def validate_module_tree_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree rest_controller invariants and unit_hours bounds [12.0, 136.0]."""
        cur_reco_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_reco_module_issues.append("CUR-reco-01: missing module_tree_id")
        if self.unit_hours_reco < 12.0 or self.unit_hours_reco > 136.0:
            cur_reco_module_issues.append(f"CUR-reco-01: unit_hours={self.unit_hours_reco} outside [12.0, 136.0]")
        if self.curriculum_reco_stage not in CUR_REST_CONTROLLER_STATES:
            cur_reco_module_issues.append(f"CUR-reco-01: invalid stage {self.curriculum_reco_stage}")
        return len(cur_reco_module_issues) == 0, cur_reco_module_issues


class CurriculumRestControllerModuleTreeProcessor:
    """REST API Endpoint Controller processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 136
    CUR_MODULE_TREE_FACTOR = 1.66

    def __init__(self):
        self._cur_reco_module_registry: Dict[str, CurriculumRestControllerModuleTreeRecord] = {}
        self._cur_reco_module_audit: List[str] = []

    def upsert_module_tree_reco(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumRestControllerModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in rest_controller."""
        cur_reco_module_rec = CurriculumRestControllerModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_reco_stage=stage,
            unit_hours_reco=float(value),
        )
        self._cur_reco_module_registry[rec_id] = cur_reco_module_rec
        self._cur_reco_module_audit.append(f"CUR:reco:ModuleTree:{rec_id}={value:.2f}")
        return cur_reco_module_rec

    def entropy_module_tree_buckets(self, cur_reco_module_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ModuleTree."""
        if not cur_reco_module_points:
            return {"entity": "ModuleTree", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cur_reco_module_lo, cur_reco_module_hi = min(cur_reco_module_points), max(cur_reco_module_points)
        cur_reco_module_span = (cur_reco_module_hi - cur_reco_module_lo) or 1.0
        cur_reco_module_hist = [0] * bins
        for cur_reco_module_p in cur_reco_module_points:
            cur_reco_module_bi = min(bins - 1, int(((cur_reco_module_p - cur_reco_module_lo) / cur_reco_module_span) * bins))
            cur_reco_module_hist[cur_reco_module_bi] += 1
        cur_reco_module_tot = float(len(cur_reco_module_points))
        cur_reco_module_ent = -sum((c / cur_reco_module_tot) * math.log2(c / cur_reco_module_tot) for c in cur_reco_module_hist if c > 0)
        return {
            "entity": "ModuleTree",
            "bins": cur_reco_module_hist,
            "entropy": round(cur_reco_module_ent, 4),
        }

    def filter_module_tree_above_reco(self, min_unit_hours: float = 12.0) -> List[CurriculumRestControllerModuleTreeRecord]:
        """Return ModuleTree records in rest_controller where unit_hours_reco >= threshold."""
        return [r for r in self._cur_reco_module_registry.values() if r.unit_hours_reco >= min_unit_hours]

    def export_module_tree_snapshot_reco(self) -> str:
        """Serialize ModuleTree rest_controller registry state as JSON snapshot."""
        cur_reco_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_reco_stage,
                "unit_hours": r.unit_hours_reco,
                "score": r.compute_module_tree_score_reco(),
            }
            for r in self._cur_reco_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "rest_controller", "entity": "ModuleTree", "rows": cur_reco_module_rows}, indent=2)

@dataclass
class CurriculumRestControllerLessonSequenceRecord:
    """REST API Endpoint Controller record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_reco_stage: str = "STRUCTURED"
    depth_level_reco: float = 23.4
    cur_reco_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "reco", "lesson_sequence"])
    cur_reco_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_reco(self, weight: float = 1.83) -> float:
        """Evaluate reco weighted depth_level score for LessonSequence."""
        cur_reco_lesson_raw = (self.depth_level_reco * weight) + 0.4
        cur_reco_lesson_clamped = max(23.0, min(165.0, cur_reco_lesson_raw))
        return round(cur_reco_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence rest_controller invariants and depth_level bounds [23.0, 165.0]."""
        cur_reco_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_reco_lesson_issues.append("CUR-reco-02: missing lesson_sequence_id")
        if self.depth_level_reco < 23.0 or self.depth_level_reco > 165.0:
            cur_reco_lesson_issues.append(f"CUR-reco-02: depth_level={self.depth_level_reco} outside [23.0, 165.0]")
        if self.curriculum_reco_stage not in CUR_REST_CONTROLLER_STATES:
            cur_reco_lesson_issues.append(f"CUR-reco-02: invalid stage {self.curriculum_reco_stage}")
        return len(cur_reco_lesson_issues) == 0, cur_reco_lesson_issues


class CurriculumRestControllerLessonSequenceProcessor:
    """REST API Endpoint Controller processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 165
    CUR_LESSON_SEQUENCE_FACTOR = 1.83

    def __init__(self):
        self._cur_reco_lesson_registry: Dict[str, CurriculumRestControllerLessonSequenceRecord] = {}
        self._cur_reco_lesson_audit: List[str] = []

    def upsert_lesson_sequence_reco(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumRestControllerLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in rest_controller."""
        cur_reco_lesson_rec = CurriculumRestControllerLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_reco_stage=stage,
            depth_level_reco=float(value),
        )
        self._cur_reco_lesson_registry[rec_id] = cur_reco_lesson_rec
        self._cur_reco_lesson_audit.append(f"CUR:reco:LessonSequence:{rec_id}={value:.2f}")
        return cur_reco_lesson_rec

    def evaluate_lesson_sequence_cohort(self, cur_reco_lesson_samples: List[float]) -> Dict[str, Any]:
        """Compute LessonSequence cohort dispersion and z-score outlier count."""
        if not cur_reco_lesson_samples:
            return {"entity": "LessonSequence", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        cur_reco_lesson_scaled = [round((v * self.CUR_LESSON_SEQUENCE_FACTOR) + 0.4, 4) for v in cur_reco_lesson_samples]
        cur_reco_lesson_n = len(cur_reco_lesson_scaled)
        cur_reco_lesson_mean = sum(cur_reco_lesson_scaled) / float(cur_reco_lesson_n)
        cur_reco_lesson_var = sum((x - cur_reco_lesson_mean) ** 2 for x in cur_reco_lesson_scaled) / float(cur_reco_lesson_n)
        cur_reco_lesson_std = math.sqrt(cur_reco_lesson_var) or 1e-6
        cur_reco_lesson_outliers = sum(1 for x in cur_reco_lesson_scaled if abs(x - cur_reco_lesson_mean) > 2.0 * cur_reco_lesson_std)
        return {
            "entity": "LessonSequence",
            "metric": "depth_level",
            "count": cur_reco_lesson_n,
            "mean": round(cur_reco_lesson_mean, 4),
            "std_dev": round(cur_reco_lesson_std, 4),
            "outliers": cur_reco_lesson_outliers,
        }

    def filter_lesson_sequence_above_reco(self, min_depth_level: float = 26.5) -> List[CurriculumRestControllerLessonSequenceRecord]:
        """Return LessonSequence records in rest_controller where depth_level_reco >= threshold."""
        return [r for r in self._cur_reco_lesson_registry.values() if r.depth_level_reco >= min_depth_level]

    def export_lesson_sequence_snapshot_reco(self) -> str:
        """Serialize LessonSequence rest_controller registry state as JSON snapshot."""
        cur_reco_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_reco_stage,
                "depth_level": r.depth_level_reco,
                "score": r.compute_lesson_sequence_score_reco(),
            }
            for r in self._cur_reco_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "rest_controller", "entity": "LessonSequence", "rows": cur_reco_lesson_rows}, indent=2)

@dataclass
class CurriculumRestControllerObjectiveMapRecord:
    """REST API Endpoint Controller record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_reco_stage: str = "VALIDATED"
    coverage_ratio_reco: float = 9.5
    cur_reco_object_tags: List[str] = field(default_factory=lambda: ["CUR", "reco", "objective_map"])
    cur_reco_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_reco(self, weight: float = 1.15) -> float:
        """Evaluate reco weighted coverage_ratio score for ObjectiveMap."""
        cur_reco_object_raw = (self.coverage_ratio_reco * weight) + 0.5
        cur_reco_object_clamped = max(9.0, min(194.0, cur_reco_object_raw))
        return round(cur_reco_object_clamped, 4)

    def validate_objective_map_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap rest_controller invariants and coverage_ratio bounds [9.0, 194.0]."""
        cur_reco_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_reco_object_issues.append("CUR-reco-03: missing objective_map_id")
        if self.coverage_ratio_reco < 9.0 or self.coverage_ratio_reco > 194.0:
            cur_reco_object_issues.append(f"CUR-reco-03: coverage_ratio={self.coverage_ratio_reco} outside [9.0, 194.0]")
        if self.curriculum_reco_stage not in CUR_REST_CONTROLLER_STATES:
            cur_reco_object_issues.append(f"CUR-reco-03: invalid stage {self.curriculum_reco_stage}")
        return len(cur_reco_object_issues) == 0, cur_reco_object_issues


class CurriculumRestControllerObjectiveMapProcessor:
    """REST API Endpoint Controller processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 194
    CUR_OBJECTIVE_MAP_FACTOR = 1.15

    def __init__(self):
        self._cur_reco_object_registry: Dict[str, CurriculumRestControllerObjectiveMapRecord] = {}
        self._cur_reco_object_audit: List[str] = []

    def upsert_objective_map_reco(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumRestControllerObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in rest_controller."""
        cur_reco_object_rec = CurriculumRestControllerObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_reco_stage=stage,
            coverage_ratio_reco=float(value),
        )
        self._cur_reco_object_registry[rec_id] = cur_reco_object_rec
        self._cur_reco_object_audit.append(f"CUR:reco:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_reco_object_rec

    def smooth_objective_map_series(self, cur_reco_object_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over ObjectiveMap coverage_ratio time series."""
        if not cur_reco_object_series:
            return {"entity": "ObjectiveMap", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        cur_reco_object_ema = cur_reco_object_series[0] * self.CUR_OBJECTIVE_MAP_FACTOR
        cur_reco_object_prev = cur_reco_object_ema
        for cur_reco_object_pt in cur_reco_object_series[1:]:
            cur_reco_object_prev = cur_reco_object_ema
            cur_reco_object_adj = (cur_reco_object_pt * self.CUR_OBJECTIVE_MAP_FACTOR) + 0.5
            cur_reco_object_ema = (alpha * cur_reco_object_adj) + ((1.0 - alpha) * cur_reco_object_ema)
        return {
            "entity": "ObjectiveMap",
            "metric": "coverage_ratio",
            "ema": round(cur_reco_object_ema, 4),
            "slope": round(cur_reco_object_ema - cur_reco_object_prev, 4),
        }

    def filter_objective_map_above_reco(self, min_coverage_ratio: float = 16.0) -> List[CurriculumRestControllerObjectiveMapRecord]:
        """Return ObjectiveMap records in rest_controller where coverage_ratio_reco >= threshold."""
        return [r for r in self._cur_reco_object_registry.values() if r.coverage_ratio_reco >= min_coverage_ratio]

    def export_objective_map_snapshot_reco(self) -> str:
        """Serialize ObjectiveMap rest_controller registry state as JSON snapshot."""
        cur_reco_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_reco_stage,
                "coverage_ratio": r.coverage_ratio_reco,
                "score": r.compute_objective_map_score_reco(),
            }
            for r in self._cur_reco_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "rest_controller", "entity": "ObjectiveMap", "rows": cur_reco_object_rows}, indent=2)

@dataclass
class CurriculumRestControllerPacingGuideRecord:
    """REST API Endpoint Controller record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_reco_stage: str = "ACTIVE"
    sequence_gap_reco: float = 20.6
    cur_reco_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "reco", "pacing_guide"])
    cur_reco_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_reco(self, weight: float = 1.32) -> float:
        """Evaluate reco weighted sequence_gap score for PacingGuide."""
        cur_reco_pacing_raw = (self.sequence_gap_reco * weight) + 0.6
        cur_reco_pacing_clamped = max(20.0, min(73.0, cur_reco_pacing_raw))
        return round(cur_reco_pacing_clamped, 4)

    def validate_pacing_guide_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide rest_controller invariants and sequence_gap bounds [20.0, 73.0]."""
        cur_reco_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_reco_pacing_issues.append("CUR-reco-04: missing pacing_guide_id")
        if self.sequence_gap_reco < 20.0 or self.sequence_gap_reco > 73.0:
            cur_reco_pacing_issues.append(f"CUR-reco-04: sequence_gap={self.sequence_gap_reco} outside [20.0, 73.0]")
        if self.curriculum_reco_stage not in CUR_REST_CONTROLLER_STATES:
            cur_reco_pacing_issues.append(f"CUR-reco-04: invalid stage {self.curriculum_reco_stage}")
        return len(cur_reco_pacing_issues) == 0, cur_reco_pacing_issues


class CurriculumRestControllerPacingGuideProcessor:
    """REST API Endpoint Controller processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 73
    CUR_PACING_GUIDE_FACTOR = 1.32

    def __init__(self):
        self._cur_reco_pacing_registry: Dict[str, CurriculumRestControllerPacingGuideRecord] = {}
        self._cur_reco_pacing_audit: List[str] = []

    def upsert_pacing_guide_reco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumRestControllerPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in rest_controller."""
        cur_reco_pacing_rec = CurriculumRestControllerPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_reco_stage=stage,
            sequence_gap_reco=float(value),
        )
        self._cur_reco_pacing_registry[rec_id] = cur_reco_pacing_rec
        self._cur_reco_pacing_audit.append(f"CUR:reco:PacingGuide:{rec_id}={value:.2f}")
        return cur_reco_pacing_rec

    def quantiles_pacing_guide_band(self, cur_reco_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingGuide sequence_gap."""
        if not cur_reco_pacing_values:
            return {"entity": "PacingGuide", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_reco_pacing_sorted = sorted(round(v * self.CUR_PACING_GUIDE_FACTOR + 0.6, 4) for v in cur_reco_pacing_values)
        cur_reco_pacing_k = len(cur_reco_pacing_sorted) - 1
        cur_reco_pacing_p25 = cur_reco_pacing_sorted[int(0.25 * cur_reco_pacing_k)]
        cur_reco_pacing_p50 = cur_reco_pacing_sorted[int(0.50 * cur_reco_pacing_k)]
        cur_reco_pacing_p90 = cur_reco_pacing_sorted[int(0.90 * cur_reco_pacing_k)]
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "p25": cur_reco_pacing_p25,
            "p50": cur_reco_pacing_p50,
            "p90": cur_reco_pacing_p90,
        }

    def filter_pacing_guide_above_reco(self, min_sequence_gap: float = 30.5) -> List[CurriculumRestControllerPacingGuideRecord]:
        """Return PacingGuide records in rest_controller where sequence_gap_reco >= threshold."""
        return [r for r in self._cur_reco_pacing_registry.values() if r.sequence_gap_reco >= min_sequence_gap]

    def export_pacing_guide_snapshot_reco(self) -> str:
        """Serialize PacingGuide rest_controller registry state as JSON snapshot."""
        cur_reco_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_reco_stage,
                "sequence_gap": r.sequence_gap_reco,
                "score": r.compute_pacing_guide_score_reco(),
            }
            for r in self._cur_reco_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "rest_controller", "entity": "PacingGuide", "rows": cur_reco_pacing_rows}, indent=2)

@dataclass
class CurriculumRestControllerTopicClusterRecord:
    """REST API Endpoint Controller record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_reco_stage: str = "OUTLINED"
    unit_hours_reco: float = 6.7
    cur_reco_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "reco", "topic_cluster"])
    cur_reco_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_reco(self, weight: float = 1.49) -> float:
        """Evaluate reco weighted unit_hours score for TopicCluster."""
        cur_reco_topic__raw = (self.unit_hours_reco * weight) + 0.7
        cur_reco_topic__clamped = max(6.0, min(102.0, cur_reco_topic__raw))
        return round(cur_reco_topic__clamped, 4)

    def validate_topic_cluster_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster rest_controller invariants and unit_hours bounds [6.0, 102.0]."""
        cur_reco_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_reco_topic__issues.append("CUR-reco-05: missing topic_cluster_id")
        if self.unit_hours_reco < 6.0 or self.unit_hours_reco > 102.0:
            cur_reco_topic__issues.append(f"CUR-reco-05: unit_hours={self.unit_hours_reco} outside [6.0, 102.0]")
        if self.curriculum_reco_stage not in CUR_REST_CONTROLLER_STATES:
            cur_reco_topic__issues.append(f"CUR-reco-05: invalid stage {self.curriculum_reco_stage}")
        return len(cur_reco_topic__issues) == 0, cur_reco_topic__issues


class CurriculumRestControllerTopicClusterProcessor:
    """REST API Endpoint Controller processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 102
    CUR_TOPIC_CLUSTER_FACTOR = 1.49

    def __init__(self):
        self._cur_reco_topic__registry: Dict[str, CurriculumRestControllerTopicClusterRecord] = {}
        self._cur_reco_topic__audit: List[str] = []

    def upsert_topic_cluster_reco(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumRestControllerTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in rest_controller."""
        cur_reco_topic__rec = CurriculumRestControllerTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_reco_stage=stage,
            unit_hours_reco=float(value),
        )
        self._cur_reco_topic__registry[rec_id] = cur_reco_topic__rec
        self._cur_reco_topic__audit.append(f"CUR:reco:TopicCluster:{rec_id}={value:.2f}")
        return cur_reco_topic__rec

    def audit_topic_cluster_drift(self, cur_reco_topic__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TopicCluster threshold drift and integrity digest."""
        cur_reco_topic__breaches = [x for x in cur_reco_topic__obs if x < 6.0 or x > 102.0]
        cur_reco_topic__digest_src = f"CUR:reco:TopicCluster:{len(cur_reco_topic__obs)}:{len(cur_reco_topic__breaches)}"
        cur_reco_topic__digest = hashlib.sha256(cur_reco_topic__digest_src.encode("utf-8")).hexdigest()[:16]
        cur_reco_topic__ratio = round(len(cur_reco_topic__breaches) / float(len(cur_reco_topic__obs)), 4) if cur_reco_topic__obs else 0.0
        return {
            "entity": "TopicCluster",
            "total": len(cur_reco_topic__obs),
            "breaches": len(cur_reco_topic__breaches),
            "breach_ratio": cur_reco_topic__ratio,
            "digest": cur_reco_topic__digest,
        }

    def filter_topic_cluster_above_reco(self, min_unit_hours: float = 20.0) -> List[CurriculumRestControllerTopicClusterRecord]:
        """Return TopicCluster records in rest_controller where unit_hours_reco >= threshold."""
        return [r for r in self._cur_reco_topic__registry.values() if r.unit_hours_reco >= min_unit_hours]

    def export_topic_cluster_snapshot_reco(self) -> str:
        """Serialize TopicCluster rest_controller registry state as JSON snapshot."""
        cur_reco_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_reco_stage,
                "unit_hours": r.unit_hours_reco,
                "score": r.compute_topic_cluster_score_reco(),
            }
            for r in self._cur_reco_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "rest_controller", "entity": "TopicCluster", "rows": cur_reco_topic__rows}, indent=2)

@dataclass
class CurriculumRestControllerCreditWeightRecord:
    """REST API Endpoint Controller record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_reco_stage: str = "STRUCTURED"
    depth_level_reco: float = 17.8
    cur_reco_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "reco", "credit_weight"])
    cur_reco_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_reco(self, weight: float = 1.66) -> float:
        """Evaluate reco weighted depth_level score for CreditWeight."""
        cur_reco_credit_raw = (self.depth_level_reco * weight) + 0.8
        cur_reco_credit_clamped = max(17.0, min(131.0, cur_reco_credit_raw))
        return round(cur_reco_credit_clamped, 4)

    def validate_credit_weight_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight rest_controller invariants and depth_level bounds [17.0, 131.0]."""
        cur_reco_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_reco_credit_issues.append("CUR-reco-06: missing credit_weight_id")
        if self.depth_level_reco < 17.0 or self.depth_level_reco > 131.0:
            cur_reco_credit_issues.append(f"CUR-reco-06: depth_level={self.depth_level_reco} outside [17.0, 131.0]")
        if self.curriculum_reco_stage not in CUR_REST_CONTROLLER_STATES:
            cur_reco_credit_issues.append(f"CUR-reco-06: invalid stage {self.curriculum_reco_stage}")
        return len(cur_reco_credit_issues) == 0, cur_reco_credit_issues


class CurriculumRestControllerCreditWeightProcessor:
    """REST API Endpoint Controller processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 131
    CUR_CREDIT_WEIGHT_FACTOR = 1.66

    def __init__(self):
        self._cur_reco_credit_registry: Dict[str, CurriculumRestControllerCreditWeightRecord] = {}
        self._cur_reco_credit_audit: List[str] = []

    def upsert_credit_weight_reco(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumRestControllerCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in rest_controller."""
        cur_reco_credit_rec = CurriculumRestControllerCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_reco_stage=stage,
            depth_level_reco=float(value),
        )
        self._cur_reco_credit_registry[rec_id] = cur_reco_credit_rec
        self._cur_reco_credit_audit.append(f"CUR:reco:CreditWeight:{rec_id}={value:.2f}")
        return cur_reco_credit_rec

    def entropy_credit_weight_buckets(self, cur_reco_credit_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CreditWeight."""
        if not cur_reco_credit_points:
            return {"entity": "CreditWeight", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cur_reco_credit_lo, cur_reco_credit_hi = min(cur_reco_credit_points), max(cur_reco_credit_points)
        cur_reco_credit_span = (cur_reco_credit_hi - cur_reco_credit_lo) or 1.0
        cur_reco_credit_hist = [0] * bins
        for cur_reco_credit_p in cur_reco_credit_points:
            cur_reco_credit_bi = min(bins - 1, int(((cur_reco_credit_p - cur_reco_credit_lo) / cur_reco_credit_span) * bins))
            cur_reco_credit_hist[cur_reco_credit_bi] += 1
        cur_reco_credit_tot = float(len(cur_reco_credit_points))
        cur_reco_credit_ent = -sum((c / cur_reco_credit_tot) * math.log2(c / cur_reco_credit_tot) for c in cur_reco_credit_hist if c > 0)
        return {
            "entity": "CreditWeight",
            "bins": cur_reco_credit_hist,
            "entropy": round(cur_reco_credit_ent, 4),
        }

    def filter_credit_weight_above_reco(self, min_depth_level: float = 34.5) -> List[CurriculumRestControllerCreditWeightRecord]:
        """Return CreditWeight records in rest_controller where depth_level_reco >= threshold."""
        return [r for r in self._cur_reco_credit_registry.values() if r.depth_level_reco >= min_depth_level]

    def export_credit_weight_snapshot_reco(self) -> str:
        """Serialize CreditWeight rest_controller registry state as JSON snapshot."""
        cur_reco_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_reco_stage,
                "depth_level": r.depth_level_reco,
                "score": r.compute_credit_weight_score_reco(),
            }
            for r in self._cur_reco_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "rest_controller", "entity": "CreditWeight", "rows": cur_reco_credit_rows}, indent=2)
