"""Enterprise LMS Curriculum: Business Invariant Validator.

Domain Code: CUR | Module: curriculum.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_VALIDATION_PIPELINE_VERSION = "2.6.1"
CUR_VALIDATION_PIPELINE_SEED = 201
CUR_VALIDATION_PIPELINE_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_VALIDATION_PIPELINE_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumValidationPipelineDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.26
    depth_level: float = 2.05
    coverage_ratio: float = 31.0
    sequence_gap: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_validation_pipeline_201"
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

class CurriculumValidationPipelineService:
    """Specialized Business Invariant Validator controller for Curriculum (CUR)."""

    def __init__(self, capacity: int = 301):
        self.capacity = capacity
        self._curriculum_validation_pipeline_items: Dict[str, CurriculumValidationPipelineDescriptor] = {}
        self._curriculum_validation_pipeline_events: List[str] = []

    def register_module_tree_cur(self, item: CurriculumValidationPipelineDescriptor) -> CurriculumValidationPipelineDescriptor:
        """Register ModuleTree descriptor inside Curriculum validation_pipeline."""
        uid = item.curriculum_uid
        self._curriculum_validation_pipeline_items[uid] = item
        self._curriculum_validation_pipeline_events.append(f"CUR:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_lesson_sequence_cur(self) -> Dict[str, Any]:
        """Summarize unit_hours and depth_level across registered LessonSequence records."""
        items = list(self._curriculum_validation_pipeline_items.values())
        if not items:
            return {"domain": "curriculum", "archetype": "validation_pipeline", "count": 0, "unit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "unit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "depth_level", 0.0) for it in items) / len(items)
        return {
            "domain": "curriculum",
            "archetype": "validation_pipeline",
            "count": len(items),
            "unit_hours_avg": round(avg_m0, 4),
            "depth_level_avg": round(avg_m1, 4),
        }

@dataclass
class CurriculumValidationPipelineModuleTreeRecord:
    """Business Invariant Validator record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_vapi_stage: str = "OUTLINED"
    unit_hours_vapi: float = 5.9
    cur_vapi_module_tags: List[str] = field(default_factory=lambda: ["CUR", "vapi", "module_tree"])
    cur_vapi_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_vapi(self, weight: float = 1.31) -> float:
        """Evaluate vapi weighted unit_hours score for ModuleTree."""
        cur_vapi_module_raw = (self.unit_hours_vapi * weight) + 3.9
        cur_vapi_module_clamped = max(2.0, min(101.0, cur_vapi_module_raw))
        return round(cur_vapi_module_clamped, 4)

    def validate_module_tree_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree validation_pipeline invariants and unit_hours bounds [2.0, 101.0]."""
        cur_vapi_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_vapi_module_issues.append("CUR-vapi-01: missing module_tree_id")
        if self.unit_hours_vapi < 2.0 or self.unit_hours_vapi > 101.0:
            cur_vapi_module_issues.append(f"CUR-vapi-01: unit_hours={self.unit_hours_vapi} outside [2.0, 101.0]")
        if self.curriculum_vapi_stage not in CUR_VALIDATION_PIPELINE_STATES:
            cur_vapi_module_issues.append(f"CUR-vapi-01: invalid stage {self.curriculum_vapi_stage}")
        return len(cur_vapi_module_issues) == 0, cur_vapi_module_issues


class CurriculumValidationPipelineModuleTreeProcessor:
    """Business Invariant Validator processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 101
    CUR_MODULE_TREE_FACTOR = 1.31

    def __init__(self):
        self._cur_vapi_module_registry: Dict[str, CurriculumValidationPipelineModuleTreeRecord] = {}
        self._cur_vapi_module_audit: List[str] = []

    def upsert_module_tree_vapi(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumValidationPipelineModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in validation_pipeline."""
        cur_vapi_module_rec = CurriculumValidationPipelineModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_vapi_stage=stage,
            unit_hours_vapi=float(value),
        )
        self._cur_vapi_module_registry[rec_id] = cur_vapi_module_rec
        self._cur_vapi_module_audit.append(f"CUR:vapi:ModuleTree:{rec_id}={value:.2f}")
        return cur_vapi_module_rec

    def entropy_module_tree_buckets(self, cur_vapi_module_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ModuleTree."""
        if not cur_vapi_module_points:
            return {"entity": "ModuleTree", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cur_vapi_module_lo, cur_vapi_module_hi = min(cur_vapi_module_points), max(cur_vapi_module_points)
        cur_vapi_module_span = (cur_vapi_module_hi - cur_vapi_module_lo) or 1.0
        cur_vapi_module_hist = [0] * bins
        for cur_vapi_module_p in cur_vapi_module_points:
            cur_vapi_module_bi = min(bins - 1, int(((cur_vapi_module_p - cur_vapi_module_lo) / cur_vapi_module_span) * bins))
            cur_vapi_module_hist[cur_vapi_module_bi] += 1
        cur_vapi_module_tot = float(len(cur_vapi_module_points))
        cur_vapi_module_ent = -sum((c / cur_vapi_module_tot) * math.log2(c / cur_vapi_module_tot) for c in cur_vapi_module_hist if c > 0)
        return {
            "entity": "ModuleTree",
            "bins": cur_vapi_module_hist,
            "entropy": round(cur_vapi_module_ent, 4),
        }

    def filter_module_tree_above_vapi(self, min_unit_hours: float = 2.0) -> List[CurriculumValidationPipelineModuleTreeRecord]:
        """Return ModuleTree records in validation_pipeline where unit_hours_vapi >= threshold."""
        return [r for r in self._cur_vapi_module_registry.values() if r.unit_hours_vapi >= min_unit_hours]

    def export_module_tree_snapshot_vapi(self) -> str:
        """Serialize ModuleTree validation_pipeline registry state as JSON snapshot."""
        cur_vapi_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_vapi_stage,
                "unit_hours": r.unit_hours_vapi,
                "score": r.compute_module_tree_score_vapi(),
            }
            for r in self._cur_vapi_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "validation_pipeline", "entity": "ModuleTree", "rows": cur_vapi_module_rows}, indent=2)

@dataclass
class CurriculumValidationPipelineLessonSequenceRecord:
    """Business Invariant Validator record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_vapi_stage: str = "STRUCTURED"
    depth_level_vapi: float = 13.5
    cur_vapi_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "vapi", "lesson_sequence"])
    cur_vapi_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_vapi(self, weight: float = 1.48) -> float:
        """Evaluate vapi weighted depth_level score for LessonSequence."""
        cur_vapi_lesson_raw = (self.depth_level_vapi * weight) + 0.5
        cur_vapi_lesson_clamped = max(13.0, min(130.0, cur_vapi_lesson_raw))
        return round(cur_vapi_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence validation_pipeline invariants and depth_level bounds [13.0, 130.0]."""
        cur_vapi_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_vapi_lesson_issues.append("CUR-vapi-02: missing lesson_sequence_id")
        if self.depth_level_vapi < 13.0 or self.depth_level_vapi > 130.0:
            cur_vapi_lesson_issues.append(f"CUR-vapi-02: depth_level={self.depth_level_vapi} outside [13.0, 130.0]")
        if self.curriculum_vapi_stage not in CUR_VALIDATION_PIPELINE_STATES:
            cur_vapi_lesson_issues.append(f"CUR-vapi-02: invalid stage {self.curriculum_vapi_stage}")
        return len(cur_vapi_lesson_issues) == 0, cur_vapi_lesson_issues


class CurriculumValidationPipelineLessonSequenceProcessor:
    """Business Invariant Validator processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 130
    CUR_LESSON_SEQUENCE_FACTOR = 1.48

    def __init__(self):
        self._cur_vapi_lesson_registry: Dict[str, CurriculumValidationPipelineLessonSequenceRecord] = {}
        self._cur_vapi_lesson_audit: List[str] = []

    def upsert_lesson_sequence_vapi(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumValidationPipelineLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in validation_pipeline."""
        cur_vapi_lesson_rec = CurriculumValidationPipelineLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_vapi_stage=stage,
            depth_level_vapi=float(value),
        )
        self._cur_vapi_lesson_registry[rec_id] = cur_vapi_lesson_rec
        self._cur_vapi_lesson_audit.append(f"CUR:vapi:LessonSequence:{rec_id}={value:.2f}")
        return cur_vapi_lesson_rec

    def evaluate_lesson_sequence_cohort(self, cur_vapi_lesson_samples: List[float]) -> Dict[str, Any]:
        """Compute LessonSequence cohort dispersion and z-score outlier count."""
        if not cur_vapi_lesson_samples:
            return {"entity": "LessonSequence", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        cur_vapi_lesson_scaled = [round((v * self.CUR_LESSON_SEQUENCE_FACTOR) + 0.5, 4) for v in cur_vapi_lesson_samples]
        cur_vapi_lesson_n = len(cur_vapi_lesson_scaled)
        cur_vapi_lesson_mean = sum(cur_vapi_lesson_scaled) / float(cur_vapi_lesson_n)
        cur_vapi_lesson_var = sum((x - cur_vapi_lesson_mean) ** 2 for x in cur_vapi_lesson_scaled) / float(cur_vapi_lesson_n)
        cur_vapi_lesson_std = math.sqrt(cur_vapi_lesson_var) or 1e-6
        cur_vapi_lesson_outliers = sum(1 for x in cur_vapi_lesson_scaled if abs(x - cur_vapi_lesson_mean) > 2.0 * cur_vapi_lesson_std)
        return {
            "entity": "LessonSequence",
            "metric": "depth_level",
            "count": cur_vapi_lesson_n,
            "mean": round(cur_vapi_lesson_mean, 4),
            "std_dev": round(cur_vapi_lesson_std, 4),
            "outliers": cur_vapi_lesson_outliers,
        }

    def filter_lesson_sequence_above_vapi(self, min_depth_level: float = 16.5) -> List[CurriculumValidationPipelineLessonSequenceRecord]:
        """Return LessonSequence records in validation_pipeline where depth_level_vapi >= threshold."""
        return [r for r in self._cur_vapi_lesson_registry.values() if r.depth_level_vapi >= min_depth_level]

    def export_lesson_sequence_snapshot_vapi(self) -> str:
        """Serialize LessonSequence validation_pipeline registry state as JSON snapshot."""
        cur_vapi_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_vapi_stage,
                "depth_level": r.depth_level_vapi,
                "score": r.compute_lesson_sequence_score_vapi(),
            }
            for r in self._cur_vapi_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "validation_pipeline", "entity": "LessonSequence", "rows": cur_vapi_lesson_rows}, indent=2)

@dataclass
class CurriculumValidationPipelineObjectiveMapRecord:
    """Business Invariant Validator record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_vapi_stage: str = "VALIDATED"
    coverage_ratio_vapi: float = 25.8
    cur_vapi_object_tags: List[str] = field(default_factory=lambda: ["CUR", "vapi", "objective_map"])
    cur_vapi_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_vapi(self, weight: float = 1.65) -> float:
        """Evaluate vapi weighted coverage_ratio score for ObjectiveMap."""
        cur_vapi_object_raw = (self.coverage_ratio_vapi * weight) + 1.8
        cur_vapi_object_clamped = max(24.0, min(159.0, cur_vapi_object_raw))
        return round(cur_vapi_object_clamped, 4)

    def validate_objective_map_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap validation_pipeline invariants and coverage_ratio bounds [24.0, 159.0]."""
        cur_vapi_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_vapi_object_issues.append("CUR-vapi-03: missing objective_map_id")
        if self.coverage_ratio_vapi < 24.0 or self.coverage_ratio_vapi > 159.0:
            cur_vapi_object_issues.append(f"CUR-vapi-03: coverage_ratio={self.coverage_ratio_vapi} outside [24.0, 159.0]")
        if self.curriculum_vapi_stage not in CUR_VALIDATION_PIPELINE_STATES:
            cur_vapi_object_issues.append(f"CUR-vapi-03: invalid stage {self.curriculum_vapi_stage}")
        return len(cur_vapi_object_issues) == 0, cur_vapi_object_issues


class CurriculumValidationPipelineObjectiveMapProcessor:
    """Business Invariant Validator processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 159
    CUR_OBJECTIVE_MAP_FACTOR = 1.65

    def __init__(self):
        self._cur_vapi_object_registry: Dict[str, CurriculumValidationPipelineObjectiveMapRecord] = {}
        self._cur_vapi_object_audit: List[str] = []

    def upsert_objective_map_vapi(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumValidationPipelineObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in validation_pipeline."""
        cur_vapi_object_rec = CurriculumValidationPipelineObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_vapi_stage=stage,
            coverage_ratio_vapi=float(value),
        )
        self._cur_vapi_object_registry[rec_id] = cur_vapi_object_rec
        self._cur_vapi_object_audit.append(f"CUR:vapi:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_vapi_object_rec

    def smooth_objective_map_series(self, cur_vapi_object_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over ObjectiveMap coverage_ratio time series."""
        if not cur_vapi_object_series:
            return {"entity": "ObjectiveMap", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        cur_vapi_object_ema = cur_vapi_object_series[0] * self.CUR_OBJECTIVE_MAP_FACTOR
        cur_vapi_object_prev = cur_vapi_object_ema
        for cur_vapi_object_pt in cur_vapi_object_series[1:]:
            cur_vapi_object_prev = cur_vapi_object_ema
            cur_vapi_object_adj = (cur_vapi_object_pt * self.CUR_OBJECTIVE_MAP_FACTOR) + 1.8
            cur_vapi_object_ema = (alpha * cur_vapi_object_adj) + ((1.0 - alpha) * cur_vapi_object_ema)
        return {
            "entity": "ObjectiveMap",
            "metric": "coverage_ratio",
            "ema": round(cur_vapi_object_ema, 4),
            "slope": round(cur_vapi_object_ema - cur_vapi_object_prev, 4),
        }

    def filter_objective_map_above_vapi(self, min_coverage_ratio: float = 31.0) -> List[CurriculumValidationPipelineObjectiveMapRecord]:
        """Return ObjectiveMap records in validation_pipeline where coverage_ratio_vapi >= threshold."""
        return [r for r in self._cur_vapi_object_registry.values() if r.coverage_ratio_vapi >= min_coverage_ratio]

    def export_objective_map_snapshot_vapi(self) -> str:
        """Serialize ObjectiveMap validation_pipeline registry state as JSON snapshot."""
        cur_vapi_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_vapi_stage,
                "coverage_ratio": r.coverage_ratio_vapi,
                "score": r.compute_objective_map_score_vapi(),
            }
            for r in self._cur_vapi_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "validation_pipeline", "entity": "ObjectiveMap", "rows": cur_vapi_object_rows}, indent=2)

@dataclass
class CurriculumValidationPipelinePacingGuideRecord:
    """Business Invariant Validator record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_vapi_stage: str = "ACTIVE"
    sequence_gap_vapi: float = 13.1
    cur_vapi_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "vapi", "pacing_guide"])
    cur_vapi_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_vapi(self, weight: float = 1.82) -> float:
        """Evaluate vapi weighted sequence_gap score for PacingGuide."""
        cur_vapi_pacing_raw = (self.sequence_gap_vapi * weight) + 3.1
        cur_vapi_pacing_clamped = max(10.0, min(188.0, cur_vapi_pacing_raw))
        return round(cur_vapi_pacing_clamped, 4)

    def validate_pacing_guide_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide validation_pipeline invariants and sequence_gap bounds [10.0, 188.0]."""
        cur_vapi_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_vapi_pacing_issues.append("CUR-vapi-04: missing pacing_guide_id")
        if self.sequence_gap_vapi < 10.0 or self.sequence_gap_vapi > 188.0:
            cur_vapi_pacing_issues.append(f"CUR-vapi-04: sequence_gap={self.sequence_gap_vapi} outside [10.0, 188.0]")
        if self.curriculum_vapi_stage not in CUR_VALIDATION_PIPELINE_STATES:
            cur_vapi_pacing_issues.append(f"CUR-vapi-04: invalid stage {self.curriculum_vapi_stage}")
        return len(cur_vapi_pacing_issues) == 0, cur_vapi_pacing_issues


class CurriculumValidationPipelinePacingGuideProcessor:
    """Business Invariant Validator processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 188
    CUR_PACING_GUIDE_FACTOR = 1.82

    def __init__(self):
        self._cur_vapi_pacing_registry: Dict[str, CurriculumValidationPipelinePacingGuideRecord] = {}
        self._cur_vapi_pacing_audit: List[str] = []

    def upsert_pacing_guide_vapi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumValidationPipelinePacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in validation_pipeline."""
        cur_vapi_pacing_rec = CurriculumValidationPipelinePacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_vapi_stage=stage,
            sequence_gap_vapi=float(value),
        )
        self._cur_vapi_pacing_registry[rec_id] = cur_vapi_pacing_rec
        self._cur_vapi_pacing_audit.append(f"CUR:vapi:PacingGuide:{rec_id}={value:.2f}")
        return cur_vapi_pacing_rec

    def quantiles_pacing_guide_band(self, cur_vapi_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingGuide sequence_gap."""
        if not cur_vapi_pacing_values:
            return {"entity": "PacingGuide", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_vapi_pacing_sorted = sorted(round(v * self.CUR_PACING_GUIDE_FACTOR + 3.1, 4) for v in cur_vapi_pacing_values)
        cur_vapi_pacing_k = len(cur_vapi_pacing_sorted) - 1
        cur_vapi_pacing_p25 = cur_vapi_pacing_sorted[int(0.25 * cur_vapi_pacing_k)]
        cur_vapi_pacing_p50 = cur_vapi_pacing_sorted[int(0.50 * cur_vapi_pacing_k)]
        cur_vapi_pacing_p90 = cur_vapi_pacing_sorted[int(0.90 * cur_vapi_pacing_k)]
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "p25": cur_vapi_pacing_p25,
            "p50": cur_vapi_pacing_p50,
            "p90": cur_vapi_pacing_p90,
        }

    def filter_pacing_guide_above_vapi(self, min_sequence_gap: float = 20.5) -> List[CurriculumValidationPipelinePacingGuideRecord]:
        """Return PacingGuide records in validation_pipeline where sequence_gap_vapi >= threshold."""
        return [r for r in self._cur_vapi_pacing_registry.values() if r.sequence_gap_vapi >= min_sequence_gap]

    def export_pacing_guide_snapshot_vapi(self) -> str:
        """Serialize PacingGuide validation_pipeline registry state as JSON snapshot."""
        cur_vapi_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_vapi_stage,
                "sequence_gap": r.sequence_gap_vapi,
                "score": r.compute_pacing_guide_score_vapi(),
            }
            for r in self._cur_vapi_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "validation_pipeline", "entity": "PacingGuide", "rows": cur_vapi_pacing_rows}, indent=2)

@dataclass
class CurriculumValidationPipelineTopicClusterRecord:
    """Business Invariant Validator record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_vapi_stage: str = "OUTLINED"
    unit_hours_vapi: float = 25.4
    cur_vapi_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "vapi", "topic_cluster"])
    cur_vapi_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_vapi(self, weight: float = 1.14) -> float:
        """Evaluate vapi weighted unit_hours score for TopicCluster."""
        cur_vapi_topic__raw = (self.unit_hours_vapi * weight) + 4.4
        cur_vapi_topic__clamped = max(21.0, min(67.0, cur_vapi_topic__raw))
        return round(cur_vapi_topic__clamped, 4)

    def validate_topic_cluster_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster validation_pipeline invariants and unit_hours bounds [21.0, 67.0]."""
        cur_vapi_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_vapi_topic__issues.append("CUR-vapi-05: missing topic_cluster_id")
        if self.unit_hours_vapi < 21.0 or self.unit_hours_vapi > 67.0:
            cur_vapi_topic__issues.append(f"CUR-vapi-05: unit_hours={self.unit_hours_vapi} outside [21.0, 67.0]")
        if self.curriculum_vapi_stage not in CUR_VALIDATION_PIPELINE_STATES:
            cur_vapi_topic__issues.append(f"CUR-vapi-05: invalid stage {self.curriculum_vapi_stage}")
        return len(cur_vapi_topic__issues) == 0, cur_vapi_topic__issues


class CurriculumValidationPipelineTopicClusterProcessor:
    """Business Invariant Validator processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 67
    CUR_TOPIC_CLUSTER_FACTOR = 1.14

    def __init__(self):
        self._cur_vapi_topic__registry: Dict[str, CurriculumValidationPipelineTopicClusterRecord] = {}
        self._cur_vapi_topic__audit: List[str] = []

    def upsert_topic_cluster_vapi(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumValidationPipelineTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in validation_pipeline."""
        cur_vapi_topic__rec = CurriculumValidationPipelineTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_vapi_stage=stage,
            unit_hours_vapi=float(value),
        )
        self._cur_vapi_topic__registry[rec_id] = cur_vapi_topic__rec
        self._cur_vapi_topic__audit.append(f"CUR:vapi:TopicCluster:{rec_id}={value:.2f}")
        return cur_vapi_topic__rec

    def audit_topic_cluster_drift(self, cur_vapi_topic__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TopicCluster threshold drift and integrity digest."""
        cur_vapi_topic__breaches = [x for x in cur_vapi_topic__obs if x < 21.0 or x > 67.0]
        cur_vapi_topic__digest_src = f"CUR:vapi:TopicCluster:{len(cur_vapi_topic__obs)}:{len(cur_vapi_topic__breaches)}"
        cur_vapi_topic__digest = hashlib.sha256(cur_vapi_topic__digest_src.encode("utf-8")).hexdigest()[:16]
        cur_vapi_topic__ratio = round(len(cur_vapi_topic__breaches) / float(len(cur_vapi_topic__obs)), 4) if cur_vapi_topic__obs else 0.0
        return {
            "entity": "TopicCluster",
            "total": len(cur_vapi_topic__obs),
            "breaches": len(cur_vapi_topic__breaches),
            "breach_ratio": cur_vapi_topic__ratio,
            "digest": cur_vapi_topic__digest,
        }

    def filter_topic_cluster_above_vapi(self, min_unit_hours: float = 35.0) -> List[CurriculumValidationPipelineTopicClusterRecord]:
        """Return TopicCluster records in validation_pipeline where unit_hours_vapi >= threshold."""
        return [r for r in self._cur_vapi_topic__registry.values() if r.unit_hours_vapi >= min_unit_hours]

    def export_topic_cluster_snapshot_vapi(self) -> str:
        """Serialize TopicCluster validation_pipeline registry state as JSON snapshot."""
        cur_vapi_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_vapi_stage,
                "unit_hours": r.unit_hours_vapi,
                "score": r.compute_topic_cluster_score_vapi(),
            }
            for r in self._cur_vapi_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "validation_pipeline", "entity": "TopicCluster", "rows": cur_vapi_topic__rows}, indent=2)

@dataclass
class CurriculumValidationPipelineCreditWeightRecord:
    """Business Invariant Validator record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_vapi_stage: str = "STRUCTURED"
    depth_level_vapi: float = 8.0
    cur_vapi_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "vapi", "credit_weight"])
    cur_vapi_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_vapi(self, weight: float = 1.31) -> float:
        """Evaluate vapi weighted depth_level score for CreditWeight."""
        cur_vapi_credit_raw = (self.depth_level_vapi * weight) + 1.0
        cur_vapi_credit_clamped = max(7.0, min(96.0, cur_vapi_credit_raw))
        return round(cur_vapi_credit_clamped, 4)

    def validate_credit_weight_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight validation_pipeline invariants and depth_level bounds [7.0, 96.0]."""
        cur_vapi_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_vapi_credit_issues.append("CUR-vapi-06: missing credit_weight_id")
        if self.depth_level_vapi < 7.0 or self.depth_level_vapi > 96.0:
            cur_vapi_credit_issues.append(f"CUR-vapi-06: depth_level={self.depth_level_vapi} outside [7.0, 96.0]")
        if self.curriculum_vapi_stage not in CUR_VALIDATION_PIPELINE_STATES:
            cur_vapi_credit_issues.append(f"CUR-vapi-06: invalid stage {self.curriculum_vapi_stage}")
        return len(cur_vapi_credit_issues) == 0, cur_vapi_credit_issues


class CurriculumValidationPipelineCreditWeightProcessor:
    """Business Invariant Validator processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 96
    CUR_CREDIT_WEIGHT_FACTOR = 1.31

    def __init__(self):
        self._cur_vapi_credit_registry: Dict[str, CurriculumValidationPipelineCreditWeightRecord] = {}
        self._cur_vapi_credit_audit: List[str] = []

    def upsert_credit_weight_vapi(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumValidationPipelineCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in validation_pipeline."""
        cur_vapi_credit_rec = CurriculumValidationPipelineCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_vapi_stage=stage,
            depth_level_vapi=float(value),
        )
        self._cur_vapi_credit_registry[rec_id] = cur_vapi_credit_rec
        self._cur_vapi_credit_audit.append(f"CUR:vapi:CreditWeight:{rec_id}={value:.2f}")
        return cur_vapi_credit_rec

    def entropy_credit_weight_buckets(self, cur_vapi_credit_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CreditWeight."""
        if not cur_vapi_credit_points:
            return {"entity": "CreditWeight", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cur_vapi_credit_lo, cur_vapi_credit_hi = min(cur_vapi_credit_points), max(cur_vapi_credit_points)
        cur_vapi_credit_span = (cur_vapi_credit_hi - cur_vapi_credit_lo) or 1.0
        cur_vapi_credit_hist = [0] * bins
        for cur_vapi_credit_p in cur_vapi_credit_points:
            cur_vapi_credit_bi = min(bins - 1, int(((cur_vapi_credit_p - cur_vapi_credit_lo) / cur_vapi_credit_span) * bins))
            cur_vapi_credit_hist[cur_vapi_credit_bi] += 1
        cur_vapi_credit_tot = float(len(cur_vapi_credit_points))
        cur_vapi_credit_ent = -sum((c / cur_vapi_credit_tot) * math.log2(c / cur_vapi_credit_tot) for c in cur_vapi_credit_hist if c > 0)
        return {
            "entity": "CreditWeight",
            "bins": cur_vapi_credit_hist,
            "entropy": round(cur_vapi_credit_ent, 4),
        }

    def filter_credit_weight_above_vapi(self, min_depth_level: float = 24.5) -> List[CurriculumValidationPipelineCreditWeightRecord]:
        """Return CreditWeight records in validation_pipeline where depth_level_vapi >= threshold."""
        return [r for r in self._cur_vapi_credit_registry.values() if r.depth_level_vapi >= min_depth_level]

    def export_credit_weight_snapshot_vapi(self) -> str:
        """Serialize CreditWeight validation_pipeline registry state as JSON snapshot."""
        cur_vapi_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_vapi_stage,
                "depth_level": r.depth_level_vapi,
                "score": r.compute_credit_weight_score_vapi(),
            }
            for r in self._cur_vapi_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "validation_pipeline", "entity": "CreditWeight", "rows": cur_vapi_credit_rows}, indent=2)
