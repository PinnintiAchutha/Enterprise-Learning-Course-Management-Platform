"""Enterprise LMS Curriculum: Analytical Report Aggregator.

Domain Code: CUR | Module: curriculum.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_REPORT_AGGREGATOR_VERSION = "2.6.5"
CUR_REPORT_AGGREGATOR_SEED = 215
CUR_REPORT_AGGREGATOR_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_REPORT_AGGREGATOR_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumReportAggregatorDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.4
    depth_level: float = 1.25
    coverage_ratio: float = 45.0
    sequence_gap: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_report_aggregator_215"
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

class CurriculumReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Curriculum (CUR)."""

    def __init__(self, capacity: int = 315):
        self.capacity = capacity
        self._curriculum_report_aggregator_items: Dict[str, CurriculumReportAggregatorDescriptor] = {}
        self._curriculum_report_aggregator_events: List[str] = []

    def register_module_tree_cur(self, item: CurriculumReportAggregatorDescriptor) -> CurriculumReportAggregatorDescriptor:
        """Register ModuleTree descriptor inside Curriculum report_aggregator."""
        uid = item.curriculum_uid
        self._curriculum_report_aggregator_items[uid] = item
        self._curriculum_report_aggregator_events.append(f"CUR:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_lesson_sequence_cur(self) -> Dict[str, Any]:
        """Summarize unit_hours and depth_level across registered LessonSequence records."""
        items = list(self._curriculum_report_aggregator_items.values())
        if not items:
            return {"domain": "curriculum", "archetype": "report_aggregator", "count": 0, "unit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "unit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "depth_level", 0.0) for it in items) / len(items)
        return {
            "domain": "curriculum",
            "archetype": "report_aggregator",
            "count": len(items),
            "unit_hours_avg": round(avg_m0, 4),
            "depth_level_avg": round(avg_m1, 4),
        }

@dataclass
class CurriculumReportAggregatorModuleTreeRecord:
    """Analytical Report Aggregator record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_reag_stage: str = "OUTLINED"
    unit_hours_reag: float = 19.4
    cur_reag_module_tags: List[str] = field(default_factory=lambda: ["CUR", "reag", "module_tree"])
    cur_reag_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_reag(self, weight: float = 1.45) -> float:
        """Evaluate reag weighted unit_hours score for ModuleTree."""
        cur_reag_module_raw = (self.unit_hours_reag * weight) + 3.4
        cur_reag_module_clamped = max(16.0, min(115.0, cur_reag_module_raw))
        return round(cur_reag_module_clamped, 4)

    def validate_module_tree_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree report_aggregator invariants and unit_hours bounds [16.0, 115.0]."""
        cur_reag_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_reag_module_issues.append("CUR-reag-01: missing module_tree_id")
        if self.unit_hours_reag < 16.0 or self.unit_hours_reag > 115.0:
            cur_reag_module_issues.append(f"CUR-reag-01: unit_hours={self.unit_hours_reag} outside [16.0, 115.0]")
        if self.curriculum_reag_stage not in CUR_REPORT_AGGREGATOR_STATES:
            cur_reag_module_issues.append(f"CUR-reag-01: invalid stage {self.curriculum_reag_stage}")
        return len(cur_reag_module_issues) == 0, cur_reag_module_issues


class CurriculumReportAggregatorModuleTreeProcessor:
    """Analytical Report Aggregator processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 115
    CUR_MODULE_TREE_FACTOR = 1.45

    def __init__(self):
        self._cur_reag_module_registry: Dict[str, CurriculumReportAggregatorModuleTreeRecord] = {}
        self._cur_reag_module_audit: List[str] = []

    def upsert_module_tree_reag(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumReportAggregatorModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in report_aggregator."""
        cur_reag_module_rec = CurriculumReportAggregatorModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_reag_stage=stage,
            unit_hours_reag=float(value),
        )
        self._cur_reag_module_registry[rec_id] = cur_reag_module_rec
        self._cur_reag_module_audit.append(f"CUR:reag:ModuleTree:{rec_id}={value:.2f}")
        return cur_reag_module_rec

    def smooth_module_tree_series(self, cur_reag_module_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over ModuleTree unit_hours time series."""
        if not cur_reag_module_series:
            return {"entity": "ModuleTree", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cur_reag_module_ema = cur_reag_module_series[0] * self.CUR_MODULE_TREE_FACTOR
        cur_reag_module_prev = cur_reag_module_ema
        for cur_reag_module_pt in cur_reag_module_series[1:]:
            cur_reag_module_prev = cur_reag_module_ema
            cur_reag_module_adj = (cur_reag_module_pt * self.CUR_MODULE_TREE_FACTOR) + 3.4
            cur_reag_module_ema = (alpha * cur_reag_module_adj) + ((1.0 - alpha) * cur_reag_module_ema)
        return {
            "entity": "ModuleTree",
            "metric": "unit_hours",
            "ema": round(cur_reag_module_ema, 4),
            "slope": round(cur_reag_module_ema - cur_reag_module_prev, 4),
        }

    def filter_module_tree_above_reag(self, min_unit_hours: float = 16.0) -> List[CurriculumReportAggregatorModuleTreeRecord]:
        """Return ModuleTree records in report_aggregator where unit_hours_reag >= threshold."""
        return [r for r in self._cur_reag_module_registry.values() if r.unit_hours_reag >= min_unit_hours]

    def export_module_tree_snapshot_reag(self) -> str:
        """Serialize ModuleTree report_aggregator registry state as JSON snapshot."""
        cur_reag_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_reag_stage,
                "unit_hours": r.unit_hours_reag,
                "score": r.compute_module_tree_score_reag(),
            }
            for r in self._cur_reag_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "report_aggregator", "entity": "ModuleTree", "rows": cur_reag_module_rows}, indent=2)

@dataclass
class CurriculumReportAggregatorLessonSequenceRecord:
    """Analytical Report Aggregator record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_reag_stage: str = "STRUCTURED"
    depth_level_reag: float = 3.4
    cur_reag_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "reag", "lesson_sequence"])
    cur_reag_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_reag(self, weight: float = 1.62) -> float:
        """Evaluate reag weighted depth_level score for LessonSequence."""
        cur_reag_lesson_raw = (self.depth_level_reag * weight) + 1.4
        cur_reag_lesson_clamped = max(2.0, min(144.0, cur_reag_lesson_raw))
        return round(cur_reag_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence report_aggregator invariants and depth_level bounds [2.0, 144.0]."""
        cur_reag_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_reag_lesson_issues.append("CUR-reag-02: missing lesson_sequence_id")
        if self.depth_level_reag < 2.0 or self.depth_level_reag > 144.0:
            cur_reag_lesson_issues.append(f"CUR-reag-02: depth_level={self.depth_level_reag} outside [2.0, 144.0]")
        if self.curriculum_reag_stage not in CUR_REPORT_AGGREGATOR_STATES:
            cur_reag_lesson_issues.append(f"CUR-reag-02: invalid stage {self.curriculum_reag_stage}")
        return len(cur_reag_lesson_issues) == 0, cur_reag_lesson_issues


class CurriculumReportAggregatorLessonSequenceProcessor:
    """Analytical Report Aggregator processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 144
    CUR_LESSON_SEQUENCE_FACTOR = 1.62

    def __init__(self):
        self._cur_reag_lesson_registry: Dict[str, CurriculumReportAggregatorLessonSequenceRecord] = {}
        self._cur_reag_lesson_audit: List[str] = []

    def upsert_lesson_sequence_reag(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumReportAggregatorLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in report_aggregator."""
        cur_reag_lesson_rec = CurriculumReportAggregatorLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_reag_stage=stage,
            depth_level_reag=float(value),
        )
        self._cur_reag_lesson_registry[rec_id] = cur_reag_lesson_rec
        self._cur_reag_lesson_audit.append(f"CUR:reag:LessonSequence:{rec_id}={value:.2f}")
        return cur_reag_lesson_rec

    def quantiles_lesson_sequence_band(self, cur_reag_lesson_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LessonSequence depth_level."""
        if not cur_reag_lesson_values:
            return {"entity": "LessonSequence", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_reag_lesson_sorted = sorted(round(v * self.CUR_LESSON_SEQUENCE_FACTOR + 1.4, 4) for v in cur_reag_lesson_values)
        cur_reag_lesson_k = len(cur_reag_lesson_sorted) - 1
        cur_reag_lesson_p25 = cur_reag_lesson_sorted[int(0.25 * cur_reag_lesson_k)]
        cur_reag_lesson_p50 = cur_reag_lesson_sorted[int(0.50 * cur_reag_lesson_k)]
        cur_reag_lesson_p90 = cur_reag_lesson_sorted[int(0.90 * cur_reag_lesson_k)]
        return {
            "entity": "LessonSequence",
            "metric": "depth_level",
            "p25": cur_reag_lesson_p25,
            "p50": cur_reag_lesson_p50,
            "p90": cur_reag_lesson_p90,
        }

    def filter_lesson_sequence_above_reag(self, min_depth_level: float = 5.5) -> List[CurriculumReportAggregatorLessonSequenceRecord]:
        """Return LessonSequence records in report_aggregator where depth_level_reag >= threshold."""
        return [r for r in self._cur_reag_lesson_registry.values() if r.depth_level_reag >= min_depth_level]

    def export_lesson_sequence_snapshot_reag(self) -> str:
        """Serialize LessonSequence report_aggregator registry state as JSON snapshot."""
        cur_reag_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_reag_stage,
                "depth_level": r.depth_level_reag,
                "score": r.compute_lesson_sequence_score_reag(),
            }
            for r in self._cur_reag_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "report_aggregator", "entity": "LessonSequence", "rows": cur_reag_lesson_rows}, indent=2)

@dataclass
class CurriculumReportAggregatorObjectiveMapRecord:
    """Analytical Report Aggregator record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_reag_stage: str = "VALIDATED"
    coverage_ratio_reag: float = 17.1
    cur_reag_object_tags: List[str] = field(default_factory=lambda: ["CUR", "reag", "objective_map"])
    cur_reag_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_reag(self, weight: float = 1.79) -> float:
        """Evaluate reag weighted coverage_ratio score for ObjectiveMap."""
        cur_reag_object_raw = (self.coverage_ratio_reag * weight) + 4.1
        cur_reag_object_clamped = max(13.0, min(173.0, cur_reag_object_raw))
        return round(cur_reag_object_clamped, 4)

    def validate_objective_map_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap report_aggregator invariants and coverage_ratio bounds [13.0, 173.0]."""
        cur_reag_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_reag_object_issues.append("CUR-reag-03: missing objective_map_id")
        if self.coverage_ratio_reag < 13.0 or self.coverage_ratio_reag > 173.0:
            cur_reag_object_issues.append(f"CUR-reag-03: coverage_ratio={self.coverage_ratio_reag} outside [13.0, 173.0]")
        if self.curriculum_reag_stage not in CUR_REPORT_AGGREGATOR_STATES:
            cur_reag_object_issues.append(f"CUR-reag-03: invalid stage {self.curriculum_reag_stage}")
        return len(cur_reag_object_issues) == 0, cur_reag_object_issues


class CurriculumReportAggregatorObjectiveMapProcessor:
    """Analytical Report Aggregator processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 173
    CUR_OBJECTIVE_MAP_FACTOR = 1.79

    def __init__(self):
        self._cur_reag_object_registry: Dict[str, CurriculumReportAggregatorObjectiveMapRecord] = {}
        self._cur_reag_object_audit: List[str] = []

    def upsert_objective_map_reag(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumReportAggregatorObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in report_aggregator."""
        cur_reag_object_rec = CurriculumReportAggregatorObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_reag_stage=stage,
            coverage_ratio_reag=float(value),
        )
        self._cur_reag_object_registry[rec_id] = cur_reag_object_rec
        self._cur_reag_object_audit.append(f"CUR:reag:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_reag_object_rec

    def audit_objective_map_drift(self, cur_reag_object_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ObjectiveMap threshold drift and integrity digest."""
        cur_reag_object_breaches = [x for x in cur_reag_object_obs if x < 13.0 or x > 173.0]
        cur_reag_object_digest_src = f"CUR:reag:ObjectiveMap:{len(cur_reag_object_obs)}:{len(cur_reag_object_breaches)}"
        cur_reag_object_digest = hashlib.sha256(cur_reag_object_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_reag_object_ratio = round(len(cur_reag_object_breaches) / float(len(cur_reag_object_obs)), 4) if cur_reag_object_obs else 0.0
        return {
            "entity": "ObjectiveMap",
            "total": len(cur_reag_object_obs),
            "breaches": len(cur_reag_object_breaches),
            "breach_ratio": cur_reag_object_ratio,
            "digest": cur_reag_object_digest,
        }

    def filter_objective_map_above_reag(self, min_coverage_ratio: float = 20.0) -> List[CurriculumReportAggregatorObjectiveMapRecord]:
        """Return ObjectiveMap records in report_aggregator where coverage_ratio_reag >= threshold."""
        return [r for r in self._cur_reag_object_registry.values() if r.coverage_ratio_reag >= min_coverage_ratio]

    def export_objective_map_snapshot_reag(self) -> str:
        """Serialize ObjectiveMap report_aggregator registry state as JSON snapshot."""
        cur_reag_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_reag_stage,
                "coverage_ratio": r.coverage_ratio_reag,
                "score": r.compute_objective_map_score_reag(),
            }
            for r in self._cur_reag_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "report_aggregator", "entity": "ObjectiveMap", "rows": cur_reag_object_rows}, indent=2)

@dataclass
class CurriculumReportAggregatorPacingGuideRecord:
    """Analytical Report Aggregator record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_reag_stage: str = "ACTIVE"
    sequence_gap_reag: float = 26.1
    cur_reag_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "reag", "pacing_guide"])
    cur_reag_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_reag(self, weight: float = 1.11) -> float:
        """Evaluate reag weighted sequence_gap score for PacingGuide."""
        cur_reag_pacing_raw = (self.sequence_gap_reag * weight) + 2.1
        cur_reag_pacing_clamped = max(24.0, min(52.0, cur_reag_pacing_raw))
        return round(cur_reag_pacing_clamped, 4)

    def validate_pacing_guide_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide report_aggregator invariants and sequence_gap bounds [24.0, 52.0]."""
        cur_reag_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_reag_pacing_issues.append("CUR-reag-04: missing pacing_guide_id")
        if self.sequence_gap_reag < 24.0 or self.sequence_gap_reag > 52.0:
            cur_reag_pacing_issues.append(f"CUR-reag-04: sequence_gap={self.sequence_gap_reag} outside [24.0, 52.0]")
        if self.curriculum_reag_stage not in CUR_REPORT_AGGREGATOR_STATES:
            cur_reag_pacing_issues.append(f"CUR-reag-04: invalid stage {self.curriculum_reag_stage}")
        return len(cur_reag_pacing_issues) == 0, cur_reag_pacing_issues


class CurriculumReportAggregatorPacingGuideProcessor:
    """Analytical Report Aggregator processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 52
    CUR_PACING_GUIDE_FACTOR = 1.11

    def __init__(self):
        self._cur_reag_pacing_registry: Dict[str, CurriculumReportAggregatorPacingGuideRecord] = {}
        self._cur_reag_pacing_audit: List[str] = []

    def upsert_pacing_guide_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumReportAggregatorPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in report_aggregator."""
        cur_reag_pacing_rec = CurriculumReportAggregatorPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_reag_stage=stage,
            sequence_gap_reag=float(value),
        )
        self._cur_reag_pacing_registry[rec_id] = cur_reag_pacing_rec
        self._cur_reag_pacing_audit.append(f"CUR:reag:PacingGuide:{rec_id}={value:.2f}")
        return cur_reag_pacing_rec

    def entropy_pacing_guide_buckets(self, cur_reag_pacing_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PacingGuide."""
        if not cur_reag_pacing_points:
            return {"entity": "PacingGuide", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        cur_reag_pacing_lo, cur_reag_pacing_hi = min(cur_reag_pacing_points), max(cur_reag_pacing_points)
        cur_reag_pacing_span = (cur_reag_pacing_hi - cur_reag_pacing_lo) or 1.0
        cur_reag_pacing_hist = [0] * bins
        for cur_reag_pacing_p in cur_reag_pacing_points:
            cur_reag_pacing_bi = min(bins - 1, int(((cur_reag_pacing_p - cur_reag_pacing_lo) / cur_reag_pacing_span) * bins))
            cur_reag_pacing_hist[cur_reag_pacing_bi] += 1
        cur_reag_pacing_tot = float(len(cur_reag_pacing_points))
        cur_reag_pacing_ent = -sum((c / cur_reag_pacing_tot) * math.log2(c / cur_reag_pacing_tot) for c in cur_reag_pacing_hist if c > 0)
        return {
            "entity": "PacingGuide",
            "bins": cur_reag_pacing_hist,
            "entropy": round(cur_reag_pacing_ent, 4),
        }

    def filter_pacing_guide_above_reag(self, min_sequence_gap: float = 34.5) -> List[CurriculumReportAggregatorPacingGuideRecord]:
        """Return PacingGuide records in report_aggregator where sequence_gap_reag >= threshold."""
        return [r for r in self._cur_reag_pacing_registry.values() if r.sequence_gap_reag >= min_sequence_gap]

    def export_pacing_guide_snapshot_reag(self) -> str:
        """Serialize PacingGuide report_aggregator registry state as JSON snapshot."""
        cur_reag_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_reag_stage,
                "sequence_gap": r.sequence_gap_reag,
                "score": r.compute_pacing_guide_score_reag(),
            }
            for r in self._cur_reag_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "report_aggregator", "entity": "PacingGuide", "rows": cur_reag_pacing_rows}, indent=2)

@dataclass
class CurriculumReportAggregatorTopicClusterRecord:
    """Analytical Report Aggregator record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_reag_stage: str = "OUTLINED"
    unit_hours_reag: float = 10.1
    cur_reag_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "reag", "topic_cluster"])
    cur_reag_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_reag(self, weight: float = 1.28) -> float:
        """Evaluate reag weighted unit_hours score for TopicCluster."""
        cur_reag_topic__raw = (self.unit_hours_reag * weight) + 0.1
        cur_reag_topic__clamped = max(10.0, min(81.0, cur_reag_topic__raw))
        return round(cur_reag_topic__clamped, 4)

    def validate_topic_cluster_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster report_aggregator invariants and unit_hours bounds [10.0, 81.0]."""
        cur_reag_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_reag_topic__issues.append("CUR-reag-05: missing topic_cluster_id")
        if self.unit_hours_reag < 10.0 or self.unit_hours_reag > 81.0:
            cur_reag_topic__issues.append(f"CUR-reag-05: unit_hours={self.unit_hours_reag} outside [10.0, 81.0]")
        if self.curriculum_reag_stage not in CUR_REPORT_AGGREGATOR_STATES:
            cur_reag_topic__issues.append(f"CUR-reag-05: invalid stage {self.curriculum_reag_stage}")
        return len(cur_reag_topic__issues) == 0, cur_reag_topic__issues


class CurriculumReportAggregatorTopicClusterProcessor:
    """Analytical Report Aggregator processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 81
    CUR_TOPIC_CLUSTER_FACTOR = 1.28

    def __init__(self):
        self._cur_reag_topic__registry: Dict[str, CurriculumReportAggregatorTopicClusterRecord] = {}
        self._cur_reag_topic__audit: List[str] = []

    def upsert_topic_cluster_reag(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumReportAggregatorTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in report_aggregator."""
        cur_reag_topic__rec = CurriculumReportAggregatorTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_reag_stage=stage,
            unit_hours_reag=float(value),
        )
        self._cur_reag_topic__registry[rec_id] = cur_reag_topic__rec
        self._cur_reag_topic__audit.append(f"CUR:reag:TopicCluster:{rec_id}={value:.2f}")
        return cur_reag_topic__rec

    def evaluate_topic_cluster_cohort(self, cur_reag_topic__samples: List[float]) -> Dict[str, Any]:
        """Compute TopicCluster cohort dispersion and z-score outlier count."""
        if not cur_reag_topic__samples:
            return {"entity": "TopicCluster", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        cur_reag_topic__scaled = [round((v * self.CUR_TOPIC_CLUSTER_FACTOR) + 0.1, 4) for v in cur_reag_topic__samples]
        cur_reag_topic__n = len(cur_reag_topic__scaled)
        cur_reag_topic__mean = sum(cur_reag_topic__scaled) / float(cur_reag_topic__n)
        cur_reag_topic__var = sum((x - cur_reag_topic__mean) ** 2 for x in cur_reag_topic__scaled) / float(cur_reag_topic__n)
        cur_reag_topic__std = math.sqrt(cur_reag_topic__var) or 1e-6
        cur_reag_topic__outliers = sum(1 for x in cur_reag_topic__scaled if abs(x - cur_reag_topic__mean) > 2.0 * cur_reag_topic__std)
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "count": cur_reag_topic__n,
            "mean": round(cur_reag_topic__mean, 4),
            "std_dev": round(cur_reag_topic__std, 4),
            "outliers": cur_reag_topic__outliers,
        }

    def filter_topic_cluster_above_reag(self, min_unit_hours: float = 24.0) -> List[CurriculumReportAggregatorTopicClusterRecord]:
        """Return TopicCluster records in report_aggregator where unit_hours_reag >= threshold."""
        return [r for r in self._cur_reag_topic__registry.values() if r.unit_hours_reag >= min_unit_hours]

    def export_topic_cluster_snapshot_reag(self) -> str:
        """Serialize TopicCluster report_aggregator registry state as JSON snapshot."""
        cur_reag_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_reag_stage,
                "unit_hours": r.unit_hours_reag,
                "score": r.compute_topic_cluster_score_reag(),
            }
            for r in self._cur_reag_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "report_aggregator", "entity": "TopicCluster", "rows": cur_reag_topic__rows}, indent=2)

@dataclass
class CurriculumReportAggregatorCreditWeightRecord:
    """Analytical Report Aggregator record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_reag_stage: str = "STRUCTURED"
    depth_level_reag: float = 23.8
    cur_reag_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "reag", "credit_weight"])
    cur_reag_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_reag(self, weight: float = 1.45) -> float:
        """Evaluate reag weighted depth_level score for CreditWeight."""
        cur_reag_credit_raw = (self.depth_level_reag * weight) + 2.8
        cur_reag_credit_clamped = max(21.0, min(110.0, cur_reag_credit_raw))
        return round(cur_reag_credit_clamped, 4)

    def validate_credit_weight_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight report_aggregator invariants and depth_level bounds [21.0, 110.0]."""
        cur_reag_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_reag_credit_issues.append("CUR-reag-06: missing credit_weight_id")
        if self.depth_level_reag < 21.0 or self.depth_level_reag > 110.0:
            cur_reag_credit_issues.append(f"CUR-reag-06: depth_level={self.depth_level_reag} outside [21.0, 110.0]")
        if self.curriculum_reag_stage not in CUR_REPORT_AGGREGATOR_STATES:
            cur_reag_credit_issues.append(f"CUR-reag-06: invalid stage {self.curriculum_reag_stage}")
        return len(cur_reag_credit_issues) == 0, cur_reag_credit_issues


class CurriculumReportAggregatorCreditWeightProcessor:
    """Analytical Report Aggregator processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 110
    CUR_CREDIT_WEIGHT_FACTOR = 1.45

    def __init__(self):
        self._cur_reag_credit_registry: Dict[str, CurriculumReportAggregatorCreditWeightRecord] = {}
        self._cur_reag_credit_audit: List[str] = []

    def upsert_credit_weight_reag(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumReportAggregatorCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in report_aggregator."""
        cur_reag_credit_rec = CurriculumReportAggregatorCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_reag_stage=stage,
            depth_level_reag=float(value),
        )
        self._cur_reag_credit_registry[rec_id] = cur_reag_credit_rec
        self._cur_reag_credit_audit.append(f"CUR:reag:CreditWeight:{rec_id}={value:.2f}")
        return cur_reag_credit_rec

    def smooth_credit_weight_series(self, cur_reag_credit_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over CreditWeight depth_level time series."""
        if not cur_reag_credit_series:
            return {"entity": "CreditWeight", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cur_reag_credit_ema = cur_reag_credit_series[0] * self.CUR_CREDIT_WEIGHT_FACTOR
        cur_reag_credit_prev = cur_reag_credit_ema
        for cur_reag_credit_pt in cur_reag_credit_series[1:]:
            cur_reag_credit_prev = cur_reag_credit_ema
            cur_reag_credit_adj = (cur_reag_credit_pt * self.CUR_CREDIT_WEIGHT_FACTOR) + 2.8
            cur_reag_credit_ema = (alpha * cur_reag_credit_adj) + ((1.0 - alpha) * cur_reag_credit_ema)
        return {
            "entity": "CreditWeight",
            "metric": "depth_level",
            "ema": round(cur_reag_credit_ema, 4),
            "slope": round(cur_reag_credit_ema - cur_reag_credit_prev, 4),
        }

    def filter_credit_weight_above_reag(self, min_depth_level: float = 38.5) -> List[CurriculumReportAggregatorCreditWeightRecord]:
        """Return CreditWeight records in report_aggregator where depth_level_reag >= threshold."""
        return [r for r in self._cur_reag_credit_registry.values() if r.depth_level_reag >= min_depth_level]

    def export_credit_weight_snapshot_reag(self) -> str:
        """Serialize CreditWeight report_aggregator registry state as JSON snapshot."""
        cur_reag_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_reag_stage,
                "depth_level": r.depth_level_reag,
                "score": r.compute_credit_weight_score_reag(),
            }
            for r in self._cur_reag_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "report_aggregator", "entity": "CreditWeight", "rows": cur_reag_credit_rows}, indent=2)
