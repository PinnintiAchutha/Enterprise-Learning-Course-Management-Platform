"""Enterprise LMS Curriculum: Business Intelligence Data Connector.

Domain Code: CUR | Module: curriculum.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_BI_CONNECTOR_VERSION = "2.6.9"
CUR_BI_CONNECTOR_SEED = 299
CUR_BI_CONNECTOR_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_BI_CONNECTOR_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumBiConnectorDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.74
    depth_level: float = 2.45
    coverage_ratio: float = 39.0
    sequence_gap: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_bi_connector_299"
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

class CurriculumBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Curriculum (CUR)."""

    def __init__(self, capacity: int = 399):
        self.capacity = capacity
        self._curriculum_bi_connector_items: Dict[str, CurriculumBiConnectorDescriptor] = {}
        self._curriculum_bi_connector_events: List[str] = []

    def register_module_tree_cur(self, item: CurriculumBiConnectorDescriptor) -> CurriculumBiConnectorDescriptor:
        """Register ModuleTree descriptor inside Curriculum bi_connector."""
        uid = item.curriculum_uid
        self._curriculum_bi_connector_items[uid] = item
        self._curriculum_bi_connector_events.append(f"CUR:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_lesson_sequence_cur(self) -> Dict[str, Any]:
        """Summarize unit_hours and depth_level across registered LessonSequence records."""
        items = list(self._curriculum_bi_connector_items.values())
        if not items:
            return {"domain": "curriculum", "archetype": "bi_connector", "count": 0, "unit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "unit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "depth_level", 0.0) for it in items) / len(items)
        return {
            "domain": "curriculum",
            "archetype": "bi_connector",
            "count": len(items),
            "unit_hours_avg": round(avg_m0, 4),
            "depth_level_avg": round(avg_m1, 4),
        }

@dataclass
class CurriculumBiConnectorModuleTreeRecord:
    """Business Intelligence Data Connector record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_bico_stage: str = "OUTLINED"
    unit_hours_bico: float = 25.4
    cur_bico_module_tags: List[str] = field(default_factory=lambda: ["CUR", "bico", "module_tree"])
    cur_bico_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_bico(self, weight: float = 1.44) -> float:
        """Evaluate bico weighted unit_hours score for ModuleTree."""
        cur_bico_module_raw = (self.unit_hours_bico * weight) + 0.4
        cur_bico_module_clamped = max(25.0, min(199.0, cur_bico_module_raw))
        return round(cur_bico_module_clamped, 4)

    def validate_module_tree_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree bi_connector invariants and unit_hours bounds [25.0, 199.0]."""
        cur_bico_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_bico_module_issues.append("CUR-bico-01: missing module_tree_id")
        if self.unit_hours_bico < 25.0 or self.unit_hours_bico > 199.0:
            cur_bico_module_issues.append(f"CUR-bico-01: unit_hours={self.unit_hours_bico} outside [25.0, 199.0]")
        if self.curriculum_bico_stage not in CUR_BI_CONNECTOR_STATES:
            cur_bico_module_issues.append(f"CUR-bico-01: invalid stage {self.curriculum_bico_stage}")
        return len(cur_bico_module_issues) == 0, cur_bico_module_issues


class CurriculumBiConnectorModuleTreeProcessor:
    """Business Intelligence Data Connector processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 199
    CUR_MODULE_TREE_FACTOR = 1.44

    def __init__(self):
        self._cur_bico_module_registry: Dict[str, CurriculumBiConnectorModuleTreeRecord] = {}
        self._cur_bico_module_audit: List[str] = []

    def upsert_module_tree_bico(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumBiConnectorModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in bi_connector."""
        cur_bico_module_rec = CurriculumBiConnectorModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_bico_stage=stage,
            unit_hours_bico=float(value),
        )
        self._cur_bico_module_registry[rec_id] = cur_bico_module_rec
        self._cur_bico_module_audit.append(f"CUR:bico:ModuleTree:{rec_id}={value:.2f}")
        return cur_bico_module_rec

    def audit_module_tree_drift(self, cur_bico_module_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ModuleTree threshold drift and integrity digest."""
        cur_bico_module_breaches = [x for x in cur_bico_module_obs if x < 25.0 or x > 199.0]
        cur_bico_module_digest_src = f"CUR:bico:ModuleTree:{len(cur_bico_module_obs)}:{len(cur_bico_module_breaches)}"
        cur_bico_module_digest = hashlib.sha256(cur_bico_module_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_bico_module_ratio = round(len(cur_bico_module_breaches) / float(len(cur_bico_module_obs)), 4) if cur_bico_module_obs else 0.0
        return {
            "entity": "ModuleTree",
            "total": len(cur_bico_module_obs),
            "breaches": len(cur_bico_module_breaches),
            "breach_ratio": cur_bico_module_ratio,
            "digest": cur_bico_module_digest,
        }

    def filter_module_tree_above_bico(self, min_unit_hours: float = 25.0) -> List[CurriculumBiConnectorModuleTreeRecord]:
        """Return ModuleTree records in bi_connector where unit_hours_bico >= threshold."""
        return [r for r in self._cur_bico_module_registry.values() if r.unit_hours_bico >= min_unit_hours]

    def export_module_tree_snapshot_bico(self) -> str:
        """Serialize ModuleTree bi_connector registry state as JSON snapshot."""
        cur_bico_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_bico_stage,
                "unit_hours": r.unit_hours_bico,
                "score": r.compute_module_tree_score_bico(),
            }
            for r in self._cur_bico_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "bi_connector", "entity": "ModuleTree", "rows": cur_bico_module_rows}, indent=2)

@dataclass
class CurriculumBiConnectorLessonSequenceRecord:
    """Business Intelligence Data Connector record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_bico_stage: str = "STRUCTURED"
    depth_level_bico: float = 13.1
    cur_bico_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "bico", "lesson_sequence"])
    cur_bico_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_bico(self, weight: float = 1.61) -> float:
        """Evaluate bico weighted depth_level score for LessonSequence."""
        cur_bico_lesson_raw = (self.depth_level_bico * weight) + 2.1
        cur_bico_lesson_clamped = max(11.0, min(78.0, cur_bico_lesson_raw))
        return round(cur_bico_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence bi_connector invariants and depth_level bounds [11.0, 78.0]."""
        cur_bico_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_bico_lesson_issues.append("CUR-bico-02: missing lesson_sequence_id")
        if self.depth_level_bico < 11.0 or self.depth_level_bico > 78.0:
            cur_bico_lesson_issues.append(f"CUR-bico-02: depth_level={self.depth_level_bico} outside [11.0, 78.0]")
        if self.curriculum_bico_stage not in CUR_BI_CONNECTOR_STATES:
            cur_bico_lesson_issues.append(f"CUR-bico-02: invalid stage {self.curriculum_bico_stage}")
        return len(cur_bico_lesson_issues) == 0, cur_bico_lesson_issues


class CurriculumBiConnectorLessonSequenceProcessor:
    """Business Intelligence Data Connector processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 78
    CUR_LESSON_SEQUENCE_FACTOR = 1.61

    def __init__(self):
        self._cur_bico_lesson_registry: Dict[str, CurriculumBiConnectorLessonSequenceRecord] = {}
        self._cur_bico_lesson_audit: List[str] = []

    def upsert_lesson_sequence_bico(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumBiConnectorLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in bi_connector."""
        cur_bico_lesson_rec = CurriculumBiConnectorLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_bico_stage=stage,
            depth_level_bico=float(value),
        )
        self._cur_bico_lesson_registry[rec_id] = cur_bico_lesson_rec
        self._cur_bico_lesson_audit.append(f"CUR:bico:LessonSequence:{rec_id}={value:.2f}")
        return cur_bico_lesson_rec

    def entropy_lesson_sequence_buckets(self, cur_bico_lesson_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LessonSequence."""
        if not cur_bico_lesson_points:
            return {"entity": "LessonSequence", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        cur_bico_lesson_lo, cur_bico_lesson_hi = min(cur_bico_lesson_points), max(cur_bico_lesson_points)
        cur_bico_lesson_span = (cur_bico_lesson_hi - cur_bico_lesson_lo) or 1.0
        cur_bico_lesson_hist = [0] * bins
        for cur_bico_lesson_p in cur_bico_lesson_points:
            cur_bico_lesson_bi = min(bins - 1, int(((cur_bico_lesson_p - cur_bico_lesson_lo) / cur_bico_lesson_span) * bins))
            cur_bico_lesson_hist[cur_bico_lesson_bi] += 1
        cur_bico_lesson_tot = float(len(cur_bico_lesson_points))
        cur_bico_lesson_ent = -sum((c / cur_bico_lesson_tot) * math.log2(c / cur_bico_lesson_tot) for c in cur_bico_lesson_hist if c > 0)
        return {
            "entity": "LessonSequence",
            "bins": cur_bico_lesson_hist,
            "entropy": round(cur_bico_lesson_ent, 4),
        }

    def filter_lesson_sequence_above_bico(self, min_depth_level: float = 14.5) -> List[CurriculumBiConnectorLessonSequenceRecord]:
        """Return LessonSequence records in bi_connector where depth_level_bico >= threshold."""
        return [r for r in self._cur_bico_lesson_registry.values() if r.depth_level_bico >= min_depth_level]

    def export_lesson_sequence_snapshot_bico(self) -> str:
        """Serialize LessonSequence bi_connector registry state as JSON snapshot."""
        cur_bico_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_bico_stage,
                "depth_level": r.depth_level_bico,
                "score": r.compute_lesson_sequence_score_bico(),
            }
            for r in self._cur_bico_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "bi_connector", "entity": "LessonSequence", "rows": cur_bico_lesson_rows}, indent=2)

@dataclass
class CurriculumBiConnectorObjectiveMapRecord:
    """Business Intelligence Data Connector record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_bico_stage: str = "VALIDATED"
    coverage_ratio_bico: float = 25.8
    cur_bico_object_tags: List[str] = field(default_factory=lambda: ["CUR", "bico", "objective_map"])
    cur_bico_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_bico(self, weight: float = 1.78) -> float:
        """Evaluate bico weighted coverage_ratio score for ObjectiveMap."""
        cur_bico_object_raw = (self.coverage_ratio_bico * weight) + 3.8
        cur_bico_object_clamped = max(22.0, min(107.0, cur_bico_object_raw))
        return round(cur_bico_object_clamped, 4)

    def validate_objective_map_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap bi_connector invariants and coverage_ratio bounds [22.0, 107.0]."""
        cur_bico_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_bico_object_issues.append("CUR-bico-03: missing objective_map_id")
        if self.coverage_ratio_bico < 22.0 or self.coverage_ratio_bico > 107.0:
            cur_bico_object_issues.append(f"CUR-bico-03: coverage_ratio={self.coverage_ratio_bico} outside [22.0, 107.0]")
        if self.curriculum_bico_stage not in CUR_BI_CONNECTOR_STATES:
            cur_bico_object_issues.append(f"CUR-bico-03: invalid stage {self.curriculum_bico_stage}")
        return len(cur_bico_object_issues) == 0, cur_bico_object_issues


class CurriculumBiConnectorObjectiveMapProcessor:
    """Business Intelligence Data Connector processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 107
    CUR_OBJECTIVE_MAP_FACTOR = 1.78

    def __init__(self):
        self._cur_bico_object_registry: Dict[str, CurriculumBiConnectorObjectiveMapRecord] = {}
        self._cur_bico_object_audit: List[str] = []

    def upsert_objective_map_bico(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumBiConnectorObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in bi_connector."""
        cur_bico_object_rec = CurriculumBiConnectorObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_bico_stage=stage,
            coverage_ratio_bico=float(value),
        )
        self._cur_bico_object_registry[rec_id] = cur_bico_object_rec
        self._cur_bico_object_audit.append(f"CUR:bico:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_bico_object_rec

    def evaluate_objective_map_cohort(self, cur_bico_object_samples: List[float]) -> Dict[str, Any]:
        """Compute ObjectiveMap cohort dispersion and z-score outlier count."""
        if not cur_bico_object_samples:
            return {"entity": "ObjectiveMap", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        cur_bico_object_scaled = [round((v * self.CUR_OBJECTIVE_MAP_FACTOR) + 3.8, 4) for v in cur_bico_object_samples]
        cur_bico_object_n = len(cur_bico_object_scaled)
        cur_bico_object_mean = sum(cur_bico_object_scaled) / float(cur_bico_object_n)
        cur_bico_object_var = sum((x - cur_bico_object_mean) ** 2 for x in cur_bico_object_scaled) / float(cur_bico_object_n)
        cur_bico_object_std = math.sqrt(cur_bico_object_var) or 1e-6
        cur_bico_object_outliers = sum(1 for x in cur_bico_object_scaled if abs(x - cur_bico_object_mean) > 2.0 * cur_bico_object_std)
        return {
            "entity": "ObjectiveMap",
            "metric": "coverage_ratio",
            "count": cur_bico_object_n,
            "mean": round(cur_bico_object_mean, 4),
            "std_dev": round(cur_bico_object_std, 4),
            "outliers": cur_bico_object_outliers,
        }

    def filter_objective_map_above_bico(self, min_coverage_ratio: float = 29.0) -> List[CurriculumBiConnectorObjectiveMapRecord]:
        """Return ObjectiveMap records in bi_connector where coverage_ratio_bico >= threshold."""
        return [r for r in self._cur_bico_object_registry.values() if r.coverage_ratio_bico >= min_coverage_ratio]

    def export_objective_map_snapshot_bico(self) -> str:
        """Serialize ObjectiveMap bi_connector registry state as JSON snapshot."""
        cur_bico_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_bico_stage,
                "coverage_ratio": r.coverage_ratio_bico,
                "score": r.compute_objective_map_score_bico(),
            }
            for r in self._cur_bico_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "bi_connector", "entity": "ObjectiveMap", "rows": cur_bico_object_rows}, indent=2)

@dataclass
class CurriculumBiConnectorPacingGuideRecord:
    """Business Intelligence Data Connector record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_bico_stage: str = "ACTIVE"
    sequence_gap_bico: float = 8.8
    cur_bico_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "bico", "pacing_guide"])
    cur_bico_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_bico(self, weight: float = 1.1) -> float:
        """Evaluate bico weighted sequence_gap score for PacingGuide."""
        cur_bico_pacing_raw = (self.sequence_gap_bico * weight) + 0.8
        cur_bico_pacing_clamped = max(8.0, min(136.0, cur_bico_pacing_raw))
        return round(cur_bico_pacing_clamped, 4)

    def validate_pacing_guide_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide bi_connector invariants and sequence_gap bounds [8.0, 136.0]."""
        cur_bico_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_bico_pacing_issues.append("CUR-bico-04: missing pacing_guide_id")
        if self.sequence_gap_bico < 8.0 or self.sequence_gap_bico > 136.0:
            cur_bico_pacing_issues.append(f"CUR-bico-04: sequence_gap={self.sequence_gap_bico} outside [8.0, 136.0]")
        if self.curriculum_bico_stage not in CUR_BI_CONNECTOR_STATES:
            cur_bico_pacing_issues.append(f"CUR-bico-04: invalid stage {self.curriculum_bico_stage}")
        return len(cur_bico_pacing_issues) == 0, cur_bico_pacing_issues


class CurriculumBiConnectorPacingGuideProcessor:
    """Business Intelligence Data Connector processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 136
    CUR_PACING_GUIDE_FACTOR = 1.1

    def __init__(self):
        self._cur_bico_pacing_registry: Dict[str, CurriculumBiConnectorPacingGuideRecord] = {}
        self._cur_bico_pacing_audit: List[str] = []

    def upsert_pacing_guide_bico(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumBiConnectorPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in bi_connector."""
        cur_bico_pacing_rec = CurriculumBiConnectorPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_bico_stage=stage,
            sequence_gap_bico=float(value),
        )
        self._cur_bico_pacing_registry[rec_id] = cur_bico_pacing_rec
        self._cur_bico_pacing_audit.append(f"CUR:bico:PacingGuide:{rec_id}={value:.2f}")
        return cur_bico_pacing_rec

    def smooth_pacing_guide_series(self, cur_bico_pacing_series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over PacingGuide sequence_gap time series."""
        if not cur_bico_pacing_series:
            return {"entity": "PacingGuide", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        cur_bico_pacing_ema = cur_bico_pacing_series[0] * self.CUR_PACING_GUIDE_FACTOR
        cur_bico_pacing_prev = cur_bico_pacing_ema
        for cur_bico_pacing_pt in cur_bico_pacing_series[1:]:
            cur_bico_pacing_prev = cur_bico_pacing_ema
            cur_bico_pacing_adj = (cur_bico_pacing_pt * self.CUR_PACING_GUIDE_FACTOR) + 0.8
            cur_bico_pacing_ema = (alpha * cur_bico_pacing_adj) + ((1.0 - alpha) * cur_bico_pacing_ema)
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "ema": round(cur_bico_pacing_ema, 4),
            "slope": round(cur_bico_pacing_ema - cur_bico_pacing_prev, 4),
        }

    def filter_pacing_guide_above_bico(self, min_sequence_gap: float = 18.5) -> List[CurriculumBiConnectorPacingGuideRecord]:
        """Return PacingGuide records in bi_connector where sequence_gap_bico >= threshold."""
        return [r for r in self._cur_bico_pacing_registry.values() if r.sequence_gap_bico >= min_sequence_gap]

    def export_pacing_guide_snapshot_bico(self) -> str:
        """Serialize PacingGuide bi_connector registry state as JSON snapshot."""
        cur_bico_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_bico_stage,
                "sequence_gap": r.sequence_gap_bico,
                "score": r.compute_pacing_guide_score_bico(),
            }
            for r in self._cur_bico_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "bi_connector", "entity": "PacingGuide", "rows": cur_bico_pacing_rows}, indent=2)

@dataclass
class CurriculumBiConnectorTopicClusterRecord:
    """Business Intelligence Data Connector record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_bico_stage: str = "OUTLINED"
    unit_hours_bico: float = 21.5
    cur_bico_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "bico", "topic_cluster"])
    cur_bico_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_bico(self, weight: float = 1.27) -> float:
        """Evaluate bico weighted unit_hours score for TopicCluster."""
        cur_bico_topic__raw = (self.unit_hours_bico * weight) + 2.5
        cur_bico_topic__clamped = max(19.0, min(165.0, cur_bico_topic__raw))
        return round(cur_bico_topic__clamped, 4)

    def validate_topic_cluster_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster bi_connector invariants and unit_hours bounds [19.0, 165.0]."""
        cur_bico_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_bico_topic__issues.append("CUR-bico-05: missing topic_cluster_id")
        if self.unit_hours_bico < 19.0 or self.unit_hours_bico > 165.0:
            cur_bico_topic__issues.append(f"CUR-bico-05: unit_hours={self.unit_hours_bico} outside [19.0, 165.0]")
        if self.curriculum_bico_stage not in CUR_BI_CONNECTOR_STATES:
            cur_bico_topic__issues.append(f"CUR-bico-05: invalid stage {self.curriculum_bico_stage}")
        return len(cur_bico_topic__issues) == 0, cur_bico_topic__issues


class CurriculumBiConnectorTopicClusterProcessor:
    """Business Intelligence Data Connector processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 165
    CUR_TOPIC_CLUSTER_FACTOR = 1.27

    def __init__(self):
        self._cur_bico_topic__registry: Dict[str, CurriculumBiConnectorTopicClusterRecord] = {}
        self._cur_bico_topic__audit: List[str] = []

    def upsert_topic_cluster_bico(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumBiConnectorTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in bi_connector."""
        cur_bico_topic__rec = CurriculumBiConnectorTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_bico_stage=stage,
            unit_hours_bico=float(value),
        )
        self._cur_bico_topic__registry[rec_id] = cur_bico_topic__rec
        self._cur_bico_topic__audit.append(f"CUR:bico:TopicCluster:{rec_id}={value:.2f}")
        return cur_bico_topic__rec

    def quantiles_topic_cluster_band(self, cur_bico_topic__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TopicCluster unit_hours."""
        if not cur_bico_topic__values:
            return {"entity": "TopicCluster", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_bico_topic__sorted = sorted(round(v * self.CUR_TOPIC_CLUSTER_FACTOR + 2.5, 4) for v in cur_bico_topic__values)
        cur_bico_topic__k = len(cur_bico_topic__sorted) - 1
        cur_bico_topic__p25 = cur_bico_topic__sorted[int(0.25 * cur_bico_topic__k)]
        cur_bico_topic__p50 = cur_bico_topic__sorted[int(0.50 * cur_bico_topic__k)]
        cur_bico_topic__p90 = cur_bico_topic__sorted[int(0.90 * cur_bico_topic__k)]
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "p25": cur_bico_topic__p25,
            "p50": cur_bico_topic__p50,
            "p90": cur_bico_topic__p90,
        }

    def filter_topic_cluster_above_bico(self, min_unit_hours: float = 33.0) -> List[CurriculumBiConnectorTopicClusterRecord]:
        """Return TopicCluster records in bi_connector where unit_hours_bico >= threshold."""
        return [r for r in self._cur_bico_topic__registry.values() if r.unit_hours_bico >= min_unit_hours]

    def export_topic_cluster_snapshot_bico(self) -> str:
        """Serialize TopicCluster bi_connector registry state as JSON snapshot."""
        cur_bico_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_bico_stage,
                "unit_hours": r.unit_hours_bico,
                "score": r.compute_topic_cluster_score_bico(),
            }
            for r in self._cur_bico_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "bi_connector", "entity": "TopicCluster", "rows": cur_bico_topic__rows}, indent=2)

@dataclass
class CurriculumBiConnectorCreditWeightRecord:
    """Business Intelligence Data Connector record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_bico_stage: str = "STRUCTURED"
    depth_level_bico: float = 9.2
    cur_bico_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "bico", "credit_weight"])
    cur_bico_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_bico(self, weight: float = 1.44) -> float:
        """Evaluate bico weighted depth_level score for CreditWeight."""
        cur_bico_credit_raw = (self.depth_level_bico * weight) + 4.2
        cur_bico_credit_clamped = max(5.0, min(194.0, cur_bico_credit_raw))
        return round(cur_bico_credit_clamped, 4)

    def validate_credit_weight_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight bi_connector invariants and depth_level bounds [5.0, 194.0]."""
        cur_bico_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_bico_credit_issues.append("CUR-bico-06: missing credit_weight_id")
        if self.depth_level_bico < 5.0 or self.depth_level_bico > 194.0:
            cur_bico_credit_issues.append(f"CUR-bico-06: depth_level={self.depth_level_bico} outside [5.0, 194.0]")
        if self.curriculum_bico_stage not in CUR_BI_CONNECTOR_STATES:
            cur_bico_credit_issues.append(f"CUR-bico-06: invalid stage {self.curriculum_bico_stage}")
        return len(cur_bico_credit_issues) == 0, cur_bico_credit_issues


class CurriculumBiConnectorCreditWeightProcessor:
    """Business Intelligence Data Connector processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 194
    CUR_CREDIT_WEIGHT_FACTOR = 1.44

    def __init__(self):
        self._cur_bico_credit_registry: Dict[str, CurriculumBiConnectorCreditWeightRecord] = {}
        self._cur_bico_credit_audit: List[str] = []

    def upsert_credit_weight_bico(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumBiConnectorCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in bi_connector."""
        cur_bico_credit_rec = CurriculumBiConnectorCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_bico_stage=stage,
            depth_level_bico=float(value),
        )
        self._cur_bico_credit_registry[rec_id] = cur_bico_credit_rec
        self._cur_bico_credit_audit.append(f"CUR:bico:CreditWeight:{rec_id}={value:.2f}")
        return cur_bico_credit_rec

    def audit_credit_weight_drift(self, cur_bico_credit_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CreditWeight threshold drift and integrity digest."""
        cur_bico_credit_breaches = [x for x in cur_bico_credit_obs if x < 5.0 or x > 194.0]
        cur_bico_credit_digest_src = f"CUR:bico:CreditWeight:{len(cur_bico_credit_obs)}:{len(cur_bico_credit_breaches)}"
        cur_bico_credit_digest = hashlib.sha256(cur_bico_credit_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_bico_credit_ratio = round(len(cur_bico_credit_breaches) / float(len(cur_bico_credit_obs)), 4) if cur_bico_credit_obs else 0.0
        return {
            "entity": "CreditWeight",
            "total": len(cur_bico_credit_obs),
            "breaches": len(cur_bico_credit_breaches),
            "breach_ratio": cur_bico_credit_ratio,
            "digest": cur_bico_credit_digest,
        }

    def filter_credit_weight_above_bico(self, min_depth_level: float = 22.5) -> List[CurriculumBiConnectorCreditWeightRecord]:
        """Return CreditWeight records in bi_connector where depth_level_bico >= threshold."""
        return [r for r in self._cur_bico_credit_registry.values() if r.depth_level_bico >= min_depth_level]

    def export_credit_weight_snapshot_bico(self) -> str:
        """Serialize CreditWeight bi_connector registry state as JSON snapshot."""
        cur_bico_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_bico_stage,
                "depth_level": r.depth_level_bico,
                "score": r.compute_credit_weight_score_bico(),
            }
            for r in self._cur_bico_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "bi_connector", "entity": "CreditWeight", "rows": cur_bico_credit_rows}, indent=2)
