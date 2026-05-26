"""Enterprise LMS Curriculum: Domain Event Bus Subscriber.

Domain Code: CUR | Module: curriculum.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
CUR_EVENT_BUS_SUBSCRIBER_SEED = 194
CUR_EVENT_BUS_SUBSCRIBER_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_EVENT_BUS_SUBSCRIBER_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumEventBusSubscriberDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.69
    depth_level: float = 1.7
    coverage_ratio: float = 24.0
    sequence_gap: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_event_bus_subscriber_194"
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

class CurriculumEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Curriculum (CUR)."""

    def __init__(self, capacity: int = 294):
        self.capacity = capacity
        self._curriculum_event_bus_subscriber_items: Dict[str, CurriculumEventBusSubscriberDescriptor] = {}
        self._curriculum_event_bus_subscriber_events: List[str] = []

    def register_module_tree_cur(self, item: CurriculumEventBusSubscriberDescriptor) -> CurriculumEventBusSubscriberDescriptor:
        """Register ModuleTree descriptor inside Curriculum event_bus_subscriber."""
        uid = item.curriculum_uid
        self._curriculum_event_bus_subscriber_items[uid] = item
        self._curriculum_event_bus_subscriber_events.append(f"CUR:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_lesson_sequence_cur(self) -> Dict[str, Any]:
        """Summarize unit_hours and depth_level across registered LessonSequence records."""
        items = list(self._curriculum_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "curriculum", "archetype": "event_bus_subscriber", "count": 0, "unit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "unit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "depth_level", 0.0) for it in items) / len(items)
        return {
            "domain": "curriculum",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "unit_hours_avg": round(avg_m0, 4),
            "depth_level_avg": round(avg_m1, 4),
        }

@dataclass
class CurriculumEventBusSubscriberModuleTreeRecord:
    """Domain Event Bus Subscriber record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_evbusu_stage: str = "OUTLINED"
    unit_hours_evbusu: float = 21.8
    cur_evbusu_module_tags: List[str] = field(default_factory=lambda: ["CUR", "evbusu", "module_tree"])
    cur_evbusu_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_evbusu(self, weight: float = 1.24) -> float:
        """Evaluate evbusu weighted unit_hours score for ModuleTree."""
        cur_evbusu_module_raw = (self.unit_hours_evbusu * weight) + 1.8
        cur_evbusu_module_clamped = max(20.0, min(94.0, cur_evbusu_module_raw))
        return round(cur_evbusu_module_clamped, 4)

    def validate_module_tree_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree event_bus_subscriber invariants and unit_hours bounds [20.0, 94.0]."""
        cur_evbusu_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_evbusu_module_issues.append("CUR-evbusu-01: missing module_tree_id")
        if self.unit_hours_evbusu < 20.0 or self.unit_hours_evbusu > 94.0:
            cur_evbusu_module_issues.append(f"CUR-evbusu-01: unit_hours={self.unit_hours_evbusu} outside [20.0, 94.0]")
        if self.curriculum_evbusu_stage not in CUR_EVENT_BUS_SUBSCRIBER_STATES:
            cur_evbusu_module_issues.append(f"CUR-evbusu-01: invalid stage {self.curriculum_evbusu_stage}")
        return len(cur_evbusu_module_issues) == 0, cur_evbusu_module_issues


class CurriculumEventBusSubscriberModuleTreeProcessor:
    """Domain Event Bus Subscriber processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 94
    CUR_MODULE_TREE_FACTOR = 1.24

    def __init__(self):
        self._cur_evbusu_module_registry: Dict[str, CurriculumEventBusSubscriberModuleTreeRecord] = {}
        self._cur_evbusu_module_audit: List[str] = []

    def upsert_module_tree_evbusu(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumEventBusSubscriberModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in event_bus_subscriber."""
        cur_evbusu_module_rec = CurriculumEventBusSubscriberModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_evbusu_stage=stage,
            unit_hours_evbusu=float(value),
        )
        self._cur_evbusu_module_registry[rec_id] = cur_evbusu_module_rec
        self._cur_evbusu_module_audit.append(f"CUR:evbusu:ModuleTree:{rec_id}={value:.2f}")
        return cur_evbusu_module_rec

    def audit_module_tree_drift(self, cur_evbusu_module_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ModuleTree threshold drift and integrity digest."""
        cur_evbusu_module_breaches = [x for x in cur_evbusu_module_obs if x < 20.0 or x > 94.0]
        cur_evbusu_module_digest_src = f"CUR:evbusu:ModuleTree:{len(cur_evbusu_module_obs)}:{len(cur_evbusu_module_breaches)}"
        cur_evbusu_module_digest = hashlib.sha256(cur_evbusu_module_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_evbusu_module_ratio = round(len(cur_evbusu_module_breaches) / float(len(cur_evbusu_module_obs)), 4) if cur_evbusu_module_obs else 0.0
        return {
            "entity": "ModuleTree",
            "total": len(cur_evbusu_module_obs),
            "breaches": len(cur_evbusu_module_breaches),
            "breach_ratio": cur_evbusu_module_ratio,
            "digest": cur_evbusu_module_digest,
        }

    def filter_module_tree_above_evbusu(self, min_unit_hours: float = 20.0) -> List[CurriculumEventBusSubscriberModuleTreeRecord]:
        """Return ModuleTree records in event_bus_subscriber where unit_hours_evbusu >= threshold."""
        return [r for r in self._cur_evbusu_module_registry.values() if r.unit_hours_evbusu >= min_unit_hours]

    def export_module_tree_snapshot_evbusu(self) -> str:
        """Serialize ModuleTree event_bus_subscriber registry state as JSON snapshot."""
        cur_evbusu_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_evbusu_stage,
                "unit_hours": r.unit_hours_evbusu,
                "score": r.compute_module_tree_score_evbusu(),
            }
            for r in self._cur_evbusu_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "event_bus_subscriber", "entity": "ModuleTree", "rows": cur_evbusu_module_rows}, indent=2)

@dataclass
class CurriculumEventBusSubscriberLessonSequenceRecord:
    """Domain Event Bus Subscriber record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_evbusu_stage: str = "STRUCTURED"
    depth_level_evbusu: float = 8.4
    cur_evbusu_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "evbusu", "lesson_sequence"])
    cur_evbusu_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_evbusu(self, weight: float = 1.41) -> float:
        """Evaluate evbusu weighted depth_level score for LessonSequence."""
        cur_evbusu_lesson_raw = (self.depth_level_evbusu * weight) + 2.4
        cur_evbusu_lesson_clamped = max(6.0, min(123.0, cur_evbusu_lesson_raw))
        return round(cur_evbusu_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence event_bus_subscriber invariants and depth_level bounds [6.0, 123.0]."""
        cur_evbusu_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_evbusu_lesson_issues.append("CUR-evbusu-02: missing lesson_sequence_id")
        if self.depth_level_evbusu < 6.0 or self.depth_level_evbusu > 123.0:
            cur_evbusu_lesson_issues.append(f"CUR-evbusu-02: depth_level={self.depth_level_evbusu} outside [6.0, 123.0]")
        if self.curriculum_evbusu_stage not in CUR_EVENT_BUS_SUBSCRIBER_STATES:
            cur_evbusu_lesson_issues.append(f"CUR-evbusu-02: invalid stage {self.curriculum_evbusu_stage}")
        return len(cur_evbusu_lesson_issues) == 0, cur_evbusu_lesson_issues


class CurriculumEventBusSubscriberLessonSequenceProcessor:
    """Domain Event Bus Subscriber processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 123
    CUR_LESSON_SEQUENCE_FACTOR = 1.41

    def __init__(self):
        self._cur_evbusu_lesson_registry: Dict[str, CurriculumEventBusSubscriberLessonSequenceRecord] = {}
        self._cur_evbusu_lesson_audit: List[str] = []

    def upsert_lesson_sequence_evbusu(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumEventBusSubscriberLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in event_bus_subscriber."""
        cur_evbusu_lesson_rec = CurriculumEventBusSubscriberLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_evbusu_stage=stage,
            depth_level_evbusu=float(value),
        )
        self._cur_evbusu_lesson_registry[rec_id] = cur_evbusu_lesson_rec
        self._cur_evbusu_lesson_audit.append(f"CUR:evbusu:LessonSequence:{rec_id}={value:.2f}")
        return cur_evbusu_lesson_rec

    def entropy_lesson_sequence_buckets(self, cur_evbusu_lesson_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LessonSequence."""
        if not cur_evbusu_lesson_points:
            return {"entity": "LessonSequence", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        cur_evbusu_lesson_lo, cur_evbusu_lesson_hi = min(cur_evbusu_lesson_points), max(cur_evbusu_lesson_points)
        cur_evbusu_lesson_span = (cur_evbusu_lesson_hi - cur_evbusu_lesson_lo) or 1.0
        cur_evbusu_lesson_hist = [0] * bins
        for cur_evbusu_lesson_p in cur_evbusu_lesson_points:
            cur_evbusu_lesson_bi = min(bins - 1, int(((cur_evbusu_lesson_p - cur_evbusu_lesson_lo) / cur_evbusu_lesson_span) * bins))
            cur_evbusu_lesson_hist[cur_evbusu_lesson_bi] += 1
        cur_evbusu_lesson_tot = float(len(cur_evbusu_lesson_points))
        cur_evbusu_lesson_ent = -sum((c / cur_evbusu_lesson_tot) * math.log2(c / cur_evbusu_lesson_tot) for c in cur_evbusu_lesson_hist if c > 0)
        return {
            "entity": "LessonSequence",
            "bins": cur_evbusu_lesson_hist,
            "entropy": round(cur_evbusu_lesson_ent, 4),
        }

    def filter_lesson_sequence_above_evbusu(self, min_depth_level: float = 9.5) -> List[CurriculumEventBusSubscriberLessonSequenceRecord]:
        """Return LessonSequence records in event_bus_subscriber where depth_level_evbusu >= threshold."""
        return [r for r in self._cur_evbusu_lesson_registry.values() if r.depth_level_evbusu >= min_depth_level]

    def export_lesson_sequence_snapshot_evbusu(self) -> str:
        """Serialize LessonSequence event_bus_subscriber registry state as JSON snapshot."""
        cur_evbusu_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_evbusu_stage,
                "depth_level": r.depth_level_evbusu,
                "score": r.compute_lesson_sequence_score_evbusu(),
            }
            for r in self._cur_evbusu_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "event_bus_subscriber", "entity": "LessonSequence", "rows": cur_evbusu_lesson_rows}, indent=2)

@dataclass
class CurriculumEventBusSubscriberObjectiveMapRecord:
    """Domain Event Bus Subscriber record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_evbusu_stage: str = "VALIDATED"
    coverage_ratio_evbusu: float = 20.0
    cur_evbusu_object_tags: List[str] = field(default_factory=lambda: ["CUR", "evbusu", "objective_map"])
    cur_evbusu_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_evbusu(self, weight: float = 1.58) -> float:
        """Evaluate evbusu weighted coverage_ratio score for ObjectiveMap."""
        cur_evbusu_object_raw = (self.coverage_ratio_evbusu * weight) + 3.0
        cur_evbusu_object_clamped = max(17.0, min(152.0, cur_evbusu_object_raw))
        return round(cur_evbusu_object_clamped, 4)

    def validate_objective_map_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap event_bus_subscriber invariants and coverage_ratio bounds [17.0, 152.0]."""
        cur_evbusu_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_evbusu_object_issues.append("CUR-evbusu-03: missing objective_map_id")
        if self.coverage_ratio_evbusu < 17.0 or self.coverage_ratio_evbusu > 152.0:
            cur_evbusu_object_issues.append(f"CUR-evbusu-03: coverage_ratio={self.coverage_ratio_evbusu} outside [17.0, 152.0]")
        if self.curriculum_evbusu_stage not in CUR_EVENT_BUS_SUBSCRIBER_STATES:
            cur_evbusu_object_issues.append(f"CUR-evbusu-03: invalid stage {self.curriculum_evbusu_stage}")
        return len(cur_evbusu_object_issues) == 0, cur_evbusu_object_issues


class CurriculumEventBusSubscriberObjectiveMapProcessor:
    """Domain Event Bus Subscriber processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 152
    CUR_OBJECTIVE_MAP_FACTOR = 1.58

    def __init__(self):
        self._cur_evbusu_object_registry: Dict[str, CurriculumEventBusSubscriberObjectiveMapRecord] = {}
        self._cur_evbusu_object_audit: List[str] = []

    def upsert_objective_map_evbusu(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumEventBusSubscriberObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in event_bus_subscriber."""
        cur_evbusu_object_rec = CurriculumEventBusSubscriberObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_evbusu_stage=stage,
            coverage_ratio_evbusu=float(value),
        )
        self._cur_evbusu_object_registry[rec_id] = cur_evbusu_object_rec
        self._cur_evbusu_object_audit.append(f"CUR:evbusu:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_evbusu_object_rec

    def evaluate_objective_map_cohort(self, cur_evbusu_object_samples: List[float]) -> Dict[str, Any]:
        """Compute ObjectiveMap cohort dispersion and z-score outlier count."""
        if not cur_evbusu_object_samples:
            return {"entity": "ObjectiveMap", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        cur_evbusu_object_scaled = [round((v * self.CUR_OBJECTIVE_MAP_FACTOR) + 3.0, 4) for v in cur_evbusu_object_samples]
        cur_evbusu_object_n = len(cur_evbusu_object_scaled)
        cur_evbusu_object_mean = sum(cur_evbusu_object_scaled) / float(cur_evbusu_object_n)
        cur_evbusu_object_var = sum((x - cur_evbusu_object_mean) ** 2 for x in cur_evbusu_object_scaled) / float(cur_evbusu_object_n)
        cur_evbusu_object_std = math.sqrt(cur_evbusu_object_var) or 1e-6
        cur_evbusu_object_outliers = sum(1 for x in cur_evbusu_object_scaled if abs(x - cur_evbusu_object_mean) > 2.0 * cur_evbusu_object_std)
        return {
            "entity": "ObjectiveMap",
            "metric": "coverage_ratio",
            "count": cur_evbusu_object_n,
            "mean": round(cur_evbusu_object_mean, 4),
            "std_dev": round(cur_evbusu_object_std, 4),
            "outliers": cur_evbusu_object_outliers,
        }

    def filter_objective_map_above_evbusu(self, min_coverage_ratio: float = 24.0) -> List[CurriculumEventBusSubscriberObjectiveMapRecord]:
        """Return ObjectiveMap records in event_bus_subscriber where coverage_ratio_evbusu >= threshold."""
        return [r for r in self._cur_evbusu_object_registry.values() if r.coverage_ratio_evbusu >= min_coverage_ratio]

    def export_objective_map_snapshot_evbusu(self) -> str:
        """Serialize ObjectiveMap event_bus_subscriber registry state as JSON snapshot."""
        cur_evbusu_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_evbusu_stage,
                "coverage_ratio": r.coverage_ratio_evbusu,
                "score": r.compute_objective_map_score_evbusu(),
            }
            for r in self._cur_evbusu_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "event_bus_subscriber", "entity": "ObjectiveMap", "rows": cur_evbusu_object_rows}, indent=2)

@dataclass
class CurriculumEventBusSubscriberPacingGuideRecord:
    """Domain Event Bus Subscriber record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_evbusu_stage: str = "ACTIVE"
    sequence_gap_evbusu: float = 6.6
    cur_evbusu_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "evbusu", "pacing_guide"])
    cur_evbusu_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_evbusu(self, weight: float = 1.75) -> float:
        """Evaluate evbusu weighted sequence_gap score for PacingGuide."""
        cur_evbusu_pacing_raw = (self.sequence_gap_evbusu * weight) + 3.6
        cur_evbusu_pacing_clamped = max(3.0, min(181.0, cur_evbusu_pacing_raw))
        return round(cur_evbusu_pacing_clamped, 4)

    def validate_pacing_guide_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide event_bus_subscriber invariants and sequence_gap bounds [3.0, 181.0]."""
        cur_evbusu_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_evbusu_pacing_issues.append("CUR-evbusu-04: missing pacing_guide_id")
        if self.sequence_gap_evbusu < 3.0 or self.sequence_gap_evbusu > 181.0:
            cur_evbusu_pacing_issues.append(f"CUR-evbusu-04: sequence_gap={self.sequence_gap_evbusu} outside [3.0, 181.0]")
        if self.curriculum_evbusu_stage not in CUR_EVENT_BUS_SUBSCRIBER_STATES:
            cur_evbusu_pacing_issues.append(f"CUR-evbusu-04: invalid stage {self.curriculum_evbusu_stage}")
        return len(cur_evbusu_pacing_issues) == 0, cur_evbusu_pacing_issues


class CurriculumEventBusSubscriberPacingGuideProcessor:
    """Domain Event Bus Subscriber processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 181
    CUR_PACING_GUIDE_FACTOR = 1.75

    def __init__(self):
        self._cur_evbusu_pacing_registry: Dict[str, CurriculumEventBusSubscriberPacingGuideRecord] = {}
        self._cur_evbusu_pacing_audit: List[str] = []

    def upsert_pacing_guide_evbusu(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumEventBusSubscriberPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in event_bus_subscriber."""
        cur_evbusu_pacing_rec = CurriculumEventBusSubscriberPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_evbusu_stage=stage,
            sequence_gap_evbusu=float(value),
        )
        self._cur_evbusu_pacing_registry[rec_id] = cur_evbusu_pacing_rec
        self._cur_evbusu_pacing_audit.append(f"CUR:evbusu:PacingGuide:{rec_id}={value:.2f}")
        return cur_evbusu_pacing_rec

    def smooth_pacing_guide_series(self, cur_evbusu_pacing_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over PacingGuide sequence_gap time series."""
        if not cur_evbusu_pacing_series:
            return {"entity": "PacingGuide", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        cur_evbusu_pacing_ema = cur_evbusu_pacing_series[0] * self.CUR_PACING_GUIDE_FACTOR
        cur_evbusu_pacing_prev = cur_evbusu_pacing_ema
        for cur_evbusu_pacing_pt in cur_evbusu_pacing_series[1:]:
            cur_evbusu_pacing_prev = cur_evbusu_pacing_ema
            cur_evbusu_pacing_adj = (cur_evbusu_pacing_pt * self.CUR_PACING_GUIDE_FACTOR) + 3.6
            cur_evbusu_pacing_ema = (alpha * cur_evbusu_pacing_adj) + ((1.0 - alpha) * cur_evbusu_pacing_ema)
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "ema": round(cur_evbusu_pacing_ema, 4),
            "slope": round(cur_evbusu_pacing_ema - cur_evbusu_pacing_prev, 4),
        }

    def filter_pacing_guide_above_evbusu(self, min_sequence_gap: float = 13.5) -> List[CurriculumEventBusSubscriberPacingGuideRecord]:
        """Return PacingGuide records in event_bus_subscriber where sequence_gap_evbusu >= threshold."""
        return [r for r in self._cur_evbusu_pacing_registry.values() if r.sequence_gap_evbusu >= min_sequence_gap]

    def export_pacing_guide_snapshot_evbusu(self) -> str:
        """Serialize PacingGuide event_bus_subscriber registry state as JSON snapshot."""
        cur_evbusu_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_evbusu_stage,
                "sequence_gap": r.sequence_gap_evbusu,
                "score": r.compute_pacing_guide_score_evbusu(),
            }
            for r in self._cur_evbusu_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "event_bus_subscriber", "entity": "PacingGuide", "rows": cur_evbusu_pacing_rows}, indent=2)

@dataclass
class CurriculumEventBusSubscriberTopicClusterRecord:
    """Domain Event Bus Subscriber record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_evbusu_stage: str = "OUTLINED"
    unit_hours_evbusu: float = 18.2
    cur_evbusu_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "evbusu", "topic_cluster"])
    cur_evbusu_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_evbusu(self, weight: float = 1.07) -> float:
        """Evaluate evbusu weighted unit_hours score for TopicCluster."""
        cur_evbusu_topic__raw = (self.unit_hours_evbusu * weight) + 4.2
        cur_evbusu_topic__clamped = max(14.0, min(60.0, cur_evbusu_topic__raw))
        return round(cur_evbusu_topic__clamped, 4)

    def validate_topic_cluster_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster event_bus_subscriber invariants and unit_hours bounds [14.0, 60.0]."""
        cur_evbusu_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_evbusu_topic__issues.append("CUR-evbusu-05: missing topic_cluster_id")
        if self.unit_hours_evbusu < 14.0 or self.unit_hours_evbusu > 60.0:
            cur_evbusu_topic__issues.append(f"CUR-evbusu-05: unit_hours={self.unit_hours_evbusu} outside [14.0, 60.0]")
        if self.curriculum_evbusu_stage not in CUR_EVENT_BUS_SUBSCRIBER_STATES:
            cur_evbusu_topic__issues.append(f"CUR-evbusu-05: invalid stage {self.curriculum_evbusu_stage}")
        return len(cur_evbusu_topic__issues) == 0, cur_evbusu_topic__issues


class CurriculumEventBusSubscriberTopicClusterProcessor:
    """Domain Event Bus Subscriber processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 60
    CUR_TOPIC_CLUSTER_FACTOR = 1.07

    def __init__(self):
        self._cur_evbusu_topic__registry: Dict[str, CurriculumEventBusSubscriberTopicClusterRecord] = {}
        self._cur_evbusu_topic__audit: List[str] = []

    def upsert_topic_cluster_evbusu(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumEventBusSubscriberTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in event_bus_subscriber."""
        cur_evbusu_topic__rec = CurriculumEventBusSubscriberTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_evbusu_stage=stage,
            unit_hours_evbusu=float(value),
        )
        self._cur_evbusu_topic__registry[rec_id] = cur_evbusu_topic__rec
        self._cur_evbusu_topic__audit.append(f"CUR:evbusu:TopicCluster:{rec_id}={value:.2f}")
        return cur_evbusu_topic__rec

    def quantiles_topic_cluster_band(self, cur_evbusu_topic__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TopicCluster unit_hours."""
        if not cur_evbusu_topic__values:
            return {"entity": "TopicCluster", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_evbusu_topic__sorted = sorted(round(v * self.CUR_TOPIC_CLUSTER_FACTOR + 4.2, 4) for v in cur_evbusu_topic__values)
        cur_evbusu_topic__k = len(cur_evbusu_topic__sorted) - 1
        cur_evbusu_topic__p25 = cur_evbusu_topic__sorted[int(0.25 * cur_evbusu_topic__k)]
        cur_evbusu_topic__p50 = cur_evbusu_topic__sorted[int(0.50 * cur_evbusu_topic__k)]
        cur_evbusu_topic__p90 = cur_evbusu_topic__sorted[int(0.90 * cur_evbusu_topic__k)]
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "p25": cur_evbusu_topic__p25,
            "p50": cur_evbusu_topic__p50,
            "p90": cur_evbusu_topic__p90,
        }

    def filter_topic_cluster_above_evbusu(self, min_unit_hours: float = 28.0) -> List[CurriculumEventBusSubscriberTopicClusterRecord]:
        """Return TopicCluster records in event_bus_subscriber where unit_hours_evbusu >= threshold."""
        return [r for r in self._cur_evbusu_topic__registry.values() if r.unit_hours_evbusu >= min_unit_hours]

    def export_topic_cluster_snapshot_evbusu(self) -> str:
        """Serialize TopicCluster event_bus_subscriber registry state as JSON snapshot."""
        cur_evbusu_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_evbusu_stage,
                "unit_hours": r.unit_hours_evbusu,
                "score": r.compute_topic_cluster_score_evbusu(),
            }
            for r in self._cur_evbusu_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "event_bus_subscriber", "entity": "TopicCluster", "rows": cur_evbusu_topic__rows}, indent=2)

@dataclass
class CurriculumEventBusSubscriberCreditWeightRecord:
    """Domain Event Bus Subscriber record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_evbusu_stage: str = "STRUCTURED"
    depth_level_evbusu: float = 25.1
    cur_evbusu_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "evbusu", "credit_weight"])
    cur_evbusu_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_evbusu(self, weight: float = 1.24) -> float:
        """Evaluate evbusu weighted depth_level score for CreditWeight."""
        cur_evbusu_credit_raw = (self.depth_level_evbusu * weight) + 0.1
        cur_evbusu_credit_clamped = max(25.0, min(89.0, cur_evbusu_credit_raw))
        return round(cur_evbusu_credit_clamped, 4)

    def validate_credit_weight_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight event_bus_subscriber invariants and depth_level bounds [25.0, 89.0]."""
        cur_evbusu_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_evbusu_credit_issues.append("CUR-evbusu-06: missing credit_weight_id")
        if self.depth_level_evbusu < 25.0 or self.depth_level_evbusu > 89.0:
            cur_evbusu_credit_issues.append(f"CUR-evbusu-06: depth_level={self.depth_level_evbusu} outside [25.0, 89.0]")
        if self.curriculum_evbusu_stage not in CUR_EVENT_BUS_SUBSCRIBER_STATES:
            cur_evbusu_credit_issues.append(f"CUR-evbusu-06: invalid stage {self.curriculum_evbusu_stage}")
        return len(cur_evbusu_credit_issues) == 0, cur_evbusu_credit_issues


class CurriculumEventBusSubscriberCreditWeightProcessor:
    """Domain Event Bus Subscriber processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 89
    CUR_CREDIT_WEIGHT_FACTOR = 1.24

    def __init__(self):
        self._cur_evbusu_credit_registry: Dict[str, CurriculumEventBusSubscriberCreditWeightRecord] = {}
        self._cur_evbusu_credit_audit: List[str] = []

    def upsert_credit_weight_evbusu(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumEventBusSubscriberCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in event_bus_subscriber."""
        cur_evbusu_credit_rec = CurriculumEventBusSubscriberCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_evbusu_stage=stage,
            depth_level_evbusu=float(value),
        )
        self._cur_evbusu_credit_registry[rec_id] = cur_evbusu_credit_rec
        self._cur_evbusu_credit_audit.append(f"CUR:evbusu:CreditWeight:{rec_id}={value:.2f}")
        return cur_evbusu_credit_rec

    def audit_credit_weight_drift(self, cur_evbusu_credit_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CreditWeight threshold drift and integrity digest."""
        cur_evbusu_credit_breaches = [x for x in cur_evbusu_credit_obs if x < 25.0 or x > 89.0]
        cur_evbusu_credit_digest_src = f"CUR:evbusu:CreditWeight:{len(cur_evbusu_credit_obs)}:{len(cur_evbusu_credit_breaches)}"
        cur_evbusu_credit_digest = hashlib.sha256(cur_evbusu_credit_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_evbusu_credit_ratio = round(len(cur_evbusu_credit_breaches) / float(len(cur_evbusu_credit_obs)), 4) if cur_evbusu_credit_obs else 0.0
        return {
            "entity": "CreditWeight",
            "total": len(cur_evbusu_credit_obs),
            "breaches": len(cur_evbusu_credit_breaches),
            "breach_ratio": cur_evbusu_credit_ratio,
            "digest": cur_evbusu_credit_digest,
        }

    def filter_credit_weight_above_evbusu(self, min_depth_level: float = 42.5) -> List[CurriculumEventBusSubscriberCreditWeightRecord]:
        """Return CreditWeight records in event_bus_subscriber where depth_level_evbusu >= threshold."""
        return [r for r in self._cur_evbusu_credit_registry.values() if r.depth_level_evbusu >= min_depth_level]

    def export_credit_weight_snapshot_evbusu(self) -> str:
        """Serialize CreditWeight event_bus_subscriber registry state as JSON snapshot."""
        cur_evbusu_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_evbusu_stage,
                "depth_level": r.depth_level_evbusu,
                "score": r.compute_credit_weight_score_evbusu(),
            }
            for r in self._cur_evbusu_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "event_bus_subscriber", "entity": "CreditWeight", "rows": cur_evbusu_credit_rows}, indent=2)
