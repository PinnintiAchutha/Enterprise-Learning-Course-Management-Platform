"""Enterprise LMS Curriculum: Alert & Notification Dispatcher.

Domain Code: CUR | Module: curriculum.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
CUR_NOTIFICATION_DISPATCHER_SEED = 292
CUR_NOTIFICATION_DISPATCHER_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_NOTIFICATION_DISPATCHER_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumNotificationDispatcherDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.67
    depth_level: float = 2.1
    coverage_ratio: float = 32.0
    sequence_gap: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_notification_dispatcher_292"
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

class CurriculumNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Curriculum (CUR)."""

    def __init__(self, capacity: int = 392):
        self.capacity = capacity
        self._curriculum_notification_dispatcher_items: Dict[str, CurriculumNotificationDispatcherDescriptor] = {}
        self._curriculum_notification_dispatcher_events: List[str] = []

    def register_module_tree_cur(self, item: CurriculumNotificationDispatcherDescriptor) -> CurriculumNotificationDispatcherDescriptor:
        """Register ModuleTree descriptor inside Curriculum notification_dispatcher."""
        uid = item.curriculum_uid
        self._curriculum_notification_dispatcher_items[uid] = item
        self._curriculum_notification_dispatcher_events.append(f"CUR:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_lesson_sequence_cur(self) -> Dict[str, Any]:
        """Summarize unit_hours and depth_level across registered LessonSequence records."""
        items = list(self._curriculum_notification_dispatcher_items.values())
        if not items:
            return {"domain": "curriculum", "archetype": "notification_dispatcher", "count": 0, "unit_hours_avg": 0.0}
        avg_m0 = sum(getattr(it, "unit_hours", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "depth_level", 0.0) for it in items) / len(items)
        return {
            "domain": "curriculum",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "unit_hours_avg": round(avg_m0, 4),
            "depth_level_avg": round(avg_m1, 4),
        }

@dataclass
class CurriculumNotificationDispatcherModuleTreeRecord:
    """Alert & Notification Dispatcher record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_nodi_stage: str = "OUTLINED"
    unit_hours_nodi: float = 21.0
    cur_nodi_module_tags: List[str] = field(default_factory=lambda: ["CUR", "nodi", "module_tree"])
    cur_nodi_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_nodi(self, weight: float = 1.37) -> float:
        """Evaluate nodi weighted unit_hours score for ModuleTree."""
        cur_nodi_module_raw = (self.unit_hours_nodi * weight) + 3.0
        cur_nodi_module_clamped = max(18.0, min(192.0, cur_nodi_module_raw))
        return round(cur_nodi_module_clamped, 4)

    def validate_module_tree_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree notification_dispatcher invariants and unit_hours bounds [18.0, 192.0]."""
        cur_nodi_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_nodi_module_issues.append("CUR-nodi-01: missing module_tree_id")
        if self.unit_hours_nodi < 18.0 or self.unit_hours_nodi > 192.0:
            cur_nodi_module_issues.append(f"CUR-nodi-01: unit_hours={self.unit_hours_nodi} outside [18.0, 192.0]")
        if self.curriculum_nodi_stage not in CUR_NOTIFICATION_DISPATCHER_STATES:
            cur_nodi_module_issues.append(f"CUR-nodi-01: invalid stage {self.curriculum_nodi_stage}")
        return len(cur_nodi_module_issues) == 0, cur_nodi_module_issues


class CurriculumNotificationDispatcherModuleTreeProcessor:
    """Alert & Notification Dispatcher processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 192
    CUR_MODULE_TREE_FACTOR = 1.37

    def __init__(self):
        self._cur_nodi_module_registry: Dict[str, CurriculumNotificationDispatcherModuleTreeRecord] = {}
        self._cur_nodi_module_audit: List[str] = []

    def upsert_module_tree_nodi(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumNotificationDispatcherModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in notification_dispatcher."""
        cur_nodi_module_rec = CurriculumNotificationDispatcherModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_nodi_stage=stage,
            unit_hours_nodi=float(value),
        )
        self._cur_nodi_module_registry[rec_id] = cur_nodi_module_rec
        self._cur_nodi_module_audit.append(f"CUR:nodi:ModuleTree:{rec_id}={value:.2f}")
        return cur_nodi_module_rec

    def quantiles_module_tree_band(self, cur_nodi_module_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ModuleTree unit_hours."""
        if not cur_nodi_module_values:
            return {"entity": "ModuleTree", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_nodi_module_sorted = sorted(round(v * self.CUR_MODULE_TREE_FACTOR + 3.0, 4) for v in cur_nodi_module_values)
        cur_nodi_module_k = len(cur_nodi_module_sorted) - 1
        cur_nodi_module_p25 = cur_nodi_module_sorted[int(0.25 * cur_nodi_module_k)]
        cur_nodi_module_p50 = cur_nodi_module_sorted[int(0.50 * cur_nodi_module_k)]
        cur_nodi_module_p90 = cur_nodi_module_sorted[int(0.90 * cur_nodi_module_k)]
        return {
            "entity": "ModuleTree",
            "metric": "unit_hours",
            "p25": cur_nodi_module_p25,
            "p50": cur_nodi_module_p50,
            "p90": cur_nodi_module_p90,
        }

    def filter_module_tree_above_nodi(self, min_unit_hours: float = 18.0) -> List[CurriculumNotificationDispatcherModuleTreeRecord]:
        """Return ModuleTree records in notification_dispatcher where unit_hours_nodi >= threshold."""
        return [r for r in self._cur_nodi_module_registry.values() if r.unit_hours_nodi >= min_unit_hours]

    def export_module_tree_snapshot_nodi(self) -> str:
        """Serialize ModuleTree notification_dispatcher registry state as JSON snapshot."""
        cur_nodi_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_nodi_stage,
                "unit_hours": r.unit_hours_nodi,
                "score": r.compute_module_tree_score_nodi(),
            }
            for r in self._cur_nodi_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "notification_dispatcher", "entity": "ModuleTree", "rows": cur_nodi_module_rows}, indent=2)

@dataclass
class CurriculumNotificationDispatcherLessonSequenceRecord:
    """Alert & Notification Dispatcher record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_nodi_stage: str = "STRUCTURED"
    depth_level_nodi: float = 8.0
    cur_nodi_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "nodi", "lesson_sequence"])
    cur_nodi_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_nodi(self, weight: float = 1.54) -> float:
        """Evaluate nodi weighted depth_level score for LessonSequence."""
        cur_nodi_lesson_raw = (self.depth_level_nodi * weight) + 4.0
        cur_nodi_lesson_clamped = max(4.0, min(71.0, cur_nodi_lesson_raw))
        return round(cur_nodi_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence notification_dispatcher invariants and depth_level bounds [4.0, 71.0]."""
        cur_nodi_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_nodi_lesson_issues.append("CUR-nodi-02: missing lesson_sequence_id")
        if self.depth_level_nodi < 4.0 or self.depth_level_nodi > 71.0:
            cur_nodi_lesson_issues.append(f"CUR-nodi-02: depth_level={self.depth_level_nodi} outside [4.0, 71.0]")
        if self.curriculum_nodi_stage not in CUR_NOTIFICATION_DISPATCHER_STATES:
            cur_nodi_lesson_issues.append(f"CUR-nodi-02: invalid stage {self.curriculum_nodi_stage}")
        return len(cur_nodi_lesson_issues) == 0, cur_nodi_lesson_issues


class CurriculumNotificationDispatcherLessonSequenceProcessor:
    """Alert & Notification Dispatcher processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 71
    CUR_LESSON_SEQUENCE_FACTOR = 1.54

    def __init__(self):
        self._cur_nodi_lesson_registry: Dict[str, CurriculumNotificationDispatcherLessonSequenceRecord] = {}
        self._cur_nodi_lesson_audit: List[str] = []

    def upsert_lesson_sequence_nodi(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumNotificationDispatcherLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in notification_dispatcher."""
        cur_nodi_lesson_rec = CurriculumNotificationDispatcherLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_nodi_stage=stage,
            depth_level_nodi=float(value),
        )
        self._cur_nodi_lesson_registry[rec_id] = cur_nodi_lesson_rec
        self._cur_nodi_lesson_audit.append(f"CUR:nodi:LessonSequence:{rec_id}={value:.2f}")
        return cur_nodi_lesson_rec

    def audit_lesson_sequence_drift(self, cur_nodi_lesson_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LessonSequence threshold drift and integrity digest."""
        cur_nodi_lesson_breaches = [x for x in cur_nodi_lesson_obs if x < 4.0 or x > 71.0]
        cur_nodi_lesson_digest_src = f"CUR:nodi:LessonSequence:{len(cur_nodi_lesson_obs)}:{len(cur_nodi_lesson_breaches)}"
        cur_nodi_lesson_digest = hashlib.sha256(cur_nodi_lesson_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_nodi_lesson_ratio = round(len(cur_nodi_lesson_breaches) / float(len(cur_nodi_lesson_obs)), 4) if cur_nodi_lesson_obs else 0.0
        return {
            "entity": "LessonSequence",
            "total": len(cur_nodi_lesson_obs),
            "breaches": len(cur_nodi_lesson_breaches),
            "breach_ratio": cur_nodi_lesson_ratio,
            "digest": cur_nodi_lesson_digest,
        }

    def filter_lesson_sequence_above_nodi(self, min_depth_level: float = 7.5) -> List[CurriculumNotificationDispatcherLessonSequenceRecord]:
        """Return LessonSequence records in notification_dispatcher where depth_level_nodi >= threshold."""
        return [r for r in self._cur_nodi_lesson_registry.values() if r.depth_level_nodi >= min_depth_level]

    def export_lesson_sequence_snapshot_nodi(self) -> str:
        """Serialize LessonSequence notification_dispatcher registry state as JSON snapshot."""
        cur_nodi_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_nodi_stage,
                "depth_level": r.depth_level_nodi,
                "score": r.compute_lesson_sequence_score_nodi(),
            }
            for r in self._cur_nodi_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "notification_dispatcher", "entity": "LessonSequence", "rows": cur_nodi_lesson_rows}, indent=2)

@dataclass
class CurriculumNotificationDispatcherObjectiveMapRecord:
    """Alert & Notification Dispatcher record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_nodi_stage: str = "VALIDATED"
    coverage_ratio_nodi: float = 15.3
    cur_nodi_object_tags: List[str] = field(default_factory=lambda: ["CUR", "nodi", "objective_map"])
    cur_nodi_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_nodi(self, weight: float = 1.71) -> float:
        """Evaluate nodi weighted coverage_ratio score for ObjectiveMap."""
        cur_nodi_object_raw = (self.coverage_ratio_nodi * weight) + 0.3
        cur_nodi_object_clamped = max(15.0, min(100.0, cur_nodi_object_raw))
        return round(cur_nodi_object_clamped, 4)

    def validate_objective_map_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap notification_dispatcher invariants and coverage_ratio bounds [15.0, 100.0]."""
        cur_nodi_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_nodi_object_issues.append("CUR-nodi-03: missing objective_map_id")
        if self.coverage_ratio_nodi < 15.0 or self.coverage_ratio_nodi > 100.0:
            cur_nodi_object_issues.append(f"CUR-nodi-03: coverage_ratio={self.coverage_ratio_nodi} outside [15.0, 100.0]")
        if self.curriculum_nodi_stage not in CUR_NOTIFICATION_DISPATCHER_STATES:
            cur_nodi_object_issues.append(f"CUR-nodi-03: invalid stage {self.curriculum_nodi_stage}")
        return len(cur_nodi_object_issues) == 0, cur_nodi_object_issues


class CurriculumNotificationDispatcherObjectiveMapProcessor:
    """Alert & Notification Dispatcher processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 100
    CUR_OBJECTIVE_MAP_FACTOR = 1.71

    def __init__(self):
        self._cur_nodi_object_registry: Dict[str, CurriculumNotificationDispatcherObjectiveMapRecord] = {}
        self._cur_nodi_object_audit: List[str] = []

    def upsert_objective_map_nodi(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumNotificationDispatcherObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in notification_dispatcher."""
        cur_nodi_object_rec = CurriculumNotificationDispatcherObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_nodi_stage=stage,
            coverage_ratio_nodi=float(value),
        )
        self._cur_nodi_object_registry[rec_id] = cur_nodi_object_rec
        self._cur_nodi_object_audit.append(f"CUR:nodi:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_nodi_object_rec

    def entropy_objective_map_buckets(self, cur_nodi_object_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ObjectiveMap."""
        if not cur_nodi_object_points:
            return {"entity": "ObjectiveMap", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        cur_nodi_object_lo, cur_nodi_object_hi = min(cur_nodi_object_points), max(cur_nodi_object_points)
        cur_nodi_object_span = (cur_nodi_object_hi - cur_nodi_object_lo) or 1.0
        cur_nodi_object_hist = [0] * bins
        for cur_nodi_object_p in cur_nodi_object_points:
            cur_nodi_object_bi = min(bins - 1, int(((cur_nodi_object_p - cur_nodi_object_lo) / cur_nodi_object_span) * bins))
            cur_nodi_object_hist[cur_nodi_object_bi] += 1
        cur_nodi_object_tot = float(len(cur_nodi_object_points))
        cur_nodi_object_ent = -sum((c / cur_nodi_object_tot) * math.log2(c / cur_nodi_object_tot) for c in cur_nodi_object_hist if c > 0)
        return {
            "entity": "ObjectiveMap",
            "bins": cur_nodi_object_hist,
            "entropy": round(cur_nodi_object_ent, 4),
        }

    def filter_objective_map_above_nodi(self, min_coverage_ratio: float = 22.0) -> List[CurriculumNotificationDispatcherObjectiveMapRecord]:
        """Return ObjectiveMap records in notification_dispatcher where coverage_ratio_nodi >= threshold."""
        return [r for r in self._cur_nodi_object_registry.values() if r.coverage_ratio_nodi >= min_coverage_ratio]

    def export_objective_map_snapshot_nodi(self) -> str:
        """Serialize ObjectiveMap notification_dispatcher registry state as JSON snapshot."""
        cur_nodi_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_nodi_stage,
                "coverage_ratio": r.coverage_ratio_nodi,
                "score": r.compute_objective_map_score_nodi(),
            }
            for r in self._cur_nodi_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "notification_dispatcher", "entity": "ObjectiveMap", "rows": cur_nodi_object_rows}, indent=2)

@dataclass
class CurriculumNotificationDispatcherPacingGuideRecord:
    """Alert & Notification Dispatcher record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_nodi_stage: str = "ACTIVE"
    sequence_gap_nodi: float = 2.3
    cur_nodi_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "nodi", "pacing_guide"])
    cur_nodi_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_nodi(self, weight: float = 1.03) -> float:
        """Evaluate nodi weighted sequence_gap score for PacingGuide."""
        cur_nodi_pacing_raw = (self.sequence_gap_nodi * weight) + 1.3
        cur_nodi_pacing_clamped = max(1.0, min(129.0, cur_nodi_pacing_raw))
        return round(cur_nodi_pacing_clamped, 4)

    def validate_pacing_guide_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide notification_dispatcher invariants and sequence_gap bounds [1.0, 129.0]."""
        cur_nodi_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_nodi_pacing_issues.append("CUR-nodi-04: missing pacing_guide_id")
        if self.sequence_gap_nodi < 1.0 or self.sequence_gap_nodi > 129.0:
            cur_nodi_pacing_issues.append(f"CUR-nodi-04: sequence_gap={self.sequence_gap_nodi} outside [1.0, 129.0]")
        if self.curriculum_nodi_stage not in CUR_NOTIFICATION_DISPATCHER_STATES:
            cur_nodi_pacing_issues.append(f"CUR-nodi-04: invalid stage {self.curriculum_nodi_stage}")
        return len(cur_nodi_pacing_issues) == 0, cur_nodi_pacing_issues


class CurriculumNotificationDispatcherPacingGuideProcessor:
    """Alert & Notification Dispatcher processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 129
    CUR_PACING_GUIDE_FACTOR = 1.03

    def __init__(self):
        self._cur_nodi_pacing_registry: Dict[str, CurriculumNotificationDispatcherPacingGuideRecord] = {}
        self._cur_nodi_pacing_audit: List[str] = []

    def upsert_pacing_guide_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumNotificationDispatcherPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in notification_dispatcher."""
        cur_nodi_pacing_rec = CurriculumNotificationDispatcherPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_nodi_stage=stage,
            sequence_gap_nodi=float(value),
        )
        self._cur_nodi_pacing_registry[rec_id] = cur_nodi_pacing_rec
        self._cur_nodi_pacing_audit.append(f"CUR:nodi:PacingGuide:{rec_id}={value:.2f}")
        return cur_nodi_pacing_rec

    def evaluate_pacing_guide_cohort(self, cur_nodi_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingGuide cohort dispersion and z-score outlier count."""
        if not cur_nodi_pacing_samples:
            return {"entity": "PacingGuide", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        cur_nodi_pacing_scaled = [round((v * self.CUR_PACING_GUIDE_FACTOR) + 1.3, 4) for v in cur_nodi_pacing_samples]
        cur_nodi_pacing_n = len(cur_nodi_pacing_scaled)
        cur_nodi_pacing_mean = sum(cur_nodi_pacing_scaled) / float(cur_nodi_pacing_n)
        cur_nodi_pacing_var = sum((x - cur_nodi_pacing_mean) ** 2 for x in cur_nodi_pacing_scaled) / float(cur_nodi_pacing_n)
        cur_nodi_pacing_std = math.sqrt(cur_nodi_pacing_var) or 1e-6
        cur_nodi_pacing_outliers = sum(1 for x in cur_nodi_pacing_scaled if abs(x - cur_nodi_pacing_mean) > 2.0 * cur_nodi_pacing_std)
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "count": cur_nodi_pacing_n,
            "mean": round(cur_nodi_pacing_mean, 4),
            "std_dev": round(cur_nodi_pacing_std, 4),
            "outliers": cur_nodi_pacing_outliers,
        }

    def filter_pacing_guide_above_nodi(self, min_sequence_gap: float = 11.5) -> List[CurriculumNotificationDispatcherPacingGuideRecord]:
        """Return PacingGuide records in notification_dispatcher where sequence_gap_nodi >= threshold."""
        return [r for r in self._cur_nodi_pacing_registry.values() if r.sequence_gap_nodi >= min_sequence_gap]

    def export_pacing_guide_snapshot_nodi(self) -> str:
        """Serialize PacingGuide notification_dispatcher registry state as JSON snapshot."""
        cur_nodi_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_nodi_stage,
                "sequence_gap": r.sequence_gap_nodi,
                "score": r.compute_pacing_guide_score_nodi(),
            }
            for r in self._cur_nodi_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "notification_dispatcher", "entity": "PacingGuide", "rows": cur_nodi_pacing_rows}, indent=2)

@dataclass
class CurriculumNotificationDispatcherTopicClusterRecord:
    """Alert & Notification Dispatcher record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_nodi_stage: str = "OUTLINED"
    unit_hours_nodi: float = 14.3
    cur_nodi_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "nodi", "topic_cluster"])
    cur_nodi_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_nodi(self, weight: float = 1.2) -> float:
        """Evaluate nodi weighted unit_hours score for TopicCluster."""
        cur_nodi_topic__raw = (self.unit_hours_nodi * weight) + 2.3
        cur_nodi_topic__clamped = max(12.0, min(158.0, cur_nodi_topic__raw))
        return round(cur_nodi_topic__clamped, 4)

    def validate_topic_cluster_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster notification_dispatcher invariants and unit_hours bounds [12.0, 158.0]."""
        cur_nodi_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_nodi_topic__issues.append("CUR-nodi-05: missing topic_cluster_id")
        if self.unit_hours_nodi < 12.0 or self.unit_hours_nodi > 158.0:
            cur_nodi_topic__issues.append(f"CUR-nodi-05: unit_hours={self.unit_hours_nodi} outside [12.0, 158.0]")
        if self.curriculum_nodi_stage not in CUR_NOTIFICATION_DISPATCHER_STATES:
            cur_nodi_topic__issues.append(f"CUR-nodi-05: invalid stage {self.curriculum_nodi_stage}")
        return len(cur_nodi_topic__issues) == 0, cur_nodi_topic__issues


class CurriculumNotificationDispatcherTopicClusterProcessor:
    """Alert & Notification Dispatcher processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 158
    CUR_TOPIC_CLUSTER_FACTOR = 1.2

    def __init__(self):
        self._cur_nodi_topic__registry: Dict[str, CurriculumNotificationDispatcherTopicClusterRecord] = {}
        self._cur_nodi_topic__audit: List[str] = []

    def upsert_topic_cluster_nodi(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumNotificationDispatcherTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in notification_dispatcher."""
        cur_nodi_topic__rec = CurriculumNotificationDispatcherTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_nodi_stage=stage,
            unit_hours_nodi=float(value),
        )
        self._cur_nodi_topic__registry[rec_id] = cur_nodi_topic__rec
        self._cur_nodi_topic__audit.append(f"CUR:nodi:TopicCluster:{rec_id}={value:.2f}")
        return cur_nodi_topic__rec

    def smooth_topic_cluster_series(self, cur_nodi_topic__series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over TopicCluster unit_hours time series."""
        if not cur_nodi_topic__series:
            return {"entity": "TopicCluster", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        cur_nodi_topic__ema = cur_nodi_topic__series[0] * self.CUR_TOPIC_CLUSTER_FACTOR
        cur_nodi_topic__prev = cur_nodi_topic__ema
        for cur_nodi_topic__pt in cur_nodi_topic__series[1:]:
            cur_nodi_topic__prev = cur_nodi_topic__ema
            cur_nodi_topic__adj = (cur_nodi_topic__pt * self.CUR_TOPIC_CLUSTER_FACTOR) + 2.3
            cur_nodi_topic__ema = (alpha * cur_nodi_topic__adj) + ((1.0 - alpha) * cur_nodi_topic__ema)
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "ema": round(cur_nodi_topic__ema, 4),
            "slope": round(cur_nodi_topic__ema - cur_nodi_topic__prev, 4),
        }

    def filter_topic_cluster_above_nodi(self, min_unit_hours: float = 26.0) -> List[CurriculumNotificationDispatcherTopicClusterRecord]:
        """Return TopicCluster records in notification_dispatcher where unit_hours_nodi >= threshold."""
        return [r for r in self._cur_nodi_topic__registry.values() if r.unit_hours_nodi >= min_unit_hours]

    def export_topic_cluster_snapshot_nodi(self) -> str:
        """Serialize TopicCluster notification_dispatcher registry state as JSON snapshot."""
        cur_nodi_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_nodi_stage,
                "unit_hours": r.unit_hours_nodi,
                "score": r.compute_topic_cluster_score_nodi(),
            }
            for r in self._cur_nodi_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "notification_dispatcher", "entity": "TopicCluster", "rows": cur_nodi_topic__rows}, indent=2)

@dataclass
class CurriculumNotificationDispatcherCreditWeightRecord:
    """Alert & Notification Dispatcher record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_nodi_stage: str = "STRUCTURED"
    depth_level_nodi: float = 26.3
    cur_nodi_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "nodi", "credit_weight"])
    cur_nodi_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_nodi(self, weight: float = 1.37) -> float:
        """Evaluate nodi weighted depth_level score for CreditWeight."""
        cur_nodi_credit_raw = (self.depth_level_nodi * weight) + 3.3
        cur_nodi_credit_clamped = max(23.0, min(187.0, cur_nodi_credit_raw))
        return round(cur_nodi_credit_clamped, 4)

    def validate_credit_weight_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight notification_dispatcher invariants and depth_level bounds [23.0, 187.0]."""
        cur_nodi_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_nodi_credit_issues.append("CUR-nodi-06: missing credit_weight_id")
        if self.depth_level_nodi < 23.0 or self.depth_level_nodi > 187.0:
            cur_nodi_credit_issues.append(f"CUR-nodi-06: depth_level={self.depth_level_nodi} outside [23.0, 187.0]")
        if self.curriculum_nodi_stage not in CUR_NOTIFICATION_DISPATCHER_STATES:
            cur_nodi_credit_issues.append(f"CUR-nodi-06: invalid stage {self.curriculum_nodi_stage}")
        return len(cur_nodi_credit_issues) == 0, cur_nodi_credit_issues


class CurriculumNotificationDispatcherCreditWeightProcessor:
    """Alert & Notification Dispatcher processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 187
    CUR_CREDIT_WEIGHT_FACTOR = 1.37

    def __init__(self):
        self._cur_nodi_credit_registry: Dict[str, CurriculumNotificationDispatcherCreditWeightRecord] = {}
        self._cur_nodi_credit_audit: List[str] = []

    def upsert_credit_weight_nodi(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumNotificationDispatcherCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in notification_dispatcher."""
        cur_nodi_credit_rec = CurriculumNotificationDispatcherCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_nodi_stage=stage,
            depth_level_nodi=float(value),
        )
        self._cur_nodi_credit_registry[rec_id] = cur_nodi_credit_rec
        self._cur_nodi_credit_audit.append(f"CUR:nodi:CreditWeight:{rec_id}={value:.2f}")
        return cur_nodi_credit_rec

    def quantiles_credit_weight_band(self, cur_nodi_credit_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CreditWeight depth_level."""
        if not cur_nodi_credit_values:
            return {"entity": "CreditWeight", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_nodi_credit_sorted = sorted(round(v * self.CUR_CREDIT_WEIGHT_FACTOR + 3.3, 4) for v in cur_nodi_credit_values)
        cur_nodi_credit_k = len(cur_nodi_credit_sorted) - 1
        cur_nodi_credit_p25 = cur_nodi_credit_sorted[int(0.25 * cur_nodi_credit_k)]
        cur_nodi_credit_p50 = cur_nodi_credit_sorted[int(0.50 * cur_nodi_credit_k)]
        cur_nodi_credit_p90 = cur_nodi_credit_sorted[int(0.90 * cur_nodi_credit_k)]
        return {
            "entity": "CreditWeight",
            "metric": "depth_level",
            "p25": cur_nodi_credit_p25,
            "p50": cur_nodi_credit_p50,
            "p90": cur_nodi_credit_p90,
        }

    def filter_credit_weight_above_nodi(self, min_depth_level: float = 40.5) -> List[CurriculumNotificationDispatcherCreditWeightRecord]:
        """Return CreditWeight records in notification_dispatcher where depth_level_nodi >= threshold."""
        return [r for r in self._cur_nodi_credit_registry.values() if r.depth_level_nodi >= min_depth_level]

    def export_credit_weight_snapshot_nodi(self) -> str:
        """Serialize CreditWeight notification_dispatcher registry state as JSON snapshot."""
        cur_nodi_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_nodi_stage,
                "depth_level": r.depth_level_nodi,
                "score": r.compute_credit_weight_score_nodi(),
            }
            for r in self._cur_nodi_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "notification_dispatcher", "entity": "CreditWeight", "rows": cur_nodi_credit_rows}, indent=2)
