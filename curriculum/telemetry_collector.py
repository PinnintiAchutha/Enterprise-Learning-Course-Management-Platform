"""Enterprise LMS Curriculum: Performance Telemetry Collector.

Domain Code: CUR | Module: curriculum.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
CUR_TELEMETRY_COLLECTOR_SEED = 257
CUR_TELEMETRY_COLLECTOR_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_TELEMETRY_COLLECTOR_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumTelemetryCollectorDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.32
    depth_level: float = 1.85
    coverage_ratio: float = 87.0
    sequence_gap: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_telemetry_collector_257"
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

class CurriculumTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Curriculum (CUR)."""

    def __init__(self, window_limit: int = 457):
        self.window_limit = window_limit
        self._curriculum_samples: Dict[str, List[float]] = defaultdict(list)
        self._curriculum_counters: Dict[str, int] = defaultdict(int)

    def record_module_tree_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._curriculum_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._curriculum_counters[operation] += 1

    def percentiles_lesson_sequence(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for LessonSequence."""
        vals = sorted(self._curriculum_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class CurriculumTelemetryCollectorModuleTreeRecord:
    """Performance Telemetry Collector record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_teco_stage: str = "OUTLINED"
    unit_hours_teco: float = 9.9
    cur_teco_module_tags: List[str] = field(default_factory=lambda: ["CUR", "teco", "module_tree"])
    cur_teco_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_teco(self, weight: float = 1.02) -> float:
        """Evaluate teco weighted unit_hours score for ModuleTree."""
        cur_teco_module_raw = (self.unit_hours_teco * weight) + 1.9
        cur_teco_module_clamped = max(8.0, min(157.0, cur_teco_module_raw))
        return round(cur_teco_module_clamped, 4)

    def validate_module_tree_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree telemetry_collector invariants and unit_hours bounds [8.0, 157.0]."""
        cur_teco_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_teco_module_issues.append("CUR-teco-01: missing module_tree_id")
        if self.unit_hours_teco < 8.0 or self.unit_hours_teco > 157.0:
            cur_teco_module_issues.append(f"CUR-teco-01: unit_hours={self.unit_hours_teco} outside [8.0, 157.0]")
        if self.curriculum_teco_stage not in CUR_TELEMETRY_COLLECTOR_STATES:
            cur_teco_module_issues.append(f"CUR-teco-01: invalid stage {self.curriculum_teco_stage}")
        return len(cur_teco_module_issues) == 0, cur_teco_module_issues


class CurriculumTelemetryCollectorModuleTreeProcessor:
    """Performance Telemetry Collector processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 157
    CUR_MODULE_TREE_FACTOR = 1.02

    def __init__(self):
        self._cur_teco_module_registry: Dict[str, CurriculumTelemetryCollectorModuleTreeRecord] = {}
        self._cur_teco_module_audit: List[str] = []

    def upsert_module_tree_teco(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumTelemetryCollectorModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in telemetry_collector."""
        cur_teco_module_rec = CurriculumTelemetryCollectorModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_teco_stage=stage,
            unit_hours_teco=float(value),
        )
        self._cur_teco_module_registry[rec_id] = cur_teco_module_rec
        self._cur_teco_module_audit.append(f"CUR:teco:ModuleTree:{rec_id}={value:.2f}")
        return cur_teco_module_rec

    def quantiles_module_tree_band(self, cur_teco_module_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ModuleTree unit_hours."""
        if not cur_teco_module_values:
            return {"entity": "ModuleTree", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_teco_module_sorted = sorted(round(v * self.CUR_MODULE_TREE_FACTOR + 1.9, 4) for v in cur_teco_module_values)
        cur_teco_module_k = len(cur_teco_module_sorted) - 1
        cur_teco_module_p25 = cur_teco_module_sorted[int(0.25 * cur_teco_module_k)]
        cur_teco_module_p50 = cur_teco_module_sorted[int(0.50 * cur_teco_module_k)]
        cur_teco_module_p90 = cur_teco_module_sorted[int(0.90 * cur_teco_module_k)]
        return {
            "entity": "ModuleTree",
            "metric": "unit_hours",
            "p25": cur_teco_module_p25,
            "p50": cur_teco_module_p50,
            "p90": cur_teco_module_p90,
        }

    def filter_module_tree_above_teco(self, min_unit_hours: float = 8.0) -> List[CurriculumTelemetryCollectorModuleTreeRecord]:
        """Return ModuleTree records in telemetry_collector where unit_hours_teco >= threshold."""
        return [r for r in self._cur_teco_module_registry.values() if r.unit_hours_teco >= min_unit_hours]

    def export_module_tree_snapshot_teco(self) -> str:
        """Serialize ModuleTree telemetry_collector registry state as JSON snapshot."""
        cur_teco_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_teco_stage,
                "unit_hours": r.unit_hours_teco,
                "score": r.compute_module_tree_score_teco(),
            }
            for r in self._cur_teco_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "telemetry_collector", "entity": "ModuleTree", "rows": cur_teco_module_rows}, indent=2)

@dataclass
class CurriculumTelemetryCollectorLessonSequenceRecord:
    """Performance Telemetry Collector record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_teco_stage: str = "STRUCTURED"
    depth_level_teco: float = 23.1
    cur_teco_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "teco", "lesson_sequence"])
    cur_teco_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_teco(self, weight: float = 1.19) -> float:
        """Evaluate teco weighted depth_level score for LessonSequence."""
        cur_teco_lesson_raw = (self.depth_level_teco * weight) + 4.1
        cur_teco_lesson_clamped = max(19.0, min(186.0, cur_teco_lesson_raw))
        return round(cur_teco_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence telemetry_collector invariants and depth_level bounds [19.0, 186.0]."""
        cur_teco_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_teco_lesson_issues.append("CUR-teco-02: missing lesson_sequence_id")
        if self.depth_level_teco < 19.0 or self.depth_level_teco > 186.0:
            cur_teco_lesson_issues.append(f"CUR-teco-02: depth_level={self.depth_level_teco} outside [19.0, 186.0]")
        if self.curriculum_teco_stage not in CUR_TELEMETRY_COLLECTOR_STATES:
            cur_teco_lesson_issues.append(f"CUR-teco-02: invalid stage {self.curriculum_teco_stage}")
        return len(cur_teco_lesson_issues) == 0, cur_teco_lesson_issues


class CurriculumTelemetryCollectorLessonSequenceProcessor:
    """Performance Telemetry Collector processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 186
    CUR_LESSON_SEQUENCE_FACTOR = 1.19

    def __init__(self):
        self._cur_teco_lesson_registry: Dict[str, CurriculumTelemetryCollectorLessonSequenceRecord] = {}
        self._cur_teco_lesson_audit: List[str] = []

    def upsert_lesson_sequence_teco(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumTelemetryCollectorLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in telemetry_collector."""
        cur_teco_lesson_rec = CurriculumTelemetryCollectorLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_teco_stage=stage,
            depth_level_teco=float(value),
        )
        self._cur_teco_lesson_registry[rec_id] = cur_teco_lesson_rec
        self._cur_teco_lesson_audit.append(f"CUR:teco:LessonSequence:{rec_id}={value:.2f}")
        return cur_teco_lesson_rec

    def audit_lesson_sequence_drift(self, cur_teco_lesson_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LessonSequence threshold drift and integrity digest."""
        cur_teco_lesson_breaches = [x for x in cur_teco_lesson_obs if x < 19.0 or x > 186.0]
        cur_teco_lesson_digest_src = f"CUR:teco:LessonSequence:{len(cur_teco_lesson_obs)}:{len(cur_teco_lesson_breaches)}"
        cur_teco_lesson_digest = hashlib.sha256(cur_teco_lesson_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_teco_lesson_ratio = round(len(cur_teco_lesson_breaches) / float(len(cur_teco_lesson_obs)), 4) if cur_teco_lesson_obs else 0.0
        return {
            "entity": "LessonSequence",
            "total": len(cur_teco_lesson_obs),
            "breaches": len(cur_teco_lesson_breaches),
            "breach_ratio": cur_teco_lesson_ratio,
            "digest": cur_teco_lesson_digest,
        }

    def filter_lesson_sequence_above_teco(self, min_depth_level: float = 22.5) -> List[CurriculumTelemetryCollectorLessonSequenceRecord]:
        """Return LessonSequence records in telemetry_collector where depth_level_teco >= threshold."""
        return [r for r in self._cur_teco_lesson_registry.values() if r.depth_level_teco >= min_depth_level]

    def export_lesson_sequence_snapshot_teco(self) -> str:
        """Serialize LessonSequence telemetry_collector registry state as JSON snapshot."""
        cur_teco_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_teco_stage,
                "depth_level": r.depth_level_teco,
                "score": r.compute_lesson_sequence_score_teco(),
            }
            for r in self._cur_teco_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "telemetry_collector", "entity": "LessonSequence", "rows": cur_teco_lesson_rows}, indent=2)

@dataclass
class CurriculumTelemetryCollectorObjectiveMapRecord:
    """Performance Telemetry Collector record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_teco_stage: str = "VALIDATED"
    coverage_ratio_teco: float = 6.6
    cur_teco_object_tags: List[str] = field(default_factory=lambda: ["CUR", "teco", "objective_map"])
    cur_teco_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_teco(self, weight: float = 1.36) -> float:
        """Evaluate teco weighted coverage_ratio score for ObjectiveMap."""
        cur_teco_object_raw = (self.coverage_ratio_teco * weight) + 1.6
        cur_teco_object_clamped = max(5.0, min(65.0, cur_teco_object_raw))
        return round(cur_teco_object_clamped, 4)

    def validate_objective_map_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap telemetry_collector invariants and coverage_ratio bounds [5.0, 65.0]."""
        cur_teco_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_teco_object_issues.append("CUR-teco-03: missing objective_map_id")
        if self.coverage_ratio_teco < 5.0 or self.coverage_ratio_teco > 65.0:
            cur_teco_object_issues.append(f"CUR-teco-03: coverage_ratio={self.coverage_ratio_teco} outside [5.0, 65.0]")
        if self.curriculum_teco_stage not in CUR_TELEMETRY_COLLECTOR_STATES:
            cur_teco_object_issues.append(f"CUR-teco-03: invalid stage {self.curriculum_teco_stage}")
        return len(cur_teco_object_issues) == 0, cur_teco_object_issues


class CurriculumTelemetryCollectorObjectiveMapProcessor:
    """Performance Telemetry Collector processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 65
    CUR_OBJECTIVE_MAP_FACTOR = 1.36

    def __init__(self):
        self._cur_teco_object_registry: Dict[str, CurriculumTelemetryCollectorObjectiveMapRecord] = {}
        self._cur_teco_object_audit: List[str] = []

    def upsert_objective_map_teco(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumTelemetryCollectorObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in telemetry_collector."""
        cur_teco_object_rec = CurriculumTelemetryCollectorObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_teco_stage=stage,
            coverage_ratio_teco=float(value),
        )
        self._cur_teco_object_registry[rec_id] = cur_teco_object_rec
        self._cur_teco_object_audit.append(f"CUR:teco:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_teco_object_rec

    def entropy_objective_map_buckets(self, cur_teco_object_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ObjectiveMap."""
        if not cur_teco_object_points:
            return {"entity": "ObjectiveMap", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        cur_teco_object_lo, cur_teco_object_hi = min(cur_teco_object_points), max(cur_teco_object_points)
        cur_teco_object_span = (cur_teco_object_hi - cur_teco_object_lo) or 1.0
        cur_teco_object_hist = [0] * bins
        for cur_teco_object_p in cur_teco_object_points:
            cur_teco_object_bi = min(bins - 1, int(((cur_teco_object_p - cur_teco_object_lo) / cur_teco_object_span) * bins))
            cur_teco_object_hist[cur_teco_object_bi] += 1
        cur_teco_object_tot = float(len(cur_teco_object_points))
        cur_teco_object_ent = -sum((c / cur_teco_object_tot) * math.log2(c / cur_teco_object_tot) for c in cur_teco_object_hist if c > 0)
        return {
            "entity": "ObjectiveMap",
            "bins": cur_teco_object_hist,
            "entropy": round(cur_teco_object_ent, 4),
        }

    def filter_objective_map_above_teco(self, min_coverage_ratio: float = 12.0) -> List[CurriculumTelemetryCollectorObjectiveMapRecord]:
        """Return ObjectiveMap records in telemetry_collector where coverage_ratio_teco >= threshold."""
        return [r for r in self._cur_teco_object_registry.values() if r.coverage_ratio_teco >= min_coverage_ratio]

    def export_objective_map_snapshot_teco(self) -> str:
        """Serialize ObjectiveMap telemetry_collector registry state as JSON snapshot."""
        cur_teco_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_teco_stage,
                "coverage_ratio": r.coverage_ratio_teco,
                "score": r.compute_objective_map_score_teco(),
            }
            for r in self._cur_teco_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "telemetry_collector", "entity": "ObjectiveMap", "rows": cur_teco_object_rows}, indent=2)

@dataclass
class CurriculumTelemetryCollectorPacingGuideRecord:
    """Performance Telemetry Collector record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_teco_stage: str = "ACTIVE"
    sequence_gap_teco: float = 19.8
    cur_teco_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "teco", "pacing_guide"])
    cur_teco_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_teco(self, weight: float = 1.53) -> float:
        """Evaluate teco weighted sequence_gap score for PacingGuide."""
        cur_teco_pacing_raw = (self.sequence_gap_teco * weight) + 3.8
        cur_teco_pacing_clamped = max(16.0, min(94.0, cur_teco_pacing_raw))
        return round(cur_teco_pacing_clamped, 4)

    def validate_pacing_guide_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide telemetry_collector invariants and sequence_gap bounds [16.0, 94.0]."""
        cur_teco_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_teco_pacing_issues.append("CUR-teco-04: missing pacing_guide_id")
        if self.sequence_gap_teco < 16.0 or self.sequence_gap_teco > 94.0:
            cur_teco_pacing_issues.append(f"CUR-teco-04: sequence_gap={self.sequence_gap_teco} outside [16.0, 94.0]")
        if self.curriculum_teco_stage not in CUR_TELEMETRY_COLLECTOR_STATES:
            cur_teco_pacing_issues.append(f"CUR-teco-04: invalid stage {self.curriculum_teco_stage}")
        return len(cur_teco_pacing_issues) == 0, cur_teco_pacing_issues


class CurriculumTelemetryCollectorPacingGuideProcessor:
    """Performance Telemetry Collector processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 94
    CUR_PACING_GUIDE_FACTOR = 1.53

    def __init__(self):
        self._cur_teco_pacing_registry: Dict[str, CurriculumTelemetryCollectorPacingGuideRecord] = {}
        self._cur_teco_pacing_audit: List[str] = []

    def upsert_pacing_guide_teco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumTelemetryCollectorPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in telemetry_collector."""
        cur_teco_pacing_rec = CurriculumTelemetryCollectorPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_teco_stage=stage,
            sequence_gap_teco=float(value),
        )
        self._cur_teco_pacing_registry[rec_id] = cur_teco_pacing_rec
        self._cur_teco_pacing_audit.append(f"CUR:teco:PacingGuide:{rec_id}={value:.2f}")
        return cur_teco_pacing_rec

    def evaluate_pacing_guide_cohort(self, cur_teco_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingGuide cohort dispersion and z-score outlier count."""
        if not cur_teco_pacing_samples:
            return {"entity": "PacingGuide", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        cur_teco_pacing_scaled = [round((v * self.CUR_PACING_GUIDE_FACTOR) + 3.8, 4) for v in cur_teco_pacing_samples]
        cur_teco_pacing_n = len(cur_teco_pacing_scaled)
        cur_teco_pacing_mean = sum(cur_teco_pacing_scaled) / float(cur_teco_pacing_n)
        cur_teco_pacing_var = sum((x - cur_teco_pacing_mean) ** 2 for x in cur_teco_pacing_scaled) / float(cur_teco_pacing_n)
        cur_teco_pacing_std = math.sqrt(cur_teco_pacing_var) or 1e-6
        cur_teco_pacing_outliers = sum(1 for x in cur_teco_pacing_scaled if abs(x - cur_teco_pacing_mean) > 2.0 * cur_teco_pacing_std)
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "count": cur_teco_pacing_n,
            "mean": round(cur_teco_pacing_mean, 4),
            "std_dev": round(cur_teco_pacing_std, 4),
            "outliers": cur_teco_pacing_outliers,
        }

    def filter_pacing_guide_above_teco(self, min_sequence_gap: float = 26.5) -> List[CurriculumTelemetryCollectorPacingGuideRecord]:
        """Return PacingGuide records in telemetry_collector where sequence_gap_teco >= threshold."""
        return [r for r in self._cur_teco_pacing_registry.values() if r.sequence_gap_teco >= min_sequence_gap]

    def export_pacing_guide_snapshot_teco(self) -> str:
        """Serialize PacingGuide telemetry_collector registry state as JSON snapshot."""
        cur_teco_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_teco_stage,
                "sequence_gap": r.sequence_gap_teco,
                "score": r.compute_pacing_guide_score_teco(),
            }
            for r in self._cur_teco_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "telemetry_collector", "entity": "PacingGuide", "rows": cur_teco_pacing_rows}, indent=2)

@dataclass
class CurriculumTelemetryCollectorTopicClusterRecord:
    """Performance Telemetry Collector record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_teco_stage: str = "OUTLINED"
    unit_hours_teco: float = 3.3
    cur_teco_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "teco", "topic_cluster"])
    cur_teco_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_teco(self, weight: float = 1.7) -> float:
        """Evaluate teco weighted unit_hours score for TopicCluster."""
        cur_teco_topic__raw = (self.unit_hours_teco * weight) + 1.3
        cur_teco_topic__clamped = max(2.0, min(123.0, cur_teco_topic__raw))
        return round(cur_teco_topic__clamped, 4)

    def validate_topic_cluster_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster telemetry_collector invariants and unit_hours bounds [2.0, 123.0]."""
        cur_teco_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_teco_topic__issues.append("CUR-teco-05: missing topic_cluster_id")
        if self.unit_hours_teco < 2.0 or self.unit_hours_teco > 123.0:
            cur_teco_topic__issues.append(f"CUR-teco-05: unit_hours={self.unit_hours_teco} outside [2.0, 123.0]")
        if self.curriculum_teco_stage not in CUR_TELEMETRY_COLLECTOR_STATES:
            cur_teco_topic__issues.append(f"CUR-teco-05: invalid stage {self.curriculum_teco_stage}")
        return len(cur_teco_topic__issues) == 0, cur_teco_topic__issues


class CurriculumTelemetryCollectorTopicClusterProcessor:
    """Performance Telemetry Collector processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 123
    CUR_TOPIC_CLUSTER_FACTOR = 1.7

    def __init__(self):
        self._cur_teco_topic__registry: Dict[str, CurriculumTelemetryCollectorTopicClusterRecord] = {}
        self._cur_teco_topic__audit: List[str] = []

    def upsert_topic_cluster_teco(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumTelemetryCollectorTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in telemetry_collector."""
        cur_teco_topic__rec = CurriculumTelemetryCollectorTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_teco_stage=stage,
            unit_hours_teco=float(value),
        )
        self._cur_teco_topic__registry[rec_id] = cur_teco_topic__rec
        self._cur_teco_topic__audit.append(f"CUR:teco:TopicCluster:{rec_id}={value:.2f}")
        return cur_teco_topic__rec

    def smooth_topic_cluster_series(self, cur_teco_topic__series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over TopicCluster unit_hours time series."""
        if not cur_teco_topic__series:
            return {"entity": "TopicCluster", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        cur_teco_topic__ema = cur_teco_topic__series[0] * self.CUR_TOPIC_CLUSTER_FACTOR
        cur_teco_topic__prev = cur_teco_topic__ema
        for cur_teco_topic__pt in cur_teco_topic__series[1:]:
            cur_teco_topic__prev = cur_teco_topic__ema
            cur_teco_topic__adj = (cur_teco_topic__pt * self.CUR_TOPIC_CLUSTER_FACTOR) + 1.3
            cur_teco_topic__ema = (alpha * cur_teco_topic__adj) + ((1.0 - alpha) * cur_teco_topic__ema)
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "ema": round(cur_teco_topic__ema, 4),
            "slope": round(cur_teco_topic__ema - cur_teco_topic__prev, 4),
        }

    def filter_topic_cluster_above_teco(self, min_unit_hours: float = 16.0) -> List[CurriculumTelemetryCollectorTopicClusterRecord]:
        """Return TopicCluster records in telemetry_collector where unit_hours_teco >= threshold."""
        return [r for r in self._cur_teco_topic__registry.values() if r.unit_hours_teco >= min_unit_hours]

    def export_topic_cluster_snapshot_teco(self) -> str:
        """Serialize TopicCluster telemetry_collector registry state as JSON snapshot."""
        cur_teco_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_teco_stage,
                "unit_hours": r.unit_hours_teco,
                "score": r.compute_topic_cluster_score_teco(),
            }
            for r in self._cur_teco_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "telemetry_collector", "entity": "TopicCluster", "rows": cur_teco_topic__rows}, indent=2)

@dataclass
class CurriculumTelemetryCollectorCreditWeightRecord:
    """Performance Telemetry Collector record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_teco_stage: str = "STRUCTURED"
    depth_level_teco: float = 16.5
    cur_teco_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "teco", "credit_weight"])
    cur_teco_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_teco(self, weight: float = 1.02) -> float:
        """Evaluate teco weighted depth_level score for CreditWeight."""
        cur_teco_credit_raw = (self.depth_level_teco * weight) + 3.5
        cur_teco_credit_clamped = max(13.0, min(152.0, cur_teco_credit_raw))
        return round(cur_teco_credit_clamped, 4)

    def validate_credit_weight_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight telemetry_collector invariants and depth_level bounds [13.0, 152.0]."""
        cur_teco_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_teco_credit_issues.append("CUR-teco-06: missing credit_weight_id")
        if self.depth_level_teco < 13.0 or self.depth_level_teco > 152.0:
            cur_teco_credit_issues.append(f"CUR-teco-06: depth_level={self.depth_level_teco} outside [13.0, 152.0]")
        if self.curriculum_teco_stage not in CUR_TELEMETRY_COLLECTOR_STATES:
            cur_teco_credit_issues.append(f"CUR-teco-06: invalid stage {self.curriculum_teco_stage}")
        return len(cur_teco_credit_issues) == 0, cur_teco_credit_issues


class CurriculumTelemetryCollectorCreditWeightProcessor:
    """Performance Telemetry Collector processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 152
    CUR_CREDIT_WEIGHT_FACTOR = 1.02

    def __init__(self):
        self._cur_teco_credit_registry: Dict[str, CurriculumTelemetryCollectorCreditWeightRecord] = {}
        self._cur_teco_credit_audit: List[str] = []

    def upsert_credit_weight_teco(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumTelemetryCollectorCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in telemetry_collector."""
        cur_teco_credit_rec = CurriculumTelemetryCollectorCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_teco_stage=stage,
            depth_level_teco=float(value),
        )
        self._cur_teco_credit_registry[rec_id] = cur_teco_credit_rec
        self._cur_teco_credit_audit.append(f"CUR:teco:CreditWeight:{rec_id}={value:.2f}")
        return cur_teco_credit_rec

    def quantiles_credit_weight_band(self, cur_teco_credit_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CreditWeight depth_level."""
        if not cur_teco_credit_values:
            return {"entity": "CreditWeight", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_teco_credit_sorted = sorted(round(v * self.CUR_CREDIT_WEIGHT_FACTOR + 3.5, 4) for v in cur_teco_credit_values)
        cur_teco_credit_k = len(cur_teco_credit_sorted) - 1
        cur_teco_credit_p25 = cur_teco_credit_sorted[int(0.25 * cur_teco_credit_k)]
        cur_teco_credit_p50 = cur_teco_credit_sorted[int(0.50 * cur_teco_credit_k)]
        cur_teco_credit_p90 = cur_teco_credit_sorted[int(0.90 * cur_teco_credit_k)]
        return {
            "entity": "CreditWeight",
            "metric": "depth_level",
            "p25": cur_teco_credit_p25,
            "p50": cur_teco_credit_p50,
            "p90": cur_teco_credit_p90,
        }

    def filter_credit_weight_above_teco(self, min_depth_level: float = 30.5) -> List[CurriculumTelemetryCollectorCreditWeightRecord]:
        """Return CreditWeight records in telemetry_collector where depth_level_teco >= threshold."""
        return [r for r in self._cur_teco_credit_registry.values() if r.depth_level_teco >= min_depth_level]

    def export_credit_weight_snapshot_teco(self) -> str:
        """Serialize CreditWeight telemetry_collector registry state as JSON snapshot."""
        cur_teco_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_teco_stage,
                "depth_level": r.depth_level_teco,
                "score": r.compute_credit_weight_score_teco(),
            }
            for r in self._cur_teco_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "telemetry_collector", "entity": "CreditWeight", "rows": cur_teco_credit_rows}, indent=2)
