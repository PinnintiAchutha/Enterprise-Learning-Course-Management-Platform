"""Enterprise LMS Curriculum: Security Boundary Interceptor.

Domain Code: CUR | Module: curriculum.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
CUR_SECURITY_INTERCEPTOR_SEED = 271
CUR_SECURITY_INTERCEPTOR_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_SECURITY_INTERCEPTOR_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumSecurityInterceptorDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.46
    depth_level: float = 1.05
    coverage_ratio: float = 11.0
    sequence_gap: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_security_interceptor_271"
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

class CurriculumSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Curriculum (CUR)."""

    def __init__(self, capacity: float = 51.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._curriculum_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_module_tree_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ModuleTree actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._curriculum_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._curriculum_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._curriculum_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_lesson_sequence_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from LessonSequence input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class CurriculumSecurityInterceptorModuleTreeRecord:
    """Security Boundary Interceptor record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_sein_stage: str = "OUTLINED"
    unit_hours_sein: float = 23.4
    cur_sein_module_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "module_tree"])
    cur_sein_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_sein(self, weight: float = 1.16) -> float:
        """Evaluate sein weighted unit_hours score for ModuleTree."""
        cur_sein_module_raw = (self.unit_hours_sein * weight) + 1.4
        cur_sein_module_clamped = max(22.0, min(171.0, cur_sein_module_raw))
        return round(cur_sein_module_clamped, 4)

    def validate_module_tree_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree security_interceptor invariants and unit_hours bounds [22.0, 171.0]."""
        cur_sein_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_sein_module_issues.append("CUR-sein-01: missing module_tree_id")
        if self.unit_hours_sein < 22.0 or self.unit_hours_sein > 171.0:
            cur_sein_module_issues.append(f"CUR-sein-01: unit_hours={self.unit_hours_sein} outside [22.0, 171.0]")
        if self.curriculum_sein_stage not in CUR_SECURITY_INTERCEPTOR_STATES:
            cur_sein_module_issues.append(f"CUR-sein-01: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_module_issues) == 0, cur_sein_module_issues


class CurriculumSecurityInterceptorModuleTreeProcessor:
    """Security Boundary Interceptor processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 171
    CUR_MODULE_TREE_FACTOR = 1.16

    def __init__(self):
        self._cur_sein_module_registry: Dict[str, CurriculumSecurityInterceptorModuleTreeRecord] = {}
        self._cur_sein_module_audit: List[str] = []

    def upsert_module_tree_sein(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumSecurityInterceptorModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in security_interceptor."""
        cur_sein_module_rec = CurriculumSecurityInterceptorModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_sein_stage=stage,
            unit_hours_sein=float(value),
        )
        self._cur_sein_module_registry[rec_id] = cur_sein_module_rec
        self._cur_sein_module_audit.append(f"CUR:sein:ModuleTree:{rec_id}={value:.2f}")
        return cur_sein_module_rec

    def entropy_module_tree_buckets(self, cur_sein_module_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ModuleTree."""
        if not cur_sein_module_points:
            return {"entity": "ModuleTree", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cur_sein_module_lo, cur_sein_module_hi = min(cur_sein_module_points), max(cur_sein_module_points)
        cur_sein_module_span = (cur_sein_module_hi - cur_sein_module_lo) or 1.0
        cur_sein_module_hist = [0] * bins
        for cur_sein_module_p in cur_sein_module_points:
            cur_sein_module_bi = min(bins - 1, int(((cur_sein_module_p - cur_sein_module_lo) / cur_sein_module_span) * bins))
            cur_sein_module_hist[cur_sein_module_bi] += 1
        cur_sein_module_tot = float(len(cur_sein_module_points))
        cur_sein_module_ent = -sum((c / cur_sein_module_tot) * math.log2(c / cur_sein_module_tot) for c in cur_sein_module_hist if c > 0)
        return {
            "entity": "ModuleTree",
            "bins": cur_sein_module_hist,
            "entropy": round(cur_sein_module_ent, 4),
        }

    def filter_module_tree_above_sein(self, min_unit_hours: float = 22.0) -> List[CurriculumSecurityInterceptorModuleTreeRecord]:
        """Return ModuleTree records in security_interceptor where unit_hours_sein >= threshold."""
        return [r for r in self._cur_sein_module_registry.values() if r.unit_hours_sein >= min_unit_hours]

    def export_module_tree_snapshot_sein(self) -> str:
        """Serialize ModuleTree security_interceptor registry state as JSON snapshot."""
        cur_sein_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_sein_stage,
                "unit_hours": r.unit_hours_sein,
                "score": r.compute_module_tree_score_sein(),
            }
            for r in self._cur_sein_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "security_interceptor", "entity": "ModuleTree", "rows": cur_sein_module_rows}, indent=2)

@dataclass
class CurriculumSecurityInterceptorLessonSequenceRecord:
    """Security Boundary Interceptor record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_sein_stage: str = "STRUCTURED"
    depth_level_sein: float = 8.3
    cur_sein_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "lesson_sequence"])
    cur_sein_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_sein(self, weight: float = 1.33) -> float:
        """Evaluate sein weighted depth_level score for LessonSequence."""
        cur_sein_lesson_raw = (self.depth_level_sein * weight) + 0.3
        cur_sein_lesson_clamped = max(8.0, min(50.0, cur_sein_lesson_raw))
        return round(cur_sein_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence security_interceptor invariants and depth_level bounds [8.0, 50.0]."""
        cur_sein_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_sein_lesson_issues.append("CUR-sein-02: missing lesson_sequence_id")
        if self.depth_level_sein < 8.0 or self.depth_level_sein > 50.0:
            cur_sein_lesson_issues.append(f"CUR-sein-02: depth_level={self.depth_level_sein} outside [8.0, 50.0]")
        if self.curriculum_sein_stage not in CUR_SECURITY_INTERCEPTOR_STATES:
            cur_sein_lesson_issues.append(f"CUR-sein-02: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_lesson_issues) == 0, cur_sein_lesson_issues


class CurriculumSecurityInterceptorLessonSequenceProcessor:
    """Security Boundary Interceptor processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 50
    CUR_LESSON_SEQUENCE_FACTOR = 1.33

    def __init__(self):
        self._cur_sein_lesson_registry: Dict[str, CurriculumSecurityInterceptorLessonSequenceRecord] = {}
        self._cur_sein_lesson_audit: List[str] = []

    def upsert_lesson_sequence_sein(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumSecurityInterceptorLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in security_interceptor."""
        cur_sein_lesson_rec = CurriculumSecurityInterceptorLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_sein_stage=stage,
            depth_level_sein=float(value),
        )
        self._cur_sein_lesson_registry[rec_id] = cur_sein_lesson_rec
        self._cur_sein_lesson_audit.append(f"CUR:sein:LessonSequence:{rec_id}={value:.2f}")
        return cur_sein_lesson_rec

    def evaluate_lesson_sequence_cohort(self, cur_sein_lesson_samples: List[float]) -> Dict[str, Any]:
        """Compute LessonSequence cohort dispersion and z-score outlier count."""
        if not cur_sein_lesson_samples:
            return {"entity": "LessonSequence", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cur_sein_lesson_scaled = [round((v * self.CUR_LESSON_SEQUENCE_FACTOR) + 0.3, 4) for v in cur_sein_lesson_samples]
        cur_sein_lesson_n = len(cur_sein_lesson_scaled)
        cur_sein_lesson_mean = sum(cur_sein_lesson_scaled) / float(cur_sein_lesson_n)
        cur_sein_lesson_var = sum((x - cur_sein_lesson_mean) ** 2 for x in cur_sein_lesson_scaled) / float(cur_sein_lesson_n)
        cur_sein_lesson_std = math.sqrt(cur_sein_lesson_var) or 1e-6
        cur_sein_lesson_outliers = sum(1 for x in cur_sein_lesson_scaled if abs(x - cur_sein_lesson_mean) > 2.0 * cur_sein_lesson_std)
        return {
            "entity": "LessonSequence",
            "metric": "depth_level",
            "count": cur_sein_lesson_n,
            "mean": round(cur_sein_lesson_mean, 4),
            "std_dev": round(cur_sein_lesson_std, 4),
            "outliers": cur_sein_lesson_outliers,
        }

    def filter_lesson_sequence_above_sein(self, min_depth_level: float = 11.5) -> List[CurriculumSecurityInterceptorLessonSequenceRecord]:
        """Return LessonSequence records in security_interceptor where depth_level_sein >= threshold."""
        return [r for r in self._cur_sein_lesson_registry.values() if r.depth_level_sein >= min_depth_level]

    def export_lesson_sequence_snapshot_sein(self) -> str:
        """Serialize LessonSequence security_interceptor registry state as JSON snapshot."""
        cur_sein_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_sein_stage,
                "depth_level": r.depth_level_sein,
                "score": r.compute_lesson_sequence_score_sein(),
            }
            for r in self._cur_sein_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "security_interceptor", "entity": "LessonSequence", "rows": cur_sein_lesson_rows}, indent=2)

@dataclass
class CurriculumSecurityInterceptorObjectiveMapRecord:
    """Security Boundary Interceptor record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_sein_stage: str = "VALIDATED"
    coverage_ratio_sein: float = 22.9
    cur_sein_object_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "objective_map"])
    cur_sein_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_sein(self, weight: float = 1.5) -> float:
        """Evaluate sein weighted coverage_ratio score for ObjectiveMap."""
        cur_sein_object_raw = (self.coverage_ratio_sein * weight) + 3.9
        cur_sein_object_clamped = max(19.0, min(79.0, cur_sein_object_raw))
        return round(cur_sein_object_clamped, 4)

    def validate_objective_map_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap security_interceptor invariants and coverage_ratio bounds [19.0, 79.0]."""
        cur_sein_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_sein_object_issues.append("CUR-sein-03: missing objective_map_id")
        if self.coverage_ratio_sein < 19.0 or self.coverage_ratio_sein > 79.0:
            cur_sein_object_issues.append(f"CUR-sein-03: coverage_ratio={self.coverage_ratio_sein} outside [19.0, 79.0]")
        if self.curriculum_sein_stage not in CUR_SECURITY_INTERCEPTOR_STATES:
            cur_sein_object_issues.append(f"CUR-sein-03: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_object_issues) == 0, cur_sein_object_issues


class CurriculumSecurityInterceptorObjectiveMapProcessor:
    """Security Boundary Interceptor processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 79
    CUR_OBJECTIVE_MAP_FACTOR = 1.5

    def __init__(self):
        self._cur_sein_object_registry: Dict[str, CurriculumSecurityInterceptorObjectiveMapRecord] = {}
        self._cur_sein_object_audit: List[str] = []

    def upsert_objective_map_sein(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumSecurityInterceptorObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in security_interceptor."""
        cur_sein_object_rec = CurriculumSecurityInterceptorObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_sein_stage=stage,
            coverage_ratio_sein=float(value),
        )
        self._cur_sein_object_registry[rec_id] = cur_sein_object_rec
        self._cur_sein_object_audit.append(f"CUR:sein:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_sein_object_rec

    def smooth_objective_map_series(self, cur_sein_object_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over ObjectiveMap coverage_ratio time series."""
        if not cur_sein_object_series:
            return {"entity": "ObjectiveMap", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cur_sein_object_ema = cur_sein_object_series[0] * self.CUR_OBJECTIVE_MAP_FACTOR
        cur_sein_object_prev = cur_sein_object_ema
        for cur_sein_object_pt in cur_sein_object_series[1:]:
            cur_sein_object_prev = cur_sein_object_ema
            cur_sein_object_adj = (cur_sein_object_pt * self.CUR_OBJECTIVE_MAP_FACTOR) + 3.9
            cur_sein_object_ema = (alpha * cur_sein_object_adj) + ((1.0 - alpha) * cur_sein_object_ema)
        return {
            "entity": "ObjectiveMap",
            "metric": "coverage_ratio",
            "ema": round(cur_sein_object_ema, 4),
            "slope": round(cur_sein_object_ema - cur_sein_object_prev, 4),
        }

    def filter_objective_map_above_sein(self, min_coverage_ratio: float = 26.0) -> List[CurriculumSecurityInterceptorObjectiveMapRecord]:
        """Return ObjectiveMap records in security_interceptor where coverage_ratio_sein >= threshold."""
        return [r for r in self._cur_sein_object_registry.values() if r.coverage_ratio_sein >= min_coverage_ratio]

    def export_objective_map_snapshot_sein(self) -> str:
        """Serialize ObjectiveMap security_interceptor registry state as JSON snapshot."""
        cur_sein_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_sein_stage,
                "coverage_ratio": r.coverage_ratio_sein,
                "score": r.compute_objective_map_score_sein(),
            }
            for r in self._cur_sein_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "security_interceptor", "entity": "ObjectiveMap", "rows": cur_sein_object_rows}, indent=2)

@dataclass
class CurriculumSecurityInterceptorPacingGuideRecord:
    """Security Boundary Interceptor record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_sein_stage: str = "ACTIVE"
    sequence_gap_sein: float = 7.8
    cur_sein_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "pacing_guide"])
    cur_sein_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_sein(self, weight: float = 1.67) -> float:
        """Evaluate sein weighted sequence_gap score for PacingGuide."""
        cur_sein_pacing_raw = (self.sequence_gap_sein * weight) + 2.8
        cur_sein_pacing_clamped = max(5.0, min(108.0, cur_sein_pacing_raw))
        return round(cur_sein_pacing_clamped, 4)

    def validate_pacing_guide_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide security_interceptor invariants and sequence_gap bounds [5.0, 108.0]."""
        cur_sein_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_sein_pacing_issues.append("CUR-sein-04: missing pacing_guide_id")
        if self.sequence_gap_sein < 5.0 or self.sequence_gap_sein > 108.0:
            cur_sein_pacing_issues.append(f"CUR-sein-04: sequence_gap={self.sequence_gap_sein} outside [5.0, 108.0]")
        if self.curriculum_sein_stage not in CUR_SECURITY_INTERCEPTOR_STATES:
            cur_sein_pacing_issues.append(f"CUR-sein-04: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_pacing_issues) == 0, cur_sein_pacing_issues


class CurriculumSecurityInterceptorPacingGuideProcessor:
    """Security Boundary Interceptor processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 108
    CUR_PACING_GUIDE_FACTOR = 1.67

    def __init__(self):
        self._cur_sein_pacing_registry: Dict[str, CurriculumSecurityInterceptorPacingGuideRecord] = {}
        self._cur_sein_pacing_audit: List[str] = []

    def upsert_pacing_guide_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumSecurityInterceptorPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in security_interceptor."""
        cur_sein_pacing_rec = CurriculumSecurityInterceptorPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_sein_stage=stage,
            sequence_gap_sein=float(value),
        )
        self._cur_sein_pacing_registry[rec_id] = cur_sein_pacing_rec
        self._cur_sein_pacing_audit.append(f"CUR:sein:PacingGuide:{rec_id}={value:.2f}")
        return cur_sein_pacing_rec

    def quantiles_pacing_guide_band(self, cur_sein_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingGuide sequence_gap."""
        if not cur_sein_pacing_values:
            return {"entity": "PacingGuide", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_sein_pacing_sorted = sorted(round(v * self.CUR_PACING_GUIDE_FACTOR + 2.8, 4) for v in cur_sein_pacing_values)
        cur_sein_pacing_k = len(cur_sein_pacing_sorted) - 1
        cur_sein_pacing_p25 = cur_sein_pacing_sorted[int(0.25 * cur_sein_pacing_k)]
        cur_sein_pacing_p50 = cur_sein_pacing_sorted[int(0.50 * cur_sein_pacing_k)]
        cur_sein_pacing_p90 = cur_sein_pacing_sorted[int(0.90 * cur_sein_pacing_k)]
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "p25": cur_sein_pacing_p25,
            "p50": cur_sein_pacing_p50,
            "p90": cur_sein_pacing_p90,
        }

    def filter_pacing_guide_above_sein(self, min_sequence_gap: float = 15.5) -> List[CurriculumSecurityInterceptorPacingGuideRecord]:
        """Return PacingGuide records in security_interceptor where sequence_gap_sein >= threshold."""
        return [r for r in self._cur_sein_pacing_registry.values() if r.sequence_gap_sein >= min_sequence_gap]

    def export_pacing_guide_snapshot_sein(self) -> str:
        """Serialize PacingGuide security_interceptor registry state as JSON snapshot."""
        cur_sein_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_sein_stage,
                "sequence_gap": r.sequence_gap_sein,
                "score": r.compute_pacing_guide_score_sein(),
            }
            for r in self._cur_sein_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "security_interceptor", "entity": "PacingGuide", "rows": cur_sein_pacing_rows}, indent=2)

@dataclass
class CurriculumSecurityInterceptorTopicClusterRecord:
    """Security Boundary Interceptor record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_sein_stage: str = "OUTLINED"
    unit_hours_sein: float = 17.7
    cur_sein_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "topic_cluster"])
    cur_sein_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_sein(self, weight: float = 1.84) -> float:
        """Evaluate sein weighted unit_hours score for TopicCluster."""
        cur_sein_topic__raw = (self.unit_hours_sein * weight) + 1.7
        cur_sein_topic__clamped = max(16.0, min(137.0, cur_sein_topic__raw))
        return round(cur_sein_topic__clamped, 4)

    def validate_topic_cluster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster security_interceptor invariants and unit_hours bounds [16.0, 137.0]."""
        cur_sein_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_sein_topic__issues.append("CUR-sein-05: missing topic_cluster_id")
        if self.unit_hours_sein < 16.0 or self.unit_hours_sein > 137.0:
            cur_sein_topic__issues.append(f"CUR-sein-05: unit_hours={self.unit_hours_sein} outside [16.0, 137.0]")
        if self.curriculum_sein_stage not in CUR_SECURITY_INTERCEPTOR_STATES:
            cur_sein_topic__issues.append(f"CUR-sein-05: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_topic__issues) == 0, cur_sein_topic__issues


class CurriculumSecurityInterceptorTopicClusterProcessor:
    """Security Boundary Interceptor processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 137
    CUR_TOPIC_CLUSTER_FACTOR = 1.84

    def __init__(self):
        self._cur_sein_topic__registry: Dict[str, CurriculumSecurityInterceptorTopicClusterRecord] = {}
        self._cur_sein_topic__audit: List[str] = []

    def upsert_topic_cluster_sein(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumSecurityInterceptorTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in security_interceptor."""
        cur_sein_topic__rec = CurriculumSecurityInterceptorTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_sein_stage=stage,
            unit_hours_sein=float(value),
        )
        self._cur_sein_topic__registry[rec_id] = cur_sein_topic__rec
        self._cur_sein_topic__audit.append(f"CUR:sein:TopicCluster:{rec_id}={value:.2f}")
        return cur_sein_topic__rec

    def audit_topic_cluster_drift(self, cur_sein_topic__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TopicCluster threshold drift and integrity digest."""
        cur_sein_topic__breaches = [x for x in cur_sein_topic__obs if x < 16.0 or x > 137.0]
        cur_sein_topic__digest_src = f"CUR:sein:TopicCluster:{len(cur_sein_topic__obs)}:{len(cur_sein_topic__breaches)}"
        cur_sein_topic__digest = hashlib.sha256(cur_sein_topic__digest_src.encode("utf-8")).hexdigest()[:16]
        cur_sein_topic__ratio = round(len(cur_sein_topic__breaches) / float(len(cur_sein_topic__obs)), 4) if cur_sein_topic__obs else 0.0
        return {
            "entity": "TopicCluster",
            "total": len(cur_sein_topic__obs),
            "breaches": len(cur_sein_topic__breaches),
            "breach_ratio": cur_sein_topic__ratio,
            "digest": cur_sein_topic__digest,
        }

    def filter_topic_cluster_above_sein(self, min_unit_hours: float = 30.0) -> List[CurriculumSecurityInterceptorTopicClusterRecord]:
        """Return TopicCluster records in security_interceptor where unit_hours_sein >= threshold."""
        return [r for r in self._cur_sein_topic__registry.values() if r.unit_hours_sein >= min_unit_hours]

    def export_topic_cluster_snapshot_sein(self) -> str:
        """Serialize TopicCluster security_interceptor registry state as JSON snapshot."""
        cur_sein_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_sein_stage,
                "unit_hours": r.unit_hours_sein,
                "score": r.compute_topic_cluster_score_sein(),
            }
            for r in self._cur_sein_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "security_interceptor", "entity": "TopicCluster", "rows": cur_sein_topic__rows}, indent=2)

@dataclass
class CurriculumSecurityInterceptorCreditWeightRecord:
    """Security Boundary Interceptor record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_sein_stage: str = "STRUCTURED"
    depth_level_sein: float = 2.6
    cur_sein_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "credit_weight"])
    cur_sein_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_sein(self, weight: float = 1.16) -> float:
        """Evaluate sein weighted depth_level score for CreditWeight."""
        cur_sein_credit_raw = (self.depth_level_sein * weight) + 0.6
        cur_sein_credit_clamped = max(2.0, min(166.0, cur_sein_credit_raw))
        return round(cur_sein_credit_clamped, 4)

    def validate_credit_weight_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight security_interceptor invariants and depth_level bounds [2.0, 166.0]."""
        cur_sein_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_sein_credit_issues.append("CUR-sein-06: missing credit_weight_id")
        if self.depth_level_sein < 2.0 or self.depth_level_sein > 166.0:
            cur_sein_credit_issues.append(f"CUR-sein-06: depth_level={self.depth_level_sein} outside [2.0, 166.0]")
        if self.curriculum_sein_stage not in CUR_SECURITY_INTERCEPTOR_STATES:
            cur_sein_credit_issues.append(f"CUR-sein-06: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_credit_issues) == 0, cur_sein_credit_issues


class CurriculumSecurityInterceptorCreditWeightProcessor:
    """Security Boundary Interceptor processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 166
    CUR_CREDIT_WEIGHT_FACTOR = 1.16

    def __init__(self):
        self._cur_sein_credit_registry: Dict[str, CurriculumSecurityInterceptorCreditWeightRecord] = {}
        self._cur_sein_credit_audit: List[str] = []

    def upsert_credit_weight_sein(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumSecurityInterceptorCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in security_interceptor."""
        cur_sein_credit_rec = CurriculumSecurityInterceptorCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_sein_stage=stage,
            depth_level_sein=float(value),
        )
        self._cur_sein_credit_registry[rec_id] = cur_sein_credit_rec
        self._cur_sein_credit_audit.append(f"CUR:sein:CreditWeight:{rec_id}={value:.2f}")
        return cur_sein_credit_rec

    def entropy_credit_weight_buckets(self, cur_sein_credit_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CreditWeight."""
        if not cur_sein_credit_points:
            return {"entity": "CreditWeight", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cur_sein_credit_lo, cur_sein_credit_hi = min(cur_sein_credit_points), max(cur_sein_credit_points)
        cur_sein_credit_span = (cur_sein_credit_hi - cur_sein_credit_lo) or 1.0
        cur_sein_credit_hist = [0] * bins
        for cur_sein_credit_p in cur_sein_credit_points:
            cur_sein_credit_bi = min(bins - 1, int(((cur_sein_credit_p - cur_sein_credit_lo) / cur_sein_credit_span) * bins))
            cur_sein_credit_hist[cur_sein_credit_bi] += 1
        cur_sein_credit_tot = float(len(cur_sein_credit_points))
        cur_sein_credit_ent = -sum((c / cur_sein_credit_tot) * math.log2(c / cur_sein_credit_tot) for c in cur_sein_credit_hist if c > 0)
        return {
            "entity": "CreditWeight",
            "bins": cur_sein_credit_hist,
            "entropy": round(cur_sein_credit_ent, 4),
        }

    def filter_credit_weight_above_sein(self, min_depth_level: float = 19.5) -> List[CurriculumSecurityInterceptorCreditWeightRecord]:
        """Return CreditWeight records in security_interceptor where depth_level_sein >= threshold."""
        return [r for r in self._cur_sein_credit_registry.values() if r.depth_level_sein >= min_depth_level]

    def export_credit_weight_snapshot_sein(self) -> str:
        """Serialize CreditWeight security_interceptor registry state as JSON snapshot."""
        cur_sein_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_sein_stage,
                "depth_level": r.depth_level_sein,
                "score": r.compute_credit_weight_score_sein(),
            }
            for r in self._cur_sein_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "security_interceptor", "entity": "CreditWeight", "rows": cur_sein_credit_rows}, indent=2)
