"""Enterprise LMS Curriculum: Transaction & Rollback Manager.

Domain Code: CUR | Module: curriculum.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_TRANSACTION_MANAGER_VERSION = "2.6.7"
CUR_TRANSACTION_MANAGER_SEED = 187
CUR_TRANSACTION_MANAGER_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_TRANSACTION_MANAGER_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumTransactionManagerDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.62
    depth_level: float = 1.35
    coverage_ratio: float = 17.0
    sequence_gap: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_transaction_manager_187"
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

class CurriculumTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Curriculum (CUR)."""

    def __init__(self):
        self._curriculum_locks: Dict[str, str] = {}
        self._curriculum_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_module_tree_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on ModuleTree resource_key for tx_id."""
        holder = self._curriculum_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._curriculum_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._curriculum_journal)
        return True

    def record_lesson_sequence_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._curriculum_journal.append((tx_id, key, dict(previous_state)))

    def rollback_lesson_sequence(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo LessonSequence mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._curriculum_journal) > mark:
            j_tx, j_key, prev = self._curriculum_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._curriculum_locks.items() if v == tx_id]:
            del self._curriculum_locks[rk]
        return reverted

@dataclass
class CurriculumTransactionManagerModuleTreeRecord:
    """Transaction & Rollback Manager record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_trma_stage: str = "OUTLINED"
    unit_hours_trma: float = 17.4
    cur_trma_module_tags: List[str] = field(default_factory=lambda: ["CUR", "trma", "module_tree"])
    cur_trma_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_trma(self, weight: float = 1.17) -> float:
        """Evaluate trma weighted unit_hours score for ModuleTree."""
        cur_trma_module_raw = (self.unit_hours_trma * weight) + 4.4
        cur_trma_module_clamped = max(13.0, min(87.0, cur_trma_module_raw))
        return round(cur_trma_module_clamped, 4)

    def validate_module_tree_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree transaction_manager invariants and unit_hours bounds [13.0, 87.0]."""
        cur_trma_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_trma_module_issues.append("CUR-trma-01: missing module_tree_id")
        if self.unit_hours_trma < 13.0 or self.unit_hours_trma > 87.0:
            cur_trma_module_issues.append(f"CUR-trma-01: unit_hours={self.unit_hours_trma} outside [13.0, 87.0]")
        if self.curriculum_trma_stage not in CUR_TRANSACTION_MANAGER_STATES:
            cur_trma_module_issues.append(f"CUR-trma-01: invalid stage {self.curriculum_trma_stage}")
        return len(cur_trma_module_issues) == 0, cur_trma_module_issues


class CurriculumTransactionManagerModuleTreeProcessor:
    """Transaction & Rollback Manager processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 87
    CUR_MODULE_TREE_FACTOR = 1.17

    def __init__(self):
        self._cur_trma_module_registry: Dict[str, CurriculumTransactionManagerModuleTreeRecord] = {}
        self._cur_trma_module_audit: List[str] = []

    def upsert_module_tree_trma(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumTransactionManagerModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in transaction_manager."""
        cur_trma_module_rec = CurriculumTransactionManagerModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_trma_stage=stage,
            unit_hours_trma=float(value),
        )
        self._cur_trma_module_registry[rec_id] = cur_trma_module_rec
        self._cur_trma_module_audit.append(f"CUR:trma:ModuleTree:{rec_id}={value:.2f}")
        return cur_trma_module_rec

    def quantiles_module_tree_band(self, cur_trma_module_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ModuleTree unit_hours."""
        if not cur_trma_module_values:
            return {"entity": "ModuleTree", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_trma_module_sorted = sorted(round(v * self.CUR_MODULE_TREE_FACTOR + 4.4, 4) for v in cur_trma_module_values)
        cur_trma_module_k = len(cur_trma_module_sorted) - 1
        cur_trma_module_p25 = cur_trma_module_sorted[int(0.25 * cur_trma_module_k)]
        cur_trma_module_p50 = cur_trma_module_sorted[int(0.50 * cur_trma_module_k)]
        cur_trma_module_p90 = cur_trma_module_sorted[int(0.90 * cur_trma_module_k)]
        return {
            "entity": "ModuleTree",
            "metric": "unit_hours",
            "p25": cur_trma_module_p25,
            "p50": cur_trma_module_p50,
            "p90": cur_trma_module_p90,
        }

    def filter_module_tree_above_trma(self, min_unit_hours: float = 13.0) -> List[CurriculumTransactionManagerModuleTreeRecord]:
        """Return ModuleTree records in transaction_manager where unit_hours_trma >= threshold."""
        return [r for r in self._cur_trma_module_registry.values() if r.unit_hours_trma >= min_unit_hours]

    def export_module_tree_snapshot_trma(self) -> str:
        """Serialize ModuleTree transaction_manager registry state as JSON snapshot."""
        cur_trma_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_trma_stage,
                "unit_hours": r.unit_hours_trma,
                "score": r.compute_module_tree_score_trma(),
            }
            for r in self._cur_trma_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "transaction_manager", "entity": "ModuleTree", "rows": cur_trma_module_rows}, indent=2)

@dataclass
class CurriculumTransactionManagerLessonSequenceRecord:
    """Transaction & Rollback Manager record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_trma_stage: str = "STRUCTURED"
    depth_level_trma: float = 28.3
    cur_trma_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "trma", "lesson_sequence"])
    cur_trma_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_trma(self, weight: float = 1.34) -> float:
        """Evaluate trma weighted depth_level score for LessonSequence."""
        cur_trma_lesson_raw = (self.depth_level_trma * weight) + 4.3
        cur_trma_lesson_clamped = max(24.0, min(116.0, cur_trma_lesson_raw))
        return round(cur_trma_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence transaction_manager invariants and depth_level bounds [24.0, 116.0]."""
        cur_trma_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_trma_lesson_issues.append("CUR-trma-02: missing lesson_sequence_id")
        if self.depth_level_trma < 24.0 or self.depth_level_trma > 116.0:
            cur_trma_lesson_issues.append(f"CUR-trma-02: depth_level={self.depth_level_trma} outside [24.0, 116.0]")
        if self.curriculum_trma_stage not in CUR_TRANSACTION_MANAGER_STATES:
            cur_trma_lesson_issues.append(f"CUR-trma-02: invalid stage {self.curriculum_trma_stage}")
        return len(cur_trma_lesson_issues) == 0, cur_trma_lesson_issues


class CurriculumTransactionManagerLessonSequenceProcessor:
    """Transaction & Rollback Manager processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 116
    CUR_LESSON_SEQUENCE_FACTOR = 1.34

    def __init__(self):
        self._cur_trma_lesson_registry: Dict[str, CurriculumTransactionManagerLessonSequenceRecord] = {}
        self._cur_trma_lesson_audit: List[str] = []

    def upsert_lesson_sequence_trma(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumTransactionManagerLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in transaction_manager."""
        cur_trma_lesson_rec = CurriculumTransactionManagerLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_trma_stage=stage,
            depth_level_trma=float(value),
        )
        self._cur_trma_lesson_registry[rec_id] = cur_trma_lesson_rec
        self._cur_trma_lesson_audit.append(f"CUR:trma:LessonSequence:{rec_id}={value:.2f}")
        return cur_trma_lesson_rec

    def audit_lesson_sequence_drift(self, cur_trma_lesson_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LessonSequence threshold drift and integrity digest."""
        cur_trma_lesson_breaches = [x for x in cur_trma_lesson_obs if x < 24.0 or x > 116.0]
        cur_trma_lesson_digest_src = f"CUR:trma:LessonSequence:{len(cur_trma_lesson_obs)}:{len(cur_trma_lesson_breaches)}"
        cur_trma_lesson_digest = hashlib.sha256(cur_trma_lesson_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_trma_lesson_ratio = round(len(cur_trma_lesson_breaches) / float(len(cur_trma_lesson_obs)), 4) if cur_trma_lesson_obs else 0.0
        return {
            "entity": "LessonSequence",
            "total": len(cur_trma_lesson_obs),
            "breaches": len(cur_trma_lesson_breaches),
            "breach_ratio": cur_trma_lesson_ratio,
            "digest": cur_trma_lesson_digest,
        }

    def filter_lesson_sequence_above_trma(self, min_depth_level: float = 27.5) -> List[CurriculumTransactionManagerLessonSequenceRecord]:
        """Return LessonSequence records in transaction_manager where depth_level_trma >= threshold."""
        return [r for r in self._cur_trma_lesson_registry.values() if r.depth_level_trma >= min_depth_level]

    def export_lesson_sequence_snapshot_trma(self) -> str:
        """Serialize LessonSequence transaction_manager registry state as JSON snapshot."""
        cur_trma_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_trma_stage,
                "depth_level": r.depth_level_trma,
                "score": r.compute_lesson_sequence_score_trma(),
            }
            for r in self._cur_trma_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "transaction_manager", "entity": "LessonSequence", "rows": cur_trma_lesson_rows}, indent=2)

@dataclass
class CurriculumTransactionManagerObjectiveMapRecord:
    """Transaction & Rollback Manager record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_trma_stage: str = "VALIDATED"
    coverage_ratio_trma: float = 14.2
    cur_trma_object_tags: List[str] = field(default_factory=lambda: ["CUR", "trma", "objective_map"])
    cur_trma_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_trma(self, weight: float = 1.51) -> float:
        """Evaluate trma weighted coverage_ratio score for ObjectiveMap."""
        cur_trma_object_raw = (self.coverage_ratio_trma * weight) + 4.2
        cur_trma_object_clamped = max(10.0, min(145.0, cur_trma_object_raw))
        return round(cur_trma_object_clamped, 4)

    def validate_objective_map_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap transaction_manager invariants and coverage_ratio bounds [10.0, 145.0]."""
        cur_trma_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_trma_object_issues.append("CUR-trma-03: missing objective_map_id")
        if self.coverage_ratio_trma < 10.0 or self.coverage_ratio_trma > 145.0:
            cur_trma_object_issues.append(f"CUR-trma-03: coverage_ratio={self.coverage_ratio_trma} outside [10.0, 145.0]")
        if self.curriculum_trma_stage not in CUR_TRANSACTION_MANAGER_STATES:
            cur_trma_object_issues.append(f"CUR-trma-03: invalid stage {self.curriculum_trma_stage}")
        return len(cur_trma_object_issues) == 0, cur_trma_object_issues


class CurriculumTransactionManagerObjectiveMapProcessor:
    """Transaction & Rollback Manager processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 145
    CUR_OBJECTIVE_MAP_FACTOR = 1.51

    def __init__(self):
        self._cur_trma_object_registry: Dict[str, CurriculumTransactionManagerObjectiveMapRecord] = {}
        self._cur_trma_object_audit: List[str] = []

    def upsert_objective_map_trma(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumTransactionManagerObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in transaction_manager."""
        cur_trma_object_rec = CurriculumTransactionManagerObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_trma_stage=stage,
            coverage_ratio_trma=float(value),
        )
        self._cur_trma_object_registry[rec_id] = cur_trma_object_rec
        self._cur_trma_object_audit.append(f"CUR:trma:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_trma_object_rec

    def entropy_objective_map_buckets(self, cur_trma_object_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ObjectiveMap."""
        if not cur_trma_object_points:
            return {"entity": "ObjectiveMap", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        cur_trma_object_lo, cur_trma_object_hi = min(cur_trma_object_points), max(cur_trma_object_points)
        cur_trma_object_span = (cur_trma_object_hi - cur_trma_object_lo) or 1.0
        cur_trma_object_hist = [0] * bins
        for cur_trma_object_p in cur_trma_object_points:
            cur_trma_object_bi = min(bins - 1, int(((cur_trma_object_p - cur_trma_object_lo) / cur_trma_object_span) * bins))
            cur_trma_object_hist[cur_trma_object_bi] += 1
        cur_trma_object_tot = float(len(cur_trma_object_points))
        cur_trma_object_ent = -sum((c / cur_trma_object_tot) * math.log2(c / cur_trma_object_tot) for c in cur_trma_object_hist if c > 0)
        return {
            "entity": "ObjectiveMap",
            "bins": cur_trma_object_hist,
            "entropy": round(cur_trma_object_ent, 4),
        }

    def filter_objective_map_above_trma(self, min_coverage_ratio: float = 17.0) -> List[CurriculumTransactionManagerObjectiveMapRecord]:
        """Return ObjectiveMap records in transaction_manager where coverage_ratio_trma >= threshold."""
        return [r for r in self._cur_trma_object_registry.values() if r.coverage_ratio_trma >= min_coverage_ratio]

    def export_objective_map_snapshot_trma(self) -> str:
        """Serialize ObjectiveMap transaction_manager registry state as JSON snapshot."""
        cur_trma_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_trma_stage,
                "coverage_ratio": r.coverage_ratio_trma,
                "score": r.compute_objective_map_score_trma(),
            }
            for r in self._cur_trma_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "transaction_manager", "entity": "ObjectiveMap", "rows": cur_trma_object_rows}, indent=2)

@dataclass
class CurriculumTransactionManagerPacingGuideRecord:
    """Transaction & Rollback Manager record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_trma_stage: str = "ACTIVE"
    sequence_gap_trma: float = 25.1
    cur_trma_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "trma", "pacing_guide"])
    cur_trma_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_trma(self, weight: float = 1.68) -> float:
        """Evaluate trma weighted sequence_gap score for PacingGuide."""
        cur_trma_pacing_raw = (self.sequence_gap_trma * weight) + 4.1
        cur_trma_pacing_clamped = max(21.0, min(174.0, cur_trma_pacing_raw))
        return round(cur_trma_pacing_clamped, 4)

    def validate_pacing_guide_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide transaction_manager invariants and sequence_gap bounds [21.0, 174.0]."""
        cur_trma_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_trma_pacing_issues.append("CUR-trma-04: missing pacing_guide_id")
        if self.sequence_gap_trma < 21.0 or self.sequence_gap_trma > 174.0:
            cur_trma_pacing_issues.append(f"CUR-trma-04: sequence_gap={self.sequence_gap_trma} outside [21.0, 174.0]")
        if self.curriculum_trma_stage not in CUR_TRANSACTION_MANAGER_STATES:
            cur_trma_pacing_issues.append(f"CUR-trma-04: invalid stage {self.curriculum_trma_stage}")
        return len(cur_trma_pacing_issues) == 0, cur_trma_pacing_issues


class CurriculumTransactionManagerPacingGuideProcessor:
    """Transaction & Rollback Manager processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 174
    CUR_PACING_GUIDE_FACTOR = 1.68

    def __init__(self):
        self._cur_trma_pacing_registry: Dict[str, CurriculumTransactionManagerPacingGuideRecord] = {}
        self._cur_trma_pacing_audit: List[str] = []

    def upsert_pacing_guide_trma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumTransactionManagerPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in transaction_manager."""
        cur_trma_pacing_rec = CurriculumTransactionManagerPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_trma_stage=stage,
            sequence_gap_trma=float(value),
        )
        self._cur_trma_pacing_registry[rec_id] = cur_trma_pacing_rec
        self._cur_trma_pacing_audit.append(f"CUR:trma:PacingGuide:{rec_id}={value:.2f}")
        return cur_trma_pacing_rec

    def evaluate_pacing_guide_cohort(self, cur_trma_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingGuide cohort dispersion and z-score outlier count."""
        if not cur_trma_pacing_samples:
            return {"entity": "PacingGuide", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        cur_trma_pacing_scaled = [round((v * self.CUR_PACING_GUIDE_FACTOR) + 4.1, 4) for v in cur_trma_pacing_samples]
        cur_trma_pacing_n = len(cur_trma_pacing_scaled)
        cur_trma_pacing_mean = sum(cur_trma_pacing_scaled) / float(cur_trma_pacing_n)
        cur_trma_pacing_var = sum((x - cur_trma_pacing_mean) ** 2 for x in cur_trma_pacing_scaled) / float(cur_trma_pacing_n)
        cur_trma_pacing_std = math.sqrt(cur_trma_pacing_var) or 1e-6
        cur_trma_pacing_outliers = sum(1 for x in cur_trma_pacing_scaled if abs(x - cur_trma_pacing_mean) > 2.0 * cur_trma_pacing_std)
        return {
            "entity": "PacingGuide",
            "metric": "sequence_gap",
            "count": cur_trma_pacing_n,
            "mean": round(cur_trma_pacing_mean, 4),
            "std_dev": round(cur_trma_pacing_std, 4),
            "outliers": cur_trma_pacing_outliers,
        }

    def filter_pacing_guide_above_trma(self, min_sequence_gap: float = 31.5) -> List[CurriculumTransactionManagerPacingGuideRecord]:
        """Return PacingGuide records in transaction_manager where sequence_gap_trma >= threshold."""
        return [r for r in self._cur_trma_pacing_registry.values() if r.sequence_gap_trma >= min_sequence_gap]

    def export_pacing_guide_snapshot_trma(self) -> str:
        """Serialize PacingGuide transaction_manager registry state as JSON snapshot."""
        cur_trma_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_trma_stage,
                "sequence_gap": r.sequence_gap_trma,
                "score": r.compute_pacing_guide_score_trma(),
            }
            for r in self._cur_trma_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "transaction_manager", "entity": "PacingGuide", "rows": cur_trma_pacing_rows}, indent=2)

@dataclass
class CurriculumTransactionManagerTopicClusterRecord:
    """Transaction & Rollback Manager record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_trma_stage: str = "OUTLINED"
    unit_hours_trma: float = 11.0
    cur_trma_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "trma", "topic_cluster"])
    cur_trma_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_trma(self, weight: float = 1.0) -> float:
        """Evaluate trma weighted unit_hours score for TopicCluster."""
        cur_trma_topic__raw = (self.unit_hours_trma * weight) + 4.0
        cur_trma_topic__clamped = max(7.0, min(53.0, cur_trma_topic__raw))
        return round(cur_trma_topic__clamped, 4)

    def validate_topic_cluster_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster transaction_manager invariants and unit_hours bounds [7.0, 53.0]."""
        cur_trma_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_trma_topic__issues.append("CUR-trma-05: missing topic_cluster_id")
        if self.unit_hours_trma < 7.0 or self.unit_hours_trma > 53.0:
            cur_trma_topic__issues.append(f"CUR-trma-05: unit_hours={self.unit_hours_trma} outside [7.0, 53.0]")
        if self.curriculum_trma_stage not in CUR_TRANSACTION_MANAGER_STATES:
            cur_trma_topic__issues.append(f"CUR-trma-05: invalid stage {self.curriculum_trma_stage}")
        return len(cur_trma_topic__issues) == 0, cur_trma_topic__issues


class CurriculumTransactionManagerTopicClusterProcessor:
    """Transaction & Rollback Manager processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 53
    CUR_TOPIC_CLUSTER_FACTOR = 1.0

    def __init__(self):
        self._cur_trma_topic__registry: Dict[str, CurriculumTransactionManagerTopicClusterRecord] = {}
        self._cur_trma_topic__audit: List[str] = []

    def upsert_topic_cluster_trma(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumTransactionManagerTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in transaction_manager."""
        cur_trma_topic__rec = CurriculumTransactionManagerTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_trma_stage=stage,
            unit_hours_trma=float(value),
        )
        self._cur_trma_topic__registry[rec_id] = cur_trma_topic__rec
        self._cur_trma_topic__audit.append(f"CUR:trma:TopicCluster:{rec_id}={value:.2f}")
        return cur_trma_topic__rec

    def smooth_topic_cluster_series(self, cur_trma_topic__series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over TopicCluster unit_hours time series."""
        if not cur_trma_topic__series:
            return {"entity": "TopicCluster", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        cur_trma_topic__ema = cur_trma_topic__series[0] * self.CUR_TOPIC_CLUSTER_FACTOR
        cur_trma_topic__prev = cur_trma_topic__ema
        for cur_trma_topic__pt in cur_trma_topic__series[1:]:
            cur_trma_topic__prev = cur_trma_topic__ema
            cur_trma_topic__adj = (cur_trma_topic__pt * self.CUR_TOPIC_CLUSTER_FACTOR) + 4.0
            cur_trma_topic__ema = (alpha * cur_trma_topic__adj) + ((1.0 - alpha) * cur_trma_topic__ema)
        return {
            "entity": "TopicCluster",
            "metric": "unit_hours",
            "ema": round(cur_trma_topic__ema, 4),
            "slope": round(cur_trma_topic__ema - cur_trma_topic__prev, 4),
        }

    def filter_topic_cluster_above_trma(self, min_unit_hours: float = 21.0) -> List[CurriculumTransactionManagerTopicClusterRecord]:
        """Return TopicCluster records in transaction_manager where unit_hours_trma >= threshold."""
        return [r for r in self._cur_trma_topic__registry.values() if r.unit_hours_trma >= min_unit_hours]

    def export_topic_cluster_snapshot_trma(self) -> str:
        """Serialize TopicCluster transaction_manager registry state as JSON snapshot."""
        cur_trma_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_trma_stage,
                "unit_hours": r.unit_hours_trma,
                "score": r.compute_topic_cluster_score_trma(),
            }
            for r in self._cur_trma_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "transaction_manager", "entity": "TopicCluster", "rows": cur_trma_topic__rows}, indent=2)

@dataclass
class CurriculumTransactionManagerCreditWeightRecord:
    """Transaction & Rollback Manager record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_trma_stage: str = "STRUCTURED"
    depth_level_trma: float = 21.9
    cur_trma_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "trma", "credit_weight"])
    cur_trma_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_trma(self, weight: float = 1.17) -> float:
        """Evaluate trma weighted depth_level score for CreditWeight."""
        cur_trma_credit_raw = (self.depth_level_trma * weight) + 3.9
        cur_trma_credit_clamped = max(18.0, min(82.0, cur_trma_credit_raw))
        return round(cur_trma_credit_clamped, 4)

    def validate_credit_weight_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight transaction_manager invariants and depth_level bounds [18.0, 82.0]."""
        cur_trma_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_trma_credit_issues.append("CUR-trma-06: missing credit_weight_id")
        if self.depth_level_trma < 18.0 or self.depth_level_trma > 82.0:
            cur_trma_credit_issues.append(f"CUR-trma-06: depth_level={self.depth_level_trma} outside [18.0, 82.0]")
        if self.curriculum_trma_stage not in CUR_TRANSACTION_MANAGER_STATES:
            cur_trma_credit_issues.append(f"CUR-trma-06: invalid stage {self.curriculum_trma_stage}")
        return len(cur_trma_credit_issues) == 0, cur_trma_credit_issues


class CurriculumTransactionManagerCreditWeightProcessor:
    """Transaction & Rollback Manager processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 82
    CUR_CREDIT_WEIGHT_FACTOR = 1.17

    def __init__(self):
        self._cur_trma_credit_registry: Dict[str, CurriculumTransactionManagerCreditWeightRecord] = {}
        self._cur_trma_credit_audit: List[str] = []

    def upsert_credit_weight_trma(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumTransactionManagerCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in transaction_manager."""
        cur_trma_credit_rec = CurriculumTransactionManagerCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_trma_stage=stage,
            depth_level_trma=float(value),
        )
        self._cur_trma_credit_registry[rec_id] = cur_trma_credit_rec
        self._cur_trma_credit_audit.append(f"CUR:trma:CreditWeight:{rec_id}={value:.2f}")
        return cur_trma_credit_rec

    def quantiles_credit_weight_band(self, cur_trma_credit_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CreditWeight depth_level."""
        if not cur_trma_credit_values:
            return {"entity": "CreditWeight", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_trma_credit_sorted = sorted(round(v * self.CUR_CREDIT_WEIGHT_FACTOR + 3.9, 4) for v in cur_trma_credit_values)
        cur_trma_credit_k = len(cur_trma_credit_sorted) - 1
        cur_trma_credit_p25 = cur_trma_credit_sorted[int(0.25 * cur_trma_credit_k)]
        cur_trma_credit_p50 = cur_trma_credit_sorted[int(0.50 * cur_trma_credit_k)]
        cur_trma_credit_p90 = cur_trma_credit_sorted[int(0.90 * cur_trma_credit_k)]
        return {
            "entity": "CreditWeight",
            "metric": "depth_level",
            "p25": cur_trma_credit_p25,
            "p50": cur_trma_credit_p50,
            "p90": cur_trma_credit_p90,
        }

    def filter_credit_weight_above_trma(self, min_depth_level: float = 35.5) -> List[CurriculumTransactionManagerCreditWeightRecord]:
        """Return CreditWeight records in transaction_manager where depth_level_trma >= threshold."""
        return [r for r in self._cur_trma_credit_registry.values() if r.depth_level_trma >= min_depth_level]

    def export_credit_weight_snapshot_trma(self) -> str:
        """Serialize CreditWeight transaction_manager registry state as JSON snapshot."""
        cur_trma_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_trma_stage,
                "depth_level": r.depth_level_trma,
                "score": r.compute_credit_weight_score_trma(),
            }
            for r in self._cur_trma_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "transaction_manager", "entity": "CreditWeight", "rows": cur_trma_credit_rows}, indent=2)
