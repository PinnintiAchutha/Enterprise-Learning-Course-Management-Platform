"""Enterprise LMS Curriculum: Full-Text Search Indexer.

Domain Code: CUR | Module: curriculum.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ModuleTree, LessonSequence, and ObjectiveMap.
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

CUR_SEARCH_INDEXER_VERSION = "2.6.8"
CUR_SEARCH_INDEXER_SEED = 278
CUR_SEARCH_INDEXER_STATES = ('OUTLINED', 'STRUCTURED', 'VALIDATED', 'ACTIVE')
CUR_SEARCH_INDEXER_METRICS = ('unit_hours', 'depth_level', 'coverage_ratio', 'sequence_gap')


@dataclass
class CurriculumSearchIndexerDescriptor:
    """Typed descriptor for Curriculum ModuleTree (CUR)."""
    curriculum_uid: str = field(default_factory=lambda: f"CUR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ModuleTree"
    lifecycle_state: str = "OUTLINED"
    unit_hours: float = 0.53
    depth_level: float = 1.4
    coverage_ratio: float = 18.0
    sequence_gap: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["curriculum", "cur", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cur(self) -> str:
        """Generate deterministic SHA-256 signature for ModuleTree."""
        raw_str = f"{self.curriculum_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unit_hours:.4f}|cur_search_indexer_278"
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

class CurriculumSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Curriculum (CUR)."""

    def __init__(self):
        self._curriculum_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_cur(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_module_tree(self, doc_id: str, text: str) -> int:
        """Index ModuleTree document text into inverted postings."""
        tokens = self._tokenize_cur(text)
        self._curriculum_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_lesson_sequence(self, query: str, limit: int = 18) -> List[Tuple[str, float]]:
        """Rank matching LessonSequence documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_cur(query)
        n_docs = len(self._curriculum_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class CurriculumSearchIndexerModuleTreeRecord:
    """Full-Text Search Indexer record for ModuleTree in Curriculum (CUR)."""
    module_tree_id: str
    curriculum_sein_stage: str = "OUTLINED"
    unit_hours_sein: float = 7.5
    cur_sein_module_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "module_tree"])
    cur_sein_module_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_module_tree_score_sein(self, weight: float = 1.23) -> float:
        """Evaluate sein weighted unit_hours score for ModuleTree."""
        cur_sein_module_raw = (self.unit_hours_sein * weight) + 3.5
        cur_sein_module_clamped = max(4.0, min(178.0, cur_sein_module_raw))
        return round(cur_sein_module_clamped, 4)

    def validate_module_tree_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ModuleTree search_indexer invariants and unit_hours bounds [4.0, 178.0]."""
        cur_sein_module_issues: List[str] = []
        if not self.module_tree_id:
            cur_sein_module_issues.append("CUR-sein-01: missing module_tree_id")
        if self.unit_hours_sein < 4.0 or self.unit_hours_sein > 178.0:
            cur_sein_module_issues.append(f"CUR-sein-01: unit_hours={self.unit_hours_sein} outside [4.0, 178.0]")
        if self.curriculum_sein_stage not in CUR_SEARCH_INDEXER_STATES:
            cur_sein_module_issues.append(f"CUR-sein-01: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_module_issues) == 0, cur_sein_module_issues


class CurriculumSearchIndexerModuleTreeProcessor:
    """Full-Text Search Indexer processor for ModuleTree within Curriculum (CUR)."""

    CUR_MODULE_TREE_LIMIT = 178
    CUR_MODULE_TREE_FACTOR = 1.23

    def __init__(self):
        self._cur_sein_module_registry: Dict[str, CurriculumSearchIndexerModuleTreeRecord] = {}
        self._cur_sein_module_audit: List[str] = []

    def upsert_module_tree_sein(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumSearchIndexerModuleTreeRecord:
        """Create or update ModuleTree record with unit_hours in search_indexer."""
        cur_sein_module_rec = CurriculumSearchIndexerModuleTreeRecord(
            module_tree_id=rec_id,
            curriculum_sein_stage=stage,
            unit_hours_sein=float(value),
        )
        self._cur_sein_module_registry[rec_id] = cur_sein_module_rec
        self._cur_sein_module_audit.append(f"CUR:sein:ModuleTree:{rec_id}={value:.2f}")
        return cur_sein_module_rec

    def evaluate_module_tree_cohort(self, cur_sein_module_samples: List[float]) -> Dict[str, Any]:
        """Compute ModuleTree cohort dispersion and z-score outlier count."""
        if not cur_sein_module_samples:
            return {"entity": "ModuleTree", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cur_sein_module_scaled = [round((v * self.CUR_MODULE_TREE_FACTOR) + 3.5, 4) for v in cur_sein_module_samples]
        cur_sein_module_n = len(cur_sein_module_scaled)
        cur_sein_module_mean = sum(cur_sein_module_scaled) / float(cur_sein_module_n)
        cur_sein_module_var = sum((x - cur_sein_module_mean) ** 2 for x in cur_sein_module_scaled) / float(cur_sein_module_n)
        cur_sein_module_std = math.sqrt(cur_sein_module_var) or 1e-6
        cur_sein_module_outliers = sum(1 for x in cur_sein_module_scaled if abs(x - cur_sein_module_mean) > 2.0 * cur_sein_module_std)
        return {
            "entity": "ModuleTree",
            "metric": "unit_hours",
            "count": cur_sein_module_n,
            "mean": round(cur_sein_module_mean, 4),
            "std_dev": round(cur_sein_module_std, 4),
            "outliers": cur_sein_module_outliers,
        }

    def filter_module_tree_above_sein(self, min_unit_hours: float = 4.0) -> List[CurriculumSearchIndexerModuleTreeRecord]:
        """Return ModuleTree records in search_indexer where unit_hours_sein >= threshold."""
        return [r for r in self._cur_sein_module_registry.values() if r.unit_hours_sein >= min_unit_hours]

    def export_module_tree_snapshot_sein(self) -> str:
        """Serialize ModuleTree search_indexer registry state as JSON snapshot."""
        cur_sein_module_rows = [
            {
                "id": r.module_tree_id,
                "stage": r.curriculum_sein_stage,
                "unit_hours": r.unit_hours_sein,
                "score": r.compute_module_tree_score_sein(),
            }
            for r in self._cur_sein_module_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "search_indexer", "entity": "ModuleTree", "rows": cur_sein_module_rows}, indent=2)

@dataclass
class CurriculumSearchIndexerLessonSequenceRecord:
    """Full-Text Search Indexer record for LessonSequence in Curriculum (CUR)."""
    lesson_sequence_id: str
    curriculum_sein_stage: str = "STRUCTURED"
    depth_level_sein: float = 18.1
    cur_sein_lesson_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "lesson_sequence"])
    cur_sein_lesson_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lesson_sequence_score_sein(self, weight: float = 1.4) -> float:
        """Evaluate sein weighted depth_level score for LessonSequence."""
        cur_sein_lesson_raw = (self.depth_level_sein * weight) + 3.1
        cur_sein_lesson_clamped = max(15.0, min(57.0, cur_sein_lesson_raw))
        return round(cur_sein_lesson_clamped, 4)

    def validate_lesson_sequence_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LessonSequence search_indexer invariants and depth_level bounds [15.0, 57.0]."""
        cur_sein_lesson_issues: List[str] = []
        if not self.lesson_sequence_id:
            cur_sein_lesson_issues.append("CUR-sein-02: missing lesson_sequence_id")
        if self.depth_level_sein < 15.0 or self.depth_level_sein > 57.0:
            cur_sein_lesson_issues.append(f"CUR-sein-02: depth_level={self.depth_level_sein} outside [15.0, 57.0]")
        if self.curriculum_sein_stage not in CUR_SEARCH_INDEXER_STATES:
            cur_sein_lesson_issues.append(f"CUR-sein-02: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_lesson_issues) == 0, cur_sein_lesson_issues


class CurriculumSearchIndexerLessonSequenceProcessor:
    """Full-Text Search Indexer processor for LessonSequence within Curriculum (CUR)."""

    CUR_LESSON_SEQUENCE_LIMIT = 57
    CUR_LESSON_SEQUENCE_FACTOR = 1.4

    def __init__(self):
        self._cur_sein_lesson_registry: Dict[str, CurriculumSearchIndexerLessonSequenceRecord] = {}
        self._cur_sein_lesson_audit: List[str] = []

    def upsert_lesson_sequence_sein(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumSearchIndexerLessonSequenceRecord:
        """Create or update LessonSequence record with depth_level in search_indexer."""
        cur_sein_lesson_rec = CurriculumSearchIndexerLessonSequenceRecord(
            lesson_sequence_id=rec_id,
            curriculum_sein_stage=stage,
            depth_level_sein=float(value),
        )
        self._cur_sein_lesson_registry[rec_id] = cur_sein_lesson_rec
        self._cur_sein_lesson_audit.append(f"CUR:sein:LessonSequence:{rec_id}={value:.2f}")
        return cur_sein_lesson_rec

    def smooth_lesson_sequence_series(self, cur_sein_lesson_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over LessonSequence depth_level time series."""
        if not cur_sein_lesson_series:
            return {"entity": "LessonSequence", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cur_sein_lesson_ema = cur_sein_lesson_series[0] * self.CUR_LESSON_SEQUENCE_FACTOR
        cur_sein_lesson_prev = cur_sein_lesson_ema
        for cur_sein_lesson_pt in cur_sein_lesson_series[1:]:
            cur_sein_lesson_prev = cur_sein_lesson_ema
            cur_sein_lesson_adj = (cur_sein_lesson_pt * self.CUR_LESSON_SEQUENCE_FACTOR) + 3.1
            cur_sein_lesson_ema = (alpha * cur_sein_lesson_adj) + ((1.0 - alpha) * cur_sein_lesson_ema)
        return {
            "entity": "LessonSequence",
            "metric": "depth_level",
            "ema": round(cur_sein_lesson_ema, 4),
            "slope": round(cur_sein_lesson_ema - cur_sein_lesson_prev, 4),
        }

    def filter_lesson_sequence_above_sein(self, min_depth_level: float = 18.5) -> List[CurriculumSearchIndexerLessonSequenceRecord]:
        """Return LessonSequence records in search_indexer where depth_level_sein >= threshold."""
        return [r for r in self._cur_sein_lesson_registry.values() if r.depth_level_sein >= min_depth_level]

    def export_lesson_sequence_snapshot_sein(self) -> str:
        """Serialize LessonSequence search_indexer registry state as JSON snapshot."""
        cur_sein_lesson_rows = [
            {
                "id": r.lesson_sequence_id,
                "stage": r.curriculum_sein_stage,
                "depth_level": r.depth_level_sein,
                "score": r.compute_lesson_sequence_score_sein(),
            }
            for r in self._cur_sein_lesson_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "search_indexer", "entity": "LessonSequence", "rows": cur_sein_lesson_rows}, indent=2)

@dataclass
class CurriculumSearchIndexerObjectiveMapRecord:
    """Full-Text Search Indexer record for ObjectiveMap in Curriculum (CUR)."""
    objective_map_id: str
    curriculum_sein_stage: str = "VALIDATED"
    coverage_ratio_sein: float = 3.7
    cur_sein_object_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "objective_map"])
    cur_sein_object_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_objective_map_score_sein(self, weight: float = 1.57) -> float:
        """Evaluate sein weighted coverage_ratio score for ObjectiveMap."""
        cur_sein_object_raw = (self.coverage_ratio_sein * weight) + 2.7
        cur_sein_object_clamped = max(1.0, min(86.0, cur_sein_object_raw))
        return round(cur_sein_object_clamped, 4)

    def validate_objective_map_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ObjectiveMap search_indexer invariants and coverage_ratio bounds [1.0, 86.0]."""
        cur_sein_object_issues: List[str] = []
        if not self.objective_map_id:
            cur_sein_object_issues.append("CUR-sein-03: missing objective_map_id")
        if self.coverage_ratio_sein < 1.0 or self.coverage_ratio_sein > 86.0:
            cur_sein_object_issues.append(f"CUR-sein-03: coverage_ratio={self.coverage_ratio_sein} outside [1.0, 86.0]")
        if self.curriculum_sein_stage not in CUR_SEARCH_INDEXER_STATES:
            cur_sein_object_issues.append(f"CUR-sein-03: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_object_issues) == 0, cur_sein_object_issues


class CurriculumSearchIndexerObjectiveMapProcessor:
    """Full-Text Search Indexer processor for ObjectiveMap within Curriculum (CUR)."""

    CUR_OBJECTIVE_MAP_LIMIT = 86
    CUR_OBJECTIVE_MAP_FACTOR = 1.57

    def __init__(self):
        self._cur_sein_object_registry: Dict[str, CurriculumSearchIndexerObjectiveMapRecord] = {}
        self._cur_sein_object_audit: List[str] = []

    def upsert_objective_map_sein(self, rec_id: str, value: float, stage: str = "VALIDATED") -> CurriculumSearchIndexerObjectiveMapRecord:
        """Create or update ObjectiveMap record with coverage_ratio in search_indexer."""
        cur_sein_object_rec = CurriculumSearchIndexerObjectiveMapRecord(
            objective_map_id=rec_id,
            curriculum_sein_stage=stage,
            coverage_ratio_sein=float(value),
        )
        self._cur_sein_object_registry[rec_id] = cur_sein_object_rec
        self._cur_sein_object_audit.append(f"CUR:sein:ObjectiveMap:{rec_id}={value:.2f}")
        return cur_sein_object_rec

    def quantiles_objective_map_band(self, cur_sein_object_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ObjectiveMap coverage_ratio."""
        if not cur_sein_object_values:
            return {"entity": "ObjectiveMap", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cur_sein_object_sorted = sorted(round(v * self.CUR_OBJECTIVE_MAP_FACTOR + 2.7, 4) for v in cur_sein_object_values)
        cur_sein_object_k = len(cur_sein_object_sorted) - 1
        cur_sein_object_p25 = cur_sein_object_sorted[int(0.25 * cur_sein_object_k)]
        cur_sein_object_p50 = cur_sein_object_sorted[int(0.50 * cur_sein_object_k)]
        cur_sein_object_p90 = cur_sein_object_sorted[int(0.90 * cur_sein_object_k)]
        return {
            "entity": "ObjectiveMap",
            "metric": "coverage_ratio",
            "p25": cur_sein_object_p25,
            "p50": cur_sein_object_p50,
            "p90": cur_sein_object_p90,
        }

    def filter_objective_map_above_sein(self, min_coverage_ratio: float = 8.0) -> List[CurriculumSearchIndexerObjectiveMapRecord]:
        """Return ObjectiveMap records in search_indexer where coverage_ratio_sein >= threshold."""
        return [r for r in self._cur_sein_object_registry.values() if r.coverage_ratio_sein >= min_coverage_ratio]

    def export_objective_map_snapshot_sein(self) -> str:
        """Serialize ObjectiveMap search_indexer registry state as JSON snapshot."""
        cur_sein_object_rows = [
            {
                "id": r.objective_map_id,
                "stage": r.curriculum_sein_stage,
                "coverage_ratio": r.coverage_ratio_sein,
                "score": r.compute_objective_map_score_sein(),
            }
            for r in self._cur_sein_object_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "search_indexer", "entity": "ObjectiveMap", "rows": cur_sein_object_rows}, indent=2)

@dataclass
class CurriculumSearchIndexerPacingGuideRecord:
    """Full-Text Search Indexer record for PacingGuide in Curriculum (CUR)."""
    pacing_guide_id: str
    curriculum_sein_stage: str = "ACTIVE"
    sequence_gap_sein: float = 14.3
    cur_sein_pacing_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "pacing_guide"])
    cur_sein_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_guide_score_sein(self, weight: float = 1.74) -> float:
        """Evaluate sein weighted sequence_gap score for PacingGuide."""
        cur_sein_pacing_raw = (self.sequence_gap_sein * weight) + 2.3
        cur_sein_pacing_clamped = max(12.0, min(115.0, cur_sein_pacing_raw))
        return round(cur_sein_pacing_clamped, 4)

    def validate_pacing_guide_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PacingGuide search_indexer invariants and sequence_gap bounds [12.0, 115.0]."""
        cur_sein_pacing_issues: List[str] = []
        if not self.pacing_guide_id:
            cur_sein_pacing_issues.append("CUR-sein-04: missing pacing_guide_id")
        if self.sequence_gap_sein < 12.0 or self.sequence_gap_sein > 115.0:
            cur_sein_pacing_issues.append(f"CUR-sein-04: sequence_gap={self.sequence_gap_sein} outside [12.0, 115.0]")
        if self.curriculum_sein_stage not in CUR_SEARCH_INDEXER_STATES:
            cur_sein_pacing_issues.append(f"CUR-sein-04: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_pacing_issues) == 0, cur_sein_pacing_issues


class CurriculumSearchIndexerPacingGuideProcessor:
    """Full-Text Search Indexer processor for PacingGuide within Curriculum (CUR)."""

    CUR_PACING_GUIDE_LIMIT = 115
    CUR_PACING_GUIDE_FACTOR = 1.74

    def __init__(self):
        self._cur_sein_pacing_registry: Dict[str, CurriculumSearchIndexerPacingGuideRecord] = {}
        self._cur_sein_pacing_audit: List[str] = []

    def upsert_pacing_guide_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> CurriculumSearchIndexerPacingGuideRecord:
        """Create or update PacingGuide record with sequence_gap in search_indexer."""
        cur_sein_pacing_rec = CurriculumSearchIndexerPacingGuideRecord(
            pacing_guide_id=rec_id,
            curriculum_sein_stage=stage,
            sequence_gap_sein=float(value),
        )
        self._cur_sein_pacing_registry[rec_id] = cur_sein_pacing_rec
        self._cur_sein_pacing_audit.append(f"CUR:sein:PacingGuide:{rec_id}={value:.2f}")
        return cur_sein_pacing_rec

    def audit_pacing_guide_drift(self, cur_sein_pacing_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PacingGuide threshold drift and integrity digest."""
        cur_sein_pacing_breaches = [x for x in cur_sein_pacing_obs if x < 12.0 or x > 115.0]
        cur_sein_pacing_digest_src = f"CUR:sein:PacingGuide:{len(cur_sein_pacing_obs)}:{len(cur_sein_pacing_breaches)}"
        cur_sein_pacing_digest = hashlib.sha256(cur_sein_pacing_digest_src.encode("utf-8")).hexdigest()[:16]
        cur_sein_pacing_ratio = round(len(cur_sein_pacing_breaches) / float(len(cur_sein_pacing_obs)), 4) if cur_sein_pacing_obs else 0.0
        return {
            "entity": "PacingGuide",
            "total": len(cur_sein_pacing_obs),
            "breaches": len(cur_sein_pacing_breaches),
            "breach_ratio": cur_sein_pacing_ratio,
            "digest": cur_sein_pacing_digest,
        }

    def filter_pacing_guide_above_sein(self, min_sequence_gap: float = 22.5) -> List[CurriculumSearchIndexerPacingGuideRecord]:
        """Return PacingGuide records in search_indexer where sequence_gap_sein >= threshold."""
        return [r for r in self._cur_sein_pacing_registry.values() if r.sequence_gap_sein >= min_sequence_gap]

    def export_pacing_guide_snapshot_sein(self) -> str:
        """Serialize PacingGuide search_indexer registry state as JSON snapshot."""
        cur_sein_pacing_rows = [
            {
                "id": r.pacing_guide_id,
                "stage": r.curriculum_sein_stage,
                "sequence_gap": r.sequence_gap_sein,
                "score": r.compute_pacing_guide_score_sein(),
            }
            for r in self._cur_sein_pacing_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "search_indexer", "entity": "PacingGuide", "rows": cur_sein_pacing_rows}, indent=2)

@dataclass
class CurriculumSearchIndexerTopicClusterRecord:
    """Full-Text Search Indexer record for TopicCluster in Curriculum (CUR)."""
    topic_cluster_id: str
    curriculum_sein_stage: str = "OUTLINED"
    unit_hours_sein: float = 24.9
    cur_sein_topic__tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "topic_cluster"])
    cur_sein_topic__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_topic_cluster_score_sein(self, weight: float = 1.06) -> float:
        """Evaluate sein weighted unit_hours score for TopicCluster."""
        cur_sein_topic__raw = (self.unit_hours_sein * weight) + 1.9
        cur_sein_topic__clamped = max(23.0, min(144.0, cur_sein_topic__raw))
        return round(cur_sein_topic__clamped, 4)

    def validate_topic_cluster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TopicCluster search_indexer invariants and unit_hours bounds [23.0, 144.0]."""
        cur_sein_topic__issues: List[str] = []
        if not self.topic_cluster_id:
            cur_sein_topic__issues.append("CUR-sein-05: missing topic_cluster_id")
        if self.unit_hours_sein < 23.0 or self.unit_hours_sein > 144.0:
            cur_sein_topic__issues.append(f"CUR-sein-05: unit_hours={self.unit_hours_sein} outside [23.0, 144.0]")
        if self.curriculum_sein_stage not in CUR_SEARCH_INDEXER_STATES:
            cur_sein_topic__issues.append(f"CUR-sein-05: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_topic__issues) == 0, cur_sein_topic__issues


class CurriculumSearchIndexerTopicClusterProcessor:
    """Full-Text Search Indexer processor for TopicCluster within Curriculum (CUR)."""

    CUR_TOPIC_CLUSTER_LIMIT = 144
    CUR_TOPIC_CLUSTER_FACTOR = 1.06

    def __init__(self):
        self._cur_sein_topic__registry: Dict[str, CurriculumSearchIndexerTopicClusterRecord] = {}
        self._cur_sein_topic__audit: List[str] = []

    def upsert_topic_cluster_sein(self, rec_id: str, value: float, stage: str = "OUTLINED") -> CurriculumSearchIndexerTopicClusterRecord:
        """Create or update TopicCluster record with unit_hours in search_indexer."""
        cur_sein_topic__rec = CurriculumSearchIndexerTopicClusterRecord(
            topic_cluster_id=rec_id,
            curriculum_sein_stage=stage,
            unit_hours_sein=float(value),
        )
        self._cur_sein_topic__registry[rec_id] = cur_sein_topic__rec
        self._cur_sein_topic__audit.append(f"CUR:sein:TopicCluster:{rec_id}={value:.2f}")
        return cur_sein_topic__rec

    def entropy_topic_cluster_buckets(self, cur_sein_topic__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TopicCluster."""
        if not cur_sein_topic__points:
            return {"entity": "TopicCluster", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cur_sein_topic__lo, cur_sein_topic__hi = min(cur_sein_topic__points), max(cur_sein_topic__points)
        cur_sein_topic__span = (cur_sein_topic__hi - cur_sein_topic__lo) or 1.0
        cur_sein_topic__hist = [0] * bins
        for cur_sein_topic__p in cur_sein_topic__points:
            cur_sein_topic__bi = min(bins - 1, int(((cur_sein_topic__p - cur_sein_topic__lo) / cur_sein_topic__span) * bins))
            cur_sein_topic__hist[cur_sein_topic__bi] += 1
        cur_sein_topic__tot = float(len(cur_sein_topic__points))
        cur_sein_topic__ent = -sum((c / cur_sein_topic__tot) * math.log2(c / cur_sein_topic__tot) for c in cur_sein_topic__hist if c > 0)
        return {
            "entity": "TopicCluster",
            "bins": cur_sein_topic__hist,
            "entropy": round(cur_sein_topic__ent, 4),
        }

    def filter_topic_cluster_above_sein(self, min_unit_hours: float = 37.0) -> List[CurriculumSearchIndexerTopicClusterRecord]:
        """Return TopicCluster records in search_indexer where unit_hours_sein >= threshold."""
        return [r for r in self._cur_sein_topic__registry.values() if r.unit_hours_sein >= min_unit_hours]

    def export_topic_cluster_snapshot_sein(self) -> str:
        """Serialize TopicCluster search_indexer registry state as JSON snapshot."""
        cur_sein_topic__rows = [
            {
                "id": r.topic_cluster_id,
                "stage": r.curriculum_sein_stage,
                "unit_hours": r.unit_hours_sein,
                "score": r.compute_topic_cluster_score_sein(),
            }
            for r in self._cur_sein_topic__registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "search_indexer", "entity": "TopicCluster", "rows": cur_sein_topic__rows}, indent=2)

@dataclass
class CurriculumSearchIndexerCreditWeightRecord:
    """Full-Text Search Indexer record for CreditWeight in Curriculum (CUR)."""
    credit_weight_id: str
    curriculum_sein_stage: str = "STRUCTURED"
    depth_level_sein: float = 10.5
    cur_sein_credit_tags: List[str] = field(default_factory=lambda: ["CUR", "sein", "credit_weight"])
    cur_sein_credit_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credit_weight_score_sein(self, weight: float = 1.23) -> float:
        """Evaluate sein weighted depth_level score for CreditWeight."""
        cur_sein_credit_raw = (self.depth_level_sein * weight) + 1.5
        cur_sein_credit_clamped = max(9.0, min(173.0, cur_sein_credit_raw))
        return round(cur_sein_credit_clamped, 4)

    def validate_credit_weight_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CreditWeight search_indexer invariants and depth_level bounds [9.0, 173.0]."""
        cur_sein_credit_issues: List[str] = []
        if not self.credit_weight_id:
            cur_sein_credit_issues.append("CUR-sein-06: missing credit_weight_id")
        if self.depth_level_sein < 9.0 or self.depth_level_sein > 173.0:
            cur_sein_credit_issues.append(f"CUR-sein-06: depth_level={self.depth_level_sein} outside [9.0, 173.0]")
        if self.curriculum_sein_stage not in CUR_SEARCH_INDEXER_STATES:
            cur_sein_credit_issues.append(f"CUR-sein-06: invalid stage {self.curriculum_sein_stage}")
        return len(cur_sein_credit_issues) == 0, cur_sein_credit_issues


class CurriculumSearchIndexerCreditWeightProcessor:
    """Full-Text Search Indexer processor for CreditWeight within Curriculum (CUR)."""

    CUR_CREDIT_WEIGHT_LIMIT = 173
    CUR_CREDIT_WEIGHT_FACTOR = 1.23

    def __init__(self):
        self._cur_sein_credit_registry: Dict[str, CurriculumSearchIndexerCreditWeightRecord] = {}
        self._cur_sein_credit_audit: List[str] = []

    def upsert_credit_weight_sein(self, rec_id: str, value: float, stage: str = "STRUCTURED") -> CurriculumSearchIndexerCreditWeightRecord:
        """Create or update CreditWeight record with depth_level in search_indexer."""
        cur_sein_credit_rec = CurriculumSearchIndexerCreditWeightRecord(
            credit_weight_id=rec_id,
            curriculum_sein_stage=stage,
            depth_level_sein=float(value),
        )
        self._cur_sein_credit_registry[rec_id] = cur_sein_credit_rec
        self._cur_sein_credit_audit.append(f"CUR:sein:CreditWeight:{rec_id}={value:.2f}")
        return cur_sein_credit_rec

    def evaluate_credit_weight_cohort(self, cur_sein_credit_samples: List[float]) -> Dict[str, Any]:
        """Compute CreditWeight cohort dispersion and z-score outlier count."""
        if not cur_sein_credit_samples:
            return {"entity": "CreditWeight", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cur_sein_credit_scaled = [round((v * self.CUR_CREDIT_WEIGHT_FACTOR) + 1.5, 4) for v in cur_sein_credit_samples]
        cur_sein_credit_n = len(cur_sein_credit_scaled)
        cur_sein_credit_mean = sum(cur_sein_credit_scaled) / float(cur_sein_credit_n)
        cur_sein_credit_var = sum((x - cur_sein_credit_mean) ** 2 for x in cur_sein_credit_scaled) / float(cur_sein_credit_n)
        cur_sein_credit_std = math.sqrt(cur_sein_credit_var) or 1e-6
        cur_sein_credit_outliers = sum(1 for x in cur_sein_credit_scaled if abs(x - cur_sein_credit_mean) > 2.0 * cur_sein_credit_std)
        return {
            "entity": "CreditWeight",
            "metric": "depth_level",
            "count": cur_sein_credit_n,
            "mean": round(cur_sein_credit_mean, 4),
            "std_dev": round(cur_sein_credit_std, 4),
            "outliers": cur_sein_credit_outliers,
        }

    def filter_credit_weight_above_sein(self, min_depth_level: float = 26.5) -> List[CurriculumSearchIndexerCreditWeightRecord]:
        """Return CreditWeight records in search_indexer where depth_level_sein >= threshold."""
        return [r for r in self._cur_sein_credit_registry.values() if r.depth_level_sein >= min_depth_level]

    def export_credit_weight_snapshot_sein(self) -> str:
        """Serialize CreditWeight search_indexer registry state as JSON snapshot."""
        cur_sein_credit_rows = [
            {
                "id": r.credit_weight_id,
                "stage": r.curriculum_sein_stage,
                "depth_level": r.depth_level_sein,
                "score": r.compute_credit_weight_score_sein(),
            }
            for r in self._cur_sein_credit_registry.values()
        ]
        return json.dumps({"domain": "curriculum", "module": "search_indexer", "entity": "CreditWeight", "rows": cur_sein_credit_rows}, indent=2)
