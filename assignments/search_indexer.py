"""Enterprise LMS Assignments: Full-Text Search Indexer.

Domain Code: ASG | Module: assignments.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_SEARCH_INDEXER_VERSION = "2.6.2"
ASG_SEARCH_INDEXER_SEED = 212
ASG_SEARCH_INDEXER_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_SEARCH_INDEXER_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsSearchIndexerDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.37
    peer_variance: float = 1.1
    completion_ratio: float = 42.0
    rubric_score: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_search_indexer_212"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_asg_map(self) -> Dict[str, Any]:
        """Convert HomeworkTask descriptor to canonical dictionary."""
        return {
            "assignments_uid": self.assignments_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "late_penalty": self.late_penalty,
            "peer_variance": self.peer_variance,
            "completion_ratio": self.completion_ratio,
            "rubric_score": self.rubric_score,
            "signature": self.signature_asg(),
        }

class AssignmentsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Assignments (ASG)."""

    def __init__(self):
        self._assignments_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_asg(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_homework_task(self, doc_id: str, text: str) -> int:
        """Index HomeworkTask document text into inverted postings."""
        tokens = self._tokenize_asg(text)
        self._assignments_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_rubric_mapping(self, query: str, limit: int = 12) -> List[Tuple[str, float]]:
        """Rank matching RubricMapping documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_asg(query)
        n_docs = len(self._assignments_docs)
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
class AssignmentsSearchIndexerHomeworkTaskRecord:
    """Full-Text Search Indexer record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_sein_stage: str = "DRAFTED"
    late_penalty_sein: float = 15.5
    asg_sein_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "homework_task"])
    asg_sein_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_sein(self, weight: float = 1.42) -> float:
        """Evaluate sein weighted late_penalty score for HomeworkTask."""
        asg_sein_homewo_raw = (self.late_penalty_sein * weight) + 2.5
        asg_sein_homewo_clamped = max(13.0, min(112.0, asg_sein_homewo_raw))
        return round(asg_sein_homewo_clamped, 4)

    def validate_homework_task_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask search_indexer invariants and late_penalty bounds [13.0, 112.0]."""
        asg_sein_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_sein_homewo_issues.append("ASG-sein-01: missing homework_task_id")
        if self.late_penalty_sein < 13.0 or self.late_penalty_sein > 112.0:
            asg_sein_homewo_issues.append(f"ASG-sein-01: late_penalty={self.late_penalty_sein} outside [13.0, 112.0]")
        if self.assignments_sein_stage not in ASG_SEARCH_INDEXER_STATES:
            asg_sein_homewo_issues.append(f"ASG-sein-01: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_homewo_issues) == 0, asg_sein_homewo_issues


class AssignmentsSearchIndexerHomeworkTaskProcessor:
    """Full-Text Search Indexer processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 112
    ASG_HOMEWORK_TASK_FACTOR = 1.42

    def __init__(self):
        self._asg_sein_homewo_registry: Dict[str, AssignmentsSearchIndexerHomeworkTaskRecord] = {}
        self._asg_sein_homewo_audit: List[str] = []

    def upsert_homework_task_sein(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsSearchIndexerHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in search_indexer."""
        asg_sein_homewo_rec = AssignmentsSearchIndexerHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_sein_stage=stage,
            late_penalty_sein=float(value),
        )
        self._asg_sein_homewo_registry[rec_id] = asg_sein_homewo_rec
        self._asg_sein_homewo_audit.append(f"ASG:sein:HomeworkTask:{rec_id}={value:.2f}")
        return asg_sein_homewo_rec

    def evaluate_homework_task_cohort(self, asg_sein_homewo_samples: List[float]) -> Dict[str, Any]:
        """Compute HomeworkTask cohort dispersion and z-score outlier count."""
        if not asg_sein_homewo_samples:
            return {"entity": "HomeworkTask", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        asg_sein_homewo_scaled = [round((v * self.ASG_HOMEWORK_TASK_FACTOR) + 2.5, 4) for v in asg_sein_homewo_samples]
        asg_sein_homewo_n = len(asg_sein_homewo_scaled)
        asg_sein_homewo_mean = sum(asg_sein_homewo_scaled) / float(asg_sein_homewo_n)
        asg_sein_homewo_var = sum((x - asg_sein_homewo_mean) ** 2 for x in asg_sein_homewo_scaled) / float(asg_sein_homewo_n)
        asg_sein_homewo_std = math.sqrt(asg_sein_homewo_var) or 1e-6
        asg_sein_homewo_outliers = sum(1 for x in asg_sein_homewo_scaled if abs(x - asg_sein_homewo_mean) > 2.0 * asg_sein_homewo_std)
        return {
            "entity": "HomeworkTask",
            "metric": "late_penalty",
            "count": asg_sein_homewo_n,
            "mean": round(asg_sein_homewo_mean, 4),
            "std_dev": round(asg_sein_homewo_std, 4),
            "outliers": asg_sein_homewo_outliers,
        }

    def filter_homework_task_above_sein(self, min_late_penalty: float = 13.0) -> List[AssignmentsSearchIndexerHomeworkTaskRecord]:
        """Return HomeworkTask records in search_indexer where late_penalty_sein >= threshold."""
        return [r for r in self._asg_sein_homewo_registry.values() if r.late_penalty_sein >= min_late_penalty]

    def export_homework_task_snapshot_sein(self) -> str:
        """Serialize HomeworkTask search_indexer registry state as JSON snapshot."""
        asg_sein_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_sein_stage,
                "late_penalty": r.late_penalty_sein,
                "score": r.compute_homework_task_score_sein(),
            }
            for r in self._asg_sein_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "search_indexer", "entity": "HomeworkTask", "rows": asg_sein_homewo_rows}, indent=2)

@dataclass
class AssignmentsSearchIndexerRubricMappingRecord:
    """Full-Text Search Indexer record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_sein_stage: str = "PUBLISHED"
    peer_variance_sein: float = 24.2
    asg_sein_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "rubric_mapping"])
    asg_sein_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_sein(self, weight: float = 1.59) -> float:
        """Evaluate sein weighted peer_variance score for RubricMapping."""
        asg_sein_rubric_raw = (self.peer_variance_sein * weight) + 0.2
        asg_sein_rubric_clamped = max(24.0, min(141.0, asg_sein_rubric_raw))
        return round(asg_sein_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping search_indexer invariants and peer_variance bounds [24.0, 141.0]."""
        asg_sein_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_sein_rubric_issues.append("ASG-sein-02: missing rubric_mapping_id")
        if self.peer_variance_sein < 24.0 or self.peer_variance_sein > 141.0:
            asg_sein_rubric_issues.append(f"ASG-sein-02: peer_variance={self.peer_variance_sein} outside [24.0, 141.0]")
        if self.assignments_sein_stage not in ASG_SEARCH_INDEXER_STATES:
            asg_sein_rubric_issues.append(f"ASG-sein-02: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_rubric_issues) == 0, asg_sein_rubric_issues


class AssignmentsSearchIndexerRubricMappingProcessor:
    """Full-Text Search Indexer processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 141
    ASG_RUBRIC_MAPPING_FACTOR = 1.59

    def __init__(self):
        self._asg_sein_rubric_registry: Dict[str, AssignmentsSearchIndexerRubricMappingRecord] = {}
        self._asg_sein_rubric_audit: List[str] = []

    def upsert_rubric_mapping_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsSearchIndexerRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in search_indexer."""
        asg_sein_rubric_rec = AssignmentsSearchIndexerRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_sein_stage=stage,
            peer_variance_sein=float(value),
        )
        self._asg_sein_rubric_registry[rec_id] = asg_sein_rubric_rec
        self._asg_sein_rubric_audit.append(f"ASG:sein:RubricMapping:{rec_id}={value:.2f}")
        return asg_sein_rubric_rec

    def smooth_rubric_mapping_series(self, asg_sein_rubric_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over RubricMapping peer_variance time series."""
        if not asg_sein_rubric_series:
            return {"entity": "RubricMapping", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        asg_sein_rubric_ema = asg_sein_rubric_series[0] * self.ASG_RUBRIC_MAPPING_FACTOR
        asg_sein_rubric_prev = asg_sein_rubric_ema
        for asg_sein_rubric_pt in asg_sein_rubric_series[1:]:
            asg_sein_rubric_prev = asg_sein_rubric_ema
            asg_sein_rubric_adj = (asg_sein_rubric_pt * self.ASG_RUBRIC_MAPPING_FACTOR) + 0.2
            asg_sein_rubric_ema = (alpha * asg_sein_rubric_adj) + ((1.0 - alpha) * asg_sein_rubric_ema)
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "ema": round(asg_sein_rubric_ema, 4),
            "slope": round(asg_sein_rubric_ema - asg_sein_rubric_prev, 4),
        }

    def filter_rubric_mapping_above_sein(self, min_peer_variance: float = 27.5) -> List[AssignmentsSearchIndexerRubricMappingRecord]:
        """Return RubricMapping records in search_indexer where peer_variance_sein >= threshold."""
        return [r for r in self._asg_sein_rubric_registry.values() if r.peer_variance_sein >= min_peer_variance]

    def export_rubric_mapping_snapshot_sein(self) -> str:
        """Serialize RubricMapping search_indexer registry state as JSON snapshot."""
        asg_sein_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_sein_stage,
                "peer_variance": r.peer_variance_sein,
                "score": r.compute_rubric_mapping_score_sein(),
            }
            for r in self._asg_sein_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "search_indexer", "entity": "RubricMapping", "rows": asg_sein_rubric_rows}, indent=2)

@dataclass
class AssignmentsSearchIndexerPeerReviewSlotRecord:
    """Full-Text Search Indexer record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_sein_stage: str = "REVIEWED"
    completion_ratio_sein: float = 12.6
    asg_sein_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "peer_review_slot"])
    asg_sein_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_sein(self, weight: float = 1.76) -> float:
        """Evaluate sein weighted completion_ratio score for PeerReviewSlot."""
        asg_sein_peer_r_raw = (self.completion_ratio_sein * weight) + 2.6
        asg_sein_peer_r_clamped = max(10.0, min(170.0, asg_sein_peer_r_raw))
        return round(asg_sein_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot search_indexer invariants and completion_ratio bounds [10.0, 170.0]."""
        asg_sein_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_sein_peer_r_issues.append("ASG-sein-03: missing peer_review_slot_id")
        if self.completion_ratio_sein < 10.0 or self.completion_ratio_sein > 170.0:
            asg_sein_peer_r_issues.append(f"ASG-sein-03: completion_ratio={self.completion_ratio_sein} outside [10.0, 170.0]")
        if self.assignments_sein_stage not in ASG_SEARCH_INDEXER_STATES:
            asg_sein_peer_r_issues.append(f"ASG-sein-03: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_peer_r_issues) == 0, asg_sein_peer_r_issues


class AssignmentsSearchIndexerPeerReviewSlotProcessor:
    """Full-Text Search Indexer processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 170
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.76

    def __init__(self):
        self._asg_sein_peer_r_registry: Dict[str, AssignmentsSearchIndexerPeerReviewSlotRecord] = {}
        self._asg_sein_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsSearchIndexerPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in search_indexer."""
        asg_sein_peer_r_rec = AssignmentsSearchIndexerPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_sein_stage=stage,
            completion_ratio_sein=float(value),
        )
        self._asg_sein_peer_r_registry[rec_id] = asg_sein_peer_r_rec
        self._asg_sein_peer_r_audit.append(f"ASG:sein:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_sein_peer_r_rec

    def quantiles_peer_review_slot_band(self, asg_sein_peer_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PeerReviewSlot completion_ratio."""
        if not asg_sein_peer_r_values:
            return {"entity": "PeerReviewSlot", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_sein_peer_r_sorted = sorted(round(v * self.ASG_PEER_REVIEW_SLOT_FACTOR + 2.6, 4) for v in asg_sein_peer_r_values)
        asg_sein_peer_r_k = len(asg_sein_peer_r_sorted) - 1
        asg_sein_peer_r_p25 = asg_sein_peer_r_sorted[int(0.25 * asg_sein_peer_r_k)]
        asg_sein_peer_r_p50 = asg_sein_peer_r_sorted[int(0.50 * asg_sein_peer_r_k)]
        asg_sein_peer_r_p90 = asg_sein_peer_r_sorted[int(0.90 * asg_sein_peer_r_k)]
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "p25": asg_sein_peer_r_p25,
            "p50": asg_sein_peer_r_p50,
            "p90": asg_sein_peer_r_p90,
        }

    def filter_peer_review_slot_above_sein(self, min_completion_ratio: float = 17.0) -> List[AssignmentsSearchIndexerPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in search_indexer where completion_ratio_sein >= threshold."""
        return [r for r in self._asg_sein_peer_r_registry.values() if r.completion_ratio_sein >= min_completion_ratio]

    def export_peer_review_slot_snapshot_sein(self) -> str:
        """Serialize PeerReviewSlot search_indexer registry state as JSON snapshot."""
        asg_sein_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_sein_stage,
                "completion_ratio": r.completion_ratio_sein,
                "score": r.compute_peer_review_slot_score_sein(),
            }
            for r in self._asg_sein_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "search_indexer", "entity": "PeerReviewSlot", "rows": asg_sein_peer_r_rows}, indent=2)

@dataclass
class AssignmentsSearchIndexerPenaltyWindowRecord:
    """Full-Text Search Indexer record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_sein_stage: str = "LOCKED"
    rubric_score_sein: float = 21.3
    asg_sein_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "penalty_window"])
    asg_sein_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_sein(self, weight: float = 1.08) -> float:
        """Evaluate sein weighted rubric_score score for PenaltyWindow."""
        asg_sein_penalt_raw = (self.rubric_score_sein * weight) + 0.3
        asg_sein_penalt_clamped = max(21.0, min(199.0, asg_sein_penalt_raw))
        return round(asg_sein_penalt_clamped, 4)

    def validate_penalty_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow search_indexer invariants and rubric_score bounds [21.0, 199.0]."""
        asg_sein_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_sein_penalt_issues.append("ASG-sein-04: missing penalty_window_id")
        if self.rubric_score_sein < 21.0 or self.rubric_score_sein > 199.0:
            asg_sein_penalt_issues.append(f"ASG-sein-04: rubric_score={self.rubric_score_sein} outside [21.0, 199.0]")
        if self.assignments_sein_stage not in ASG_SEARCH_INDEXER_STATES:
            asg_sein_penalt_issues.append(f"ASG-sein-04: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_penalt_issues) == 0, asg_sein_penalt_issues


class AssignmentsSearchIndexerPenaltyWindowProcessor:
    """Full-Text Search Indexer processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 199
    ASG_PENALTY_WINDOW_FACTOR = 1.08

    def __init__(self):
        self._asg_sein_penalt_registry: Dict[str, AssignmentsSearchIndexerPenaltyWindowRecord] = {}
        self._asg_sein_penalt_audit: List[str] = []

    def upsert_penalty_window_sein(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsSearchIndexerPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in search_indexer."""
        asg_sein_penalt_rec = AssignmentsSearchIndexerPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_sein_stage=stage,
            rubric_score_sein=float(value),
        )
        self._asg_sein_penalt_registry[rec_id] = asg_sein_penalt_rec
        self._asg_sein_penalt_audit.append(f"ASG:sein:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_sein_penalt_rec

    def audit_penalty_window_drift(self, asg_sein_penalt_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PenaltyWindow threshold drift and integrity digest."""
        asg_sein_penalt_breaches = [x for x in asg_sein_penalt_obs if x < 21.0 or x > 199.0]
        asg_sein_penalt_digest_src = f"ASG:sein:PenaltyWindow:{len(asg_sein_penalt_obs)}:{len(asg_sein_penalt_breaches)}"
        asg_sein_penalt_digest = hashlib.sha256(asg_sein_penalt_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_sein_penalt_ratio = round(len(asg_sein_penalt_breaches) / float(len(asg_sein_penalt_obs)), 4) if asg_sein_penalt_obs else 0.0
        return {
            "entity": "PenaltyWindow",
            "total": len(asg_sein_penalt_obs),
            "breaches": len(asg_sein_penalt_breaches),
            "breach_ratio": asg_sein_penalt_ratio,
            "digest": asg_sein_penalt_digest,
        }

    def filter_penalty_window_above_sein(self, min_rubric_score: float = 31.5) -> List[AssignmentsSearchIndexerPenaltyWindowRecord]:
        """Return PenaltyWindow records in search_indexer where rubric_score_sein >= threshold."""
        return [r for r in self._asg_sein_penalt_registry.values() if r.rubric_score_sein >= min_rubric_score]

    def export_penalty_window_snapshot_sein(self) -> str:
        """Serialize PenaltyWindow search_indexer registry state as JSON snapshot."""
        asg_sein_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_sein_stage,
                "rubric_score": r.rubric_score_sein,
                "score": r.compute_penalty_window_score_sein(),
            }
            for r in self._asg_sein_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "search_indexer", "entity": "PenaltyWindow", "rows": asg_sein_penalt_rows}, indent=2)

@dataclass
class AssignmentsSearchIndexerSubmissionQuotaRecord:
    """Full-Text Search Indexer record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_sein_stage: str = "DRAFTED"
    late_penalty_sein: float = 9.7
    asg_sein_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "submission_quota"])
    asg_sein_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_sein(self, weight: float = 1.25) -> float:
        """Evaluate sein weighted late_penalty score for SubmissionQuota."""
        asg_sein_submis_raw = (self.late_penalty_sein * weight) + 2.7
        asg_sein_submis_clamped = max(7.0, min(78.0, asg_sein_submis_raw))
        return round(asg_sein_submis_clamped, 4)

    def validate_submission_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota search_indexer invariants and late_penalty bounds [7.0, 78.0]."""
        asg_sein_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_sein_submis_issues.append("ASG-sein-05: missing submission_quota_id")
        if self.late_penalty_sein < 7.0 or self.late_penalty_sein > 78.0:
            asg_sein_submis_issues.append(f"ASG-sein-05: late_penalty={self.late_penalty_sein} outside [7.0, 78.0]")
        if self.assignments_sein_stage not in ASG_SEARCH_INDEXER_STATES:
            asg_sein_submis_issues.append(f"ASG-sein-05: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_submis_issues) == 0, asg_sein_submis_issues


class AssignmentsSearchIndexerSubmissionQuotaProcessor:
    """Full-Text Search Indexer processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 78
    ASG_SUBMISSION_QUOTA_FACTOR = 1.25

    def __init__(self):
        self._asg_sein_submis_registry: Dict[str, AssignmentsSearchIndexerSubmissionQuotaRecord] = {}
        self._asg_sein_submis_audit: List[str] = []

    def upsert_submission_quota_sein(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsSearchIndexerSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in search_indexer."""
        asg_sein_submis_rec = AssignmentsSearchIndexerSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_sein_stage=stage,
            late_penalty_sein=float(value),
        )
        self._asg_sein_submis_registry[rec_id] = asg_sein_submis_rec
        self._asg_sein_submis_audit.append(f"ASG:sein:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_sein_submis_rec

    def entropy_submission_quota_buckets(self, asg_sein_submis_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SubmissionQuota."""
        if not asg_sein_submis_points:
            return {"entity": "SubmissionQuota", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        asg_sein_submis_lo, asg_sein_submis_hi = min(asg_sein_submis_points), max(asg_sein_submis_points)
        asg_sein_submis_span = (asg_sein_submis_hi - asg_sein_submis_lo) or 1.0
        asg_sein_submis_hist = [0] * bins
        for asg_sein_submis_p in asg_sein_submis_points:
            asg_sein_submis_bi = min(bins - 1, int(((asg_sein_submis_p - asg_sein_submis_lo) / asg_sein_submis_span) * bins))
            asg_sein_submis_hist[asg_sein_submis_bi] += 1
        asg_sein_submis_tot = float(len(asg_sein_submis_points))
        asg_sein_submis_ent = -sum((c / asg_sein_submis_tot) * math.log2(c / asg_sein_submis_tot) for c in asg_sein_submis_hist if c > 0)
        return {
            "entity": "SubmissionQuota",
            "bins": asg_sein_submis_hist,
            "entropy": round(asg_sein_submis_ent, 4),
        }

    def filter_submission_quota_above_sein(self, min_late_penalty: float = 21.0) -> List[AssignmentsSearchIndexerSubmissionQuotaRecord]:
        """Return SubmissionQuota records in search_indexer where late_penalty_sein >= threshold."""
        return [r for r in self._asg_sein_submis_registry.values() if r.late_penalty_sein >= min_late_penalty]

    def export_submission_quota_snapshot_sein(self) -> str:
        """Serialize SubmissionQuota search_indexer registry state as JSON snapshot."""
        asg_sein_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_sein_stage,
                "late_penalty": r.late_penalty_sein,
                "score": r.compute_submission_quota_score_sein(),
            }
            for r in self._asg_sein_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "search_indexer", "entity": "SubmissionQuota", "rows": asg_sein_submis_rows}, indent=2)

@dataclass
class AssignmentsSearchIndexerFeedbackNoteRecord:
    """Full-Text Search Indexer record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_sein_stage: str = "PUBLISHED"
    peer_variance_sein: float = 18.4
    asg_sein_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "feedback_note"])
    asg_sein_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_sein(self, weight: float = 1.42) -> float:
        """Evaluate sein weighted peer_variance score for FeedbackNote."""
        asg_sein_feedba_raw = (self.peer_variance_sein * weight) + 0.4
        asg_sein_feedba_clamped = max(18.0, min(107.0, asg_sein_feedba_raw))
        return round(asg_sein_feedba_clamped, 4)

    def validate_feedback_note_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote search_indexer invariants and peer_variance bounds [18.0, 107.0]."""
        asg_sein_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_sein_feedba_issues.append("ASG-sein-06: missing feedback_note_id")
        if self.peer_variance_sein < 18.0 or self.peer_variance_sein > 107.0:
            asg_sein_feedba_issues.append(f"ASG-sein-06: peer_variance={self.peer_variance_sein} outside [18.0, 107.0]")
        if self.assignments_sein_stage not in ASG_SEARCH_INDEXER_STATES:
            asg_sein_feedba_issues.append(f"ASG-sein-06: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_feedba_issues) == 0, asg_sein_feedba_issues


class AssignmentsSearchIndexerFeedbackNoteProcessor:
    """Full-Text Search Indexer processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 107
    ASG_FEEDBACK_NOTE_FACTOR = 1.42

    def __init__(self):
        self._asg_sein_feedba_registry: Dict[str, AssignmentsSearchIndexerFeedbackNoteRecord] = {}
        self._asg_sein_feedba_audit: List[str] = []

    def upsert_feedback_note_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsSearchIndexerFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in search_indexer."""
        asg_sein_feedba_rec = AssignmentsSearchIndexerFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_sein_stage=stage,
            peer_variance_sein=float(value),
        )
        self._asg_sein_feedba_registry[rec_id] = asg_sein_feedba_rec
        self._asg_sein_feedba_audit.append(f"ASG:sein:FeedbackNote:{rec_id}={value:.2f}")
        return asg_sein_feedba_rec

    def evaluate_feedback_note_cohort(self, asg_sein_feedba_samples: List[float]) -> Dict[str, Any]:
        """Compute FeedbackNote cohort dispersion and z-score outlier count."""
        if not asg_sein_feedba_samples:
            return {"entity": "FeedbackNote", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        asg_sein_feedba_scaled = [round((v * self.ASG_FEEDBACK_NOTE_FACTOR) + 0.4, 4) for v in asg_sein_feedba_samples]
        asg_sein_feedba_n = len(asg_sein_feedba_scaled)
        asg_sein_feedba_mean = sum(asg_sein_feedba_scaled) / float(asg_sein_feedba_n)
        asg_sein_feedba_var = sum((x - asg_sein_feedba_mean) ** 2 for x in asg_sein_feedba_scaled) / float(asg_sein_feedba_n)
        asg_sein_feedba_std = math.sqrt(asg_sein_feedba_var) or 1e-6
        asg_sein_feedba_outliers = sum(1 for x in asg_sein_feedba_scaled if abs(x - asg_sein_feedba_mean) > 2.0 * asg_sein_feedba_std)
        return {
            "entity": "FeedbackNote",
            "metric": "peer_variance",
            "count": asg_sein_feedba_n,
            "mean": round(asg_sein_feedba_mean, 4),
            "std_dev": round(asg_sein_feedba_std, 4),
            "outliers": asg_sein_feedba_outliers,
        }

    def filter_feedback_note_above_sein(self, min_peer_variance: float = 35.5) -> List[AssignmentsSearchIndexerFeedbackNoteRecord]:
        """Return FeedbackNote records in search_indexer where peer_variance_sein >= threshold."""
        return [r for r in self._asg_sein_feedba_registry.values() if r.peer_variance_sein >= min_peer_variance]

    def export_feedback_note_snapshot_sein(self) -> str:
        """Serialize FeedbackNote search_indexer registry state as JSON snapshot."""
        asg_sein_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_sein_stage,
                "peer_variance": r.peer_variance_sein,
                "score": r.compute_feedback_note_score_sein(),
            }
            for r in self._asg_sein_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "search_indexer", "entity": "FeedbackNote", "rows": asg_sein_feedba_rows}, indent=2)
