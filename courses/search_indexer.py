"""Enterprise LMS Courses: Full-Text Search Indexer.

Domain Code: CRS | Module: courses.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for CourseCatalog, PrereqEdge, and SyllabusDraft.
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

CRS_SEARCH_INDEXER_VERSION = "2.6.2"
CRS_SEARCH_INDEXER_SEED = 272
CRS_SEARCH_INDEXER_STATES = ('PROPOSED', 'APPROVED', 'PUBLISHED', 'RETIRED')
CRS_SEARCH_INDEXER_METRICS = ('credit_hours', 'seat_fill_pct', 'prereq_depth', 'completion_pct')


@dataclass
class CoursesSearchIndexerDescriptor:
    """Typed descriptor for Courses CourseCatalog (CRS)."""
    courses_uid: str = field(default_factory=lambda: f"CRS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CourseCatalog"
    lifecycle_state: str = "PROPOSED"
    credit_hours: float = 0.47
    seat_fill_pct: float = 1.1
    prereq_depth: float = 12.0
    completion_pct: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["courses", "crs", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_crs(self) -> str:
        """Generate deterministic SHA-256 signature for CourseCatalog."""
        raw_str = f"{self.courses_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.credit_hours:.4f}|crs_search_indexer_272"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_crs_map(self) -> Dict[str, Any]:
        """Convert CourseCatalog descriptor to canonical dictionary."""
        return {
            "courses_uid": self.courses_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "credit_hours": self.credit_hours,
            "seat_fill_pct": self.seat_fill_pct,
            "prereq_depth": self.prereq_depth,
            "completion_pct": self.completion_pct,
            "signature": self.signature_crs(),
        }

class CoursesSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Courses (CRS)."""

    def __init__(self):
        self._courses_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_crs(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_course_catalog(self, doc_id: str, text: str) -> int:
        """Index CourseCatalog document text into inverted postings."""
        tokens = self._tokenize_crs(text)
        self._courses_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_prereq_edge(self, query: str, limit: int = 12) -> List[Tuple[str, float]]:
        """Rank matching PrereqEdge documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_crs(query)
        n_docs = len(self._courses_docs)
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
class CoursesSearchIndexerCourseCatalogRecord:
    """Full-Text Search Indexer record for CourseCatalog in Courses (CRS)."""
    course_catalog_id: str
    courses_sein_stage: str = "PROPOSED"
    credit_hours_sein: float = 24.7
    crs_sein_course_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "course_catalog"])
    crs_sein_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_catalog_score_sein(self, weight: float = 1.17) -> float:
        """Evaluate sein weighted credit_hours score for CourseCatalog."""
        crs_sein_course_raw = (self.credit_hours_sein * weight) + 1.7
        crs_sein_course_clamped = max(23.0, min(172.0, crs_sein_course_raw))
        return round(crs_sein_course_clamped, 4)

    def validate_course_catalog_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CourseCatalog search_indexer invariants and credit_hours bounds [23.0, 172.0]."""
        crs_sein_course_issues: List[str] = []
        if not self.course_catalog_id:
            crs_sein_course_issues.append("CRS-sein-01: missing course_catalog_id")
        if self.credit_hours_sein < 23.0 or self.credit_hours_sein > 172.0:
            crs_sein_course_issues.append(f"CRS-sein-01: credit_hours={self.credit_hours_sein} outside [23.0, 172.0]")
        if self.courses_sein_stage not in CRS_SEARCH_INDEXER_STATES:
            crs_sein_course_issues.append(f"CRS-sein-01: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_course_issues) == 0, crs_sein_course_issues


class CoursesSearchIndexerCourseCatalogProcessor:
    """Full-Text Search Indexer processor for CourseCatalog within Courses (CRS)."""

    CRS_COURSE_CATALOG_LIMIT = 172
    CRS_COURSE_CATALOG_FACTOR = 1.17

    def __init__(self):
        self._crs_sein_course_registry: Dict[str, CoursesSearchIndexerCourseCatalogRecord] = {}
        self._crs_sein_course_audit: List[str] = []

    def upsert_course_catalog_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesSearchIndexerCourseCatalogRecord:
        """Create or update CourseCatalog record with credit_hours in search_indexer."""
        crs_sein_course_rec = CoursesSearchIndexerCourseCatalogRecord(
            course_catalog_id=rec_id,
            courses_sein_stage=stage,
            credit_hours_sein=float(value),
        )
        self._crs_sein_course_registry[rec_id] = crs_sein_course_rec
        self._crs_sein_course_audit.append(f"CRS:sein:CourseCatalog:{rec_id}={value:.2f}")
        return crs_sein_course_rec

    def evaluate_course_catalog_cohort(self, crs_sein_course_samples: List[float]) -> Dict[str, Any]:
        """Compute CourseCatalog cohort dispersion and z-score outlier count."""
        if not crs_sein_course_samples:
            return {"entity": "CourseCatalog", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        crs_sein_course_scaled = [round((v * self.CRS_COURSE_CATALOG_FACTOR) + 1.7, 4) for v in crs_sein_course_samples]
        crs_sein_course_n = len(crs_sein_course_scaled)
        crs_sein_course_mean = sum(crs_sein_course_scaled) / float(crs_sein_course_n)
        crs_sein_course_var = sum((x - crs_sein_course_mean) ** 2 for x in crs_sein_course_scaled) / float(crs_sein_course_n)
        crs_sein_course_std = math.sqrt(crs_sein_course_var) or 1e-6
        crs_sein_course_outliers = sum(1 for x in crs_sein_course_scaled if abs(x - crs_sein_course_mean) > 2.0 * crs_sein_course_std)
        return {
            "entity": "CourseCatalog",
            "metric": "credit_hours",
            "count": crs_sein_course_n,
            "mean": round(crs_sein_course_mean, 4),
            "std_dev": round(crs_sein_course_std, 4),
            "outliers": crs_sein_course_outliers,
        }

    def filter_course_catalog_above_sein(self, min_credit_hours: float = 23.0) -> List[CoursesSearchIndexerCourseCatalogRecord]:
        """Return CourseCatalog records in search_indexer where credit_hours_sein >= threshold."""
        return [r for r in self._crs_sein_course_registry.values() if r.credit_hours_sein >= min_credit_hours]

    def export_course_catalog_snapshot_sein(self) -> str:
        """Serialize CourseCatalog search_indexer registry state as JSON snapshot."""
        crs_sein_course_rows = [
            {
                "id": r.course_catalog_id,
                "stage": r.courses_sein_stage,
                "credit_hours": r.credit_hours_sein,
                "score": r.compute_course_catalog_score_sein(),
            }
            for r in self._crs_sein_course_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "search_indexer", "entity": "CourseCatalog", "rows": crs_sein_course_rows}, indent=2)

@dataclass
class CoursesSearchIndexerPrereqEdgeRecord:
    """Full-Text Search Indexer record for PrereqEdge in Courses (CRS)."""
    prereq_edge_id: str
    courses_sein_stage: str = "APPROVED"
    seat_fill_pct_sein: float = 9.7
    crs_sein_prereq_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "prereq_edge"])
    crs_sein_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_edge_score_sein(self, weight: float = 1.34) -> float:
        """Evaluate sein weighted seat_fill_pct score for PrereqEdge."""
        crs_sein_prereq_raw = (self.seat_fill_pct_sein * weight) + 0.7
        crs_sein_prereq_clamped = max(9.0, min(51.0, crs_sein_prereq_raw))
        return round(crs_sein_prereq_clamped, 4)

    def validate_prereq_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PrereqEdge search_indexer invariants and seat_fill_pct bounds [9.0, 51.0]."""
        crs_sein_prereq_issues: List[str] = []
        if not self.prereq_edge_id:
            crs_sein_prereq_issues.append("CRS-sein-02: missing prereq_edge_id")
        if self.seat_fill_pct_sein < 9.0 or self.seat_fill_pct_sein > 51.0:
            crs_sein_prereq_issues.append(f"CRS-sein-02: seat_fill_pct={self.seat_fill_pct_sein} outside [9.0, 51.0]")
        if self.courses_sein_stage not in CRS_SEARCH_INDEXER_STATES:
            crs_sein_prereq_issues.append(f"CRS-sein-02: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_prereq_issues) == 0, crs_sein_prereq_issues


class CoursesSearchIndexerPrereqEdgeProcessor:
    """Full-Text Search Indexer processor for PrereqEdge within Courses (CRS)."""

    CRS_PREREQ_EDGE_LIMIT = 51
    CRS_PREREQ_EDGE_FACTOR = 1.34

    def __init__(self):
        self._crs_sein_prereq_registry: Dict[str, CoursesSearchIndexerPrereqEdgeRecord] = {}
        self._crs_sein_prereq_audit: List[str] = []

    def upsert_prereq_edge_sein(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesSearchIndexerPrereqEdgeRecord:
        """Create or update PrereqEdge record with seat_fill_pct in search_indexer."""
        crs_sein_prereq_rec = CoursesSearchIndexerPrereqEdgeRecord(
            prereq_edge_id=rec_id,
            courses_sein_stage=stage,
            seat_fill_pct_sein=float(value),
        )
        self._crs_sein_prereq_registry[rec_id] = crs_sein_prereq_rec
        self._crs_sein_prereq_audit.append(f"CRS:sein:PrereqEdge:{rec_id}={value:.2f}")
        return crs_sein_prereq_rec

    def smooth_prereq_edge_series(self, crs_sein_prereq_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over PrereqEdge seat_fill_pct time series."""
        if not crs_sein_prereq_series:
            return {"entity": "PrereqEdge", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        crs_sein_prereq_ema = crs_sein_prereq_series[0] * self.CRS_PREREQ_EDGE_FACTOR
        crs_sein_prereq_prev = crs_sein_prereq_ema
        for crs_sein_prereq_pt in crs_sein_prereq_series[1:]:
            crs_sein_prereq_prev = crs_sein_prereq_ema
            crs_sein_prereq_adj = (crs_sein_prereq_pt * self.CRS_PREREQ_EDGE_FACTOR) + 0.7
            crs_sein_prereq_ema = (alpha * crs_sein_prereq_adj) + ((1.0 - alpha) * crs_sein_prereq_ema)
        return {
            "entity": "PrereqEdge",
            "metric": "seat_fill_pct",
            "ema": round(crs_sein_prereq_ema, 4),
            "slope": round(crs_sein_prereq_ema - crs_sein_prereq_prev, 4),
        }

    def filter_prereq_edge_above_sein(self, min_seat_fill_pct: float = 12.5) -> List[CoursesSearchIndexerPrereqEdgeRecord]:
        """Return PrereqEdge records in search_indexer where seat_fill_pct_sein >= threshold."""
        return [r for r in self._crs_sein_prereq_registry.values() if r.seat_fill_pct_sein >= min_seat_fill_pct]

    def export_prereq_edge_snapshot_sein(self) -> str:
        """Serialize PrereqEdge search_indexer registry state as JSON snapshot."""
        crs_sein_prereq_rows = [
            {
                "id": r.prereq_edge_id,
                "stage": r.courses_sein_stage,
                "seat_fill_pct": r.seat_fill_pct_sein,
                "score": r.compute_prereq_edge_score_sein(),
            }
            for r in self._crs_sein_prereq_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "search_indexer", "entity": "PrereqEdge", "rows": crs_sein_prereq_rows}, indent=2)

@dataclass
class CoursesSearchIndexerSyllabusDraftRecord:
    """Full-Text Search Indexer record for SyllabusDraft in Courses (CRS)."""
    syllabus_draft_id: str
    courses_sein_stage: str = "PUBLISHED"
    prereq_depth_sein: float = 24.4
    crs_sein_syllab_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "syllabus_draft"])
    crs_sein_syllab_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_syllabus_draft_score_sein(self, weight: float = 1.51) -> float:
        """Evaluate sein weighted prereq_depth score for SyllabusDraft."""
        crs_sein_syllab_raw = (self.prereq_depth_sein * weight) + 4.4
        crs_sein_syllab_clamped = max(20.0, min(80.0, crs_sein_syllab_raw))
        return round(crs_sein_syllab_clamped, 4)

    def validate_syllabus_draft_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SyllabusDraft search_indexer invariants and prereq_depth bounds [20.0, 80.0]."""
        crs_sein_syllab_issues: List[str] = []
        if not self.syllabus_draft_id:
            crs_sein_syllab_issues.append("CRS-sein-03: missing syllabus_draft_id")
        if self.prereq_depth_sein < 20.0 or self.prereq_depth_sein > 80.0:
            crs_sein_syllab_issues.append(f"CRS-sein-03: prereq_depth={self.prereq_depth_sein} outside [20.0, 80.0]")
        if self.courses_sein_stage not in CRS_SEARCH_INDEXER_STATES:
            crs_sein_syllab_issues.append(f"CRS-sein-03: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_syllab_issues) == 0, crs_sein_syllab_issues


class CoursesSearchIndexerSyllabusDraftProcessor:
    """Full-Text Search Indexer processor for SyllabusDraft within Courses (CRS)."""

    CRS_SYLLABUS_DRAFT_LIMIT = 80
    CRS_SYLLABUS_DRAFT_FACTOR = 1.51

    def __init__(self):
        self._crs_sein_syllab_registry: Dict[str, CoursesSearchIndexerSyllabusDraftRecord] = {}
        self._crs_sein_syllab_audit: List[str] = []

    def upsert_syllabus_draft_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> CoursesSearchIndexerSyllabusDraftRecord:
        """Create or update SyllabusDraft record with prereq_depth in search_indexer."""
        crs_sein_syllab_rec = CoursesSearchIndexerSyllabusDraftRecord(
            syllabus_draft_id=rec_id,
            courses_sein_stage=stage,
            prereq_depth_sein=float(value),
        )
        self._crs_sein_syllab_registry[rec_id] = crs_sein_syllab_rec
        self._crs_sein_syllab_audit.append(f"CRS:sein:SyllabusDraft:{rec_id}={value:.2f}")
        return crs_sein_syllab_rec

    def quantiles_syllabus_draft_band(self, crs_sein_syllab_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SyllabusDraft prereq_depth."""
        if not crs_sein_syllab_values:
            return {"entity": "SyllabusDraft", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        crs_sein_syllab_sorted = sorted(round(v * self.CRS_SYLLABUS_DRAFT_FACTOR + 4.4, 4) for v in crs_sein_syllab_values)
        crs_sein_syllab_k = len(crs_sein_syllab_sorted) - 1
        crs_sein_syllab_p25 = crs_sein_syllab_sorted[int(0.25 * crs_sein_syllab_k)]
        crs_sein_syllab_p50 = crs_sein_syllab_sorted[int(0.50 * crs_sein_syllab_k)]
        crs_sein_syllab_p90 = crs_sein_syllab_sorted[int(0.90 * crs_sein_syllab_k)]
        return {
            "entity": "SyllabusDraft",
            "metric": "prereq_depth",
            "p25": crs_sein_syllab_p25,
            "p50": crs_sein_syllab_p50,
            "p90": crs_sein_syllab_p90,
        }

    def filter_syllabus_draft_above_sein(self, min_prereq_depth: float = 27.0) -> List[CoursesSearchIndexerSyllabusDraftRecord]:
        """Return SyllabusDraft records in search_indexer where prereq_depth_sein >= threshold."""
        return [r for r in self._crs_sein_syllab_registry.values() if r.prereq_depth_sein >= min_prereq_depth]

    def export_syllabus_draft_snapshot_sein(self) -> str:
        """Serialize SyllabusDraft search_indexer registry state as JSON snapshot."""
        crs_sein_syllab_rows = [
            {
                "id": r.syllabus_draft_id,
                "stage": r.courses_sein_stage,
                "prereq_depth": r.prereq_depth_sein,
                "score": r.compute_syllabus_draft_score_sein(),
            }
            for r in self._crs_sein_syllab_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "search_indexer", "entity": "SyllabusDraft", "rows": crs_sein_syllab_rows}, indent=2)

@dataclass
class CoursesSearchIndexerTermOfferingRecord:
    """Full-Text Search Indexer record for TermOffering in Courses (CRS)."""
    term_offering_id: str
    courses_sein_stage: str = "RETIRED"
    completion_pct_sein: float = 9.4
    crs_sein_term_o_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "term_offering"])
    crs_sein_term_o_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_offering_score_sein(self, weight: float = 1.68) -> float:
        """Evaluate sein weighted completion_pct score for TermOffering."""
        crs_sein_term_o_raw = (self.completion_pct_sein * weight) + 3.4
        crs_sein_term_o_clamped = max(6.0, min(109.0, crs_sein_term_o_raw))
        return round(crs_sein_term_o_clamped, 4)

    def validate_term_offering_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TermOffering search_indexer invariants and completion_pct bounds [6.0, 109.0]."""
        crs_sein_term_o_issues: List[str] = []
        if not self.term_offering_id:
            crs_sein_term_o_issues.append("CRS-sein-04: missing term_offering_id")
        if self.completion_pct_sein < 6.0 or self.completion_pct_sein > 109.0:
            crs_sein_term_o_issues.append(f"CRS-sein-04: completion_pct={self.completion_pct_sein} outside [6.0, 109.0]")
        if self.courses_sein_stage not in CRS_SEARCH_INDEXER_STATES:
            crs_sein_term_o_issues.append(f"CRS-sein-04: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_term_o_issues) == 0, crs_sein_term_o_issues


class CoursesSearchIndexerTermOfferingProcessor:
    """Full-Text Search Indexer processor for TermOffering within Courses (CRS)."""

    CRS_TERM_OFFERING_LIMIT = 109
    CRS_TERM_OFFERING_FACTOR = 1.68

    def __init__(self):
        self._crs_sein_term_o_registry: Dict[str, CoursesSearchIndexerTermOfferingRecord] = {}
        self._crs_sein_term_o_audit: List[str] = []

    def upsert_term_offering_sein(self, rec_id: str, value: float, stage: str = "RETIRED") -> CoursesSearchIndexerTermOfferingRecord:
        """Create or update TermOffering record with completion_pct in search_indexer."""
        crs_sein_term_o_rec = CoursesSearchIndexerTermOfferingRecord(
            term_offering_id=rec_id,
            courses_sein_stage=stage,
            completion_pct_sein=float(value),
        )
        self._crs_sein_term_o_registry[rec_id] = crs_sein_term_o_rec
        self._crs_sein_term_o_audit.append(f"CRS:sein:TermOffering:{rec_id}={value:.2f}")
        return crs_sein_term_o_rec

    def audit_term_offering_drift(self, crs_sein_term_o_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TermOffering threshold drift and integrity digest."""
        crs_sein_term_o_breaches = [x for x in crs_sein_term_o_obs if x < 6.0 or x > 109.0]
        crs_sein_term_o_digest_src = f"CRS:sein:TermOffering:{len(crs_sein_term_o_obs)}:{len(crs_sein_term_o_breaches)}"
        crs_sein_term_o_digest = hashlib.sha256(crs_sein_term_o_digest_src.encode("utf-8")).hexdigest()[:16]
        crs_sein_term_o_ratio = round(len(crs_sein_term_o_breaches) / float(len(crs_sein_term_o_obs)), 4) if crs_sein_term_o_obs else 0.0
        return {
            "entity": "TermOffering",
            "total": len(crs_sein_term_o_obs),
            "breaches": len(crs_sein_term_o_breaches),
            "breach_ratio": crs_sein_term_o_ratio,
            "digest": crs_sein_term_o_digest,
        }

    def filter_term_offering_above_sein(self, min_completion_pct: float = 16.5) -> List[CoursesSearchIndexerTermOfferingRecord]:
        """Return TermOffering records in search_indexer where completion_pct_sein >= threshold."""
        return [r for r in self._crs_sein_term_o_registry.values() if r.completion_pct_sein >= min_completion_pct]

    def export_term_offering_snapshot_sein(self) -> str:
        """Serialize TermOffering search_indexer registry state as JSON snapshot."""
        crs_sein_term_o_rows = [
            {
                "id": r.term_offering_id,
                "stage": r.courses_sein_stage,
                "completion_pct": r.completion_pct_sein,
                "score": r.compute_term_offering_score_sein(),
            }
            for r in self._crs_sein_term_o_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "search_indexer", "entity": "TermOffering", "rows": crs_sein_term_o_rows}, indent=2)

@dataclass
class CoursesSearchIndexerCloneSnapshotRecord:
    """Full-Text Search Indexer record for CloneSnapshot in Courses (CRS)."""
    clone_snapshot_id: str
    courses_sein_stage: str = "PROPOSED"
    credit_hours_sein: float = 19.4
    crs_sein_clone__tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "clone_snapshot"])
    crs_sein_clone__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clone_snapshot_score_sein(self, weight: float = 1.0) -> float:
        """Evaluate sein weighted credit_hours score for CloneSnapshot."""
        crs_sein_clone__raw = (self.credit_hours_sein * weight) + 2.4
        crs_sein_clone__clamped = max(17.0, min(138.0, crs_sein_clone__raw))
        return round(crs_sein_clone__clamped, 4)

    def validate_clone_snapshot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CloneSnapshot search_indexer invariants and credit_hours bounds [17.0, 138.0]."""
        crs_sein_clone__issues: List[str] = []
        if not self.clone_snapshot_id:
            crs_sein_clone__issues.append("CRS-sein-05: missing clone_snapshot_id")
        if self.credit_hours_sein < 17.0 or self.credit_hours_sein > 138.0:
            crs_sein_clone__issues.append(f"CRS-sein-05: credit_hours={self.credit_hours_sein} outside [17.0, 138.0]")
        if self.courses_sein_stage not in CRS_SEARCH_INDEXER_STATES:
            crs_sein_clone__issues.append(f"CRS-sein-05: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_clone__issues) == 0, crs_sein_clone__issues


class CoursesSearchIndexerCloneSnapshotProcessor:
    """Full-Text Search Indexer processor for CloneSnapshot within Courses (CRS)."""

    CRS_CLONE_SNAPSHOT_LIMIT = 138
    CRS_CLONE_SNAPSHOT_FACTOR = 1.0

    def __init__(self):
        self._crs_sein_clone__registry: Dict[str, CoursesSearchIndexerCloneSnapshotRecord] = {}
        self._crs_sein_clone__audit: List[str] = []

    def upsert_clone_snapshot_sein(self, rec_id: str, value: float, stage: str = "PROPOSED") -> CoursesSearchIndexerCloneSnapshotRecord:
        """Create or update CloneSnapshot record with credit_hours in search_indexer."""
        crs_sein_clone__rec = CoursesSearchIndexerCloneSnapshotRecord(
            clone_snapshot_id=rec_id,
            courses_sein_stage=stage,
            credit_hours_sein=float(value),
        )
        self._crs_sein_clone__registry[rec_id] = crs_sein_clone__rec
        self._crs_sein_clone__audit.append(f"CRS:sein:CloneSnapshot:{rec_id}={value:.2f}")
        return crs_sein_clone__rec

    def entropy_clone_snapshot_buckets(self, crs_sein_clone__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CloneSnapshot."""
        if not crs_sein_clone__points:
            return {"entity": "CloneSnapshot", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        crs_sein_clone__lo, crs_sein_clone__hi = min(crs_sein_clone__points), max(crs_sein_clone__points)
        crs_sein_clone__span = (crs_sein_clone__hi - crs_sein_clone__lo) or 1.0
        crs_sein_clone__hist = [0] * bins
        for crs_sein_clone__p in crs_sein_clone__points:
            crs_sein_clone__bi = min(bins - 1, int(((crs_sein_clone__p - crs_sein_clone__lo) / crs_sein_clone__span) * bins))
            crs_sein_clone__hist[crs_sein_clone__bi] += 1
        crs_sein_clone__tot = float(len(crs_sein_clone__points))
        crs_sein_clone__ent = -sum((c / crs_sein_clone__tot) * math.log2(c / crs_sein_clone__tot) for c in crs_sein_clone__hist if c > 0)
        return {
            "entity": "CloneSnapshot",
            "bins": crs_sein_clone__hist,
            "entropy": round(crs_sein_clone__ent, 4),
        }

    def filter_clone_snapshot_above_sein(self, min_credit_hours: float = 31.0) -> List[CoursesSearchIndexerCloneSnapshotRecord]:
        """Return CloneSnapshot records in search_indexer where credit_hours_sein >= threshold."""
        return [r for r in self._crs_sein_clone__registry.values() if r.credit_hours_sein >= min_credit_hours]

    def export_clone_snapshot_snapshot_sein(self) -> str:
        """Serialize CloneSnapshot search_indexer registry state as JSON snapshot."""
        crs_sein_clone__rows = [
            {
                "id": r.clone_snapshot_id,
                "stage": r.courses_sein_stage,
                "credit_hours": r.credit_hours_sein,
                "score": r.compute_clone_snapshot_score_sein(),
            }
            for r in self._crs_sein_clone__registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "search_indexer", "entity": "CloneSnapshot", "rows": crs_sein_clone__rows}, indent=2)

@dataclass
class CoursesSearchIndexerApprovalGateRecord:
    """Full-Text Search Indexer record for ApprovalGate in Courses (CRS)."""
    approval_gate_id: str
    courses_sein_stage: str = "APPROVED"
    seat_fill_pct_sein: float = 4.4
    crs_sein_approv_tags: List[str] = field(default_factory=lambda: ["CRS", "sein", "approval_gate"])
    crs_sein_approv_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_approval_gate_score_sein(self, weight: float = 1.17) -> float:
        """Evaluate sein weighted seat_fill_pct score for ApprovalGate."""
        crs_sein_approv_raw = (self.seat_fill_pct_sein * weight) + 1.4
        crs_sein_approv_clamped = max(3.0, min(167.0, crs_sein_approv_raw))
        return round(crs_sein_approv_clamped, 4)

    def validate_approval_gate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ApprovalGate search_indexer invariants and seat_fill_pct bounds [3.0, 167.0]."""
        crs_sein_approv_issues: List[str] = []
        if not self.approval_gate_id:
            crs_sein_approv_issues.append("CRS-sein-06: missing approval_gate_id")
        if self.seat_fill_pct_sein < 3.0 or self.seat_fill_pct_sein > 167.0:
            crs_sein_approv_issues.append(f"CRS-sein-06: seat_fill_pct={self.seat_fill_pct_sein} outside [3.0, 167.0]")
        if self.courses_sein_stage not in CRS_SEARCH_INDEXER_STATES:
            crs_sein_approv_issues.append(f"CRS-sein-06: invalid stage {self.courses_sein_stage}")
        return len(crs_sein_approv_issues) == 0, crs_sein_approv_issues


class CoursesSearchIndexerApprovalGateProcessor:
    """Full-Text Search Indexer processor for ApprovalGate within Courses (CRS)."""

    CRS_APPROVAL_GATE_LIMIT = 167
    CRS_APPROVAL_GATE_FACTOR = 1.17

    def __init__(self):
        self._crs_sein_approv_registry: Dict[str, CoursesSearchIndexerApprovalGateRecord] = {}
        self._crs_sein_approv_audit: List[str] = []

    def upsert_approval_gate_sein(self, rec_id: str, value: float, stage: str = "APPROVED") -> CoursesSearchIndexerApprovalGateRecord:
        """Create or update ApprovalGate record with seat_fill_pct in search_indexer."""
        crs_sein_approv_rec = CoursesSearchIndexerApprovalGateRecord(
            approval_gate_id=rec_id,
            courses_sein_stage=stage,
            seat_fill_pct_sein=float(value),
        )
        self._crs_sein_approv_registry[rec_id] = crs_sein_approv_rec
        self._crs_sein_approv_audit.append(f"CRS:sein:ApprovalGate:{rec_id}={value:.2f}")
        return crs_sein_approv_rec

    def evaluate_approval_gate_cohort(self, crs_sein_approv_samples: List[float]) -> Dict[str, Any]:
        """Compute ApprovalGate cohort dispersion and z-score outlier count."""
        if not crs_sein_approv_samples:
            return {"entity": "ApprovalGate", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        crs_sein_approv_scaled = [round((v * self.CRS_APPROVAL_GATE_FACTOR) + 1.4, 4) for v in crs_sein_approv_samples]
        crs_sein_approv_n = len(crs_sein_approv_scaled)
        crs_sein_approv_mean = sum(crs_sein_approv_scaled) / float(crs_sein_approv_n)
        crs_sein_approv_var = sum((x - crs_sein_approv_mean) ** 2 for x in crs_sein_approv_scaled) / float(crs_sein_approv_n)
        crs_sein_approv_std = math.sqrt(crs_sein_approv_var) or 1e-6
        crs_sein_approv_outliers = sum(1 for x in crs_sein_approv_scaled if abs(x - crs_sein_approv_mean) > 2.0 * crs_sein_approv_std)
        return {
            "entity": "ApprovalGate",
            "metric": "seat_fill_pct",
            "count": crs_sein_approv_n,
            "mean": round(crs_sein_approv_mean, 4),
            "std_dev": round(crs_sein_approv_std, 4),
            "outliers": crs_sein_approv_outliers,
        }

    def filter_approval_gate_above_sein(self, min_seat_fill_pct: float = 20.5) -> List[CoursesSearchIndexerApprovalGateRecord]:
        """Return ApprovalGate records in search_indexer where seat_fill_pct_sein >= threshold."""
        return [r for r in self._crs_sein_approv_registry.values() if r.seat_fill_pct_sein >= min_seat_fill_pct]

    def export_approval_gate_snapshot_sein(self) -> str:
        """Serialize ApprovalGate search_indexer registry state as JSON snapshot."""
        crs_sein_approv_rows = [
            {
                "id": r.approval_gate_id,
                "stage": r.courses_sein_stage,
                "seat_fill_pct": r.seat_fill_pct_sein,
                "score": r.compute_approval_gate_score_sein(),
            }
            for r in self._crs_sein_approv_registry.values()
        ]
        return json.dumps({"domain": "courses", "module": "search_indexer", "entity": "ApprovalGate", "rows": crs_sein_approv_rows}, indent=2)
