"""Enterprise LMS Career: Full-Text Search Indexer.

Domain Code: CAR | Module: career.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_SEARCH_INDEXER_VERSION = "2.6.4"
CAR_SEARCH_INDEXER_SEED = 244
CAR_SEARCH_INDEXER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_SEARCH_INDEXER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerSearchIndexerDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.69
    gap_ratio: float = 1.2
    salary_band: float = 74.0
    pathway_cost: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["career", "car", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_search_indexer_244"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_car_map(self) -> Dict[str, Any]:
        """Convert SkillProfile descriptor to canonical dictionary."""
        return {
            "career_uid": self.career_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "match_index": self.match_index,
            "gap_ratio": self.gap_ratio,
            "salary_band": self.salary_band,
            "pathway_cost": self.pathway_cost,
            "signature": self.signature_car(),
        }

class CareerSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Career (CAR)."""

    def __init__(self):
        self._career_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_car(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_skill_profile(self, doc_id: str, text: str) -> int:
        """Index SkillProfile document text into inverted postings."""
        tokens = self._tokenize_car(text)
        self._career_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_pathway_edge(self, query: str, limit: int = 14) -> List[Tuple[str, float]]:
        """Rank matching PathwayEdge documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_car(query)
        n_docs = len(self._career_docs)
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
class CareerSearchIndexerSkillProfileRecord:
    """Full-Text Search Indexer record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_sein_stage: str = "DISCOVERED"
    match_index_sein: float = 22.7
    car_sein_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "skill_profile"])
    car_sein_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_sein(self, weight: float = 1.74) -> float:
        """Evaluate sein weighted match_index score for SkillProfile."""
        car_sein_skill__raw = (self.match_index_sein * weight) + 2.7
        car_sein_skill__clamped = max(20.0, min(144.0, car_sein_skill__raw))
        return round(car_sein_skill__clamped, 4)

    def validate_skill_profile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile search_indexer invariants and match_index bounds [20.0, 144.0]."""
        car_sein_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_sein_skill__issues.append("CAR-sein-01: missing skill_profile_id")
        if self.match_index_sein < 20.0 or self.match_index_sein > 144.0:
            car_sein_skill__issues.append(f"CAR-sein-01: match_index={self.match_index_sein} outside [20.0, 144.0]")
        if self.career_sein_stage not in CAR_SEARCH_INDEXER_STATES:
            car_sein_skill__issues.append(f"CAR-sein-01: invalid stage {self.career_sein_stage}")
        return len(car_sein_skill__issues) == 0, car_sein_skill__issues


class CareerSearchIndexerSkillProfileProcessor:
    """Full-Text Search Indexer processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 144
    CAR_SKILL_PROFILE_FACTOR = 1.74

    def __init__(self):
        self._car_sein_skill__registry: Dict[str, CareerSearchIndexerSkillProfileRecord] = {}
        self._car_sein_skill__audit: List[str] = []

    def upsert_skill_profile_sein(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerSearchIndexerSkillProfileRecord:
        """Create or update SkillProfile record with match_index in search_indexer."""
        car_sein_skill__rec = CareerSearchIndexerSkillProfileRecord(
            skill_profile_id=rec_id,
            career_sein_stage=stage,
            match_index_sein=float(value),
        )
        self._car_sein_skill__registry[rec_id] = car_sein_skill__rec
        self._car_sein_skill__audit.append(f"CAR:sein:SkillProfile:{rec_id}={value:.2f}")
        return car_sein_skill__rec

    def evaluate_skill_profile_cohort(self, car_sein_skill__samples: List[float]) -> Dict[str, Any]:
        """Compute SkillProfile cohort dispersion and z-score outlier count."""
        if not car_sein_skill__samples:
            return {"entity": "SkillProfile", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        car_sein_skill__scaled = [round((v * self.CAR_SKILL_PROFILE_FACTOR) + 2.7, 4) for v in car_sein_skill__samples]
        car_sein_skill__n = len(car_sein_skill__scaled)
        car_sein_skill__mean = sum(car_sein_skill__scaled) / float(car_sein_skill__n)
        car_sein_skill__var = sum((x - car_sein_skill__mean) ** 2 for x in car_sein_skill__scaled) / float(car_sein_skill__n)
        car_sein_skill__std = math.sqrt(car_sein_skill__var) or 1e-6
        car_sein_skill__outliers = sum(1 for x in car_sein_skill__scaled if abs(x - car_sein_skill__mean) > 2.0 * car_sein_skill__std)
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "count": car_sein_skill__n,
            "mean": round(car_sein_skill__mean, 4),
            "std_dev": round(car_sein_skill__std, 4),
            "outliers": car_sein_skill__outliers,
        }

    def filter_skill_profile_above_sein(self, min_match_index: float = 20.0) -> List[CareerSearchIndexerSkillProfileRecord]:
        """Return SkillProfile records in search_indexer where match_index_sein >= threshold."""
        return [r for r in self._car_sein_skill__registry.values() if r.match_index_sein >= min_match_index]

    def export_skill_profile_snapshot_sein(self) -> str:
        """Serialize SkillProfile search_indexer registry state as JSON snapshot."""
        car_sein_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_sein_stage,
                "match_index": r.match_index_sein,
                "score": r.compute_skill_profile_score_sein(),
            }
            for r in self._car_sein_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "search_indexer", "entity": "SkillProfile", "rows": car_sein_skill__rows}, indent=2)

@dataclass
class CareerSearchIndexerPathwayEdgeRecord:
    """Full-Text Search Indexer record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_sein_stage: str = "MATCHED"
    gap_ratio_sein: float = 9.6
    car_sein_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "pathway_edge"])
    car_sein_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_sein(self, weight: float = 1.06) -> float:
        """Evaluate sein weighted gap_ratio score for PathwayEdge."""
        car_sein_pathwa_raw = (self.gap_ratio_sein * weight) + 3.6
        car_sein_pathwa_clamped = max(6.0, min(173.0, car_sein_pathwa_raw))
        return round(car_sein_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge search_indexer invariants and gap_ratio bounds [6.0, 173.0]."""
        car_sein_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_sein_pathwa_issues.append("CAR-sein-02: missing pathway_edge_id")
        if self.gap_ratio_sein < 6.0 or self.gap_ratio_sein > 173.0:
            car_sein_pathwa_issues.append(f"CAR-sein-02: gap_ratio={self.gap_ratio_sein} outside [6.0, 173.0]")
        if self.career_sein_stage not in CAR_SEARCH_INDEXER_STATES:
            car_sein_pathwa_issues.append(f"CAR-sein-02: invalid stage {self.career_sein_stage}")
        return len(car_sein_pathwa_issues) == 0, car_sein_pathwa_issues


class CareerSearchIndexerPathwayEdgeProcessor:
    """Full-Text Search Indexer processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 173
    CAR_PATHWAY_EDGE_FACTOR = 1.06

    def __init__(self):
        self._car_sein_pathwa_registry: Dict[str, CareerSearchIndexerPathwayEdgeRecord] = {}
        self._car_sein_pathwa_audit: List[str] = []

    def upsert_pathway_edge_sein(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerSearchIndexerPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in search_indexer."""
        car_sein_pathwa_rec = CareerSearchIndexerPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_sein_stage=stage,
            gap_ratio_sein=float(value),
        )
        self._car_sein_pathwa_registry[rec_id] = car_sein_pathwa_rec
        self._car_sein_pathwa_audit.append(f"CAR:sein:PathwayEdge:{rec_id}={value:.2f}")
        return car_sein_pathwa_rec

    def smooth_pathway_edge_series(self, car_sein_pathwa_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over PathwayEdge gap_ratio time series."""
        if not car_sein_pathwa_series:
            return {"entity": "PathwayEdge", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        car_sein_pathwa_ema = car_sein_pathwa_series[0] * self.CAR_PATHWAY_EDGE_FACTOR
        car_sein_pathwa_prev = car_sein_pathwa_ema
        for car_sein_pathwa_pt in car_sein_pathwa_series[1:]:
            car_sein_pathwa_prev = car_sein_pathwa_ema
            car_sein_pathwa_adj = (car_sein_pathwa_pt * self.CAR_PATHWAY_EDGE_FACTOR) + 3.6
            car_sein_pathwa_ema = (alpha * car_sein_pathwa_adj) + ((1.0 - alpha) * car_sein_pathwa_ema)
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "ema": round(car_sein_pathwa_ema, 4),
            "slope": round(car_sein_pathwa_ema - car_sein_pathwa_prev, 4),
        }

    def filter_pathway_edge_above_sein(self, min_gap_ratio: float = 9.5) -> List[CareerSearchIndexerPathwayEdgeRecord]:
        """Return PathwayEdge records in search_indexer where gap_ratio_sein >= threshold."""
        return [r for r in self._car_sein_pathwa_registry.values() if r.gap_ratio_sein >= min_gap_ratio]

    def export_pathway_edge_snapshot_sein(self) -> str:
        """Serialize PathwayEdge search_indexer registry state as JSON snapshot."""
        car_sein_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_sein_stage,
                "gap_ratio": r.gap_ratio_sein,
                "score": r.compute_pathway_edge_score_sein(),
            }
            for r in self._car_sein_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "search_indexer", "entity": "PathwayEdge", "rows": car_sein_pathwa_rows}, indent=2)

@dataclass
class CareerSearchIndexerVacancyMatchRecord:
    """Full-Text Search Indexer record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_sein_stage: str = "ENDORSED"
    salary_band_sein: float = 21.5
    car_sein_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "vacancy_match"])
    car_sein_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_sein(self, weight: float = 1.23) -> float:
        """Evaluate sein weighted salary_band score for VacancyMatch."""
        car_sein_vacanc_raw = (self.salary_band_sein * weight) + 4.5
        car_sein_vacanc_clamped = max(17.0, min(52.0, car_sein_vacanc_raw))
        return round(car_sein_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch search_indexer invariants and salary_band bounds [17.0, 52.0]."""
        car_sein_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_sein_vacanc_issues.append("CAR-sein-03: missing vacancy_match_id")
        if self.salary_band_sein < 17.0 or self.salary_band_sein > 52.0:
            car_sein_vacanc_issues.append(f"CAR-sein-03: salary_band={self.salary_band_sein} outside [17.0, 52.0]")
        if self.career_sein_stage not in CAR_SEARCH_INDEXER_STATES:
            car_sein_vacanc_issues.append(f"CAR-sein-03: invalid stage {self.career_sein_stage}")
        return len(car_sein_vacanc_issues) == 0, car_sein_vacanc_issues


class CareerSearchIndexerVacancyMatchProcessor:
    """Full-Text Search Indexer processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 52
    CAR_VACANCY_MATCH_FACTOR = 1.23

    def __init__(self):
        self._car_sein_vacanc_registry: Dict[str, CareerSearchIndexerVacancyMatchRecord] = {}
        self._car_sein_vacanc_audit: List[str] = []

    def upsert_vacancy_match_sein(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerSearchIndexerVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in search_indexer."""
        car_sein_vacanc_rec = CareerSearchIndexerVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_sein_stage=stage,
            salary_band_sein=float(value),
        )
        self._car_sein_vacanc_registry[rec_id] = car_sein_vacanc_rec
        self._car_sein_vacanc_audit.append(f"CAR:sein:VacancyMatch:{rec_id}={value:.2f}")
        return car_sein_vacanc_rec

    def quantiles_vacancy_match_band(self, car_sein_vacanc_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VacancyMatch salary_band."""
        if not car_sein_vacanc_values:
            return {"entity": "VacancyMatch", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_sein_vacanc_sorted = sorted(round(v * self.CAR_VACANCY_MATCH_FACTOR + 4.5, 4) for v in car_sein_vacanc_values)
        car_sein_vacanc_k = len(car_sein_vacanc_sorted) - 1
        car_sein_vacanc_p25 = car_sein_vacanc_sorted[int(0.25 * car_sein_vacanc_k)]
        car_sein_vacanc_p50 = car_sein_vacanc_sorted[int(0.50 * car_sein_vacanc_k)]
        car_sein_vacanc_p90 = car_sein_vacanc_sorted[int(0.90 * car_sein_vacanc_k)]
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "p25": car_sein_vacanc_p25,
            "p50": car_sein_vacanc_p50,
            "p90": car_sein_vacanc_p90,
        }

    def filter_vacancy_match_above_sein(self, min_salary_band: float = 24.0) -> List[CareerSearchIndexerVacancyMatchRecord]:
        """Return VacancyMatch records in search_indexer where salary_band_sein >= threshold."""
        return [r for r in self._car_sein_vacanc_registry.values() if r.salary_band_sein >= min_salary_band]

    def export_vacancy_match_snapshot_sein(self) -> str:
        """Serialize VacancyMatch search_indexer registry state as JSON snapshot."""
        car_sein_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_sein_stage,
                "salary_band": r.salary_band_sein,
                "score": r.compute_vacancy_match_score_sein(),
            }
            for r in self._car_sein_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "search_indexer", "entity": "VacancyMatch", "rows": car_sein_vacanc_rows}, indent=2)

@dataclass
class CareerSearchIndexerResumeKeywordRecord:
    """Full-Text Search Indexer record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_sein_stage: str = "PLACED"
    pathway_cost_sein: float = 3.7
    car_sein_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "resume_keyword"])
    car_sein_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_sein(self, weight: float = 1.4) -> float:
        """Evaluate sein weighted pathway_cost score for ResumeKeyword."""
        car_sein_resume_raw = (self.pathway_cost_sein * weight) + 0.7
        car_sein_resume_clamped = max(3.0, min(81.0, car_sein_resume_raw))
        return round(car_sein_resume_clamped, 4)

    def validate_resume_keyword_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword search_indexer invariants and pathway_cost bounds [3.0, 81.0]."""
        car_sein_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_sein_resume_issues.append("CAR-sein-04: missing resume_keyword_id")
        if self.pathway_cost_sein < 3.0 or self.pathway_cost_sein > 81.0:
            car_sein_resume_issues.append(f"CAR-sein-04: pathway_cost={self.pathway_cost_sein} outside [3.0, 81.0]")
        if self.career_sein_stage not in CAR_SEARCH_INDEXER_STATES:
            car_sein_resume_issues.append(f"CAR-sein-04: invalid stage {self.career_sein_stage}")
        return len(car_sein_resume_issues) == 0, car_sein_resume_issues


class CareerSearchIndexerResumeKeywordProcessor:
    """Full-Text Search Indexer processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 81
    CAR_RESUME_KEYWORD_FACTOR = 1.4

    def __init__(self):
        self._car_sein_resume_registry: Dict[str, CareerSearchIndexerResumeKeywordRecord] = {}
        self._car_sein_resume_audit: List[str] = []

    def upsert_resume_keyword_sein(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerSearchIndexerResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in search_indexer."""
        car_sein_resume_rec = CareerSearchIndexerResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_sein_stage=stage,
            pathway_cost_sein=float(value),
        )
        self._car_sein_resume_registry[rec_id] = car_sein_resume_rec
        self._car_sein_resume_audit.append(f"CAR:sein:ResumeKeyword:{rec_id}={value:.2f}")
        return car_sein_resume_rec

    def audit_resume_keyword_drift(self, car_sein_resume_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ResumeKeyword threshold drift and integrity digest."""
        car_sein_resume_breaches = [x for x in car_sein_resume_obs if x < 3.0 or x > 81.0]
        car_sein_resume_digest_src = f"CAR:sein:ResumeKeyword:{len(car_sein_resume_obs)}:{len(car_sein_resume_breaches)}"
        car_sein_resume_digest = hashlib.sha256(car_sein_resume_digest_src.encode("utf-8")).hexdigest()[:16]
        car_sein_resume_ratio = round(len(car_sein_resume_breaches) / float(len(car_sein_resume_obs)), 4) if car_sein_resume_obs else 0.0
        return {
            "entity": "ResumeKeyword",
            "total": len(car_sein_resume_obs),
            "breaches": len(car_sein_resume_breaches),
            "breach_ratio": car_sein_resume_ratio,
            "digest": car_sein_resume_digest,
        }

    def filter_resume_keyword_above_sein(self, min_pathway_cost: float = 13.5) -> List[CareerSearchIndexerResumeKeywordRecord]:
        """Return ResumeKeyword records in search_indexer where pathway_cost_sein >= threshold."""
        return [r for r in self._car_sein_resume_registry.values() if r.pathway_cost_sein >= min_pathway_cost]

    def export_resume_keyword_snapshot_sein(self) -> str:
        """Serialize ResumeKeyword search_indexer registry state as JSON snapshot."""
        car_sein_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_sein_stage,
                "pathway_cost": r.pathway_cost_sein,
                "score": r.compute_resume_keyword_score_sein(),
            }
            for r in self._car_sein_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "search_indexer", "entity": "ResumeKeyword", "rows": car_sein_resume_rows}, indent=2)

@dataclass
class CareerSearchIndexerAdvisorTargetRecord:
    """Full-Text Search Indexer record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_sein_stage: str = "DISCOVERED"
    match_index_sein: float = 15.6
    car_sein_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "advisor_target"])
    car_sein_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_sein(self, weight: float = 1.57) -> float:
        """Evaluate sein weighted match_index score for AdvisorTarget."""
        car_sein_adviso_raw = (self.match_index_sein * weight) + 1.6
        car_sein_adviso_clamped = max(14.0, min(110.0, car_sein_adviso_raw))
        return round(car_sein_adviso_clamped, 4)

    def validate_advisor_target_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget search_indexer invariants and match_index bounds [14.0, 110.0]."""
        car_sein_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_sein_adviso_issues.append("CAR-sein-05: missing advisor_target_id")
        if self.match_index_sein < 14.0 or self.match_index_sein > 110.0:
            car_sein_adviso_issues.append(f"CAR-sein-05: match_index={self.match_index_sein} outside [14.0, 110.0]")
        if self.career_sein_stage not in CAR_SEARCH_INDEXER_STATES:
            car_sein_adviso_issues.append(f"CAR-sein-05: invalid stage {self.career_sein_stage}")
        return len(car_sein_adviso_issues) == 0, car_sein_adviso_issues


class CareerSearchIndexerAdvisorTargetProcessor:
    """Full-Text Search Indexer processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 110
    CAR_ADVISOR_TARGET_FACTOR = 1.57

    def __init__(self):
        self._car_sein_adviso_registry: Dict[str, CareerSearchIndexerAdvisorTargetRecord] = {}
        self._car_sein_adviso_audit: List[str] = []

    def upsert_advisor_target_sein(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerSearchIndexerAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in search_indexer."""
        car_sein_adviso_rec = CareerSearchIndexerAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_sein_stage=stage,
            match_index_sein=float(value),
        )
        self._car_sein_adviso_registry[rec_id] = car_sein_adviso_rec
        self._car_sein_adviso_audit.append(f"CAR:sein:AdvisorTarget:{rec_id}={value:.2f}")
        return car_sein_adviso_rec

    def entropy_advisor_target_buckets(self, car_sein_adviso_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AdvisorTarget."""
        if not car_sein_adviso_points:
            return {"entity": "AdvisorTarget", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        car_sein_adviso_lo, car_sein_adviso_hi = min(car_sein_adviso_points), max(car_sein_adviso_points)
        car_sein_adviso_span = (car_sein_adviso_hi - car_sein_adviso_lo) or 1.0
        car_sein_adviso_hist = [0] * bins
        for car_sein_adviso_p in car_sein_adviso_points:
            car_sein_adviso_bi = min(bins - 1, int(((car_sein_adviso_p - car_sein_adviso_lo) / car_sein_adviso_span) * bins))
            car_sein_adviso_hist[car_sein_adviso_bi] += 1
        car_sein_adviso_tot = float(len(car_sein_adviso_points))
        car_sein_adviso_ent = -sum((c / car_sein_adviso_tot) * math.log2(c / car_sein_adviso_tot) for c in car_sein_adviso_hist if c > 0)
        return {
            "entity": "AdvisorTarget",
            "bins": car_sein_adviso_hist,
            "entropy": round(car_sein_adviso_ent, 4),
        }

    def filter_advisor_target_above_sein(self, min_match_index: float = 28.0) -> List[CareerSearchIndexerAdvisorTargetRecord]:
        """Return AdvisorTarget records in search_indexer where match_index_sein >= threshold."""
        return [r for r in self._car_sein_adviso_registry.values() if r.match_index_sein >= min_match_index]

    def export_advisor_target_snapshot_sein(self) -> str:
        """Serialize AdvisorTarget search_indexer registry state as JSON snapshot."""
        car_sein_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_sein_stage,
                "match_index": r.match_index_sein,
                "score": r.compute_advisor_target_score_sein(),
            }
            for r in self._car_sein_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "search_indexer", "entity": "AdvisorTarget", "rows": car_sein_adviso_rows}, indent=2)

@dataclass
class CareerSearchIndexerRoleReadinessRecord:
    """Full-Text Search Indexer record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_sein_stage: str = "MATCHED"
    gap_ratio_sein: float = 27.5
    car_sein_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "role_readiness"])
    car_sein_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_sein(self, weight: float = 1.74) -> float:
        """Evaluate sein weighted gap_ratio score for RoleReadiness."""
        car_sein_role_r_raw = (self.gap_ratio_sein * weight) + 2.5
        car_sein_role_r_clamped = max(25.0, min(139.0, car_sein_role_r_raw))
        return round(car_sein_role_r_clamped, 4)

    def validate_role_readiness_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness search_indexer invariants and gap_ratio bounds [25.0, 139.0]."""
        car_sein_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_sein_role_r_issues.append("CAR-sein-06: missing role_readiness_id")
        if self.gap_ratio_sein < 25.0 or self.gap_ratio_sein > 139.0:
            car_sein_role_r_issues.append(f"CAR-sein-06: gap_ratio={self.gap_ratio_sein} outside [25.0, 139.0]")
        if self.career_sein_stage not in CAR_SEARCH_INDEXER_STATES:
            car_sein_role_r_issues.append(f"CAR-sein-06: invalid stage {self.career_sein_stage}")
        return len(car_sein_role_r_issues) == 0, car_sein_role_r_issues


class CareerSearchIndexerRoleReadinessProcessor:
    """Full-Text Search Indexer processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 139
    CAR_ROLE_READINESS_FACTOR = 1.74

    def __init__(self):
        self._car_sein_role_r_registry: Dict[str, CareerSearchIndexerRoleReadinessRecord] = {}
        self._car_sein_role_r_audit: List[str] = []

    def upsert_role_readiness_sein(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerSearchIndexerRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in search_indexer."""
        car_sein_role_r_rec = CareerSearchIndexerRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_sein_stage=stage,
            gap_ratio_sein=float(value),
        )
        self._car_sein_role_r_registry[rec_id] = car_sein_role_r_rec
        self._car_sein_role_r_audit.append(f"CAR:sein:RoleReadiness:{rec_id}={value:.2f}")
        return car_sein_role_r_rec

    def evaluate_role_readiness_cohort(self, car_sein_role_r_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleReadiness cohort dispersion and z-score outlier count."""
        if not car_sein_role_r_samples:
            return {"entity": "RoleReadiness", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        car_sein_role_r_scaled = [round((v * self.CAR_ROLE_READINESS_FACTOR) + 2.5, 4) for v in car_sein_role_r_samples]
        car_sein_role_r_n = len(car_sein_role_r_scaled)
        car_sein_role_r_mean = sum(car_sein_role_r_scaled) / float(car_sein_role_r_n)
        car_sein_role_r_var = sum((x - car_sein_role_r_mean) ** 2 for x in car_sein_role_r_scaled) / float(car_sein_role_r_n)
        car_sein_role_r_std = math.sqrt(car_sein_role_r_var) or 1e-6
        car_sein_role_r_outliers = sum(1 for x in car_sein_role_r_scaled if abs(x - car_sein_role_r_mean) > 2.0 * car_sein_role_r_std)
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "count": car_sein_role_r_n,
            "mean": round(car_sein_role_r_mean, 4),
            "std_dev": round(car_sein_role_r_std, 4),
            "outliers": car_sein_role_r_outliers,
        }

    def filter_role_readiness_above_sein(self, min_gap_ratio: float = 42.5) -> List[CareerSearchIndexerRoleReadinessRecord]:
        """Return RoleReadiness records in search_indexer where gap_ratio_sein >= threshold."""
        return [r for r in self._car_sein_role_r_registry.values() if r.gap_ratio_sein >= min_gap_ratio]

    def export_role_readiness_snapshot_sein(self) -> str:
        """Serialize RoleReadiness search_indexer registry state as JSON snapshot."""
        car_sein_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_sein_stage,
                "gap_ratio": r.gap_ratio_sein,
                "score": r.compute_role_readiness_score_sein(),
            }
            for r in self._car_sein_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "search_indexer", "entity": "RoleReadiness", "rows": car_sein_role_r_rows}, indent=2)
