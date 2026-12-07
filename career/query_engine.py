"""Enterprise LMS Career: Advanced Query Engine.

Domain Code: CAR | Module: career.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_QUERY_ENGINE_VERSION = "2.6.6"
CAR_QUERY_ENGINE_SEED = 146
CAR_QUERY_ENGINE_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_QUERY_ENGINE_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerQueryEngineDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.71
    gap_ratio: float = 2.3
    salary_band: float = 66.0
    pathway_cost: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["career", "car", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_query_engine_146"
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

class CareerQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Career (CAR)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._career_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_skill_profile_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over SkillProfile records."""
        matched = []
        for row in self._career_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_pathway_edge(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 21) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class CareerQueryEngineSkillProfileRecord:
    """Advanced Query Engine record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_quen_stage: str = "DISCOVERED"
    match_index_quen: float = 23.5
    car_quen_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "quen", "skill_profile"])
    car_quen_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_quen(self, weight: float = 1.61) -> float:
        """Evaluate quen weighted match_index score for SkillProfile."""
        car_quen_skill__raw = (self.match_index_quen * weight) + 1.5
        car_quen_skill__clamped = max(22.0, min(196.0, car_quen_skill__raw))
        return round(car_quen_skill__clamped, 4)

    def validate_skill_profile_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile query_engine invariants and match_index bounds [22.0, 196.0]."""
        car_quen_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_quen_skill__issues.append("CAR-quen-01: missing skill_profile_id")
        if self.match_index_quen < 22.0 or self.match_index_quen > 196.0:
            car_quen_skill__issues.append(f"CAR-quen-01: match_index={self.match_index_quen} outside [22.0, 196.0]")
        if self.career_quen_stage not in CAR_QUERY_ENGINE_STATES:
            car_quen_skill__issues.append(f"CAR-quen-01: invalid stage {self.career_quen_stage}")
        return len(car_quen_skill__issues) == 0, car_quen_skill__issues


class CareerQueryEngineSkillProfileProcessor:
    """Advanced Query Engine processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 196
    CAR_SKILL_PROFILE_FACTOR = 1.61

    def __init__(self):
        self._car_quen_skill__registry: Dict[str, CareerQueryEngineSkillProfileRecord] = {}
        self._car_quen_skill__audit: List[str] = []

    def upsert_skill_profile_quen(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerQueryEngineSkillProfileRecord:
        """Create or update SkillProfile record with match_index in query_engine."""
        car_quen_skill__rec = CareerQueryEngineSkillProfileRecord(
            skill_profile_id=rec_id,
            career_quen_stage=stage,
            match_index_quen=float(value),
        )
        self._car_quen_skill__registry[rec_id] = car_quen_skill__rec
        self._car_quen_skill__audit.append(f"CAR:quen:SkillProfile:{rec_id}={value:.2f}")
        return car_quen_skill__rec

    def smooth_skill_profile_series(self, car_quen_skill__series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over SkillProfile match_index time series."""
        if not car_quen_skill__series:
            return {"entity": "SkillProfile", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        car_quen_skill__ema = car_quen_skill__series[0] * self.CAR_SKILL_PROFILE_FACTOR
        car_quen_skill__prev = car_quen_skill__ema
        for car_quen_skill__pt in car_quen_skill__series[1:]:
            car_quen_skill__prev = car_quen_skill__ema
            car_quen_skill__adj = (car_quen_skill__pt * self.CAR_SKILL_PROFILE_FACTOR) + 1.5
            car_quen_skill__ema = (alpha * car_quen_skill__adj) + ((1.0 - alpha) * car_quen_skill__ema)
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "ema": round(car_quen_skill__ema, 4),
            "slope": round(car_quen_skill__ema - car_quen_skill__prev, 4),
        }

    def filter_skill_profile_above_quen(self, min_match_index: float = 22.0) -> List[CareerQueryEngineSkillProfileRecord]:
        """Return SkillProfile records in query_engine where match_index_quen >= threshold."""
        return [r for r in self._car_quen_skill__registry.values() if r.match_index_quen >= min_match_index]

    def export_skill_profile_snapshot_quen(self) -> str:
        """Serialize SkillProfile query_engine registry state as JSON snapshot."""
        car_quen_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_quen_stage,
                "match_index": r.match_index_quen,
                "score": r.compute_skill_profile_score_quen(),
            }
            for r in self._car_quen_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "query_engine", "entity": "SkillProfile", "rows": car_quen_skill__rows}, indent=2)

@dataclass
class CareerQueryEnginePathwayEdgeRecord:
    """Advanced Query Engine record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_quen_stage: str = "MATCHED"
    gap_ratio_quen: float = 10.0
    car_quen_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "quen", "pathway_edge"])
    car_quen_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_quen(self, weight: float = 1.78) -> float:
        """Evaluate quen weighted gap_ratio score for PathwayEdge."""
        car_quen_pathwa_raw = (self.gap_ratio_quen * weight) + 2.0
        car_quen_pathwa_clamped = max(8.0, min(75.0, car_quen_pathwa_raw))
        return round(car_quen_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge query_engine invariants and gap_ratio bounds [8.0, 75.0]."""
        car_quen_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_quen_pathwa_issues.append("CAR-quen-02: missing pathway_edge_id")
        if self.gap_ratio_quen < 8.0 or self.gap_ratio_quen > 75.0:
            car_quen_pathwa_issues.append(f"CAR-quen-02: gap_ratio={self.gap_ratio_quen} outside [8.0, 75.0]")
        if self.career_quen_stage not in CAR_QUERY_ENGINE_STATES:
            car_quen_pathwa_issues.append(f"CAR-quen-02: invalid stage {self.career_quen_stage}")
        return len(car_quen_pathwa_issues) == 0, car_quen_pathwa_issues


class CareerQueryEnginePathwayEdgeProcessor:
    """Advanced Query Engine processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 75
    CAR_PATHWAY_EDGE_FACTOR = 1.78

    def __init__(self):
        self._car_quen_pathwa_registry: Dict[str, CareerQueryEnginePathwayEdgeRecord] = {}
        self._car_quen_pathwa_audit: List[str] = []

    def upsert_pathway_edge_quen(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerQueryEnginePathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in query_engine."""
        car_quen_pathwa_rec = CareerQueryEnginePathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_quen_stage=stage,
            gap_ratio_quen=float(value),
        )
        self._car_quen_pathwa_registry[rec_id] = car_quen_pathwa_rec
        self._car_quen_pathwa_audit.append(f"CAR:quen:PathwayEdge:{rec_id}={value:.2f}")
        return car_quen_pathwa_rec

    def quantiles_pathway_edge_band(self, car_quen_pathwa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PathwayEdge gap_ratio."""
        if not car_quen_pathwa_values:
            return {"entity": "PathwayEdge", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_quen_pathwa_sorted = sorted(round(v * self.CAR_PATHWAY_EDGE_FACTOR + 2.0, 4) for v in car_quen_pathwa_values)
        car_quen_pathwa_k = len(car_quen_pathwa_sorted) - 1
        car_quen_pathwa_p25 = car_quen_pathwa_sorted[int(0.25 * car_quen_pathwa_k)]
        car_quen_pathwa_p50 = car_quen_pathwa_sorted[int(0.50 * car_quen_pathwa_k)]
        car_quen_pathwa_p90 = car_quen_pathwa_sorted[int(0.90 * car_quen_pathwa_k)]
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "p25": car_quen_pathwa_p25,
            "p50": car_quen_pathwa_p50,
            "p90": car_quen_pathwa_p90,
        }

    def filter_pathway_edge_above_quen(self, min_gap_ratio: float = 11.5) -> List[CareerQueryEnginePathwayEdgeRecord]:
        """Return PathwayEdge records in query_engine where gap_ratio_quen >= threshold."""
        return [r for r in self._car_quen_pathwa_registry.values() if r.gap_ratio_quen >= min_gap_ratio]

    def export_pathway_edge_snapshot_quen(self) -> str:
        """Serialize PathwayEdge query_engine registry state as JSON snapshot."""
        car_quen_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_quen_stage,
                "gap_ratio": r.gap_ratio_quen,
                "score": r.compute_pathway_edge_score_quen(),
            }
            for r in self._car_quen_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "query_engine", "entity": "PathwayEdge", "rows": car_quen_pathwa_rows}, indent=2)

@dataclass
class CareerQueryEngineVacancyMatchRecord:
    """Advanced Query Engine record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_quen_stage: str = "ENDORSED"
    salary_band_quen: float = 21.5
    car_quen_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "quen", "vacancy_match"])
    car_quen_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_quen(self, weight: float = 1.1) -> float:
        """Evaluate quen weighted salary_band score for VacancyMatch."""
        car_quen_vacanc_raw = (self.salary_band_quen * weight) + 2.5
        car_quen_vacanc_clamped = max(19.0, min(104.0, car_quen_vacanc_raw))
        return round(car_quen_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch query_engine invariants and salary_band bounds [19.0, 104.0]."""
        car_quen_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_quen_vacanc_issues.append("CAR-quen-03: missing vacancy_match_id")
        if self.salary_band_quen < 19.0 or self.salary_band_quen > 104.0:
            car_quen_vacanc_issues.append(f"CAR-quen-03: salary_band={self.salary_band_quen} outside [19.0, 104.0]")
        if self.career_quen_stage not in CAR_QUERY_ENGINE_STATES:
            car_quen_vacanc_issues.append(f"CAR-quen-03: invalid stage {self.career_quen_stage}")
        return len(car_quen_vacanc_issues) == 0, car_quen_vacanc_issues


class CareerQueryEngineVacancyMatchProcessor:
    """Advanced Query Engine processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 104
    CAR_VACANCY_MATCH_FACTOR = 1.1

    def __init__(self):
        self._car_quen_vacanc_registry: Dict[str, CareerQueryEngineVacancyMatchRecord] = {}
        self._car_quen_vacanc_audit: List[str] = []

    def upsert_vacancy_match_quen(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerQueryEngineVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in query_engine."""
        car_quen_vacanc_rec = CareerQueryEngineVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_quen_stage=stage,
            salary_band_quen=float(value),
        )
        self._car_quen_vacanc_registry[rec_id] = car_quen_vacanc_rec
        self._car_quen_vacanc_audit.append(f"CAR:quen:VacancyMatch:{rec_id}={value:.2f}")
        return car_quen_vacanc_rec

    def audit_vacancy_match_drift(self, car_quen_vacanc_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VacancyMatch threshold drift and integrity digest."""
        car_quen_vacanc_breaches = [x for x in car_quen_vacanc_obs if x < 19.0 or x > 104.0]
        car_quen_vacanc_digest_src = f"CAR:quen:VacancyMatch:{len(car_quen_vacanc_obs)}:{len(car_quen_vacanc_breaches)}"
        car_quen_vacanc_digest = hashlib.sha256(car_quen_vacanc_digest_src.encode("utf-8")).hexdigest()[:16]
        car_quen_vacanc_ratio = round(len(car_quen_vacanc_breaches) / float(len(car_quen_vacanc_obs)), 4) if car_quen_vacanc_obs else 0.0
        return {
            "entity": "VacancyMatch",
            "total": len(car_quen_vacanc_obs),
            "breaches": len(car_quen_vacanc_breaches),
            "breach_ratio": car_quen_vacanc_ratio,
            "digest": car_quen_vacanc_digest,
        }

    def filter_vacancy_match_above_quen(self, min_salary_band: float = 26.0) -> List[CareerQueryEngineVacancyMatchRecord]:
        """Return VacancyMatch records in query_engine where salary_band_quen >= threshold."""
        return [r for r in self._car_quen_vacanc_registry.values() if r.salary_band_quen >= min_salary_band]

    def export_vacancy_match_snapshot_quen(self) -> str:
        """Serialize VacancyMatch query_engine registry state as JSON snapshot."""
        car_quen_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_quen_stage,
                "salary_band": r.salary_band_quen,
                "score": r.compute_vacancy_match_score_quen(),
            }
            for r in self._car_quen_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "query_engine", "entity": "VacancyMatch", "rows": car_quen_vacanc_rows}, indent=2)

@dataclass
class CareerQueryEngineResumeKeywordRecord:
    """Advanced Query Engine record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_quen_stage: str = "PLACED"
    pathway_cost_quen: float = 8.0
    car_quen_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "quen", "resume_keyword"])
    car_quen_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_quen(self, weight: float = 1.27) -> float:
        """Evaluate quen weighted pathway_cost score for ResumeKeyword."""
        car_quen_resume_raw = (self.pathway_cost_quen * weight) + 3.0
        car_quen_resume_clamped = max(5.0, min(133.0, car_quen_resume_raw))
        return round(car_quen_resume_clamped, 4)

    def validate_resume_keyword_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword query_engine invariants and pathway_cost bounds [5.0, 133.0]."""
        car_quen_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_quen_resume_issues.append("CAR-quen-04: missing resume_keyword_id")
        if self.pathway_cost_quen < 5.0 or self.pathway_cost_quen > 133.0:
            car_quen_resume_issues.append(f"CAR-quen-04: pathway_cost={self.pathway_cost_quen} outside [5.0, 133.0]")
        if self.career_quen_stage not in CAR_QUERY_ENGINE_STATES:
            car_quen_resume_issues.append(f"CAR-quen-04: invalid stage {self.career_quen_stage}")
        return len(car_quen_resume_issues) == 0, car_quen_resume_issues


class CareerQueryEngineResumeKeywordProcessor:
    """Advanced Query Engine processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 133
    CAR_RESUME_KEYWORD_FACTOR = 1.27

    def __init__(self):
        self._car_quen_resume_registry: Dict[str, CareerQueryEngineResumeKeywordRecord] = {}
        self._car_quen_resume_audit: List[str] = []

    def upsert_resume_keyword_quen(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerQueryEngineResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in query_engine."""
        car_quen_resume_rec = CareerQueryEngineResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_quen_stage=stage,
            pathway_cost_quen=float(value),
        )
        self._car_quen_resume_registry[rec_id] = car_quen_resume_rec
        self._car_quen_resume_audit.append(f"CAR:quen:ResumeKeyword:{rec_id}={value:.2f}")
        return car_quen_resume_rec

    def entropy_resume_keyword_buckets(self, car_quen_resume_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ResumeKeyword."""
        if not car_quen_resume_points:
            return {"entity": "ResumeKeyword", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        car_quen_resume_lo, car_quen_resume_hi = min(car_quen_resume_points), max(car_quen_resume_points)
        car_quen_resume_span = (car_quen_resume_hi - car_quen_resume_lo) or 1.0
        car_quen_resume_hist = [0] * bins
        for car_quen_resume_p in car_quen_resume_points:
            car_quen_resume_bi = min(bins - 1, int(((car_quen_resume_p - car_quen_resume_lo) / car_quen_resume_span) * bins))
            car_quen_resume_hist[car_quen_resume_bi] += 1
        car_quen_resume_tot = float(len(car_quen_resume_points))
        car_quen_resume_ent = -sum((c / car_quen_resume_tot) * math.log2(c / car_quen_resume_tot) for c in car_quen_resume_hist if c > 0)
        return {
            "entity": "ResumeKeyword",
            "bins": car_quen_resume_hist,
            "entropy": round(car_quen_resume_ent, 4),
        }

    def filter_resume_keyword_above_quen(self, min_pathway_cost: float = 15.5) -> List[CareerQueryEngineResumeKeywordRecord]:
        """Return ResumeKeyword records in query_engine where pathway_cost_quen >= threshold."""
        return [r for r in self._car_quen_resume_registry.values() if r.pathway_cost_quen >= min_pathway_cost]

    def export_resume_keyword_snapshot_quen(self) -> str:
        """Serialize ResumeKeyword query_engine registry state as JSON snapshot."""
        car_quen_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_quen_stage,
                "pathway_cost": r.pathway_cost_quen,
                "score": r.compute_resume_keyword_score_quen(),
            }
            for r in self._car_quen_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "query_engine", "entity": "ResumeKeyword", "rows": car_quen_resume_rows}, indent=2)

@dataclass
class CareerQueryEngineAdvisorTargetRecord:
    """Advanced Query Engine record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_quen_stage: str = "DISCOVERED"
    match_index_quen: float = 19.5
    car_quen_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "quen", "advisor_target"])
    car_quen_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_quen(self, weight: float = 1.44) -> float:
        """Evaluate quen weighted match_index score for AdvisorTarget."""
        car_quen_adviso_raw = (self.match_index_quen * weight) + 3.5
        car_quen_adviso_clamped = max(16.0, min(162.0, car_quen_adviso_raw))
        return round(car_quen_adviso_clamped, 4)

    def validate_advisor_target_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget query_engine invariants and match_index bounds [16.0, 162.0]."""
        car_quen_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_quen_adviso_issues.append("CAR-quen-05: missing advisor_target_id")
        if self.match_index_quen < 16.0 or self.match_index_quen > 162.0:
            car_quen_adviso_issues.append(f"CAR-quen-05: match_index={self.match_index_quen} outside [16.0, 162.0]")
        if self.career_quen_stage not in CAR_QUERY_ENGINE_STATES:
            car_quen_adviso_issues.append(f"CAR-quen-05: invalid stage {self.career_quen_stage}")
        return len(car_quen_adviso_issues) == 0, car_quen_adviso_issues


class CareerQueryEngineAdvisorTargetProcessor:
    """Advanced Query Engine processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 162
    CAR_ADVISOR_TARGET_FACTOR = 1.44

    def __init__(self):
        self._car_quen_adviso_registry: Dict[str, CareerQueryEngineAdvisorTargetRecord] = {}
        self._car_quen_adviso_audit: List[str] = []

    def upsert_advisor_target_quen(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerQueryEngineAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in query_engine."""
        car_quen_adviso_rec = CareerQueryEngineAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_quen_stage=stage,
            match_index_quen=float(value),
        )
        self._car_quen_adviso_registry[rec_id] = car_quen_adviso_rec
        self._car_quen_adviso_audit.append(f"CAR:quen:AdvisorTarget:{rec_id}={value:.2f}")
        return car_quen_adviso_rec

    def evaluate_advisor_target_cohort(self, car_quen_adviso_samples: List[float]) -> Dict[str, Any]:
        """Compute AdvisorTarget cohort dispersion and z-score outlier count."""
        if not car_quen_adviso_samples:
            return {"entity": "AdvisorTarget", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        car_quen_adviso_scaled = [round((v * self.CAR_ADVISOR_TARGET_FACTOR) + 3.5, 4) for v in car_quen_adviso_samples]
        car_quen_adviso_n = len(car_quen_adviso_scaled)
        car_quen_adviso_mean = sum(car_quen_adviso_scaled) / float(car_quen_adviso_n)
        car_quen_adviso_var = sum((x - car_quen_adviso_mean) ** 2 for x in car_quen_adviso_scaled) / float(car_quen_adviso_n)
        car_quen_adviso_std = math.sqrt(car_quen_adviso_var) or 1e-6
        car_quen_adviso_outliers = sum(1 for x in car_quen_adviso_scaled if abs(x - car_quen_adviso_mean) > 2.0 * car_quen_adviso_std)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "count": car_quen_adviso_n,
            "mean": round(car_quen_adviso_mean, 4),
            "std_dev": round(car_quen_adviso_std, 4),
            "outliers": car_quen_adviso_outliers,
        }

    def filter_advisor_target_above_quen(self, min_match_index: float = 30.0) -> List[CareerQueryEngineAdvisorTargetRecord]:
        """Return AdvisorTarget records in query_engine where match_index_quen >= threshold."""
        return [r for r in self._car_quen_adviso_registry.values() if r.match_index_quen >= min_match_index]

    def export_advisor_target_snapshot_quen(self) -> str:
        """Serialize AdvisorTarget query_engine registry state as JSON snapshot."""
        car_quen_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_quen_stage,
                "match_index": r.match_index_quen,
                "score": r.compute_advisor_target_score_quen(),
            }
            for r in self._car_quen_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "query_engine", "entity": "AdvisorTarget", "rows": car_quen_adviso_rows}, indent=2)

@dataclass
class CareerQueryEngineRoleReadinessRecord:
    """Advanced Query Engine record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_quen_stage: str = "MATCHED"
    gap_ratio_quen: float = 6.0
    car_quen_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "quen", "role_readiness"])
    car_quen_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_quen(self, weight: float = 1.61) -> float:
        """Evaluate quen weighted gap_ratio score for RoleReadiness."""
        car_quen_role_r_raw = (self.gap_ratio_quen * weight) + 4.0
        car_quen_role_r_clamped = max(2.0, min(191.0, car_quen_role_r_raw))
        return round(car_quen_role_r_clamped, 4)

    def validate_role_readiness_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness query_engine invariants and gap_ratio bounds [2.0, 191.0]."""
        car_quen_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_quen_role_r_issues.append("CAR-quen-06: missing role_readiness_id")
        if self.gap_ratio_quen < 2.0 or self.gap_ratio_quen > 191.0:
            car_quen_role_r_issues.append(f"CAR-quen-06: gap_ratio={self.gap_ratio_quen} outside [2.0, 191.0]")
        if self.career_quen_stage not in CAR_QUERY_ENGINE_STATES:
            car_quen_role_r_issues.append(f"CAR-quen-06: invalid stage {self.career_quen_stage}")
        return len(car_quen_role_r_issues) == 0, car_quen_role_r_issues


class CareerQueryEngineRoleReadinessProcessor:
    """Advanced Query Engine processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 191
    CAR_ROLE_READINESS_FACTOR = 1.61

    def __init__(self):
        self._car_quen_role_r_registry: Dict[str, CareerQueryEngineRoleReadinessRecord] = {}
        self._car_quen_role_r_audit: List[str] = []

    def upsert_role_readiness_quen(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerQueryEngineRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in query_engine."""
        car_quen_role_r_rec = CareerQueryEngineRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_quen_stage=stage,
            gap_ratio_quen=float(value),
        )
        self._car_quen_role_r_registry[rec_id] = car_quen_role_r_rec
        self._car_quen_role_r_audit.append(f"CAR:quen:RoleReadiness:{rec_id}={value:.2f}")
        return car_quen_role_r_rec

    def smooth_role_readiness_series(self, car_quen_role_r_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleReadiness gap_ratio time series."""
        if not car_quen_role_r_series:
            return {"entity": "RoleReadiness", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        car_quen_role_r_ema = car_quen_role_r_series[0] * self.CAR_ROLE_READINESS_FACTOR
        car_quen_role_r_prev = car_quen_role_r_ema
        for car_quen_role_r_pt in car_quen_role_r_series[1:]:
            car_quen_role_r_prev = car_quen_role_r_ema
            car_quen_role_r_adj = (car_quen_role_r_pt * self.CAR_ROLE_READINESS_FACTOR) + 4.0
            car_quen_role_r_ema = (alpha * car_quen_role_r_adj) + ((1.0 - alpha) * car_quen_role_r_ema)
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "ema": round(car_quen_role_r_ema, 4),
            "slope": round(car_quen_role_r_ema - car_quen_role_r_prev, 4),
        }

    def filter_role_readiness_above_quen(self, min_gap_ratio: float = 19.5) -> List[CareerQueryEngineRoleReadinessRecord]:
        """Return RoleReadiness records in query_engine where gap_ratio_quen >= threshold."""
        return [r for r in self._car_quen_role_r_registry.values() if r.gap_ratio_quen >= min_gap_ratio]

    def export_role_readiness_snapshot_quen(self) -> str:
        """Serialize RoleReadiness query_engine registry state as JSON snapshot."""
        car_quen_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_quen_stage,
                "gap_ratio": r.gap_ratio_quen,
                "score": r.compute_role_readiness_score_quen(),
            }
            for r in self._car_quen_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "query_engine", "entity": "RoleReadiness", "rows": car_quen_role_r_rows}, indent=2)
