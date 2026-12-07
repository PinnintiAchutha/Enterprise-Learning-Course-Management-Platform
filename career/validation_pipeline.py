"""Enterprise LMS Career: Business Invariant Validator.

Domain Code: CAR | Module: career.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_VALIDATION_PIPELINE_VERSION = "2.6.7"
CAR_VALIDATION_PIPELINE_SEED = 167
CAR_VALIDATION_PIPELINE_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_VALIDATION_PIPELINE_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerValidationPipelineDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.42
    gap_ratio: float = 1.85
    salary_band: float = 87.0
    pathway_cost: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["career", "car", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_validation_pipeline_167"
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

class CareerValidationPipelineService:
    """Specialized Business Invariant Validator controller for Career (CAR)."""

    def __init__(self, capacity: int = 267):
        self.capacity = capacity
        self._career_validation_pipeline_items: Dict[str, CareerValidationPipelineDescriptor] = {}
        self._career_validation_pipeline_events: List[str] = []

    def register_skill_profile_car(self, item: CareerValidationPipelineDescriptor) -> CareerValidationPipelineDescriptor:
        """Register SkillProfile descriptor inside Career validation_pipeline."""
        uid = item.career_uid
        self._career_validation_pipeline_items[uid] = item
        self._career_validation_pipeline_events.append(f"CAR:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_validation_pipeline_items.values())
        if not items:
            return {"domain": "career", "archetype": "validation_pipeline", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "validation_pipeline",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerValidationPipelineSkillProfileRecord:
    """Business Invariant Validator record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_vapi_stage: str = "DISCOVERED"
    match_index_vapi: float = 21.1
    car_vapi_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "vapi", "skill_profile"])
    car_vapi_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_vapi(self, weight: float = 1.82) -> float:
        """Evaluate vapi weighted match_index score for SkillProfile."""
        car_vapi_skill__raw = (self.match_index_vapi * weight) + 3.1
        car_vapi_skill__clamped = max(18.0, min(67.0, car_vapi_skill__raw))
        return round(car_vapi_skill__clamped, 4)

    def validate_skill_profile_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile validation_pipeline invariants and match_index bounds [18.0, 67.0]."""
        car_vapi_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_vapi_skill__issues.append("CAR-vapi-01: missing skill_profile_id")
        if self.match_index_vapi < 18.0 or self.match_index_vapi > 67.0:
            car_vapi_skill__issues.append(f"CAR-vapi-01: match_index={self.match_index_vapi} outside [18.0, 67.0]")
        if self.career_vapi_stage not in CAR_VALIDATION_PIPELINE_STATES:
            car_vapi_skill__issues.append(f"CAR-vapi-01: invalid stage {self.career_vapi_stage}")
        return len(car_vapi_skill__issues) == 0, car_vapi_skill__issues


class CareerValidationPipelineSkillProfileProcessor:
    """Business Invariant Validator processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 67
    CAR_SKILL_PROFILE_FACTOR = 1.82

    def __init__(self):
        self._car_vapi_skill__registry: Dict[str, CareerValidationPipelineSkillProfileRecord] = {}
        self._car_vapi_skill__audit: List[str] = []

    def upsert_skill_profile_vapi(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerValidationPipelineSkillProfileRecord:
        """Create or update SkillProfile record with match_index in validation_pipeline."""
        car_vapi_skill__rec = CareerValidationPipelineSkillProfileRecord(
            skill_profile_id=rec_id,
            career_vapi_stage=stage,
            match_index_vapi=float(value),
        )
        self._car_vapi_skill__registry[rec_id] = car_vapi_skill__rec
        self._car_vapi_skill__audit.append(f"CAR:vapi:SkillProfile:{rec_id}={value:.2f}")
        return car_vapi_skill__rec

    def entropy_skill_profile_buckets(self, car_vapi_skill__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SkillProfile."""
        if not car_vapi_skill__points:
            return {"entity": "SkillProfile", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        car_vapi_skill__lo, car_vapi_skill__hi = min(car_vapi_skill__points), max(car_vapi_skill__points)
        car_vapi_skill__span = (car_vapi_skill__hi - car_vapi_skill__lo) or 1.0
        car_vapi_skill__hist = [0] * bins
        for car_vapi_skill__p in car_vapi_skill__points:
            car_vapi_skill__bi = min(bins - 1, int(((car_vapi_skill__p - car_vapi_skill__lo) / car_vapi_skill__span) * bins))
            car_vapi_skill__hist[car_vapi_skill__bi] += 1
        car_vapi_skill__tot = float(len(car_vapi_skill__points))
        car_vapi_skill__ent = -sum((c / car_vapi_skill__tot) * math.log2(c / car_vapi_skill__tot) for c in car_vapi_skill__hist if c > 0)
        return {
            "entity": "SkillProfile",
            "bins": car_vapi_skill__hist,
            "entropy": round(car_vapi_skill__ent, 4),
        }

    def filter_skill_profile_above_vapi(self, min_match_index: float = 18.0) -> List[CareerValidationPipelineSkillProfileRecord]:
        """Return SkillProfile records in validation_pipeline where match_index_vapi >= threshold."""
        return [r for r in self._car_vapi_skill__registry.values() if r.match_index_vapi >= min_match_index]

    def export_skill_profile_snapshot_vapi(self) -> str:
        """Serialize SkillProfile validation_pipeline registry state as JSON snapshot."""
        car_vapi_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_vapi_stage,
                "match_index": r.match_index_vapi,
                "score": r.compute_skill_profile_score_vapi(),
            }
            for r in self._car_vapi_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "validation_pipeline", "entity": "SkillProfile", "rows": car_vapi_skill__rows}, indent=2)

@dataclass
class CareerValidationPipelinePathwayEdgeRecord:
    """Business Invariant Validator record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_vapi_stage: str = "MATCHED"
    gap_ratio_vapi: float = 5.0
    car_vapi_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "vapi", "pathway_edge"])
    car_vapi_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_vapi(self, weight: float = 1.14) -> float:
        """Evaluate vapi weighted gap_ratio score for PathwayEdge."""
        car_vapi_pathwa_raw = (self.gap_ratio_vapi * weight) + 1.0
        car_vapi_pathwa_clamped = max(4.0, min(96.0, car_vapi_pathwa_raw))
        return round(car_vapi_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge validation_pipeline invariants and gap_ratio bounds [4.0, 96.0]."""
        car_vapi_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_vapi_pathwa_issues.append("CAR-vapi-02: missing pathway_edge_id")
        if self.gap_ratio_vapi < 4.0 or self.gap_ratio_vapi > 96.0:
            car_vapi_pathwa_issues.append(f"CAR-vapi-02: gap_ratio={self.gap_ratio_vapi} outside [4.0, 96.0]")
        if self.career_vapi_stage not in CAR_VALIDATION_PIPELINE_STATES:
            car_vapi_pathwa_issues.append(f"CAR-vapi-02: invalid stage {self.career_vapi_stage}")
        return len(car_vapi_pathwa_issues) == 0, car_vapi_pathwa_issues


class CareerValidationPipelinePathwayEdgeProcessor:
    """Business Invariant Validator processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 96
    CAR_PATHWAY_EDGE_FACTOR = 1.14

    def __init__(self):
        self._car_vapi_pathwa_registry: Dict[str, CareerValidationPipelinePathwayEdgeRecord] = {}
        self._car_vapi_pathwa_audit: List[str] = []

    def upsert_pathway_edge_vapi(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerValidationPipelinePathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in validation_pipeline."""
        car_vapi_pathwa_rec = CareerValidationPipelinePathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_vapi_stage=stage,
            gap_ratio_vapi=float(value),
        )
        self._car_vapi_pathwa_registry[rec_id] = car_vapi_pathwa_rec
        self._car_vapi_pathwa_audit.append(f"CAR:vapi:PathwayEdge:{rec_id}={value:.2f}")
        return car_vapi_pathwa_rec

    def evaluate_pathway_edge_cohort(self, car_vapi_pathwa_samples: List[float]) -> Dict[str, Any]:
        """Compute PathwayEdge cohort dispersion and z-score outlier count."""
        if not car_vapi_pathwa_samples:
            return {"entity": "PathwayEdge", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        car_vapi_pathwa_scaled = [round((v * self.CAR_PATHWAY_EDGE_FACTOR) + 1.0, 4) for v in car_vapi_pathwa_samples]
        car_vapi_pathwa_n = len(car_vapi_pathwa_scaled)
        car_vapi_pathwa_mean = sum(car_vapi_pathwa_scaled) / float(car_vapi_pathwa_n)
        car_vapi_pathwa_var = sum((x - car_vapi_pathwa_mean) ** 2 for x in car_vapi_pathwa_scaled) / float(car_vapi_pathwa_n)
        car_vapi_pathwa_std = math.sqrt(car_vapi_pathwa_var) or 1e-6
        car_vapi_pathwa_outliers = sum(1 for x in car_vapi_pathwa_scaled if abs(x - car_vapi_pathwa_mean) > 2.0 * car_vapi_pathwa_std)
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "count": car_vapi_pathwa_n,
            "mean": round(car_vapi_pathwa_mean, 4),
            "std_dev": round(car_vapi_pathwa_std, 4),
            "outliers": car_vapi_pathwa_outliers,
        }

    def filter_pathway_edge_above_vapi(self, min_gap_ratio: float = 7.5) -> List[CareerValidationPipelinePathwayEdgeRecord]:
        """Return PathwayEdge records in validation_pipeline where gap_ratio_vapi >= threshold."""
        return [r for r in self._car_vapi_pathwa_registry.values() if r.gap_ratio_vapi >= min_gap_ratio]

    def export_pathway_edge_snapshot_vapi(self) -> str:
        """Serialize PathwayEdge validation_pipeline registry state as JSON snapshot."""
        car_vapi_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_vapi_stage,
                "gap_ratio": r.gap_ratio_vapi,
                "score": r.compute_pathway_edge_score_vapi(),
            }
            for r in self._car_vapi_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "validation_pipeline", "entity": "PathwayEdge", "rows": car_vapi_pathwa_rows}, indent=2)

@dataclass
class CareerValidationPipelineVacancyMatchRecord:
    """Business Invariant Validator record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_vapi_stage: str = "ENDORSED"
    salary_band_vapi: float = 18.6
    car_vapi_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "vapi", "vacancy_match"])
    car_vapi_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_vapi(self, weight: float = 1.31) -> float:
        """Evaluate vapi weighted salary_band score for VacancyMatch."""
        car_vapi_vacanc_raw = (self.salary_band_vapi * weight) + 3.6
        car_vapi_vacanc_clamped = max(15.0, min(125.0, car_vapi_vacanc_raw))
        return round(car_vapi_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch validation_pipeline invariants and salary_band bounds [15.0, 125.0]."""
        car_vapi_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_vapi_vacanc_issues.append("CAR-vapi-03: missing vacancy_match_id")
        if self.salary_band_vapi < 15.0 or self.salary_band_vapi > 125.0:
            car_vapi_vacanc_issues.append(f"CAR-vapi-03: salary_band={self.salary_band_vapi} outside [15.0, 125.0]")
        if self.career_vapi_stage not in CAR_VALIDATION_PIPELINE_STATES:
            car_vapi_vacanc_issues.append(f"CAR-vapi-03: invalid stage {self.career_vapi_stage}")
        return len(car_vapi_vacanc_issues) == 0, car_vapi_vacanc_issues


class CareerValidationPipelineVacancyMatchProcessor:
    """Business Invariant Validator processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 125
    CAR_VACANCY_MATCH_FACTOR = 1.31

    def __init__(self):
        self._car_vapi_vacanc_registry: Dict[str, CareerValidationPipelineVacancyMatchRecord] = {}
        self._car_vapi_vacanc_audit: List[str] = []

    def upsert_vacancy_match_vapi(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerValidationPipelineVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in validation_pipeline."""
        car_vapi_vacanc_rec = CareerValidationPipelineVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_vapi_stage=stage,
            salary_band_vapi=float(value),
        )
        self._car_vapi_vacanc_registry[rec_id] = car_vapi_vacanc_rec
        self._car_vapi_vacanc_audit.append(f"CAR:vapi:VacancyMatch:{rec_id}={value:.2f}")
        return car_vapi_vacanc_rec

    def smooth_vacancy_match_series(self, car_vapi_vacanc_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over VacancyMatch salary_band time series."""
        if not car_vapi_vacanc_series:
            return {"entity": "VacancyMatch", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        car_vapi_vacanc_ema = car_vapi_vacanc_series[0] * self.CAR_VACANCY_MATCH_FACTOR
        car_vapi_vacanc_prev = car_vapi_vacanc_ema
        for car_vapi_vacanc_pt in car_vapi_vacanc_series[1:]:
            car_vapi_vacanc_prev = car_vapi_vacanc_ema
            car_vapi_vacanc_adj = (car_vapi_vacanc_pt * self.CAR_VACANCY_MATCH_FACTOR) + 3.6
            car_vapi_vacanc_ema = (alpha * car_vapi_vacanc_adj) + ((1.0 - alpha) * car_vapi_vacanc_ema)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "ema": round(car_vapi_vacanc_ema, 4),
            "slope": round(car_vapi_vacanc_ema - car_vapi_vacanc_prev, 4),
        }

    def filter_vacancy_match_above_vapi(self, min_salary_band: float = 22.0) -> List[CareerValidationPipelineVacancyMatchRecord]:
        """Return VacancyMatch records in validation_pipeline where salary_band_vapi >= threshold."""
        return [r for r in self._car_vapi_vacanc_registry.values() if r.salary_band_vapi >= min_salary_band]

    def export_vacancy_match_snapshot_vapi(self) -> str:
        """Serialize VacancyMatch validation_pipeline registry state as JSON snapshot."""
        car_vapi_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_vapi_stage,
                "salary_band": r.salary_band_vapi,
                "score": r.compute_vacancy_match_score_vapi(),
            }
            for r in self._car_vapi_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "validation_pipeline", "entity": "VacancyMatch", "rows": car_vapi_vacanc_rows}, indent=2)

@dataclass
class CareerValidationPipelineResumeKeywordRecord:
    """Business Invariant Validator record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_vapi_stage: str = "PLACED"
    pathway_cost_vapi: float = 2.5
    car_vapi_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "vapi", "resume_keyword"])
    car_vapi_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_vapi(self, weight: float = 1.48) -> float:
        """Evaluate vapi weighted pathway_cost score for ResumeKeyword."""
        car_vapi_resume_raw = (self.pathway_cost_vapi * weight) + 1.5
        car_vapi_resume_clamped = max(1.0, min(154.0, car_vapi_resume_raw))
        return round(car_vapi_resume_clamped, 4)

    def validate_resume_keyword_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword validation_pipeline invariants and pathway_cost bounds [1.0, 154.0]."""
        car_vapi_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_vapi_resume_issues.append("CAR-vapi-04: missing resume_keyword_id")
        if self.pathway_cost_vapi < 1.0 or self.pathway_cost_vapi > 154.0:
            car_vapi_resume_issues.append(f"CAR-vapi-04: pathway_cost={self.pathway_cost_vapi} outside [1.0, 154.0]")
        if self.career_vapi_stage not in CAR_VALIDATION_PIPELINE_STATES:
            car_vapi_resume_issues.append(f"CAR-vapi-04: invalid stage {self.career_vapi_stage}")
        return len(car_vapi_resume_issues) == 0, car_vapi_resume_issues


class CareerValidationPipelineResumeKeywordProcessor:
    """Business Invariant Validator processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 154
    CAR_RESUME_KEYWORD_FACTOR = 1.48

    def __init__(self):
        self._car_vapi_resume_registry: Dict[str, CareerValidationPipelineResumeKeywordRecord] = {}
        self._car_vapi_resume_audit: List[str] = []

    def upsert_resume_keyword_vapi(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerValidationPipelineResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in validation_pipeline."""
        car_vapi_resume_rec = CareerValidationPipelineResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_vapi_stage=stage,
            pathway_cost_vapi=float(value),
        )
        self._car_vapi_resume_registry[rec_id] = car_vapi_resume_rec
        self._car_vapi_resume_audit.append(f"CAR:vapi:ResumeKeyword:{rec_id}={value:.2f}")
        return car_vapi_resume_rec

    def quantiles_resume_keyword_band(self, car_vapi_resume_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ResumeKeyword pathway_cost."""
        if not car_vapi_resume_values:
            return {"entity": "ResumeKeyword", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_vapi_resume_sorted = sorted(round(v * self.CAR_RESUME_KEYWORD_FACTOR + 1.5, 4) for v in car_vapi_resume_values)
        car_vapi_resume_k = len(car_vapi_resume_sorted) - 1
        car_vapi_resume_p25 = car_vapi_resume_sorted[int(0.25 * car_vapi_resume_k)]
        car_vapi_resume_p50 = car_vapi_resume_sorted[int(0.50 * car_vapi_resume_k)]
        car_vapi_resume_p90 = car_vapi_resume_sorted[int(0.90 * car_vapi_resume_k)]
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "p25": car_vapi_resume_p25,
            "p50": car_vapi_resume_p50,
            "p90": car_vapi_resume_p90,
        }

    def filter_resume_keyword_above_vapi(self, min_pathway_cost: float = 11.5) -> List[CareerValidationPipelineResumeKeywordRecord]:
        """Return ResumeKeyword records in validation_pipeline where pathway_cost_vapi >= threshold."""
        return [r for r in self._car_vapi_resume_registry.values() if r.pathway_cost_vapi >= min_pathway_cost]

    def export_resume_keyword_snapshot_vapi(self) -> str:
        """Serialize ResumeKeyword validation_pipeline registry state as JSON snapshot."""
        car_vapi_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_vapi_stage,
                "pathway_cost": r.pathway_cost_vapi,
                "score": r.compute_resume_keyword_score_vapi(),
            }
            for r in self._car_vapi_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "validation_pipeline", "entity": "ResumeKeyword", "rows": car_vapi_resume_rows}, indent=2)

@dataclass
class CareerValidationPipelineAdvisorTargetRecord:
    """Business Invariant Validator record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_vapi_stage: str = "DISCOVERED"
    match_index_vapi: float = 16.1
    car_vapi_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "vapi", "advisor_target"])
    car_vapi_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_vapi(self, weight: float = 1.65) -> float:
        """Evaluate vapi weighted match_index score for AdvisorTarget."""
        car_vapi_adviso_raw = (self.match_index_vapi * weight) + 4.1
        car_vapi_adviso_clamped = max(12.0, min(183.0, car_vapi_adviso_raw))
        return round(car_vapi_adviso_clamped, 4)

    def validate_advisor_target_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget validation_pipeline invariants and match_index bounds [12.0, 183.0]."""
        car_vapi_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_vapi_adviso_issues.append("CAR-vapi-05: missing advisor_target_id")
        if self.match_index_vapi < 12.0 or self.match_index_vapi > 183.0:
            car_vapi_adviso_issues.append(f"CAR-vapi-05: match_index={self.match_index_vapi} outside [12.0, 183.0]")
        if self.career_vapi_stage not in CAR_VALIDATION_PIPELINE_STATES:
            car_vapi_adviso_issues.append(f"CAR-vapi-05: invalid stage {self.career_vapi_stage}")
        return len(car_vapi_adviso_issues) == 0, car_vapi_adviso_issues


class CareerValidationPipelineAdvisorTargetProcessor:
    """Business Invariant Validator processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 183
    CAR_ADVISOR_TARGET_FACTOR = 1.65

    def __init__(self):
        self._car_vapi_adviso_registry: Dict[str, CareerValidationPipelineAdvisorTargetRecord] = {}
        self._car_vapi_adviso_audit: List[str] = []

    def upsert_advisor_target_vapi(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerValidationPipelineAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in validation_pipeline."""
        car_vapi_adviso_rec = CareerValidationPipelineAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_vapi_stage=stage,
            match_index_vapi=float(value),
        )
        self._car_vapi_adviso_registry[rec_id] = car_vapi_adviso_rec
        self._car_vapi_adviso_audit.append(f"CAR:vapi:AdvisorTarget:{rec_id}={value:.2f}")
        return car_vapi_adviso_rec

    def audit_advisor_target_drift(self, car_vapi_adviso_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdvisorTarget threshold drift and integrity digest."""
        car_vapi_adviso_breaches = [x for x in car_vapi_adviso_obs if x < 12.0 or x > 183.0]
        car_vapi_adviso_digest_src = f"CAR:vapi:AdvisorTarget:{len(car_vapi_adviso_obs)}:{len(car_vapi_adviso_breaches)}"
        car_vapi_adviso_digest = hashlib.sha256(car_vapi_adviso_digest_src.encode("utf-8")).hexdigest()[:16]
        car_vapi_adviso_ratio = round(len(car_vapi_adviso_breaches) / float(len(car_vapi_adviso_obs)), 4) if car_vapi_adviso_obs else 0.0
        return {
            "entity": "AdvisorTarget",
            "total": len(car_vapi_adviso_obs),
            "breaches": len(car_vapi_adviso_breaches),
            "breach_ratio": car_vapi_adviso_ratio,
            "digest": car_vapi_adviso_digest,
        }

    def filter_advisor_target_above_vapi(self, min_match_index: float = 26.0) -> List[CareerValidationPipelineAdvisorTargetRecord]:
        """Return AdvisorTarget records in validation_pipeline where match_index_vapi >= threshold."""
        return [r for r in self._car_vapi_adviso_registry.values() if r.match_index_vapi >= min_match_index]

    def export_advisor_target_snapshot_vapi(self) -> str:
        """Serialize AdvisorTarget validation_pipeline registry state as JSON snapshot."""
        car_vapi_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_vapi_stage,
                "match_index": r.match_index_vapi,
                "score": r.compute_advisor_target_score_vapi(),
            }
            for r in self._car_vapi_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "validation_pipeline", "entity": "AdvisorTarget", "rows": car_vapi_adviso_rows}, indent=2)

@dataclass
class CareerValidationPipelineRoleReadinessRecord:
    """Business Invariant Validator record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_vapi_stage: str = "MATCHED"
    gap_ratio_vapi: float = 25.0
    car_vapi_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "vapi", "role_readiness"])
    car_vapi_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_vapi(self, weight: float = 1.82) -> float:
        """Evaluate vapi weighted gap_ratio score for RoleReadiness."""
        car_vapi_role_r_raw = (self.gap_ratio_vapi * weight) + 2.0
        car_vapi_role_r_clamped = max(23.0, min(62.0, car_vapi_role_r_raw))
        return round(car_vapi_role_r_clamped, 4)

    def validate_role_readiness_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness validation_pipeline invariants and gap_ratio bounds [23.0, 62.0]."""
        car_vapi_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_vapi_role_r_issues.append("CAR-vapi-06: missing role_readiness_id")
        if self.gap_ratio_vapi < 23.0 or self.gap_ratio_vapi > 62.0:
            car_vapi_role_r_issues.append(f"CAR-vapi-06: gap_ratio={self.gap_ratio_vapi} outside [23.0, 62.0]")
        if self.career_vapi_stage not in CAR_VALIDATION_PIPELINE_STATES:
            car_vapi_role_r_issues.append(f"CAR-vapi-06: invalid stage {self.career_vapi_stage}")
        return len(car_vapi_role_r_issues) == 0, car_vapi_role_r_issues


class CareerValidationPipelineRoleReadinessProcessor:
    """Business Invariant Validator processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 62
    CAR_ROLE_READINESS_FACTOR = 1.82

    def __init__(self):
        self._car_vapi_role_r_registry: Dict[str, CareerValidationPipelineRoleReadinessRecord] = {}
        self._car_vapi_role_r_audit: List[str] = []

    def upsert_role_readiness_vapi(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerValidationPipelineRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in validation_pipeline."""
        car_vapi_role_r_rec = CareerValidationPipelineRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_vapi_stage=stage,
            gap_ratio_vapi=float(value),
        )
        self._car_vapi_role_r_registry[rec_id] = car_vapi_role_r_rec
        self._car_vapi_role_r_audit.append(f"CAR:vapi:RoleReadiness:{rec_id}={value:.2f}")
        return car_vapi_role_r_rec

    def entropy_role_readiness_buckets(self, car_vapi_role_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleReadiness."""
        if not car_vapi_role_r_points:
            return {"entity": "RoleReadiness", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        car_vapi_role_r_lo, car_vapi_role_r_hi = min(car_vapi_role_r_points), max(car_vapi_role_r_points)
        car_vapi_role_r_span = (car_vapi_role_r_hi - car_vapi_role_r_lo) or 1.0
        car_vapi_role_r_hist = [0] * bins
        for car_vapi_role_r_p in car_vapi_role_r_points:
            car_vapi_role_r_bi = min(bins - 1, int(((car_vapi_role_r_p - car_vapi_role_r_lo) / car_vapi_role_r_span) * bins))
            car_vapi_role_r_hist[car_vapi_role_r_bi] += 1
        car_vapi_role_r_tot = float(len(car_vapi_role_r_points))
        car_vapi_role_r_ent = -sum((c / car_vapi_role_r_tot) * math.log2(c / car_vapi_role_r_tot) for c in car_vapi_role_r_hist if c > 0)
        return {
            "entity": "RoleReadiness",
            "bins": car_vapi_role_r_hist,
            "entropy": round(car_vapi_role_r_ent, 4),
        }

    def filter_role_readiness_above_vapi(self, min_gap_ratio: float = 40.5) -> List[CareerValidationPipelineRoleReadinessRecord]:
        """Return RoleReadiness records in validation_pipeline where gap_ratio_vapi >= threshold."""
        return [r for r in self._car_vapi_role_r_registry.values() if r.gap_ratio_vapi >= min_gap_ratio]

    def export_role_readiness_snapshot_vapi(self) -> str:
        """Serialize RoleReadiness validation_pipeline registry state as JSON snapshot."""
        car_vapi_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_vapi_stage,
                "gap_ratio": r.gap_ratio_vapi,
                "score": r.compute_role_readiness_score_vapi(),
            }
            for r in self._car_vapi_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "validation_pipeline", "entity": "RoleReadiness", "rows": car_vapi_role_r_rows}, indent=2)
