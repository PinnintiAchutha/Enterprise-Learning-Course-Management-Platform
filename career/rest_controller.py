"""Enterprise LMS Career: REST API Endpoint Controller.

Domain Code: CAR | Module: career.rest_controller
Implements request validation, route dispatch, and structured response envelopes for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_REST_CONTROLLER_VERSION = "2.6.2"
CAR_REST_CONTROLLER_SEED = 202
CAR_REST_CONTROLLER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_REST_CONTROLLER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerRestControllerDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.27
    gap_ratio: float = 2.1
    salary_band: float = 32.0
    pathway_cost: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["career", "car", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_rest_controller_202"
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

class CareerRestControllerService:
    """Specialized REST API Endpoint Controller controller for Career (CAR)."""

    def __init__(self, capacity: int = 302):
        self.capacity = capacity
        self._career_rest_controller_items: Dict[str, CareerRestControllerDescriptor] = {}
        self._career_rest_controller_events: List[str] = []

    def register_skill_profile_car(self, item: CareerRestControllerDescriptor) -> CareerRestControllerDescriptor:
        """Register SkillProfile descriptor inside Career rest_controller."""
        uid = item.career_uid
        self._career_rest_controller_items[uid] = item
        self._career_rest_controller_events.append(f"CAR:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_rest_controller_items.values())
        if not items:
            return {"domain": "career", "archetype": "rest_controller", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "rest_controller",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerRestControllerSkillProfileRecord:
    """REST API Endpoint Controller record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_reco_stage: str = "DISCOVERED"
    match_index_reco: float = 7.2
    car_reco_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "reco", "skill_profile"])
    car_reco_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_reco(self, weight: float = 1.32) -> float:
        """Evaluate reco weighted match_index score for SkillProfile."""
        car_reco_skill__raw = (self.match_index_reco * weight) + 4.2
        car_reco_skill__clamped = max(3.0, min(102.0, car_reco_skill__raw))
        return round(car_reco_skill__clamped, 4)

    def validate_skill_profile_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile rest_controller invariants and match_index bounds [3.0, 102.0]."""
        car_reco_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_reco_skill__issues.append("CAR-reco-01: missing skill_profile_id")
        if self.match_index_reco < 3.0 or self.match_index_reco > 102.0:
            car_reco_skill__issues.append(f"CAR-reco-01: match_index={self.match_index_reco} outside [3.0, 102.0]")
        if self.career_reco_stage not in CAR_REST_CONTROLLER_STATES:
            car_reco_skill__issues.append(f"CAR-reco-01: invalid stage {self.career_reco_stage}")
        return len(car_reco_skill__issues) == 0, car_reco_skill__issues


class CareerRestControllerSkillProfileProcessor:
    """REST API Endpoint Controller processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 102
    CAR_SKILL_PROFILE_FACTOR = 1.32

    def __init__(self):
        self._car_reco_skill__registry: Dict[str, CareerRestControllerSkillProfileRecord] = {}
        self._car_reco_skill__audit: List[str] = []

    def upsert_skill_profile_reco(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerRestControllerSkillProfileRecord:
        """Create or update SkillProfile record with match_index in rest_controller."""
        car_reco_skill__rec = CareerRestControllerSkillProfileRecord(
            skill_profile_id=rec_id,
            career_reco_stage=stage,
            match_index_reco=float(value),
        )
        self._car_reco_skill__registry[rec_id] = car_reco_skill__rec
        self._car_reco_skill__audit.append(f"CAR:reco:SkillProfile:{rec_id}={value:.2f}")
        return car_reco_skill__rec

    def entropy_skill_profile_buckets(self, car_reco_skill__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SkillProfile."""
        if not car_reco_skill__points:
            return {"entity": "SkillProfile", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        car_reco_skill__lo, car_reco_skill__hi = min(car_reco_skill__points), max(car_reco_skill__points)
        car_reco_skill__span = (car_reco_skill__hi - car_reco_skill__lo) or 1.0
        car_reco_skill__hist = [0] * bins
        for car_reco_skill__p in car_reco_skill__points:
            car_reco_skill__bi = min(bins - 1, int(((car_reco_skill__p - car_reco_skill__lo) / car_reco_skill__span) * bins))
            car_reco_skill__hist[car_reco_skill__bi] += 1
        car_reco_skill__tot = float(len(car_reco_skill__points))
        car_reco_skill__ent = -sum((c / car_reco_skill__tot) * math.log2(c / car_reco_skill__tot) for c in car_reco_skill__hist if c > 0)
        return {
            "entity": "SkillProfile",
            "bins": car_reco_skill__hist,
            "entropy": round(car_reco_skill__ent, 4),
        }

    def filter_skill_profile_above_reco(self, min_match_index: float = 3.0) -> List[CareerRestControllerSkillProfileRecord]:
        """Return SkillProfile records in rest_controller where match_index_reco >= threshold."""
        return [r for r in self._car_reco_skill__registry.values() if r.match_index_reco >= min_match_index]

    def export_skill_profile_snapshot_reco(self) -> str:
        """Serialize SkillProfile rest_controller registry state as JSON snapshot."""
        car_reco_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_reco_stage,
                "match_index": r.match_index_reco,
                "score": r.compute_skill_profile_score_reco(),
            }
            for r in self._car_reco_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "rest_controller", "entity": "SkillProfile", "rows": car_reco_skill__rows}, indent=2)

@dataclass
class CareerRestControllerPathwayEdgeRecord:
    """REST API Endpoint Controller record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_reco_stage: str = "MATCHED"
    gap_ratio_reco: float = 14.9
    car_reco_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "reco", "pathway_edge"])
    car_reco_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_reco(self, weight: float = 1.49) -> float:
        """Evaluate reco weighted gap_ratio score for PathwayEdge."""
        car_reco_pathwa_raw = (self.gap_ratio_reco * weight) + 0.9
        car_reco_pathwa_clamped = max(14.0, min(131.0, car_reco_pathwa_raw))
        return round(car_reco_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge rest_controller invariants and gap_ratio bounds [14.0, 131.0]."""
        car_reco_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_reco_pathwa_issues.append("CAR-reco-02: missing pathway_edge_id")
        if self.gap_ratio_reco < 14.0 or self.gap_ratio_reco > 131.0:
            car_reco_pathwa_issues.append(f"CAR-reco-02: gap_ratio={self.gap_ratio_reco} outside [14.0, 131.0]")
        if self.career_reco_stage not in CAR_REST_CONTROLLER_STATES:
            car_reco_pathwa_issues.append(f"CAR-reco-02: invalid stage {self.career_reco_stage}")
        return len(car_reco_pathwa_issues) == 0, car_reco_pathwa_issues


class CareerRestControllerPathwayEdgeProcessor:
    """REST API Endpoint Controller processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 131
    CAR_PATHWAY_EDGE_FACTOR = 1.49

    def __init__(self):
        self._car_reco_pathwa_registry: Dict[str, CareerRestControllerPathwayEdgeRecord] = {}
        self._car_reco_pathwa_audit: List[str] = []

    def upsert_pathway_edge_reco(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerRestControllerPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in rest_controller."""
        car_reco_pathwa_rec = CareerRestControllerPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_reco_stage=stage,
            gap_ratio_reco=float(value),
        )
        self._car_reco_pathwa_registry[rec_id] = car_reco_pathwa_rec
        self._car_reco_pathwa_audit.append(f"CAR:reco:PathwayEdge:{rec_id}={value:.2f}")
        return car_reco_pathwa_rec

    def evaluate_pathway_edge_cohort(self, car_reco_pathwa_samples: List[float]) -> Dict[str, Any]:
        """Compute PathwayEdge cohort dispersion and z-score outlier count."""
        if not car_reco_pathwa_samples:
            return {"entity": "PathwayEdge", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        car_reco_pathwa_scaled = [round((v * self.CAR_PATHWAY_EDGE_FACTOR) + 0.9, 4) for v in car_reco_pathwa_samples]
        car_reco_pathwa_n = len(car_reco_pathwa_scaled)
        car_reco_pathwa_mean = sum(car_reco_pathwa_scaled) / float(car_reco_pathwa_n)
        car_reco_pathwa_var = sum((x - car_reco_pathwa_mean) ** 2 for x in car_reco_pathwa_scaled) / float(car_reco_pathwa_n)
        car_reco_pathwa_std = math.sqrt(car_reco_pathwa_var) or 1e-6
        car_reco_pathwa_outliers = sum(1 for x in car_reco_pathwa_scaled if abs(x - car_reco_pathwa_mean) > 2.0 * car_reco_pathwa_std)
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "count": car_reco_pathwa_n,
            "mean": round(car_reco_pathwa_mean, 4),
            "std_dev": round(car_reco_pathwa_std, 4),
            "outliers": car_reco_pathwa_outliers,
        }

    def filter_pathway_edge_above_reco(self, min_gap_ratio: float = 17.5) -> List[CareerRestControllerPathwayEdgeRecord]:
        """Return PathwayEdge records in rest_controller where gap_ratio_reco >= threshold."""
        return [r for r in self._car_reco_pathwa_registry.values() if r.gap_ratio_reco >= min_gap_ratio]

    def export_pathway_edge_snapshot_reco(self) -> str:
        """Serialize PathwayEdge rest_controller registry state as JSON snapshot."""
        car_reco_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_reco_stage,
                "gap_ratio": r.gap_ratio_reco,
                "score": r.compute_pathway_edge_score_reco(),
            }
            for r in self._car_reco_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "rest_controller", "entity": "PathwayEdge", "rows": car_reco_pathwa_rows}, indent=2)

@dataclass
class CareerRestControllerVacancyMatchRecord:
    """REST API Endpoint Controller record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_reco_stage: str = "ENDORSED"
    salary_band_reco: float = 27.3
    car_reco_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "reco", "vacancy_match"])
    car_reco_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_reco(self, weight: float = 1.66) -> float:
        """Evaluate reco weighted salary_band score for VacancyMatch."""
        car_reco_vacanc_raw = (self.salary_band_reco * weight) + 2.3
        car_reco_vacanc_clamped = max(25.0, min(160.0, car_reco_vacanc_raw))
        return round(car_reco_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch rest_controller invariants and salary_band bounds [25.0, 160.0]."""
        car_reco_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_reco_vacanc_issues.append("CAR-reco-03: missing vacancy_match_id")
        if self.salary_band_reco < 25.0 or self.salary_band_reco > 160.0:
            car_reco_vacanc_issues.append(f"CAR-reco-03: salary_band={self.salary_band_reco} outside [25.0, 160.0]")
        if self.career_reco_stage not in CAR_REST_CONTROLLER_STATES:
            car_reco_vacanc_issues.append(f"CAR-reco-03: invalid stage {self.career_reco_stage}")
        return len(car_reco_vacanc_issues) == 0, car_reco_vacanc_issues


class CareerRestControllerVacancyMatchProcessor:
    """REST API Endpoint Controller processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 160
    CAR_VACANCY_MATCH_FACTOR = 1.66

    def __init__(self):
        self._car_reco_vacanc_registry: Dict[str, CareerRestControllerVacancyMatchRecord] = {}
        self._car_reco_vacanc_audit: List[str] = []

    def upsert_vacancy_match_reco(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerRestControllerVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in rest_controller."""
        car_reco_vacanc_rec = CareerRestControllerVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_reco_stage=stage,
            salary_band_reco=float(value),
        )
        self._car_reco_vacanc_registry[rec_id] = car_reco_vacanc_rec
        self._car_reco_vacanc_audit.append(f"CAR:reco:VacancyMatch:{rec_id}={value:.2f}")
        return car_reco_vacanc_rec

    def smooth_vacancy_match_series(self, car_reco_vacanc_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over VacancyMatch salary_band time series."""
        if not car_reco_vacanc_series:
            return {"entity": "VacancyMatch", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        car_reco_vacanc_ema = car_reco_vacanc_series[0] * self.CAR_VACANCY_MATCH_FACTOR
        car_reco_vacanc_prev = car_reco_vacanc_ema
        for car_reco_vacanc_pt in car_reco_vacanc_series[1:]:
            car_reco_vacanc_prev = car_reco_vacanc_ema
            car_reco_vacanc_adj = (car_reco_vacanc_pt * self.CAR_VACANCY_MATCH_FACTOR) + 2.3
            car_reco_vacanc_ema = (alpha * car_reco_vacanc_adj) + ((1.0 - alpha) * car_reco_vacanc_ema)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "ema": round(car_reco_vacanc_ema, 4),
            "slope": round(car_reco_vacanc_ema - car_reco_vacanc_prev, 4),
        }

    def filter_vacancy_match_above_reco(self, min_salary_band: float = 32.0) -> List[CareerRestControllerVacancyMatchRecord]:
        """Return VacancyMatch records in rest_controller where salary_band_reco >= threshold."""
        return [r for r in self._car_reco_vacanc_registry.values() if r.salary_band_reco >= min_salary_band]

    def export_vacancy_match_snapshot_reco(self) -> str:
        """Serialize VacancyMatch rest_controller registry state as JSON snapshot."""
        car_reco_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_reco_stage,
                "salary_band": r.salary_band_reco,
                "score": r.compute_vacancy_match_score_reco(),
            }
            for r in self._car_reco_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "rest_controller", "entity": "VacancyMatch", "rows": car_reco_vacanc_rows}, indent=2)

@dataclass
class CareerRestControllerResumeKeywordRecord:
    """REST API Endpoint Controller record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_reco_stage: str = "PLACED"
    pathway_cost_reco: float = 14.7
    car_reco_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "reco", "resume_keyword"])
    car_reco_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_reco(self, weight: float = 1.83) -> float:
        """Evaluate reco weighted pathway_cost score for ResumeKeyword."""
        car_reco_resume_raw = (self.pathway_cost_reco * weight) + 3.7
        car_reco_resume_clamped = max(11.0, min(189.0, car_reco_resume_raw))
        return round(car_reco_resume_clamped, 4)

    def validate_resume_keyword_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword rest_controller invariants and pathway_cost bounds [11.0, 189.0]."""
        car_reco_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_reco_resume_issues.append("CAR-reco-04: missing resume_keyword_id")
        if self.pathway_cost_reco < 11.0 or self.pathway_cost_reco > 189.0:
            car_reco_resume_issues.append(f"CAR-reco-04: pathway_cost={self.pathway_cost_reco} outside [11.0, 189.0]")
        if self.career_reco_stage not in CAR_REST_CONTROLLER_STATES:
            car_reco_resume_issues.append(f"CAR-reco-04: invalid stage {self.career_reco_stage}")
        return len(car_reco_resume_issues) == 0, car_reco_resume_issues


class CareerRestControllerResumeKeywordProcessor:
    """REST API Endpoint Controller processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 189
    CAR_RESUME_KEYWORD_FACTOR = 1.83

    def __init__(self):
        self._car_reco_resume_registry: Dict[str, CareerRestControllerResumeKeywordRecord] = {}
        self._car_reco_resume_audit: List[str] = []

    def upsert_resume_keyword_reco(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerRestControllerResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in rest_controller."""
        car_reco_resume_rec = CareerRestControllerResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_reco_stage=stage,
            pathway_cost_reco=float(value),
        )
        self._car_reco_resume_registry[rec_id] = car_reco_resume_rec
        self._car_reco_resume_audit.append(f"CAR:reco:ResumeKeyword:{rec_id}={value:.2f}")
        return car_reco_resume_rec

    def quantiles_resume_keyword_band(self, car_reco_resume_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ResumeKeyword pathway_cost."""
        if not car_reco_resume_values:
            return {"entity": "ResumeKeyword", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_reco_resume_sorted = sorted(round(v * self.CAR_RESUME_KEYWORD_FACTOR + 3.7, 4) for v in car_reco_resume_values)
        car_reco_resume_k = len(car_reco_resume_sorted) - 1
        car_reco_resume_p25 = car_reco_resume_sorted[int(0.25 * car_reco_resume_k)]
        car_reco_resume_p50 = car_reco_resume_sorted[int(0.50 * car_reco_resume_k)]
        car_reco_resume_p90 = car_reco_resume_sorted[int(0.90 * car_reco_resume_k)]
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "p25": car_reco_resume_p25,
            "p50": car_reco_resume_p50,
            "p90": car_reco_resume_p90,
        }

    def filter_resume_keyword_above_reco(self, min_pathway_cost: float = 21.5) -> List[CareerRestControllerResumeKeywordRecord]:
        """Return ResumeKeyword records in rest_controller where pathway_cost_reco >= threshold."""
        return [r for r in self._car_reco_resume_registry.values() if r.pathway_cost_reco >= min_pathway_cost]

    def export_resume_keyword_snapshot_reco(self) -> str:
        """Serialize ResumeKeyword rest_controller registry state as JSON snapshot."""
        car_reco_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_reco_stage,
                "pathway_cost": r.pathway_cost_reco,
                "score": r.compute_resume_keyword_score_reco(),
            }
            for r in self._car_reco_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "rest_controller", "entity": "ResumeKeyword", "rows": car_reco_resume_rows}, indent=2)

@dataclass
class CareerRestControllerAdvisorTargetRecord:
    """REST API Endpoint Controller record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_reco_stage: str = "DISCOVERED"
    match_index_reco: float = 22.4
    car_reco_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "reco", "advisor_target"])
    car_reco_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_reco(self, weight: float = 1.15) -> float:
        """Evaluate reco weighted match_index score for AdvisorTarget."""
        car_reco_adviso_raw = (self.match_index_reco * weight) + 0.4
        car_reco_adviso_clamped = max(22.0, min(68.0, car_reco_adviso_raw))
        return round(car_reco_adviso_clamped, 4)

    def validate_advisor_target_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget rest_controller invariants and match_index bounds [22.0, 68.0]."""
        car_reco_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_reco_adviso_issues.append("CAR-reco-05: missing advisor_target_id")
        if self.match_index_reco < 22.0 or self.match_index_reco > 68.0:
            car_reco_adviso_issues.append(f"CAR-reco-05: match_index={self.match_index_reco} outside [22.0, 68.0]")
        if self.career_reco_stage not in CAR_REST_CONTROLLER_STATES:
            car_reco_adviso_issues.append(f"CAR-reco-05: invalid stage {self.career_reco_stage}")
        return len(car_reco_adviso_issues) == 0, car_reco_adviso_issues


class CareerRestControllerAdvisorTargetProcessor:
    """REST API Endpoint Controller processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 68
    CAR_ADVISOR_TARGET_FACTOR = 1.15

    def __init__(self):
        self._car_reco_adviso_registry: Dict[str, CareerRestControllerAdvisorTargetRecord] = {}
        self._car_reco_adviso_audit: List[str] = []

    def upsert_advisor_target_reco(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerRestControllerAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in rest_controller."""
        car_reco_adviso_rec = CareerRestControllerAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_reco_stage=stage,
            match_index_reco=float(value),
        )
        self._car_reco_adviso_registry[rec_id] = car_reco_adviso_rec
        self._car_reco_adviso_audit.append(f"CAR:reco:AdvisorTarget:{rec_id}={value:.2f}")
        return car_reco_adviso_rec

    def audit_advisor_target_drift(self, car_reco_adviso_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdvisorTarget threshold drift and integrity digest."""
        car_reco_adviso_breaches = [x for x in car_reco_adviso_obs if x < 22.0 or x > 68.0]
        car_reco_adviso_digest_src = f"CAR:reco:AdvisorTarget:{len(car_reco_adviso_obs)}:{len(car_reco_adviso_breaches)}"
        car_reco_adviso_digest = hashlib.sha256(car_reco_adviso_digest_src.encode("utf-8")).hexdigest()[:16]
        car_reco_adviso_ratio = round(len(car_reco_adviso_breaches) / float(len(car_reco_adviso_obs)), 4) if car_reco_adviso_obs else 0.0
        return {
            "entity": "AdvisorTarget",
            "total": len(car_reco_adviso_obs),
            "breaches": len(car_reco_adviso_breaches),
            "breach_ratio": car_reco_adviso_ratio,
            "digest": car_reco_adviso_digest,
        }

    def filter_advisor_target_above_reco(self, min_match_index: float = 36.0) -> List[CareerRestControllerAdvisorTargetRecord]:
        """Return AdvisorTarget records in rest_controller where match_index_reco >= threshold."""
        return [r for r in self._car_reco_adviso_registry.values() if r.match_index_reco >= min_match_index]

    def export_advisor_target_snapshot_reco(self) -> str:
        """Serialize AdvisorTarget rest_controller registry state as JSON snapshot."""
        car_reco_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_reco_stage,
                "match_index": r.match_index_reco,
                "score": r.compute_advisor_target_score_reco(),
            }
            for r in self._car_reco_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "rest_controller", "entity": "AdvisorTarget", "rows": car_reco_adviso_rows}, indent=2)

@dataclass
class CareerRestControllerRoleReadinessRecord:
    """REST API Endpoint Controller record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_reco_stage: str = "MATCHED"
    gap_ratio_reco: float = 9.8
    car_reco_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "reco", "role_readiness"])
    car_reco_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_reco(self, weight: float = 1.32) -> float:
        """Evaluate reco weighted gap_ratio score for RoleReadiness."""
        car_reco_role_r_raw = (self.gap_ratio_reco * weight) + 1.8
        car_reco_role_r_clamped = max(8.0, min(97.0, car_reco_role_r_raw))
        return round(car_reco_role_r_clamped, 4)

    def validate_role_readiness_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness rest_controller invariants and gap_ratio bounds [8.0, 97.0]."""
        car_reco_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_reco_role_r_issues.append("CAR-reco-06: missing role_readiness_id")
        if self.gap_ratio_reco < 8.0 or self.gap_ratio_reco > 97.0:
            car_reco_role_r_issues.append(f"CAR-reco-06: gap_ratio={self.gap_ratio_reco} outside [8.0, 97.0]")
        if self.career_reco_stage not in CAR_REST_CONTROLLER_STATES:
            car_reco_role_r_issues.append(f"CAR-reco-06: invalid stage {self.career_reco_stage}")
        return len(car_reco_role_r_issues) == 0, car_reco_role_r_issues


class CareerRestControllerRoleReadinessProcessor:
    """REST API Endpoint Controller processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 97
    CAR_ROLE_READINESS_FACTOR = 1.32

    def __init__(self):
        self._car_reco_role_r_registry: Dict[str, CareerRestControllerRoleReadinessRecord] = {}
        self._car_reco_role_r_audit: List[str] = []

    def upsert_role_readiness_reco(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerRestControllerRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in rest_controller."""
        car_reco_role_r_rec = CareerRestControllerRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_reco_stage=stage,
            gap_ratio_reco=float(value),
        )
        self._car_reco_role_r_registry[rec_id] = car_reco_role_r_rec
        self._car_reco_role_r_audit.append(f"CAR:reco:RoleReadiness:{rec_id}={value:.2f}")
        return car_reco_role_r_rec

    def entropy_role_readiness_buckets(self, car_reco_role_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleReadiness."""
        if not car_reco_role_r_points:
            return {"entity": "RoleReadiness", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        car_reco_role_r_lo, car_reco_role_r_hi = min(car_reco_role_r_points), max(car_reco_role_r_points)
        car_reco_role_r_span = (car_reco_role_r_hi - car_reco_role_r_lo) or 1.0
        car_reco_role_r_hist = [0] * bins
        for car_reco_role_r_p in car_reco_role_r_points:
            car_reco_role_r_bi = min(bins - 1, int(((car_reco_role_r_p - car_reco_role_r_lo) / car_reco_role_r_span) * bins))
            car_reco_role_r_hist[car_reco_role_r_bi] += 1
        car_reco_role_r_tot = float(len(car_reco_role_r_points))
        car_reco_role_r_ent = -sum((c / car_reco_role_r_tot) * math.log2(c / car_reco_role_r_tot) for c in car_reco_role_r_hist if c > 0)
        return {
            "entity": "RoleReadiness",
            "bins": car_reco_role_r_hist,
            "entropy": round(car_reco_role_r_ent, 4),
        }

    def filter_role_readiness_above_reco(self, min_gap_ratio: float = 25.5) -> List[CareerRestControllerRoleReadinessRecord]:
        """Return RoleReadiness records in rest_controller where gap_ratio_reco >= threshold."""
        return [r for r in self._car_reco_role_r_registry.values() if r.gap_ratio_reco >= min_gap_ratio]

    def export_role_readiness_snapshot_reco(self) -> str:
        """Serialize RoleReadiness rest_controller registry state as JSON snapshot."""
        car_reco_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_reco_stage,
                "gap_ratio": r.gap_ratio_reco,
                "score": r.compute_role_readiness_score_reco(),
            }
            for r in self._car_reco_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "rest_controller", "entity": "RoleReadiness", "rows": car_reco_role_r_rows}, indent=2)
