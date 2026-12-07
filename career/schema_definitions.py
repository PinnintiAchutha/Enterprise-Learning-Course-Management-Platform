"""Enterprise LMS Career: Entity Schema & Type Annotations.

Domain Code: CAR | Module: career.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_SCHEMA_DEFINITIONS_VERSION = "2.6.9"
CAR_SCHEMA_DEFINITIONS_SEED = 139
CAR_SCHEMA_DEFINITIONS_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_SCHEMA_DEFINITIONS_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerSchemaDefinitionsDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.64
    gap_ratio: float = 1.95
    salary_band: float = 59.0
    pathway_cost: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["career", "car", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_schema_definitions_139"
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

class CareerSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Career (CAR)."""

    def __init__(self, capacity: int = 239):
        self.capacity = capacity
        self._career_schema_definitions_items: Dict[str, CareerSchemaDefinitionsDescriptor] = {}
        self._career_schema_definitions_events: List[str] = []

    def register_skill_profile_car(self, item: CareerSchemaDefinitionsDescriptor) -> CareerSchemaDefinitionsDescriptor:
        """Register SkillProfile descriptor inside Career schema_definitions."""
        uid = item.career_uid
        self._career_schema_definitions_items[uid] = item
        self._career_schema_definitions_events.append(f"CAR:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_schema_definitions_items.values())
        if not items:
            return {"domain": "career", "archetype": "schema_definitions", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "schema_definitions",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerSchemaDefinitionsSkillProfileRecord:
    """Entity Schema & Type Annotations record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_scde_stage: str = "DISCOVERED"
    match_index_scde: float = 19.1
    car_scde_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "scde", "skill_profile"])
    car_scde_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_scde(self, weight: float = 1.54) -> float:
        """Evaluate scde weighted match_index score for SkillProfile."""
        car_scde_skill__raw = (self.match_index_scde * weight) + 4.1
        car_scde_skill__clamped = max(15.0, min(189.0, car_scde_skill__raw))
        return round(car_scde_skill__clamped, 4)

    def validate_skill_profile_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile schema_definitions invariants and match_index bounds [15.0, 189.0]."""
        car_scde_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_scde_skill__issues.append("CAR-scde-01: missing skill_profile_id")
        if self.match_index_scde < 15.0 or self.match_index_scde > 189.0:
            car_scde_skill__issues.append(f"CAR-scde-01: match_index={self.match_index_scde} outside [15.0, 189.0]")
        if self.career_scde_stage not in CAR_SCHEMA_DEFINITIONS_STATES:
            car_scde_skill__issues.append(f"CAR-scde-01: invalid stage {self.career_scde_stage}")
        return len(car_scde_skill__issues) == 0, car_scde_skill__issues


class CareerSchemaDefinitionsSkillProfileProcessor:
    """Entity Schema & Type Annotations processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 189
    CAR_SKILL_PROFILE_FACTOR = 1.54

    def __init__(self):
        self._car_scde_skill__registry: Dict[str, CareerSchemaDefinitionsSkillProfileRecord] = {}
        self._car_scde_skill__audit: List[str] = []

    def upsert_skill_profile_scde(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerSchemaDefinitionsSkillProfileRecord:
        """Create or update SkillProfile record with match_index in schema_definitions."""
        car_scde_skill__rec = CareerSchemaDefinitionsSkillProfileRecord(
            skill_profile_id=rec_id,
            career_scde_stage=stage,
            match_index_scde=float(value),
        )
        self._car_scde_skill__registry[rec_id] = car_scde_skill__rec
        self._car_scde_skill__audit.append(f"CAR:scde:SkillProfile:{rec_id}={value:.2f}")
        return car_scde_skill__rec

    def evaluate_skill_profile_cohort(self, car_scde_skill__samples: List[float]) -> Dict[str, Any]:
        """Compute SkillProfile cohort dispersion and z-score outlier count."""
        if not car_scde_skill__samples:
            return {"entity": "SkillProfile", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        car_scde_skill__scaled = [round((v * self.CAR_SKILL_PROFILE_FACTOR) + 4.1, 4) for v in car_scde_skill__samples]
        car_scde_skill__n = len(car_scde_skill__scaled)
        car_scde_skill__mean = sum(car_scde_skill__scaled) / float(car_scde_skill__n)
        car_scde_skill__var = sum((x - car_scde_skill__mean) ** 2 for x in car_scde_skill__scaled) / float(car_scde_skill__n)
        car_scde_skill__std = math.sqrt(car_scde_skill__var) or 1e-6
        car_scde_skill__outliers = sum(1 for x in car_scde_skill__scaled if abs(x - car_scde_skill__mean) > 2.0 * car_scde_skill__std)
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "count": car_scde_skill__n,
            "mean": round(car_scde_skill__mean, 4),
            "std_dev": round(car_scde_skill__std, 4),
            "outliers": car_scde_skill__outliers,
        }

    def filter_skill_profile_above_scde(self, min_match_index: float = 15.0) -> List[CareerSchemaDefinitionsSkillProfileRecord]:
        """Return SkillProfile records in schema_definitions where match_index_scde >= threshold."""
        return [r for r in self._car_scde_skill__registry.values() if r.match_index_scde >= min_match_index]

    def export_skill_profile_snapshot_scde(self) -> str:
        """Serialize SkillProfile schema_definitions registry state as JSON snapshot."""
        car_scde_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_scde_stage,
                "match_index": r.match_index_scde,
                "score": r.compute_skill_profile_score_scde(),
            }
            for r in self._car_scde_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "schema_definitions", "entity": "SkillProfile", "rows": car_scde_skill__rows}, indent=2)

@dataclass
class CareerSchemaDefinitionsPathwayEdgeRecord:
    """Entity Schema & Type Annotations record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_scde_stage: str = "MATCHED"
    gap_ratio_scde: float = 4.9
    car_scde_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "scde", "pathway_edge"])
    car_scde_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_scde(self, weight: float = 1.71) -> float:
        """Evaluate scde weighted gap_ratio score for PathwayEdge."""
        car_scde_pathwa_raw = (self.gap_ratio_scde * weight) + 3.9
        car_scde_pathwa_clamped = max(1.0, min(68.0, car_scde_pathwa_raw))
        return round(car_scde_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge schema_definitions invariants and gap_ratio bounds [1.0, 68.0]."""
        car_scde_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_scde_pathwa_issues.append("CAR-scde-02: missing pathway_edge_id")
        if self.gap_ratio_scde < 1.0 or self.gap_ratio_scde > 68.0:
            car_scde_pathwa_issues.append(f"CAR-scde-02: gap_ratio={self.gap_ratio_scde} outside [1.0, 68.0]")
        if self.career_scde_stage not in CAR_SCHEMA_DEFINITIONS_STATES:
            car_scde_pathwa_issues.append(f"CAR-scde-02: invalid stage {self.career_scde_stage}")
        return len(car_scde_pathwa_issues) == 0, car_scde_pathwa_issues


class CareerSchemaDefinitionsPathwayEdgeProcessor:
    """Entity Schema & Type Annotations processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 68
    CAR_PATHWAY_EDGE_FACTOR = 1.71

    def __init__(self):
        self._car_scde_pathwa_registry: Dict[str, CareerSchemaDefinitionsPathwayEdgeRecord] = {}
        self._car_scde_pathwa_audit: List[str] = []

    def upsert_pathway_edge_scde(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerSchemaDefinitionsPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in schema_definitions."""
        car_scde_pathwa_rec = CareerSchemaDefinitionsPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_scde_stage=stage,
            gap_ratio_scde=float(value),
        )
        self._car_scde_pathwa_registry[rec_id] = car_scde_pathwa_rec
        self._car_scde_pathwa_audit.append(f"CAR:scde:PathwayEdge:{rec_id}={value:.2f}")
        return car_scde_pathwa_rec

    def smooth_pathway_edge_series(self, car_scde_pathwa_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over PathwayEdge gap_ratio time series."""
        if not car_scde_pathwa_series:
            return {"entity": "PathwayEdge", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        car_scde_pathwa_ema = car_scde_pathwa_series[0] * self.CAR_PATHWAY_EDGE_FACTOR
        car_scde_pathwa_prev = car_scde_pathwa_ema
        for car_scde_pathwa_pt in car_scde_pathwa_series[1:]:
            car_scde_pathwa_prev = car_scde_pathwa_ema
            car_scde_pathwa_adj = (car_scde_pathwa_pt * self.CAR_PATHWAY_EDGE_FACTOR) + 3.9
            car_scde_pathwa_ema = (alpha * car_scde_pathwa_adj) + ((1.0 - alpha) * car_scde_pathwa_ema)
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "ema": round(car_scde_pathwa_ema, 4),
            "slope": round(car_scde_pathwa_ema - car_scde_pathwa_prev, 4),
        }

    def filter_pathway_edge_above_scde(self, min_gap_ratio: float = 4.5) -> List[CareerSchemaDefinitionsPathwayEdgeRecord]:
        """Return PathwayEdge records in schema_definitions where gap_ratio_scde >= threshold."""
        return [r for r in self._car_scde_pathwa_registry.values() if r.gap_ratio_scde >= min_gap_ratio]

    def export_pathway_edge_snapshot_scde(self) -> str:
        """Serialize PathwayEdge schema_definitions registry state as JSON snapshot."""
        car_scde_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_scde_stage,
                "gap_ratio": r.gap_ratio_scde,
                "score": r.compute_pathway_edge_score_scde(),
            }
            for r in self._car_scde_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "schema_definitions", "entity": "PathwayEdge", "rows": car_scde_pathwa_rows}, indent=2)

@dataclass
class CareerSchemaDefinitionsVacancyMatchRecord:
    """Entity Schema & Type Annotations record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_scde_stage: str = "ENDORSED"
    salary_band_scde: float = 15.7
    car_scde_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "scde", "vacancy_match"])
    car_scde_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_scde(self, weight: float = 1.03) -> float:
        """Evaluate scde weighted salary_band score for VacancyMatch."""
        car_scde_vacanc_raw = (self.salary_band_scde * weight) + 3.7
        car_scde_vacanc_clamped = max(12.0, min(97.0, car_scde_vacanc_raw))
        return round(car_scde_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch schema_definitions invariants and salary_band bounds [12.0, 97.0]."""
        car_scde_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_scde_vacanc_issues.append("CAR-scde-03: missing vacancy_match_id")
        if self.salary_band_scde < 12.0 or self.salary_band_scde > 97.0:
            car_scde_vacanc_issues.append(f"CAR-scde-03: salary_band={self.salary_band_scde} outside [12.0, 97.0]")
        if self.career_scde_stage not in CAR_SCHEMA_DEFINITIONS_STATES:
            car_scde_vacanc_issues.append(f"CAR-scde-03: invalid stage {self.career_scde_stage}")
        return len(car_scde_vacanc_issues) == 0, car_scde_vacanc_issues


class CareerSchemaDefinitionsVacancyMatchProcessor:
    """Entity Schema & Type Annotations processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 97
    CAR_VACANCY_MATCH_FACTOR = 1.03

    def __init__(self):
        self._car_scde_vacanc_registry: Dict[str, CareerSchemaDefinitionsVacancyMatchRecord] = {}
        self._car_scde_vacanc_audit: List[str] = []

    def upsert_vacancy_match_scde(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerSchemaDefinitionsVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in schema_definitions."""
        car_scde_vacanc_rec = CareerSchemaDefinitionsVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_scde_stage=stage,
            salary_band_scde=float(value),
        )
        self._car_scde_vacanc_registry[rec_id] = car_scde_vacanc_rec
        self._car_scde_vacanc_audit.append(f"CAR:scde:VacancyMatch:{rec_id}={value:.2f}")
        return car_scde_vacanc_rec

    def quantiles_vacancy_match_band(self, car_scde_vacanc_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VacancyMatch salary_band."""
        if not car_scde_vacanc_values:
            return {"entity": "VacancyMatch", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_scde_vacanc_sorted = sorted(round(v * self.CAR_VACANCY_MATCH_FACTOR + 3.7, 4) for v in car_scde_vacanc_values)
        car_scde_vacanc_k = len(car_scde_vacanc_sorted) - 1
        car_scde_vacanc_p25 = car_scde_vacanc_sorted[int(0.25 * car_scde_vacanc_k)]
        car_scde_vacanc_p50 = car_scde_vacanc_sorted[int(0.50 * car_scde_vacanc_k)]
        car_scde_vacanc_p90 = car_scde_vacanc_sorted[int(0.90 * car_scde_vacanc_k)]
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "p25": car_scde_vacanc_p25,
            "p50": car_scde_vacanc_p50,
            "p90": car_scde_vacanc_p90,
        }

    def filter_vacancy_match_above_scde(self, min_salary_band: float = 19.0) -> List[CareerSchemaDefinitionsVacancyMatchRecord]:
        """Return VacancyMatch records in schema_definitions where salary_band_scde >= threshold."""
        return [r for r in self._car_scde_vacanc_registry.values() if r.salary_band_scde >= min_salary_band]

    def export_vacancy_match_snapshot_scde(self) -> str:
        """Serialize VacancyMatch schema_definitions registry state as JSON snapshot."""
        car_scde_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_scde_stage,
                "salary_band": r.salary_band_scde,
                "score": r.compute_vacancy_match_score_scde(),
            }
            for r in self._car_scde_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "schema_definitions", "entity": "VacancyMatch", "rows": car_scde_vacanc_rows}, indent=2)

@dataclass
class CareerSchemaDefinitionsResumeKeywordRecord:
    """Entity Schema & Type Annotations record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_scde_stage: str = "PLACED"
    pathway_cost_scde: float = 26.5
    car_scde_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "scde", "resume_keyword"])
    car_scde_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_scde(self, weight: float = 1.2) -> float:
        """Evaluate scde weighted pathway_cost score for ResumeKeyword."""
        car_scde_resume_raw = (self.pathway_cost_scde * weight) + 3.5
        car_scde_resume_clamped = max(23.0, min(126.0, car_scde_resume_raw))
        return round(car_scde_resume_clamped, 4)

    def validate_resume_keyword_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword schema_definitions invariants and pathway_cost bounds [23.0, 126.0]."""
        car_scde_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_scde_resume_issues.append("CAR-scde-04: missing resume_keyword_id")
        if self.pathway_cost_scde < 23.0 or self.pathway_cost_scde > 126.0:
            car_scde_resume_issues.append(f"CAR-scde-04: pathway_cost={self.pathway_cost_scde} outside [23.0, 126.0]")
        if self.career_scde_stage not in CAR_SCHEMA_DEFINITIONS_STATES:
            car_scde_resume_issues.append(f"CAR-scde-04: invalid stage {self.career_scde_stage}")
        return len(car_scde_resume_issues) == 0, car_scde_resume_issues


class CareerSchemaDefinitionsResumeKeywordProcessor:
    """Entity Schema & Type Annotations processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 126
    CAR_RESUME_KEYWORD_FACTOR = 1.2

    def __init__(self):
        self._car_scde_resume_registry: Dict[str, CareerSchemaDefinitionsResumeKeywordRecord] = {}
        self._car_scde_resume_audit: List[str] = []

    def upsert_resume_keyword_scde(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerSchemaDefinitionsResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in schema_definitions."""
        car_scde_resume_rec = CareerSchemaDefinitionsResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_scde_stage=stage,
            pathway_cost_scde=float(value),
        )
        self._car_scde_resume_registry[rec_id] = car_scde_resume_rec
        self._car_scde_resume_audit.append(f"CAR:scde:ResumeKeyword:{rec_id}={value:.2f}")
        return car_scde_resume_rec

    def audit_resume_keyword_drift(self, car_scde_resume_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ResumeKeyword threshold drift and integrity digest."""
        car_scde_resume_breaches = [x for x in car_scde_resume_obs if x < 23.0 or x > 126.0]
        car_scde_resume_digest_src = f"CAR:scde:ResumeKeyword:{len(car_scde_resume_obs)}:{len(car_scde_resume_breaches)}"
        car_scde_resume_digest = hashlib.sha256(car_scde_resume_digest_src.encode("utf-8")).hexdigest()[:16]
        car_scde_resume_ratio = round(len(car_scde_resume_breaches) / float(len(car_scde_resume_obs)), 4) if car_scde_resume_obs else 0.0
        return {
            "entity": "ResumeKeyword",
            "total": len(car_scde_resume_obs),
            "breaches": len(car_scde_resume_breaches),
            "breach_ratio": car_scde_resume_ratio,
            "digest": car_scde_resume_digest,
        }

    def filter_resume_keyword_above_scde(self, min_pathway_cost: float = 33.5) -> List[CareerSchemaDefinitionsResumeKeywordRecord]:
        """Return ResumeKeyword records in schema_definitions where pathway_cost_scde >= threshold."""
        return [r for r in self._car_scde_resume_registry.values() if r.pathway_cost_scde >= min_pathway_cost]

    def export_resume_keyword_snapshot_scde(self) -> str:
        """Serialize ResumeKeyword schema_definitions registry state as JSON snapshot."""
        car_scde_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_scde_stage,
                "pathway_cost": r.pathway_cost_scde,
                "score": r.compute_resume_keyword_score_scde(),
            }
            for r in self._car_scde_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "schema_definitions", "entity": "ResumeKeyword", "rows": car_scde_resume_rows}, indent=2)

@dataclass
class CareerSchemaDefinitionsAdvisorTargetRecord:
    """Entity Schema & Type Annotations record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_scde_stage: str = "DISCOVERED"
    match_index_scde: float = 12.3
    car_scde_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "scde", "advisor_target"])
    car_scde_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_scde(self, weight: float = 1.37) -> float:
        """Evaluate scde weighted match_index score for AdvisorTarget."""
        car_scde_adviso_raw = (self.match_index_scde * weight) + 3.3
        car_scde_adviso_clamped = max(9.0, min(155.0, car_scde_adviso_raw))
        return round(car_scde_adviso_clamped, 4)

    def validate_advisor_target_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget schema_definitions invariants and match_index bounds [9.0, 155.0]."""
        car_scde_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_scde_adviso_issues.append("CAR-scde-05: missing advisor_target_id")
        if self.match_index_scde < 9.0 or self.match_index_scde > 155.0:
            car_scde_adviso_issues.append(f"CAR-scde-05: match_index={self.match_index_scde} outside [9.0, 155.0]")
        if self.career_scde_stage not in CAR_SCHEMA_DEFINITIONS_STATES:
            car_scde_adviso_issues.append(f"CAR-scde-05: invalid stage {self.career_scde_stage}")
        return len(car_scde_adviso_issues) == 0, car_scde_adviso_issues


class CareerSchemaDefinitionsAdvisorTargetProcessor:
    """Entity Schema & Type Annotations processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 155
    CAR_ADVISOR_TARGET_FACTOR = 1.37

    def __init__(self):
        self._car_scde_adviso_registry: Dict[str, CareerSchemaDefinitionsAdvisorTargetRecord] = {}
        self._car_scde_adviso_audit: List[str] = []

    def upsert_advisor_target_scde(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerSchemaDefinitionsAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in schema_definitions."""
        car_scde_adviso_rec = CareerSchemaDefinitionsAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_scde_stage=stage,
            match_index_scde=float(value),
        )
        self._car_scde_adviso_registry[rec_id] = car_scde_adviso_rec
        self._car_scde_adviso_audit.append(f"CAR:scde:AdvisorTarget:{rec_id}={value:.2f}")
        return car_scde_adviso_rec

    def entropy_advisor_target_buckets(self, car_scde_adviso_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AdvisorTarget."""
        if not car_scde_adviso_points:
            return {"entity": "AdvisorTarget", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        car_scde_adviso_lo, car_scde_adviso_hi = min(car_scde_adviso_points), max(car_scde_adviso_points)
        car_scde_adviso_span = (car_scde_adviso_hi - car_scde_adviso_lo) or 1.0
        car_scde_adviso_hist = [0] * bins
        for car_scde_adviso_p in car_scde_adviso_points:
            car_scde_adviso_bi = min(bins - 1, int(((car_scde_adviso_p - car_scde_adviso_lo) / car_scde_adviso_span) * bins))
            car_scde_adviso_hist[car_scde_adviso_bi] += 1
        car_scde_adviso_tot = float(len(car_scde_adviso_points))
        car_scde_adviso_ent = -sum((c / car_scde_adviso_tot) * math.log2(c / car_scde_adviso_tot) for c in car_scde_adviso_hist if c > 0)
        return {
            "entity": "AdvisorTarget",
            "bins": car_scde_adviso_hist,
            "entropy": round(car_scde_adviso_ent, 4),
        }

    def filter_advisor_target_above_scde(self, min_match_index: float = 23.0) -> List[CareerSchemaDefinitionsAdvisorTargetRecord]:
        """Return AdvisorTarget records in schema_definitions where match_index_scde >= threshold."""
        return [r for r in self._car_scde_adviso_registry.values() if r.match_index_scde >= min_match_index]

    def export_advisor_target_snapshot_scde(self) -> str:
        """Serialize AdvisorTarget schema_definitions registry state as JSON snapshot."""
        car_scde_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_scde_stage,
                "match_index": r.match_index_scde,
                "score": r.compute_advisor_target_score_scde(),
            }
            for r in self._car_scde_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "schema_definitions", "entity": "AdvisorTarget", "rows": car_scde_adviso_rows}, indent=2)

@dataclass
class CareerSchemaDefinitionsRoleReadinessRecord:
    """Entity Schema & Type Annotations record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_scde_stage: str = "MATCHED"
    gap_ratio_scde: float = 23.1
    car_scde_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "scde", "role_readiness"])
    car_scde_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_scde(self, weight: float = 1.54) -> float:
        """Evaluate scde weighted gap_ratio score for RoleReadiness."""
        car_scde_role_r_raw = (self.gap_ratio_scde * weight) + 3.1
        car_scde_role_r_clamped = max(20.0, min(184.0, car_scde_role_r_raw))
        return round(car_scde_role_r_clamped, 4)

    def validate_role_readiness_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness schema_definitions invariants and gap_ratio bounds [20.0, 184.0]."""
        car_scde_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_scde_role_r_issues.append("CAR-scde-06: missing role_readiness_id")
        if self.gap_ratio_scde < 20.0 or self.gap_ratio_scde > 184.0:
            car_scde_role_r_issues.append(f"CAR-scde-06: gap_ratio={self.gap_ratio_scde} outside [20.0, 184.0]")
        if self.career_scde_stage not in CAR_SCHEMA_DEFINITIONS_STATES:
            car_scde_role_r_issues.append(f"CAR-scde-06: invalid stage {self.career_scde_stage}")
        return len(car_scde_role_r_issues) == 0, car_scde_role_r_issues


class CareerSchemaDefinitionsRoleReadinessProcessor:
    """Entity Schema & Type Annotations processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 184
    CAR_ROLE_READINESS_FACTOR = 1.54

    def __init__(self):
        self._car_scde_role_r_registry: Dict[str, CareerSchemaDefinitionsRoleReadinessRecord] = {}
        self._car_scde_role_r_audit: List[str] = []

    def upsert_role_readiness_scde(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerSchemaDefinitionsRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in schema_definitions."""
        car_scde_role_r_rec = CareerSchemaDefinitionsRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_scde_stage=stage,
            gap_ratio_scde=float(value),
        )
        self._car_scde_role_r_registry[rec_id] = car_scde_role_r_rec
        self._car_scde_role_r_audit.append(f"CAR:scde:RoleReadiness:{rec_id}={value:.2f}")
        return car_scde_role_r_rec

    def evaluate_role_readiness_cohort(self, car_scde_role_r_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleReadiness cohort dispersion and z-score outlier count."""
        if not car_scde_role_r_samples:
            return {"entity": "RoleReadiness", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        car_scde_role_r_scaled = [round((v * self.CAR_ROLE_READINESS_FACTOR) + 3.1, 4) for v in car_scde_role_r_samples]
        car_scde_role_r_n = len(car_scde_role_r_scaled)
        car_scde_role_r_mean = sum(car_scde_role_r_scaled) / float(car_scde_role_r_n)
        car_scde_role_r_var = sum((x - car_scde_role_r_mean) ** 2 for x in car_scde_role_r_scaled) / float(car_scde_role_r_n)
        car_scde_role_r_std = math.sqrt(car_scde_role_r_var) or 1e-6
        car_scde_role_r_outliers = sum(1 for x in car_scde_role_r_scaled if abs(x - car_scde_role_r_mean) > 2.0 * car_scde_role_r_std)
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "count": car_scde_role_r_n,
            "mean": round(car_scde_role_r_mean, 4),
            "std_dev": round(car_scde_role_r_std, 4),
            "outliers": car_scde_role_r_outliers,
        }

    def filter_role_readiness_above_scde(self, min_gap_ratio: float = 37.5) -> List[CareerSchemaDefinitionsRoleReadinessRecord]:
        """Return RoleReadiness records in schema_definitions where gap_ratio_scde >= threshold."""
        return [r for r in self._car_scde_role_r_registry.values() if r.gap_ratio_scde >= min_gap_ratio]

    def export_role_readiness_snapshot_scde(self) -> str:
        """Serialize RoleReadiness schema_definitions registry state as JSON snapshot."""
        car_scde_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_scde_stage,
                "gap_ratio": r.gap_ratio_scde,
                "score": r.compute_role_readiness_score_scde(),
            }
            for r in self._car_scde_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "schema_definitions", "entity": "RoleReadiness", "rows": car_scde_role_r_rows}, indent=2)
