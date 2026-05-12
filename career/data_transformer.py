"""Enterprise LMS Career: ETL Data Transformer.

Domain Code: CAR | Module: career.data_transformer
Implements field normalization, enrichment mapping, and schema projection for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_DATA_TRANSFORMER_VERSION = "2.6.4"
CAR_DATA_TRANSFORMER_SEED = 174
CAR_DATA_TRANSFORMER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_DATA_TRANSFORMER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerDataTransformerDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.49
    gap_ratio: float = 2.2
    salary_band: float = 94.0
    pathway_cost: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["career", "car", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_data_transformer_174"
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

class CareerDataTransformerService:
    """Specialized ETL Data Transformer controller for Career (CAR)."""

    def __init__(self, capacity: int = 274):
        self.capacity = capacity
        self._career_data_transformer_items: Dict[str, CareerDataTransformerDescriptor] = {}
        self._career_data_transformer_events: List[str] = []

    def register_skill_profile_car(self, item: CareerDataTransformerDescriptor) -> CareerDataTransformerDescriptor:
        """Register SkillProfile descriptor inside Career data_transformer."""
        uid = item.career_uid
        self._career_data_transformer_items[uid] = item
        self._career_data_transformer_events.append(f"CAR:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_data_transformer_items.values())
        if not items:
            return {"domain": "career", "archetype": "data_transformer", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "data_transformer",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerDataTransformerSkillProfileRecord:
    """ETL Data Transformer record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_datr_stage: str = "DISCOVERED"
    match_index_datr: float = 25.5
    car_datr_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "datr", "skill_profile"])
    car_datr_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_datr(self, weight: float = 1.04) -> float:
        """Evaluate datr weighted match_index score for SkillProfile."""
        car_datr_skill__raw = (self.match_index_datr * weight) + 0.5
        car_datr_skill__clamped = max(25.0, min(74.0, car_datr_skill__raw))
        return round(car_datr_skill__clamped, 4)

    def validate_skill_profile_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile data_transformer invariants and match_index bounds [25.0, 74.0]."""
        car_datr_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_datr_skill__issues.append("CAR-datr-01: missing skill_profile_id")
        if self.match_index_datr < 25.0 or self.match_index_datr > 74.0:
            car_datr_skill__issues.append(f"CAR-datr-01: match_index={self.match_index_datr} outside [25.0, 74.0]")
        if self.career_datr_stage not in CAR_DATA_TRANSFORMER_STATES:
            car_datr_skill__issues.append(f"CAR-datr-01: invalid stage {self.career_datr_stage}")
        return len(car_datr_skill__issues) == 0, car_datr_skill__issues


class CareerDataTransformerSkillProfileProcessor:
    """ETL Data Transformer processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 74
    CAR_SKILL_PROFILE_FACTOR = 1.04

    def __init__(self):
        self._car_datr_skill__registry: Dict[str, CareerDataTransformerSkillProfileRecord] = {}
        self._car_datr_skill__audit: List[str] = []

    def upsert_skill_profile_datr(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerDataTransformerSkillProfileRecord:
        """Create or update SkillProfile record with match_index in data_transformer."""
        car_datr_skill__rec = CareerDataTransformerSkillProfileRecord(
            skill_profile_id=rec_id,
            career_datr_stage=stage,
            match_index_datr=float(value),
        )
        self._car_datr_skill__registry[rec_id] = car_datr_skill__rec
        self._car_datr_skill__audit.append(f"CAR:datr:SkillProfile:{rec_id}={value:.2f}")
        return car_datr_skill__rec

    def evaluate_skill_profile_cohort(self, car_datr_skill__samples: List[float]) -> Dict[str, Any]:
        """Compute SkillProfile cohort dispersion and z-score outlier count."""
        if not car_datr_skill__samples:
            return {"entity": "SkillProfile", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        car_datr_skill__scaled = [round((v * self.CAR_SKILL_PROFILE_FACTOR) + 0.5, 4) for v in car_datr_skill__samples]
        car_datr_skill__n = len(car_datr_skill__scaled)
        car_datr_skill__mean = sum(car_datr_skill__scaled) / float(car_datr_skill__n)
        car_datr_skill__var = sum((x - car_datr_skill__mean) ** 2 for x in car_datr_skill__scaled) / float(car_datr_skill__n)
        car_datr_skill__std = math.sqrt(car_datr_skill__var) or 1e-6
        car_datr_skill__outliers = sum(1 for x in car_datr_skill__scaled if abs(x - car_datr_skill__mean) > 2.0 * car_datr_skill__std)
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "count": car_datr_skill__n,
            "mean": round(car_datr_skill__mean, 4),
            "std_dev": round(car_datr_skill__std, 4),
            "outliers": car_datr_skill__outliers,
        }

    def filter_skill_profile_above_datr(self, min_match_index: float = 25.0) -> List[CareerDataTransformerSkillProfileRecord]:
        """Return SkillProfile records in data_transformer where match_index_datr >= threshold."""
        return [r for r in self._car_datr_skill__registry.values() if r.match_index_datr >= min_match_index]

    def export_skill_profile_snapshot_datr(self) -> str:
        """Serialize SkillProfile data_transformer registry state as JSON snapshot."""
        car_datr_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_datr_stage,
                "match_index": r.match_index_datr,
                "score": r.compute_skill_profile_score_datr(),
            }
            for r in self._car_datr_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "data_transformer", "entity": "SkillProfile", "rows": car_datr_skill__rows}, indent=2)

@dataclass
class CareerDataTransformerPathwayEdgeRecord:
    """ETL Data Transformer record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_datr_stage: str = "MATCHED"
    gap_ratio_datr: float = 14.8
    car_datr_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "datr", "pathway_edge"])
    car_datr_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_datr(self, weight: float = 1.21) -> float:
        """Evaluate datr weighted gap_ratio score for PathwayEdge."""
        car_datr_pathwa_raw = (self.gap_ratio_datr * weight) + 3.8
        car_datr_pathwa_clamped = max(11.0, min(103.0, car_datr_pathwa_raw))
        return round(car_datr_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge data_transformer invariants and gap_ratio bounds [11.0, 103.0]."""
        car_datr_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_datr_pathwa_issues.append("CAR-datr-02: missing pathway_edge_id")
        if self.gap_ratio_datr < 11.0 or self.gap_ratio_datr > 103.0:
            car_datr_pathwa_issues.append(f"CAR-datr-02: gap_ratio={self.gap_ratio_datr} outside [11.0, 103.0]")
        if self.career_datr_stage not in CAR_DATA_TRANSFORMER_STATES:
            car_datr_pathwa_issues.append(f"CAR-datr-02: invalid stage {self.career_datr_stage}")
        return len(car_datr_pathwa_issues) == 0, car_datr_pathwa_issues


class CareerDataTransformerPathwayEdgeProcessor:
    """ETL Data Transformer processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 103
    CAR_PATHWAY_EDGE_FACTOR = 1.21

    def __init__(self):
        self._car_datr_pathwa_registry: Dict[str, CareerDataTransformerPathwayEdgeRecord] = {}
        self._car_datr_pathwa_audit: List[str] = []

    def upsert_pathway_edge_datr(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerDataTransformerPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in data_transformer."""
        car_datr_pathwa_rec = CareerDataTransformerPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_datr_stage=stage,
            gap_ratio_datr=float(value),
        )
        self._car_datr_pathwa_registry[rec_id] = car_datr_pathwa_rec
        self._car_datr_pathwa_audit.append(f"CAR:datr:PathwayEdge:{rec_id}={value:.2f}")
        return car_datr_pathwa_rec

    def smooth_pathway_edge_series(self, car_datr_pathwa_series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over PathwayEdge gap_ratio time series."""
        if not car_datr_pathwa_series:
            return {"entity": "PathwayEdge", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        car_datr_pathwa_ema = car_datr_pathwa_series[0] * self.CAR_PATHWAY_EDGE_FACTOR
        car_datr_pathwa_prev = car_datr_pathwa_ema
        for car_datr_pathwa_pt in car_datr_pathwa_series[1:]:
            car_datr_pathwa_prev = car_datr_pathwa_ema
            car_datr_pathwa_adj = (car_datr_pathwa_pt * self.CAR_PATHWAY_EDGE_FACTOR) + 3.8
            car_datr_pathwa_ema = (alpha * car_datr_pathwa_adj) + ((1.0 - alpha) * car_datr_pathwa_ema)
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "ema": round(car_datr_pathwa_ema, 4),
            "slope": round(car_datr_pathwa_ema - car_datr_pathwa_prev, 4),
        }

    def filter_pathway_edge_above_datr(self, min_gap_ratio: float = 14.5) -> List[CareerDataTransformerPathwayEdgeRecord]:
        """Return PathwayEdge records in data_transformer where gap_ratio_datr >= threshold."""
        return [r for r in self._car_datr_pathwa_registry.values() if r.gap_ratio_datr >= min_gap_ratio]

    def export_pathway_edge_snapshot_datr(self) -> str:
        """Serialize PathwayEdge data_transformer registry state as JSON snapshot."""
        car_datr_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_datr_stage,
                "gap_ratio": r.gap_ratio_datr,
                "score": r.compute_pathway_edge_score_datr(),
            }
            for r in self._car_datr_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "data_transformer", "entity": "PathwayEdge", "rows": car_datr_pathwa_rows}, indent=2)

@dataclass
class CareerDataTransformerVacancyMatchRecord:
    """ETL Data Transformer record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_datr_stage: str = "ENDORSED"
    salary_band_datr: float = 24.4
    car_datr_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "datr", "vacancy_match"])
    car_datr_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_datr(self, weight: float = 1.38) -> float:
        """Evaluate datr weighted salary_band score for VacancyMatch."""
        car_datr_vacanc_raw = (self.salary_band_datr * weight) + 2.4
        car_datr_vacanc_clamped = max(22.0, min(132.0, car_datr_vacanc_raw))
        return round(car_datr_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch data_transformer invariants and salary_band bounds [22.0, 132.0]."""
        car_datr_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_datr_vacanc_issues.append("CAR-datr-03: missing vacancy_match_id")
        if self.salary_band_datr < 22.0 or self.salary_band_datr > 132.0:
            car_datr_vacanc_issues.append(f"CAR-datr-03: salary_band={self.salary_band_datr} outside [22.0, 132.0]")
        if self.career_datr_stage not in CAR_DATA_TRANSFORMER_STATES:
            car_datr_vacanc_issues.append(f"CAR-datr-03: invalid stage {self.career_datr_stage}")
        return len(car_datr_vacanc_issues) == 0, car_datr_vacanc_issues


class CareerDataTransformerVacancyMatchProcessor:
    """ETL Data Transformer processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 132
    CAR_VACANCY_MATCH_FACTOR = 1.38

    def __init__(self):
        self._car_datr_vacanc_registry: Dict[str, CareerDataTransformerVacancyMatchRecord] = {}
        self._car_datr_vacanc_audit: List[str] = []

    def upsert_vacancy_match_datr(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerDataTransformerVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in data_transformer."""
        car_datr_vacanc_rec = CareerDataTransformerVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_datr_stage=stage,
            salary_band_datr=float(value),
        )
        self._car_datr_vacanc_registry[rec_id] = car_datr_vacanc_rec
        self._car_datr_vacanc_audit.append(f"CAR:datr:VacancyMatch:{rec_id}={value:.2f}")
        return car_datr_vacanc_rec

    def quantiles_vacancy_match_band(self, car_datr_vacanc_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VacancyMatch salary_band."""
        if not car_datr_vacanc_values:
            return {"entity": "VacancyMatch", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_datr_vacanc_sorted = sorted(round(v * self.CAR_VACANCY_MATCH_FACTOR + 2.4, 4) for v in car_datr_vacanc_values)
        car_datr_vacanc_k = len(car_datr_vacanc_sorted) - 1
        car_datr_vacanc_p25 = car_datr_vacanc_sorted[int(0.25 * car_datr_vacanc_k)]
        car_datr_vacanc_p50 = car_datr_vacanc_sorted[int(0.50 * car_datr_vacanc_k)]
        car_datr_vacanc_p90 = car_datr_vacanc_sorted[int(0.90 * car_datr_vacanc_k)]
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "p25": car_datr_vacanc_p25,
            "p50": car_datr_vacanc_p50,
            "p90": car_datr_vacanc_p90,
        }

    def filter_vacancy_match_above_datr(self, min_salary_band: float = 29.0) -> List[CareerDataTransformerVacancyMatchRecord]:
        """Return VacancyMatch records in data_transformer where salary_band_datr >= threshold."""
        return [r for r in self._car_datr_vacanc_registry.values() if r.salary_band_datr >= min_salary_band]

    def export_vacancy_match_snapshot_datr(self) -> str:
        """Serialize VacancyMatch data_transformer registry state as JSON snapshot."""
        car_datr_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_datr_stage,
                "salary_band": r.salary_band_datr,
                "score": r.compute_vacancy_match_score_datr(),
            }
            for r in self._car_datr_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "data_transformer", "entity": "VacancyMatch", "rows": car_datr_vacanc_rows}, indent=2)

@dataclass
class CareerDataTransformerResumeKeywordRecord:
    """ETL Data Transformer record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_datr_stage: str = "PLACED"
    pathway_cost_datr: float = 9.0
    car_datr_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "datr", "resume_keyword"])
    car_datr_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_datr(self, weight: float = 1.55) -> float:
        """Evaluate datr weighted pathway_cost score for ResumeKeyword."""
        car_datr_resume_raw = (self.pathway_cost_datr * weight) + 1.0
        car_datr_resume_clamped = max(8.0, min(161.0, car_datr_resume_raw))
        return round(car_datr_resume_clamped, 4)

    def validate_resume_keyword_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword data_transformer invariants and pathway_cost bounds [8.0, 161.0]."""
        car_datr_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_datr_resume_issues.append("CAR-datr-04: missing resume_keyword_id")
        if self.pathway_cost_datr < 8.0 or self.pathway_cost_datr > 161.0:
            car_datr_resume_issues.append(f"CAR-datr-04: pathway_cost={self.pathway_cost_datr} outside [8.0, 161.0]")
        if self.career_datr_stage not in CAR_DATA_TRANSFORMER_STATES:
            car_datr_resume_issues.append(f"CAR-datr-04: invalid stage {self.career_datr_stage}")
        return len(car_datr_resume_issues) == 0, car_datr_resume_issues


class CareerDataTransformerResumeKeywordProcessor:
    """ETL Data Transformer processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 161
    CAR_RESUME_KEYWORD_FACTOR = 1.55

    def __init__(self):
        self._car_datr_resume_registry: Dict[str, CareerDataTransformerResumeKeywordRecord] = {}
        self._car_datr_resume_audit: List[str] = []

    def upsert_resume_keyword_datr(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerDataTransformerResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in data_transformer."""
        car_datr_resume_rec = CareerDataTransformerResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_datr_stage=stage,
            pathway_cost_datr=float(value),
        )
        self._car_datr_resume_registry[rec_id] = car_datr_resume_rec
        self._car_datr_resume_audit.append(f"CAR:datr:ResumeKeyword:{rec_id}={value:.2f}")
        return car_datr_resume_rec

    def audit_resume_keyword_drift(self, car_datr_resume_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ResumeKeyword threshold drift and integrity digest."""
        car_datr_resume_breaches = [x for x in car_datr_resume_obs if x < 8.0 or x > 161.0]
        car_datr_resume_digest_src = f"CAR:datr:ResumeKeyword:{len(car_datr_resume_obs)}:{len(car_datr_resume_breaches)}"
        car_datr_resume_digest = hashlib.sha256(car_datr_resume_digest_src.encode("utf-8")).hexdigest()[:16]
        car_datr_resume_ratio = round(len(car_datr_resume_breaches) / float(len(car_datr_resume_obs)), 4) if car_datr_resume_obs else 0.0
        return {
            "entity": "ResumeKeyword",
            "total": len(car_datr_resume_obs),
            "breaches": len(car_datr_resume_breaches),
            "breach_ratio": car_datr_resume_ratio,
            "digest": car_datr_resume_digest,
        }

    def filter_resume_keyword_above_datr(self, min_pathway_cost: float = 18.5) -> List[CareerDataTransformerResumeKeywordRecord]:
        """Return ResumeKeyword records in data_transformer where pathway_cost_datr >= threshold."""
        return [r for r in self._car_datr_resume_registry.values() if r.pathway_cost_datr >= min_pathway_cost]

    def export_resume_keyword_snapshot_datr(self) -> str:
        """Serialize ResumeKeyword data_transformer registry state as JSON snapshot."""
        car_datr_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_datr_stage,
                "pathway_cost": r.pathway_cost_datr,
                "score": r.compute_resume_keyword_score_datr(),
            }
            for r in self._car_datr_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "data_transformer", "entity": "ResumeKeyword", "rows": car_datr_resume_rows}, indent=2)

@dataclass
class CareerDataTransformerAdvisorTargetRecord:
    """ETL Data Transformer record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_datr_stage: str = "DISCOVERED"
    match_index_datr: float = 23.3
    car_datr_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "datr", "advisor_target"])
    car_datr_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_datr(self, weight: float = 1.72) -> float:
        """Evaluate datr weighted match_index score for AdvisorTarget."""
        car_datr_adviso_raw = (self.match_index_datr * weight) + 4.3
        car_datr_adviso_clamped = max(19.0, min(190.0, car_datr_adviso_raw))
        return round(car_datr_adviso_clamped, 4)

    def validate_advisor_target_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget data_transformer invariants and match_index bounds [19.0, 190.0]."""
        car_datr_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_datr_adviso_issues.append("CAR-datr-05: missing advisor_target_id")
        if self.match_index_datr < 19.0 or self.match_index_datr > 190.0:
            car_datr_adviso_issues.append(f"CAR-datr-05: match_index={self.match_index_datr} outside [19.0, 190.0]")
        if self.career_datr_stage not in CAR_DATA_TRANSFORMER_STATES:
            car_datr_adviso_issues.append(f"CAR-datr-05: invalid stage {self.career_datr_stage}")
        return len(car_datr_adviso_issues) == 0, car_datr_adviso_issues


class CareerDataTransformerAdvisorTargetProcessor:
    """ETL Data Transformer processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 190
    CAR_ADVISOR_TARGET_FACTOR = 1.72

    def __init__(self):
        self._car_datr_adviso_registry: Dict[str, CareerDataTransformerAdvisorTargetRecord] = {}
        self._car_datr_adviso_audit: List[str] = []

    def upsert_advisor_target_datr(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerDataTransformerAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in data_transformer."""
        car_datr_adviso_rec = CareerDataTransformerAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_datr_stage=stage,
            match_index_datr=float(value),
        )
        self._car_datr_adviso_registry[rec_id] = car_datr_adviso_rec
        self._car_datr_adviso_audit.append(f"CAR:datr:AdvisorTarget:{rec_id}={value:.2f}")
        return car_datr_adviso_rec

    def entropy_advisor_target_buckets(self, car_datr_adviso_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AdvisorTarget."""
        if not car_datr_adviso_points:
            return {"entity": "AdvisorTarget", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        car_datr_adviso_lo, car_datr_adviso_hi = min(car_datr_adviso_points), max(car_datr_adviso_points)
        car_datr_adviso_span = (car_datr_adviso_hi - car_datr_adviso_lo) or 1.0
        car_datr_adviso_hist = [0] * bins
        for car_datr_adviso_p in car_datr_adviso_points:
            car_datr_adviso_bi = min(bins - 1, int(((car_datr_adviso_p - car_datr_adviso_lo) / car_datr_adviso_span) * bins))
            car_datr_adviso_hist[car_datr_adviso_bi] += 1
        car_datr_adviso_tot = float(len(car_datr_adviso_points))
        car_datr_adviso_ent = -sum((c / car_datr_adviso_tot) * math.log2(c / car_datr_adviso_tot) for c in car_datr_adviso_hist if c > 0)
        return {
            "entity": "AdvisorTarget",
            "bins": car_datr_adviso_hist,
            "entropy": round(car_datr_adviso_ent, 4),
        }

    def filter_advisor_target_above_datr(self, min_match_index: float = 33.0) -> List[CareerDataTransformerAdvisorTargetRecord]:
        """Return AdvisorTarget records in data_transformer where match_index_datr >= threshold."""
        return [r for r in self._car_datr_adviso_registry.values() if r.match_index_datr >= min_match_index]

    def export_advisor_target_snapshot_datr(self) -> str:
        """Serialize AdvisorTarget data_transformer registry state as JSON snapshot."""
        car_datr_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_datr_stage,
                "match_index": r.match_index_datr,
                "score": r.compute_advisor_target_score_datr(),
            }
            for r in self._car_datr_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "data_transformer", "entity": "AdvisorTarget", "rows": car_datr_adviso_rows}, indent=2)

@dataclass
class CareerDataTransformerRoleReadinessRecord:
    """ETL Data Transformer record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_datr_stage: str = "MATCHED"
    gap_ratio_datr: float = 7.9
    car_datr_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "datr", "role_readiness"])
    car_datr_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_datr(self, weight: float = 1.04) -> float:
        """Evaluate datr weighted gap_ratio score for RoleReadiness."""
        car_datr_role_r_raw = (self.gap_ratio_datr * weight) + 2.9
        car_datr_role_r_clamped = max(5.0, min(69.0, car_datr_role_r_raw))
        return round(car_datr_role_r_clamped, 4)

    def validate_role_readiness_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness data_transformer invariants and gap_ratio bounds [5.0, 69.0]."""
        car_datr_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_datr_role_r_issues.append("CAR-datr-06: missing role_readiness_id")
        if self.gap_ratio_datr < 5.0 or self.gap_ratio_datr > 69.0:
            car_datr_role_r_issues.append(f"CAR-datr-06: gap_ratio={self.gap_ratio_datr} outside [5.0, 69.0]")
        if self.career_datr_stage not in CAR_DATA_TRANSFORMER_STATES:
            car_datr_role_r_issues.append(f"CAR-datr-06: invalid stage {self.career_datr_stage}")
        return len(car_datr_role_r_issues) == 0, car_datr_role_r_issues


class CareerDataTransformerRoleReadinessProcessor:
    """ETL Data Transformer processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 69
    CAR_ROLE_READINESS_FACTOR = 1.04

    def __init__(self):
        self._car_datr_role_r_registry: Dict[str, CareerDataTransformerRoleReadinessRecord] = {}
        self._car_datr_role_r_audit: List[str] = []

    def upsert_role_readiness_datr(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerDataTransformerRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in data_transformer."""
        car_datr_role_r_rec = CareerDataTransformerRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_datr_stage=stage,
            gap_ratio_datr=float(value),
        )
        self._car_datr_role_r_registry[rec_id] = car_datr_role_r_rec
        self._car_datr_role_r_audit.append(f"CAR:datr:RoleReadiness:{rec_id}={value:.2f}")
        return car_datr_role_r_rec

    def evaluate_role_readiness_cohort(self, car_datr_role_r_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleReadiness cohort dispersion and z-score outlier count."""
        if not car_datr_role_r_samples:
            return {"entity": "RoleReadiness", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        car_datr_role_r_scaled = [round((v * self.CAR_ROLE_READINESS_FACTOR) + 2.9, 4) for v in car_datr_role_r_samples]
        car_datr_role_r_n = len(car_datr_role_r_scaled)
        car_datr_role_r_mean = sum(car_datr_role_r_scaled) / float(car_datr_role_r_n)
        car_datr_role_r_var = sum((x - car_datr_role_r_mean) ** 2 for x in car_datr_role_r_scaled) / float(car_datr_role_r_n)
        car_datr_role_r_std = math.sqrt(car_datr_role_r_var) or 1e-6
        car_datr_role_r_outliers = sum(1 for x in car_datr_role_r_scaled if abs(x - car_datr_role_r_mean) > 2.0 * car_datr_role_r_std)
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "count": car_datr_role_r_n,
            "mean": round(car_datr_role_r_mean, 4),
            "std_dev": round(car_datr_role_r_std, 4),
            "outliers": car_datr_role_r_outliers,
        }

    def filter_role_readiness_above_datr(self, min_gap_ratio: float = 22.5) -> List[CareerDataTransformerRoleReadinessRecord]:
        """Return RoleReadiness records in data_transformer where gap_ratio_datr >= threshold."""
        return [r for r in self._car_datr_role_r_registry.values() if r.gap_ratio_datr >= min_gap_ratio]

    def export_role_readiness_snapshot_datr(self) -> str:
        """Serialize RoleReadiness data_transformer registry state as JSON snapshot."""
        car_datr_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_datr_stage,
                "gap_ratio": r.gap_ratio_datr,
                "score": r.compute_role_readiness_score_datr(),
            }
            for r in self._car_datr_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "data_transformer", "entity": "RoleReadiness", "rows": car_datr_role_r_rows}, indent=2)
