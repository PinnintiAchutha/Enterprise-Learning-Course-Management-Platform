"""Enterprise LMS Career: API Integration Contract.

Domain Code: CAR | Module: career.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_INTEGRATION_CONTRACT_VERSION = "2.6.2"
CAR_INTEGRATION_CONTRACT_SEED = 272
CAR_INTEGRATION_CONTRACT_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_INTEGRATION_CONTRACT_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerIntegrationContractDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.47
    gap_ratio: float = 1.1
    salary_band: float = 12.0
    pathway_cost: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["career", "car", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_integration_contract_272"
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

class CareerIntegrationContractService:
    """Specialized API Integration Contract controller for Career (CAR)."""

    def __init__(self, capacity: int = 372):
        self.capacity = capacity
        self._career_integration_contract_items: Dict[str, CareerIntegrationContractDescriptor] = {}
        self._career_integration_contract_events: List[str] = []

    def register_skill_profile_car(self, item: CareerIntegrationContractDescriptor) -> CareerIntegrationContractDescriptor:
        """Register SkillProfile descriptor inside Career integration_contract."""
        uid = item.career_uid
        self._career_integration_contract_items[uid] = item
        self._career_integration_contract_events.append(f"CAR:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_integration_contract_items.values())
        if not items:
            return {"domain": "career", "archetype": "integration_contract", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "integration_contract",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerIntegrationContractSkillProfileRecord:
    """API Integration Contract record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_inco_stage: str = "DISCOVERED"
    match_index_inco: float = 24.7
    car_inco_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "inco", "skill_profile"])
    car_inco_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_inco(self, weight: float = 1.17) -> float:
        """Evaluate inco weighted match_index score for SkillProfile."""
        car_inco_skill__raw = (self.match_index_inco * weight) + 1.7
        car_inco_skill__clamped = max(23.0, min(172.0, car_inco_skill__raw))
        return round(car_inco_skill__clamped, 4)

    def validate_skill_profile_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile integration_contract invariants and match_index bounds [23.0, 172.0]."""
        car_inco_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_inco_skill__issues.append("CAR-inco-01: missing skill_profile_id")
        if self.match_index_inco < 23.0 or self.match_index_inco > 172.0:
            car_inco_skill__issues.append(f"CAR-inco-01: match_index={self.match_index_inco} outside [23.0, 172.0]")
        if self.career_inco_stage not in CAR_INTEGRATION_CONTRACT_STATES:
            car_inco_skill__issues.append(f"CAR-inco-01: invalid stage {self.career_inco_stage}")
        return len(car_inco_skill__issues) == 0, car_inco_skill__issues


class CareerIntegrationContractSkillProfileProcessor:
    """API Integration Contract processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 172
    CAR_SKILL_PROFILE_FACTOR = 1.17

    def __init__(self):
        self._car_inco_skill__registry: Dict[str, CareerIntegrationContractSkillProfileRecord] = {}
        self._car_inco_skill__audit: List[str] = []

    def upsert_skill_profile_inco(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerIntegrationContractSkillProfileRecord:
        """Create or update SkillProfile record with match_index in integration_contract."""
        car_inco_skill__rec = CareerIntegrationContractSkillProfileRecord(
            skill_profile_id=rec_id,
            career_inco_stage=stage,
            match_index_inco=float(value),
        )
        self._car_inco_skill__registry[rec_id] = car_inco_skill__rec
        self._car_inco_skill__audit.append(f"CAR:inco:SkillProfile:{rec_id}={value:.2f}")
        return car_inco_skill__rec

    def entropy_skill_profile_buckets(self, car_inco_skill__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SkillProfile."""
        if not car_inco_skill__points:
            return {"entity": "SkillProfile", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        car_inco_skill__lo, car_inco_skill__hi = min(car_inco_skill__points), max(car_inco_skill__points)
        car_inco_skill__span = (car_inco_skill__hi - car_inco_skill__lo) or 1.0
        car_inco_skill__hist = [0] * bins
        for car_inco_skill__p in car_inco_skill__points:
            car_inco_skill__bi = min(bins - 1, int(((car_inco_skill__p - car_inco_skill__lo) / car_inco_skill__span) * bins))
            car_inco_skill__hist[car_inco_skill__bi] += 1
        car_inco_skill__tot = float(len(car_inco_skill__points))
        car_inco_skill__ent = -sum((c / car_inco_skill__tot) * math.log2(c / car_inco_skill__tot) for c in car_inco_skill__hist if c > 0)
        return {
            "entity": "SkillProfile",
            "bins": car_inco_skill__hist,
            "entropy": round(car_inco_skill__ent, 4),
        }

    def filter_skill_profile_above_inco(self, min_match_index: float = 23.0) -> List[CareerIntegrationContractSkillProfileRecord]:
        """Return SkillProfile records in integration_contract where match_index_inco >= threshold."""
        return [r for r in self._car_inco_skill__registry.values() if r.match_index_inco >= min_match_index]

    def export_skill_profile_snapshot_inco(self) -> str:
        """Serialize SkillProfile integration_contract registry state as JSON snapshot."""
        car_inco_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_inco_stage,
                "match_index": r.match_index_inco,
                "score": r.compute_skill_profile_score_inco(),
            }
            for r in self._car_inco_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "integration_contract", "entity": "SkillProfile", "rows": car_inco_skill__rows}, indent=2)

@dataclass
class CareerIntegrationContractPathwayEdgeRecord:
    """API Integration Contract record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_inco_stage: str = "MATCHED"
    gap_ratio_inco: float = 9.7
    car_inco_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "inco", "pathway_edge"])
    car_inco_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_inco(self, weight: float = 1.34) -> float:
        """Evaluate inco weighted gap_ratio score for PathwayEdge."""
        car_inco_pathwa_raw = (self.gap_ratio_inco * weight) + 0.7
        car_inco_pathwa_clamped = max(9.0, min(51.0, car_inco_pathwa_raw))
        return round(car_inco_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge integration_contract invariants and gap_ratio bounds [9.0, 51.0]."""
        car_inco_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_inco_pathwa_issues.append("CAR-inco-02: missing pathway_edge_id")
        if self.gap_ratio_inco < 9.0 or self.gap_ratio_inco > 51.0:
            car_inco_pathwa_issues.append(f"CAR-inco-02: gap_ratio={self.gap_ratio_inco} outside [9.0, 51.0]")
        if self.career_inco_stage not in CAR_INTEGRATION_CONTRACT_STATES:
            car_inco_pathwa_issues.append(f"CAR-inco-02: invalid stage {self.career_inco_stage}")
        return len(car_inco_pathwa_issues) == 0, car_inco_pathwa_issues


class CareerIntegrationContractPathwayEdgeProcessor:
    """API Integration Contract processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 51
    CAR_PATHWAY_EDGE_FACTOR = 1.34

    def __init__(self):
        self._car_inco_pathwa_registry: Dict[str, CareerIntegrationContractPathwayEdgeRecord] = {}
        self._car_inco_pathwa_audit: List[str] = []

    def upsert_pathway_edge_inco(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerIntegrationContractPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in integration_contract."""
        car_inco_pathwa_rec = CareerIntegrationContractPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_inco_stage=stage,
            gap_ratio_inco=float(value),
        )
        self._car_inco_pathwa_registry[rec_id] = car_inco_pathwa_rec
        self._car_inco_pathwa_audit.append(f"CAR:inco:PathwayEdge:{rec_id}={value:.2f}")
        return car_inco_pathwa_rec

    def evaluate_pathway_edge_cohort(self, car_inco_pathwa_samples: List[float]) -> Dict[str, Any]:
        """Compute PathwayEdge cohort dispersion and z-score outlier count."""
        if not car_inco_pathwa_samples:
            return {"entity": "PathwayEdge", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        car_inco_pathwa_scaled = [round((v * self.CAR_PATHWAY_EDGE_FACTOR) + 0.7, 4) for v in car_inco_pathwa_samples]
        car_inco_pathwa_n = len(car_inco_pathwa_scaled)
        car_inco_pathwa_mean = sum(car_inco_pathwa_scaled) / float(car_inco_pathwa_n)
        car_inco_pathwa_var = sum((x - car_inco_pathwa_mean) ** 2 for x in car_inco_pathwa_scaled) / float(car_inco_pathwa_n)
        car_inco_pathwa_std = math.sqrt(car_inco_pathwa_var) or 1e-6
        car_inco_pathwa_outliers = sum(1 for x in car_inco_pathwa_scaled if abs(x - car_inco_pathwa_mean) > 2.0 * car_inco_pathwa_std)
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "count": car_inco_pathwa_n,
            "mean": round(car_inco_pathwa_mean, 4),
            "std_dev": round(car_inco_pathwa_std, 4),
            "outliers": car_inco_pathwa_outliers,
        }

    def filter_pathway_edge_above_inco(self, min_gap_ratio: float = 12.5) -> List[CareerIntegrationContractPathwayEdgeRecord]:
        """Return PathwayEdge records in integration_contract where gap_ratio_inco >= threshold."""
        return [r for r in self._car_inco_pathwa_registry.values() if r.gap_ratio_inco >= min_gap_ratio]

    def export_pathway_edge_snapshot_inco(self) -> str:
        """Serialize PathwayEdge integration_contract registry state as JSON snapshot."""
        car_inco_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_inco_stage,
                "gap_ratio": r.gap_ratio_inco,
                "score": r.compute_pathway_edge_score_inco(),
            }
            for r in self._car_inco_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "integration_contract", "entity": "PathwayEdge", "rows": car_inco_pathwa_rows}, indent=2)

@dataclass
class CareerIntegrationContractVacancyMatchRecord:
    """API Integration Contract record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_inco_stage: str = "ENDORSED"
    salary_band_inco: float = 24.4
    car_inco_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "inco", "vacancy_match"])
    car_inco_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_inco(self, weight: float = 1.51) -> float:
        """Evaluate inco weighted salary_band score for VacancyMatch."""
        car_inco_vacanc_raw = (self.salary_band_inco * weight) + 4.4
        car_inco_vacanc_clamped = max(20.0, min(80.0, car_inco_vacanc_raw))
        return round(car_inco_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch integration_contract invariants and salary_band bounds [20.0, 80.0]."""
        car_inco_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_inco_vacanc_issues.append("CAR-inco-03: missing vacancy_match_id")
        if self.salary_band_inco < 20.0 or self.salary_band_inco > 80.0:
            car_inco_vacanc_issues.append(f"CAR-inco-03: salary_band={self.salary_band_inco} outside [20.0, 80.0]")
        if self.career_inco_stage not in CAR_INTEGRATION_CONTRACT_STATES:
            car_inco_vacanc_issues.append(f"CAR-inco-03: invalid stage {self.career_inco_stage}")
        return len(car_inco_vacanc_issues) == 0, car_inco_vacanc_issues


class CareerIntegrationContractVacancyMatchProcessor:
    """API Integration Contract processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 80
    CAR_VACANCY_MATCH_FACTOR = 1.51

    def __init__(self):
        self._car_inco_vacanc_registry: Dict[str, CareerIntegrationContractVacancyMatchRecord] = {}
        self._car_inco_vacanc_audit: List[str] = []

    def upsert_vacancy_match_inco(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerIntegrationContractVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in integration_contract."""
        car_inco_vacanc_rec = CareerIntegrationContractVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_inco_stage=stage,
            salary_band_inco=float(value),
        )
        self._car_inco_vacanc_registry[rec_id] = car_inco_vacanc_rec
        self._car_inco_vacanc_audit.append(f"CAR:inco:VacancyMatch:{rec_id}={value:.2f}")
        return car_inco_vacanc_rec

    def smooth_vacancy_match_series(self, car_inco_vacanc_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over VacancyMatch salary_band time series."""
        if not car_inco_vacanc_series:
            return {"entity": "VacancyMatch", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        car_inco_vacanc_ema = car_inco_vacanc_series[0] * self.CAR_VACANCY_MATCH_FACTOR
        car_inco_vacanc_prev = car_inco_vacanc_ema
        for car_inco_vacanc_pt in car_inco_vacanc_series[1:]:
            car_inco_vacanc_prev = car_inco_vacanc_ema
            car_inco_vacanc_adj = (car_inco_vacanc_pt * self.CAR_VACANCY_MATCH_FACTOR) + 4.4
            car_inco_vacanc_ema = (alpha * car_inco_vacanc_adj) + ((1.0 - alpha) * car_inco_vacanc_ema)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "ema": round(car_inco_vacanc_ema, 4),
            "slope": round(car_inco_vacanc_ema - car_inco_vacanc_prev, 4),
        }

    def filter_vacancy_match_above_inco(self, min_salary_band: float = 27.0) -> List[CareerIntegrationContractVacancyMatchRecord]:
        """Return VacancyMatch records in integration_contract where salary_band_inco >= threshold."""
        return [r for r in self._car_inco_vacanc_registry.values() if r.salary_band_inco >= min_salary_band]

    def export_vacancy_match_snapshot_inco(self) -> str:
        """Serialize VacancyMatch integration_contract registry state as JSON snapshot."""
        car_inco_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_inco_stage,
                "salary_band": r.salary_band_inco,
                "score": r.compute_vacancy_match_score_inco(),
            }
            for r in self._car_inco_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "integration_contract", "entity": "VacancyMatch", "rows": car_inco_vacanc_rows}, indent=2)

@dataclass
class CareerIntegrationContractResumeKeywordRecord:
    """API Integration Contract record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_inco_stage: str = "PLACED"
    pathway_cost_inco: float = 9.4
    car_inco_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "inco", "resume_keyword"])
    car_inco_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_inco(self, weight: float = 1.68) -> float:
        """Evaluate inco weighted pathway_cost score for ResumeKeyword."""
        car_inco_resume_raw = (self.pathway_cost_inco * weight) + 3.4
        car_inco_resume_clamped = max(6.0, min(109.0, car_inco_resume_raw))
        return round(car_inco_resume_clamped, 4)

    def validate_resume_keyword_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword integration_contract invariants and pathway_cost bounds [6.0, 109.0]."""
        car_inco_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_inco_resume_issues.append("CAR-inco-04: missing resume_keyword_id")
        if self.pathway_cost_inco < 6.0 or self.pathway_cost_inco > 109.0:
            car_inco_resume_issues.append(f"CAR-inco-04: pathway_cost={self.pathway_cost_inco} outside [6.0, 109.0]")
        if self.career_inco_stage not in CAR_INTEGRATION_CONTRACT_STATES:
            car_inco_resume_issues.append(f"CAR-inco-04: invalid stage {self.career_inco_stage}")
        return len(car_inco_resume_issues) == 0, car_inco_resume_issues


class CareerIntegrationContractResumeKeywordProcessor:
    """API Integration Contract processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 109
    CAR_RESUME_KEYWORD_FACTOR = 1.68

    def __init__(self):
        self._car_inco_resume_registry: Dict[str, CareerIntegrationContractResumeKeywordRecord] = {}
        self._car_inco_resume_audit: List[str] = []

    def upsert_resume_keyword_inco(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerIntegrationContractResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in integration_contract."""
        car_inco_resume_rec = CareerIntegrationContractResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_inco_stage=stage,
            pathway_cost_inco=float(value),
        )
        self._car_inco_resume_registry[rec_id] = car_inco_resume_rec
        self._car_inco_resume_audit.append(f"CAR:inco:ResumeKeyword:{rec_id}={value:.2f}")
        return car_inco_resume_rec

    def quantiles_resume_keyword_band(self, car_inco_resume_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ResumeKeyword pathway_cost."""
        if not car_inco_resume_values:
            return {"entity": "ResumeKeyword", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_inco_resume_sorted = sorted(round(v * self.CAR_RESUME_KEYWORD_FACTOR + 3.4, 4) for v in car_inco_resume_values)
        car_inco_resume_k = len(car_inco_resume_sorted) - 1
        car_inco_resume_p25 = car_inco_resume_sorted[int(0.25 * car_inco_resume_k)]
        car_inco_resume_p50 = car_inco_resume_sorted[int(0.50 * car_inco_resume_k)]
        car_inco_resume_p90 = car_inco_resume_sorted[int(0.90 * car_inco_resume_k)]
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "p25": car_inco_resume_p25,
            "p50": car_inco_resume_p50,
            "p90": car_inco_resume_p90,
        }

    def filter_resume_keyword_above_inco(self, min_pathway_cost: float = 16.5) -> List[CareerIntegrationContractResumeKeywordRecord]:
        """Return ResumeKeyword records in integration_contract where pathway_cost_inco >= threshold."""
        return [r for r in self._car_inco_resume_registry.values() if r.pathway_cost_inco >= min_pathway_cost]

    def export_resume_keyword_snapshot_inco(self) -> str:
        """Serialize ResumeKeyword integration_contract registry state as JSON snapshot."""
        car_inco_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_inco_stage,
                "pathway_cost": r.pathway_cost_inco,
                "score": r.compute_resume_keyword_score_inco(),
            }
            for r in self._car_inco_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "integration_contract", "entity": "ResumeKeyword", "rows": car_inco_resume_rows}, indent=2)

@dataclass
class CareerIntegrationContractAdvisorTargetRecord:
    """API Integration Contract record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_inco_stage: str = "DISCOVERED"
    match_index_inco: float = 19.4
    car_inco_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "inco", "advisor_target"])
    car_inco_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_inco(self, weight: float = 1.0) -> float:
        """Evaluate inco weighted match_index score for AdvisorTarget."""
        car_inco_adviso_raw = (self.match_index_inco * weight) + 2.4
        car_inco_adviso_clamped = max(17.0, min(138.0, car_inco_adviso_raw))
        return round(car_inco_adviso_clamped, 4)

    def validate_advisor_target_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget integration_contract invariants and match_index bounds [17.0, 138.0]."""
        car_inco_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_inco_adviso_issues.append("CAR-inco-05: missing advisor_target_id")
        if self.match_index_inco < 17.0 or self.match_index_inco > 138.0:
            car_inco_adviso_issues.append(f"CAR-inco-05: match_index={self.match_index_inco} outside [17.0, 138.0]")
        if self.career_inco_stage not in CAR_INTEGRATION_CONTRACT_STATES:
            car_inco_adviso_issues.append(f"CAR-inco-05: invalid stage {self.career_inco_stage}")
        return len(car_inco_adviso_issues) == 0, car_inco_adviso_issues


class CareerIntegrationContractAdvisorTargetProcessor:
    """API Integration Contract processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 138
    CAR_ADVISOR_TARGET_FACTOR = 1.0

    def __init__(self):
        self._car_inco_adviso_registry: Dict[str, CareerIntegrationContractAdvisorTargetRecord] = {}
        self._car_inco_adviso_audit: List[str] = []

    def upsert_advisor_target_inco(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerIntegrationContractAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in integration_contract."""
        car_inco_adviso_rec = CareerIntegrationContractAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_inco_stage=stage,
            match_index_inco=float(value),
        )
        self._car_inco_adviso_registry[rec_id] = car_inco_adviso_rec
        self._car_inco_adviso_audit.append(f"CAR:inco:AdvisorTarget:{rec_id}={value:.2f}")
        return car_inco_adviso_rec

    def audit_advisor_target_drift(self, car_inco_adviso_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdvisorTarget threshold drift and integrity digest."""
        car_inco_adviso_breaches = [x for x in car_inco_adviso_obs if x < 17.0 or x > 138.0]
        car_inco_adviso_digest_src = f"CAR:inco:AdvisorTarget:{len(car_inco_adviso_obs)}:{len(car_inco_adviso_breaches)}"
        car_inco_adviso_digest = hashlib.sha256(car_inco_adviso_digest_src.encode("utf-8")).hexdigest()[:16]
        car_inco_adviso_ratio = round(len(car_inco_adviso_breaches) / float(len(car_inco_adviso_obs)), 4) if car_inco_adviso_obs else 0.0
        return {
            "entity": "AdvisorTarget",
            "total": len(car_inco_adviso_obs),
            "breaches": len(car_inco_adviso_breaches),
            "breach_ratio": car_inco_adviso_ratio,
            "digest": car_inco_adviso_digest,
        }

    def filter_advisor_target_above_inco(self, min_match_index: float = 31.0) -> List[CareerIntegrationContractAdvisorTargetRecord]:
        """Return AdvisorTarget records in integration_contract where match_index_inco >= threshold."""
        return [r for r in self._car_inco_adviso_registry.values() if r.match_index_inco >= min_match_index]

    def export_advisor_target_snapshot_inco(self) -> str:
        """Serialize AdvisorTarget integration_contract registry state as JSON snapshot."""
        car_inco_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_inco_stage,
                "match_index": r.match_index_inco,
                "score": r.compute_advisor_target_score_inco(),
            }
            for r in self._car_inco_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "integration_contract", "entity": "AdvisorTarget", "rows": car_inco_adviso_rows}, indent=2)

@dataclass
class CareerIntegrationContractRoleReadinessRecord:
    """API Integration Contract record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_inco_stage: str = "MATCHED"
    gap_ratio_inco: float = 4.4
    car_inco_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "inco", "role_readiness"])
    car_inco_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_inco(self, weight: float = 1.17) -> float:
        """Evaluate inco weighted gap_ratio score for RoleReadiness."""
        car_inco_role_r_raw = (self.gap_ratio_inco * weight) + 1.4
        car_inco_role_r_clamped = max(3.0, min(167.0, car_inco_role_r_raw))
        return round(car_inco_role_r_clamped, 4)

    def validate_role_readiness_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness integration_contract invariants and gap_ratio bounds [3.0, 167.0]."""
        car_inco_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_inco_role_r_issues.append("CAR-inco-06: missing role_readiness_id")
        if self.gap_ratio_inco < 3.0 or self.gap_ratio_inco > 167.0:
            car_inco_role_r_issues.append(f"CAR-inco-06: gap_ratio={self.gap_ratio_inco} outside [3.0, 167.0]")
        if self.career_inco_stage not in CAR_INTEGRATION_CONTRACT_STATES:
            car_inco_role_r_issues.append(f"CAR-inco-06: invalid stage {self.career_inco_stage}")
        return len(car_inco_role_r_issues) == 0, car_inco_role_r_issues


class CareerIntegrationContractRoleReadinessProcessor:
    """API Integration Contract processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 167
    CAR_ROLE_READINESS_FACTOR = 1.17

    def __init__(self):
        self._car_inco_role_r_registry: Dict[str, CareerIntegrationContractRoleReadinessRecord] = {}
        self._car_inco_role_r_audit: List[str] = []

    def upsert_role_readiness_inco(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerIntegrationContractRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in integration_contract."""
        car_inco_role_r_rec = CareerIntegrationContractRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_inco_stage=stage,
            gap_ratio_inco=float(value),
        )
        self._car_inco_role_r_registry[rec_id] = car_inco_role_r_rec
        self._car_inco_role_r_audit.append(f"CAR:inco:RoleReadiness:{rec_id}={value:.2f}")
        return car_inco_role_r_rec

    def entropy_role_readiness_buckets(self, car_inco_role_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleReadiness."""
        if not car_inco_role_r_points:
            return {"entity": "RoleReadiness", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        car_inco_role_r_lo, car_inco_role_r_hi = min(car_inco_role_r_points), max(car_inco_role_r_points)
        car_inco_role_r_span = (car_inco_role_r_hi - car_inco_role_r_lo) or 1.0
        car_inco_role_r_hist = [0] * bins
        for car_inco_role_r_p in car_inco_role_r_points:
            car_inco_role_r_bi = min(bins - 1, int(((car_inco_role_r_p - car_inco_role_r_lo) / car_inco_role_r_span) * bins))
            car_inco_role_r_hist[car_inco_role_r_bi] += 1
        car_inco_role_r_tot = float(len(car_inco_role_r_points))
        car_inco_role_r_ent = -sum((c / car_inco_role_r_tot) * math.log2(c / car_inco_role_r_tot) for c in car_inco_role_r_hist if c > 0)
        return {
            "entity": "RoleReadiness",
            "bins": car_inco_role_r_hist,
            "entropy": round(car_inco_role_r_ent, 4),
        }

    def filter_role_readiness_above_inco(self, min_gap_ratio: float = 20.5) -> List[CareerIntegrationContractRoleReadinessRecord]:
        """Return RoleReadiness records in integration_contract where gap_ratio_inco >= threshold."""
        return [r for r in self._car_inco_role_r_registry.values() if r.gap_ratio_inco >= min_gap_ratio]

    def export_role_readiness_snapshot_inco(self) -> str:
        """Serialize RoleReadiness integration_contract registry state as JSON snapshot."""
        car_inco_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_inco_stage,
                "gap_ratio": r.gap_ratio_inco,
                "score": r.compute_role_readiness_score_inco(),
            }
            for r in self._car_inco_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "integration_contract", "entity": "RoleReadiness", "rows": car_inco_role_r_rows}, indent=2)
