"""Enterprise LMS Career: Business Intelligence Data Connector.

Domain Code: CAR | Module: career.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_BI_CONNECTOR_VERSION = "2.6.5"
CAR_BI_CONNECTOR_SEED = 265
CAR_BI_CONNECTOR_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_BI_CONNECTOR_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerBiConnectorDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.4
    gap_ratio: float = 2.25
    salary_band: float = 95.0
    pathway_cost: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["career", "car", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_bi_connector_265"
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

class CareerBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Career (CAR)."""

    def __init__(self, capacity: int = 365):
        self.capacity = capacity
        self._career_bi_connector_items: Dict[str, CareerBiConnectorDescriptor] = {}
        self._career_bi_connector_events: List[str] = []

    def register_skill_profile_car(self, item: CareerBiConnectorDescriptor) -> CareerBiConnectorDescriptor:
        """Register SkillProfile descriptor inside Career bi_connector."""
        uid = item.career_uid
        self._career_bi_connector_items[uid] = item
        self._career_bi_connector_events.append(f"CAR:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_bi_connector_items.values())
        if not items:
            return {"domain": "career", "archetype": "bi_connector", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "bi_connector",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerBiConnectorSkillProfileRecord:
    """Business Intelligence Data Connector record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_bico_stage: str = "DISCOVERED"
    match_index_bico: float = 20.3
    car_bico_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "bico", "skill_profile"])
    car_bico_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_bico(self, weight: float = 1.1) -> float:
        """Evaluate bico weighted match_index score for SkillProfile."""
        car_bico_skill__raw = (self.match_index_bico * weight) + 4.3
        car_bico_skill__clamped = max(16.0, min(165.0, car_bico_skill__raw))
        return round(car_bico_skill__clamped, 4)

    def validate_skill_profile_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile bi_connector invariants and match_index bounds [16.0, 165.0]."""
        car_bico_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_bico_skill__issues.append("CAR-bico-01: missing skill_profile_id")
        if self.match_index_bico < 16.0 or self.match_index_bico > 165.0:
            car_bico_skill__issues.append(f"CAR-bico-01: match_index={self.match_index_bico} outside [16.0, 165.0]")
        if self.career_bico_stage not in CAR_BI_CONNECTOR_STATES:
            car_bico_skill__issues.append(f"CAR-bico-01: invalid stage {self.career_bico_stage}")
        return len(car_bico_skill__issues) == 0, car_bico_skill__issues


class CareerBiConnectorSkillProfileProcessor:
    """Business Intelligence Data Connector processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 165
    CAR_SKILL_PROFILE_FACTOR = 1.1

    def __init__(self):
        self._car_bico_skill__registry: Dict[str, CareerBiConnectorSkillProfileRecord] = {}
        self._car_bico_skill__audit: List[str] = []

    def upsert_skill_profile_bico(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerBiConnectorSkillProfileRecord:
        """Create or update SkillProfile record with match_index in bi_connector."""
        car_bico_skill__rec = CareerBiConnectorSkillProfileRecord(
            skill_profile_id=rec_id,
            career_bico_stage=stage,
            match_index_bico=float(value),
        )
        self._car_bico_skill__registry[rec_id] = car_bico_skill__rec
        self._car_bico_skill__audit.append(f"CAR:bico:SkillProfile:{rec_id}={value:.2f}")
        return car_bico_skill__rec

    def audit_skill_profile_drift(self, car_bico_skill__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SkillProfile threshold drift and integrity digest."""
        car_bico_skill__breaches = [x for x in car_bico_skill__obs if x < 16.0 or x > 165.0]
        car_bico_skill__digest_src = f"CAR:bico:SkillProfile:{len(car_bico_skill__obs)}:{len(car_bico_skill__breaches)}"
        car_bico_skill__digest = hashlib.sha256(car_bico_skill__digest_src.encode("utf-8")).hexdigest()[:16]
        car_bico_skill__ratio = round(len(car_bico_skill__breaches) / float(len(car_bico_skill__obs)), 4) if car_bico_skill__obs else 0.0
        return {
            "entity": "SkillProfile",
            "total": len(car_bico_skill__obs),
            "breaches": len(car_bico_skill__breaches),
            "breach_ratio": car_bico_skill__ratio,
            "digest": car_bico_skill__digest,
        }

    def filter_skill_profile_above_bico(self, min_match_index: float = 16.0) -> List[CareerBiConnectorSkillProfileRecord]:
        """Return SkillProfile records in bi_connector where match_index_bico >= threshold."""
        return [r for r in self._car_bico_skill__registry.values() if r.match_index_bico >= min_match_index]

    def export_skill_profile_snapshot_bico(self) -> str:
        """Serialize SkillProfile bi_connector registry state as JSON snapshot."""
        car_bico_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_bico_stage,
                "match_index": r.match_index_bico,
                "score": r.compute_skill_profile_score_bico(),
            }
            for r in self._car_bico_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "bi_connector", "entity": "SkillProfile", "rows": car_bico_skill__rows}, indent=2)

@dataclass
class CareerBiConnectorPathwayEdgeRecord:
    """Business Intelligence Data Connector record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_bico_stage: str = "MATCHED"
    gap_ratio_bico: float = 4.6
    car_bico_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "bico", "pathway_edge"])
    car_bico_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_bico(self, weight: float = 1.27) -> float:
        """Evaluate bico weighted gap_ratio score for PathwayEdge."""
        car_bico_pathwa_raw = (self.gap_ratio_bico * weight) + 2.6
        car_bico_pathwa_clamped = max(2.0, min(194.0, car_bico_pathwa_raw))
        return round(car_bico_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge bi_connector invariants and gap_ratio bounds [2.0, 194.0]."""
        car_bico_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_bico_pathwa_issues.append("CAR-bico-02: missing pathway_edge_id")
        if self.gap_ratio_bico < 2.0 or self.gap_ratio_bico > 194.0:
            car_bico_pathwa_issues.append(f"CAR-bico-02: gap_ratio={self.gap_ratio_bico} outside [2.0, 194.0]")
        if self.career_bico_stage not in CAR_BI_CONNECTOR_STATES:
            car_bico_pathwa_issues.append(f"CAR-bico-02: invalid stage {self.career_bico_stage}")
        return len(car_bico_pathwa_issues) == 0, car_bico_pathwa_issues


class CareerBiConnectorPathwayEdgeProcessor:
    """Business Intelligence Data Connector processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 194
    CAR_PATHWAY_EDGE_FACTOR = 1.27

    def __init__(self):
        self._car_bico_pathwa_registry: Dict[str, CareerBiConnectorPathwayEdgeRecord] = {}
        self._car_bico_pathwa_audit: List[str] = []

    def upsert_pathway_edge_bico(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerBiConnectorPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in bi_connector."""
        car_bico_pathwa_rec = CareerBiConnectorPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_bico_stage=stage,
            gap_ratio_bico=float(value),
        )
        self._car_bico_pathwa_registry[rec_id] = car_bico_pathwa_rec
        self._car_bico_pathwa_audit.append(f"CAR:bico:PathwayEdge:{rec_id}={value:.2f}")
        return car_bico_pathwa_rec

    def entropy_pathway_edge_buckets(self, car_bico_pathwa_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PathwayEdge."""
        if not car_bico_pathwa_points:
            return {"entity": "PathwayEdge", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        car_bico_pathwa_lo, car_bico_pathwa_hi = min(car_bico_pathwa_points), max(car_bico_pathwa_points)
        car_bico_pathwa_span = (car_bico_pathwa_hi - car_bico_pathwa_lo) or 1.0
        car_bico_pathwa_hist = [0] * bins
        for car_bico_pathwa_p in car_bico_pathwa_points:
            car_bico_pathwa_bi = min(bins - 1, int(((car_bico_pathwa_p - car_bico_pathwa_lo) / car_bico_pathwa_span) * bins))
            car_bico_pathwa_hist[car_bico_pathwa_bi] += 1
        car_bico_pathwa_tot = float(len(car_bico_pathwa_points))
        car_bico_pathwa_ent = -sum((c / car_bico_pathwa_tot) * math.log2(c / car_bico_pathwa_tot) for c in car_bico_pathwa_hist if c > 0)
        return {
            "entity": "PathwayEdge",
            "bins": car_bico_pathwa_hist,
            "entropy": round(car_bico_pathwa_ent, 4),
        }

    def filter_pathway_edge_above_bico(self, min_gap_ratio: float = 5.5) -> List[CareerBiConnectorPathwayEdgeRecord]:
        """Return PathwayEdge records in bi_connector where gap_ratio_bico >= threshold."""
        return [r for r in self._car_bico_pathwa_registry.values() if r.gap_ratio_bico >= min_gap_ratio]

    def export_pathway_edge_snapshot_bico(self) -> str:
        """Serialize PathwayEdge bi_connector registry state as JSON snapshot."""
        car_bico_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_bico_stage,
                "gap_ratio": r.gap_ratio_bico,
                "score": r.compute_pathway_edge_score_bico(),
            }
            for r in self._car_bico_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "bi_connector", "entity": "PathwayEdge", "rows": car_bico_pathwa_rows}, indent=2)

@dataclass
class CareerBiConnectorVacancyMatchRecord:
    """Business Intelligence Data Connector record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_bico_stage: str = "ENDORSED"
    salary_band_bico: float = 13.9
    car_bico_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "bico", "vacancy_match"])
    car_bico_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_bico(self, weight: float = 1.44) -> float:
        """Evaluate bico weighted salary_band score for VacancyMatch."""
        car_bico_vacanc_raw = (self.salary_band_bico * weight) + 0.9
        car_bico_vacanc_clamped = max(13.0, min(73.0, car_bico_vacanc_raw))
        return round(car_bico_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch bi_connector invariants and salary_band bounds [13.0, 73.0]."""
        car_bico_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_bico_vacanc_issues.append("CAR-bico-03: missing vacancy_match_id")
        if self.salary_band_bico < 13.0 or self.salary_band_bico > 73.0:
            car_bico_vacanc_issues.append(f"CAR-bico-03: salary_band={self.salary_band_bico} outside [13.0, 73.0]")
        if self.career_bico_stage not in CAR_BI_CONNECTOR_STATES:
            car_bico_vacanc_issues.append(f"CAR-bico-03: invalid stage {self.career_bico_stage}")
        return len(car_bico_vacanc_issues) == 0, car_bico_vacanc_issues


class CareerBiConnectorVacancyMatchProcessor:
    """Business Intelligence Data Connector processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 73
    CAR_VACANCY_MATCH_FACTOR = 1.44

    def __init__(self):
        self._car_bico_vacanc_registry: Dict[str, CareerBiConnectorVacancyMatchRecord] = {}
        self._car_bico_vacanc_audit: List[str] = []

    def upsert_vacancy_match_bico(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerBiConnectorVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in bi_connector."""
        car_bico_vacanc_rec = CareerBiConnectorVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_bico_stage=stage,
            salary_band_bico=float(value),
        )
        self._car_bico_vacanc_registry[rec_id] = car_bico_vacanc_rec
        self._car_bico_vacanc_audit.append(f"CAR:bico:VacancyMatch:{rec_id}={value:.2f}")
        return car_bico_vacanc_rec

    def evaluate_vacancy_match_cohort(self, car_bico_vacanc_samples: List[float]) -> Dict[str, Any]:
        """Compute VacancyMatch cohort dispersion and z-score outlier count."""
        if not car_bico_vacanc_samples:
            return {"entity": "VacancyMatch", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        car_bico_vacanc_scaled = [round((v * self.CAR_VACANCY_MATCH_FACTOR) + 0.9, 4) for v in car_bico_vacanc_samples]
        car_bico_vacanc_n = len(car_bico_vacanc_scaled)
        car_bico_vacanc_mean = sum(car_bico_vacanc_scaled) / float(car_bico_vacanc_n)
        car_bico_vacanc_var = sum((x - car_bico_vacanc_mean) ** 2 for x in car_bico_vacanc_scaled) / float(car_bico_vacanc_n)
        car_bico_vacanc_std = math.sqrt(car_bico_vacanc_var) or 1e-6
        car_bico_vacanc_outliers = sum(1 for x in car_bico_vacanc_scaled if abs(x - car_bico_vacanc_mean) > 2.0 * car_bico_vacanc_std)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "count": car_bico_vacanc_n,
            "mean": round(car_bico_vacanc_mean, 4),
            "std_dev": round(car_bico_vacanc_std, 4),
            "outliers": car_bico_vacanc_outliers,
        }

    def filter_vacancy_match_above_bico(self, min_salary_band: float = 20.0) -> List[CareerBiConnectorVacancyMatchRecord]:
        """Return VacancyMatch records in bi_connector where salary_band_bico >= threshold."""
        return [r for r in self._car_bico_vacanc_registry.values() if r.salary_band_bico >= min_salary_band]

    def export_vacancy_match_snapshot_bico(self) -> str:
        """Serialize VacancyMatch bi_connector registry state as JSON snapshot."""
        car_bico_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_bico_stage,
                "salary_band": r.salary_band_bico,
                "score": r.compute_vacancy_match_score_bico(),
            }
            for r in self._car_bico_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "bi_connector", "entity": "VacancyMatch", "rows": car_bico_vacanc_rows}, indent=2)

@dataclass
class CareerBiConnectorResumeKeywordRecord:
    """Business Intelligence Data Connector record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_bico_stage: str = "PLACED"
    pathway_cost_bico: float = 27.9
    car_bico_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "bico", "resume_keyword"])
    car_bico_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_bico(self, weight: float = 1.61) -> float:
        """Evaluate bico weighted pathway_cost score for ResumeKeyword."""
        car_bico_resume_raw = (self.pathway_cost_bico * weight) + 3.9
        car_bico_resume_clamped = max(24.0, min(102.0, car_bico_resume_raw))
        return round(car_bico_resume_clamped, 4)

    def validate_resume_keyword_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword bi_connector invariants and pathway_cost bounds [24.0, 102.0]."""
        car_bico_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_bico_resume_issues.append("CAR-bico-04: missing resume_keyword_id")
        if self.pathway_cost_bico < 24.0 or self.pathway_cost_bico > 102.0:
            car_bico_resume_issues.append(f"CAR-bico-04: pathway_cost={self.pathway_cost_bico} outside [24.0, 102.0]")
        if self.career_bico_stage not in CAR_BI_CONNECTOR_STATES:
            car_bico_resume_issues.append(f"CAR-bico-04: invalid stage {self.career_bico_stage}")
        return len(car_bico_resume_issues) == 0, car_bico_resume_issues


class CareerBiConnectorResumeKeywordProcessor:
    """Business Intelligence Data Connector processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 102
    CAR_RESUME_KEYWORD_FACTOR = 1.61

    def __init__(self):
        self._car_bico_resume_registry: Dict[str, CareerBiConnectorResumeKeywordRecord] = {}
        self._car_bico_resume_audit: List[str] = []

    def upsert_resume_keyword_bico(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerBiConnectorResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in bi_connector."""
        car_bico_resume_rec = CareerBiConnectorResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_bico_stage=stage,
            pathway_cost_bico=float(value),
        )
        self._car_bico_resume_registry[rec_id] = car_bico_resume_rec
        self._car_bico_resume_audit.append(f"CAR:bico:ResumeKeyword:{rec_id}={value:.2f}")
        return car_bico_resume_rec

    def smooth_resume_keyword_series(self, car_bico_resume_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over ResumeKeyword pathway_cost time series."""
        if not car_bico_resume_series:
            return {"entity": "ResumeKeyword", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        car_bico_resume_ema = car_bico_resume_series[0] * self.CAR_RESUME_KEYWORD_FACTOR
        car_bico_resume_prev = car_bico_resume_ema
        for car_bico_resume_pt in car_bico_resume_series[1:]:
            car_bico_resume_prev = car_bico_resume_ema
            car_bico_resume_adj = (car_bico_resume_pt * self.CAR_RESUME_KEYWORD_FACTOR) + 3.9
            car_bico_resume_ema = (alpha * car_bico_resume_adj) + ((1.0 - alpha) * car_bico_resume_ema)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "ema": round(car_bico_resume_ema, 4),
            "slope": round(car_bico_resume_ema - car_bico_resume_prev, 4),
        }

    def filter_resume_keyword_above_bico(self, min_pathway_cost: float = 34.5) -> List[CareerBiConnectorResumeKeywordRecord]:
        """Return ResumeKeyword records in bi_connector where pathway_cost_bico >= threshold."""
        return [r for r in self._car_bico_resume_registry.values() if r.pathway_cost_bico >= min_pathway_cost]

    def export_resume_keyword_snapshot_bico(self) -> str:
        """Serialize ResumeKeyword bi_connector registry state as JSON snapshot."""
        car_bico_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_bico_stage,
                "pathway_cost": r.pathway_cost_bico,
                "score": r.compute_resume_keyword_score_bico(),
            }
            for r in self._car_bico_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "bi_connector", "entity": "ResumeKeyword", "rows": car_bico_resume_rows}, indent=2)

@dataclass
class CareerBiConnectorAdvisorTargetRecord:
    """Business Intelligence Data Connector record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_bico_stage: str = "DISCOVERED"
    match_index_bico: float = 12.2
    car_bico_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "bico", "advisor_target"])
    car_bico_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_bico(self, weight: float = 1.78) -> float:
        """Evaluate bico weighted match_index score for AdvisorTarget."""
        car_bico_adviso_raw = (self.match_index_bico * weight) + 2.2
        car_bico_adviso_clamped = max(10.0, min(131.0, car_bico_adviso_raw))
        return round(car_bico_adviso_clamped, 4)

    def validate_advisor_target_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget bi_connector invariants and match_index bounds [10.0, 131.0]."""
        car_bico_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_bico_adviso_issues.append("CAR-bico-05: missing advisor_target_id")
        if self.match_index_bico < 10.0 or self.match_index_bico > 131.0:
            car_bico_adviso_issues.append(f"CAR-bico-05: match_index={self.match_index_bico} outside [10.0, 131.0]")
        if self.career_bico_stage not in CAR_BI_CONNECTOR_STATES:
            car_bico_adviso_issues.append(f"CAR-bico-05: invalid stage {self.career_bico_stage}")
        return len(car_bico_adviso_issues) == 0, car_bico_adviso_issues


class CareerBiConnectorAdvisorTargetProcessor:
    """Business Intelligence Data Connector processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 131
    CAR_ADVISOR_TARGET_FACTOR = 1.78

    def __init__(self):
        self._car_bico_adviso_registry: Dict[str, CareerBiConnectorAdvisorTargetRecord] = {}
        self._car_bico_adviso_audit: List[str] = []

    def upsert_advisor_target_bico(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerBiConnectorAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in bi_connector."""
        car_bico_adviso_rec = CareerBiConnectorAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_bico_stage=stage,
            match_index_bico=float(value),
        )
        self._car_bico_adviso_registry[rec_id] = car_bico_adviso_rec
        self._car_bico_adviso_audit.append(f"CAR:bico:AdvisorTarget:{rec_id}={value:.2f}")
        return car_bico_adviso_rec

    def quantiles_advisor_target_band(self, car_bico_adviso_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdvisorTarget match_index."""
        if not car_bico_adviso_values:
            return {"entity": "AdvisorTarget", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_bico_adviso_sorted = sorted(round(v * self.CAR_ADVISOR_TARGET_FACTOR + 2.2, 4) for v in car_bico_adviso_values)
        car_bico_adviso_k = len(car_bico_adviso_sorted) - 1
        car_bico_adviso_p25 = car_bico_adviso_sorted[int(0.25 * car_bico_adviso_k)]
        car_bico_adviso_p50 = car_bico_adviso_sorted[int(0.50 * car_bico_adviso_k)]
        car_bico_adviso_p90 = car_bico_adviso_sorted[int(0.90 * car_bico_adviso_k)]
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "p25": car_bico_adviso_p25,
            "p50": car_bico_adviso_p50,
            "p90": car_bico_adviso_p90,
        }

    def filter_advisor_target_above_bico(self, min_match_index: float = 24.0) -> List[CareerBiConnectorAdvisorTargetRecord]:
        """Return AdvisorTarget records in bi_connector where match_index_bico >= threshold."""
        return [r for r in self._car_bico_adviso_registry.values() if r.match_index_bico >= min_match_index]

    def export_advisor_target_snapshot_bico(self) -> str:
        """Serialize AdvisorTarget bi_connector registry state as JSON snapshot."""
        car_bico_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_bico_stage,
                "match_index": r.match_index_bico,
                "score": r.compute_advisor_target_score_bico(),
            }
            for r in self._car_bico_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "bi_connector", "entity": "AdvisorTarget", "rows": car_bico_adviso_rows}, indent=2)

@dataclass
class CareerBiConnectorRoleReadinessRecord:
    """Business Intelligence Data Connector record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_bico_stage: str = "MATCHED"
    gap_ratio_bico: float = 21.5
    car_bico_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "bico", "role_readiness"])
    car_bico_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_bico(self, weight: float = 1.1) -> float:
        """Evaluate bico weighted gap_ratio score for RoleReadiness."""
        car_bico_role_r_raw = (self.gap_ratio_bico * weight) + 0.5
        car_bico_role_r_clamped = max(21.0, min(160.0, car_bico_role_r_raw))
        return round(car_bico_role_r_clamped, 4)

    def validate_role_readiness_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness bi_connector invariants and gap_ratio bounds [21.0, 160.0]."""
        car_bico_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_bico_role_r_issues.append("CAR-bico-06: missing role_readiness_id")
        if self.gap_ratio_bico < 21.0 or self.gap_ratio_bico > 160.0:
            car_bico_role_r_issues.append(f"CAR-bico-06: gap_ratio={self.gap_ratio_bico} outside [21.0, 160.0]")
        if self.career_bico_stage not in CAR_BI_CONNECTOR_STATES:
            car_bico_role_r_issues.append(f"CAR-bico-06: invalid stage {self.career_bico_stage}")
        return len(car_bico_role_r_issues) == 0, car_bico_role_r_issues


class CareerBiConnectorRoleReadinessProcessor:
    """Business Intelligence Data Connector processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 160
    CAR_ROLE_READINESS_FACTOR = 1.1

    def __init__(self):
        self._car_bico_role_r_registry: Dict[str, CareerBiConnectorRoleReadinessRecord] = {}
        self._car_bico_role_r_audit: List[str] = []

    def upsert_role_readiness_bico(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerBiConnectorRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in bi_connector."""
        car_bico_role_r_rec = CareerBiConnectorRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_bico_stage=stage,
            gap_ratio_bico=float(value),
        )
        self._car_bico_role_r_registry[rec_id] = car_bico_role_r_rec
        self._car_bico_role_r_audit.append(f"CAR:bico:RoleReadiness:{rec_id}={value:.2f}")
        return car_bico_role_r_rec

    def audit_role_readiness_drift(self, car_bico_role_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleReadiness threshold drift and integrity digest."""
        car_bico_role_r_breaches = [x for x in car_bico_role_r_obs if x < 21.0 or x > 160.0]
        car_bico_role_r_digest_src = f"CAR:bico:RoleReadiness:{len(car_bico_role_r_obs)}:{len(car_bico_role_r_breaches)}"
        car_bico_role_r_digest = hashlib.sha256(car_bico_role_r_digest_src.encode("utf-8")).hexdigest()[:16]
        car_bico_role_r_ratio = round(len(car_bico_role_r_breaches) / float(len(car_bico_role_r_obs)), 4) if car_bico_role_r_obs else 0.0
        return {
            "entity": "RoleReadiness",
            "total": len(car_bico_role_r_obs),
            "breaches": len(car_bico_role_r_breaches),
            "breach_ratio": car_bico_role_r_ratio,
            "digest": car_bico_role_r_digest,
        }

    def filter_role_readiness_above_bico(self, min_gap_ratio: float = 38.5) -> List[CareerBiConnectorRoleReadinessRecord]:
        """Return RoleReadiness records in bi_connector where gap_ratio_bico >= threshold."""
        return [r for r in self._car_bico_role_r_registry.values() if r.gap_ratio_bico >= min_gap_ratio]

    def export_role_readiness_snapshot_bico(self) -> str:
        """Serialize RoleReadiness bi_connector registry state as JSON snapshot."""
        car_bico_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_bico_stage,
                "gap_ratio": r.gap_ratio_bico,
                "score": r.compute_role_readiness_score_bico(),
            }
            for r in self._car_bico_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "bi_connector", "entity": "RoleReadiness", "rows": car_bico_role_r_rows}, indent=2)
