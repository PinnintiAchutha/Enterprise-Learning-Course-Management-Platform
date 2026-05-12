"""Enterprise LMS Career: Multi-Format Export Engine.

Domain Code: CAR | Module: career.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_EXPORT_ENGINE_VERSION = "2.6.0"
CAR_EXPORT_ENGINE_SEED = 230
CAR_EXPORT_ENGINE_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_EXPORT_ENGINE_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerExportEngineDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.55
    gap_ratio: float = 2.0
    salary_band: float = 60.0
    pathway_cost: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["career", "car", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_export_engine_230"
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

class CareerExportEngineService:
    """Specialized Multi-Format Export Engine controller for Career (CAR)."""

    def __init__(self, capacity: int = 330):
        self.capacity = capacity
        self._career_export_engine_items: Dict[str, CareerExportEngineDescriptor] = {}
        self._career_export_engine_events: List[str] = []

    def register_skill_profile_car(self, item: CareerExportEngineDescriptor) -> CareerExportEngineDescriptor:
        """Register SkillProfile descriptor inside Career export_engine."""
        uid = item.career_uid
        self._career_export_engine_items[uid] = item
        self._career_export_engine_events.append(f"CAR:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_export_engine_items.values())
        if not items:
            return {"domain": "career", "archetype": "export_engine", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "export_engine",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerExportEngineSkillProfileRecord:
    """Multi-Format Export Engine record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_exen_stage: str = "DISCOVERED"
    match_index_exen: float = 9.2
    car_exen_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "exen", "skill_profile"])
    car_exen_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_exen(self, weight: float = 1.6) -> float:
        """Evaluate exen weighted match_index score for SkillProfile."""
        car_exen_skill__raw = (self.match_index_exen * weight) + 3.2
        car_exen_skill__clamped = max(6.0, min(130.0, car_exen_skill__raw))
        return round(car_exen_skill__clamped, 4)

    def validate_skill_profile_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile export_engine invariants and match_index bounds [6.0, 130.0]."""
        car_exen_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_exen_skill__issues.append("CAR-exen-01: missing skill_profile_id")
        if self.match_index_exen < 6.0 or self.match_index_exen > 130.0:
            car_exen_skill__issues.append(f"CAR-exen-01: match_index={self.match_index_exen} outside [6.0, 130.0]")
        if self.career_exen_stage not in CAR_EXPORT_ENGINE_STATES:
            car_exen_skill__issues.append(f"CAR-exen-01: invalid stage {self.career_exen_stage}")
        return len(car_exen_skill__issues) == 0, car_exen_skill__issues


class CareerExportEngineSkillProfileProcessor:
    """Multi-Format Export Engine processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 130
    CAR_SKILL_PROFILE_FACTOR = 1.6

    def __init__(self):
        self._car_exen_skill__registry: Dict[str, CareerExportEngineSkillProfileRecord] = {}
        self._car_exen_skill__audit: List[str] = []

    def upsert_skill_profile_exen(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerExportEngineSkillProfileRecord:
        """Create or update SkillProfile record with match_index in export_engine."""
        car_exen_skill__rec = CareerExportEngineSkillProfileRecord(
            skill_profile_id=rec_id,
            career_exen_stage=stage,
            match_index_exen=float(value),
        )
        self._car_exen_skill__registry[rec_id] = car_exen_skill__rec
        self._car_exen_skill__audit.append(f"CAR:exen:SkillProfile:{rec_id}={value:.2f}")
        return car_exen_skill__rec

    def audit_skill_profile_drift(self, car_exen_skill__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SkillProfile threshold drift and integrity digest."""
        car_exen_skill__breaches = [x for x in car_exen_skill__obs if x < 6.0 or x > 130.0]
        car_exen_skill__digest_src = f"CAR:exen:SkillProfile:{len(car_exen_skill__obs)}:{len(car_exen_skill__breaches)}"
        car_exen_skill__digest = hashlib.sha256(car_exen_skill__digest_src.encode("utf-8")).hexdigest()[:16]
        car_exen_skill__ratio = round(len(car_exen_skill__breaches) / float(len(car_exen_skill__obs)), 4) if car_exen_skill__obs else 0.0
        return {
            "entity": "SkillProfile",
            "total": len(car_exen_skill__obs),
            "breaches": len(car_exen_skill__breaches),
            "breach_ratio": car_exen_skill__ratio,
            "digest": car_exen_skill__digest,
        }

    def filter_skill_profile_above_exen(self, min_match_index: float = 6.0) -> List[CareerExportEngineSkillProfileRecord]:
        """Return SkillProfile records in export_engine where match_index_exen >= threshold."""
        return [r for r in self._car_exen_skill__registry.values() if r.match_index_exen >= min_match_index]

    def export_skill_profile_snapshot_exen(self) -> str:
        """Serialize SkillProfile export_engine registry state as JSON snapshot."""
        car_exen_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_exen_stage,
                "match_index": r.match_index_exen,
                "score": r.compute_skill_profile_score_exen(),
            }
            for r in self._car_exen_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "export_engine", "entity": "SkillProfile", "rows": car_exen_skill__rows}, indent=2)

@dataclass
class CareerExportEnginePathwayEdgeRecord:
    """Multi-Format Export Engine record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_exen_stage: str = "MATCHED"
    gap_ratio_exen: float = 19.7
    car_exen_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "exen", "pathway_edge"])
    car_exen_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_exen(self, weight: float = 1.77) -> float:
        """Evaluate exen weighted gap_ratio score for PathwayEdge."""
        car_exen_pathwa_raw = (self.gap_ratio_exen * weight) + 2.7
        car_exen_pathwa_clamped = max(17.0, min(159.0, car_exen_pathwa_raw))
        return round(car_exen_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge export_engine invariants and gap_ratio bounds [17.0, 159.0]."""
        car_exen_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_exen_pathwa_issues.append("CAR-exen-02: missing pathway_edge_id")
        if self.gap_ratio_exen < 17.0 or self.gap_ratio_exen > 159.0:
            car_exen_pathwa_issues.append(f"CAR-exen-02: gap_ratio={self.gap_ratio_exen} outside [17.0, 159.0]")
        if self.career_exen_stage not in CAR_EXPORT_ENGINE_STATES:
            car_exen_pathwa_issues.append(f"CAR-exen-02: invalid stage {self.career_exen_stage}")
        return len(car_exen_pathwa_issues) == 0, car_exen_pathwa_issues


class CareerExportEnginePathwayEdgeProcessor:
    """Multi-Format Export Engine processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 159
    CAR_PATHWAY_EDGE_FACTOR = 1.77

    def __init__(self):
        self._car_exen_pathwa_registry: Dict[str, CareerExportEnginePathwayEdgeRecord] = {}
        self._car_exen_pathwa_audit: List[str] = []

    def upsert_pathway_edge_exen(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerExportEnginePathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in export_engine."""
        car_exen_pathwa_rec = CareerExportEnginePathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_exen_stage=stage,
            gap_ratio_exen=float(value),
        )
        self._car_exen_pathwa_registry[rec_id] = car_exen_pathwa_rec
        self._car_exen_pathwa_audit.append(f"CAR:exen:PathwayEdge:{rec_id}={value:.2f}")
        return car_exen_pathwa_rec

    def entropy_pathway_edge_buckets(self, car_exen_pathwa_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PathwayEdge."""
        if not car_exen_pathwa_points:
            return {"entity": "PathwayEdge", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        car_exen_pathwa_lo, car_exen_pathwa_hi = min(car_exen_pathwa_points), max(car_exen_pathwa_points)
        car_exen_pathwa_span = (car_exen_pathwa_hi - car_exen_pathwa_lo) or 1.0
        car_exen_pathwa_hist = [0] * bins
        for car_exen_pathwa_p in car_exen_pathwa_points:
            car_exen_pathwa_bi = min(bins - 1, int(((car_exen_pathwa_p - car_exen_pathwa_lo) / car_exen_pathwa_span) * bins))
            car_exen_pathwa_hist[car_exen_pathwa_bi] += 1
        car_exen_pathwa_tot = float(len(car_exen_pathwa_points))
        car_exen_pathwa_ent = -sum((c / car_exen_pathwa_tot) * math.log2(c / car_exen_pathwa_tot) for c in car_exen_pathwa_hist if c > 0)
        return {
            "entity": "PathwayEdge",
            "bins": car_exen_pathwa_hist,
            "entropy": round(car_exen_pathwa_ent, 4),
        }

    def filter_pathway_edge_above_exen(self, min_gap_ratio: float = 20.5) -> List[CareerExportEnginePathwayEdgeRecord]:
        """Return PathwayEdge records in export_engine where gap_ratio_exen >= threshold."""
        return [r for r in self._car_exen_pathwa_registry.values() if r.gap_ratio_exen >= min_gap_ratio]

    def export_pathway_edge_snapshot_exen(self) -> str:
        """Serialize PathwayEdge export_engine registry state as JSON snapshot."""
        car_exen_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_exen_stage,
                "gap_ratio": r.gap_ratio_exen,
                "score": r.compute_pathway_edge_score_exen(),
            }
            for r in self._car_exen_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "export_engine", "entity": "PathwayEdge", "rows": car_exen_pathwa_rows}, indent=2)

@dataclass
class CareerExportEngineVacancyMatchRecord:
    """Multi-Format Export Engine record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_exen_stage: str = "ENDORSED"
    salary_band_exen: float = 5.2
    car_exen_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "exen", "vacancy_match"])
    car_exen_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_exen(self, weight: float = 1.09) -> float:
        """Evaluate exen weighted salary_band score for VacancyMatch."""
        car_exen_vacanc_raw = (self.salary_band_exen * weight) + 2.2
        car_exen_vacanc_clamped = max(3.0, min(188.0, car_exen_vacanc_raw))
        return round(car_exen_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch export_engine invariants and salary_band bounds [3.0, 188.0]."""
        car_exen_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_exen_vacanc_issues.append("CAR-exen-03: missing vacancy_match_id")
        if self.salary_band_exen < 3.0 or self.salary_band_exen > 188.0:
            car_exen_vacanc_issues.append(f"CAR-exen-03: salary_band={self.salary_band_exen} outside [3.0, 188.0]")
        if self.career_exen_stage not in CAR_EXPORT_ENGINE_STATES:
            car_exen_vacanc_issues.append(f"CAR-exen-03: invalid stage {self.career_exen_stage}")
        return len(car_exen_vacanc_issues) == 0, car_exen_vacanc_issues


class CareerExportEngineVacancyMatchProcessor:
    """Multi-Format Export Engine processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 188
    CAR_VACANCY_MATCH_FACTOR = 1.09

    def __init__(self):
        self._car_exen_vacanc_registry: Dict[str, CareerExportEngineVacancyMatchRecord] = {}
        self._car_exen_vacanc_audit: List[str] = []

    def upsert_vacancy_match_exen(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerExportEngineVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in export_engine."""
        car_exen_vacanc_rec = CareerExportEngineVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_exen_stage=stage,
            salary_band_exen=float(value),
        )
        self._car_exen_vacanc_registry[rec_id] = car_exen_vacanc_rec
        self._car_exen_vacanc_audit.append(f"CAR:exen:VacancyMatch:{rec_id}={value:.2f}")
        return car_exen_vacanc_rec

    def evaluate_vacancy_match_cohort(self, car_exen_vacanc_samples: List[float]) -> Dict[str, Any]:
        """Compute VacancyMatch cohort dispersion and z-score outlier count."""
        if not car_exen_vacanc_samples:
            return {"entity": "VacancyMatch", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        car_exen_vacanc_scaled = [round((v * self.CAR_VACANCY_MATCH_FACTOR) + 2.2, 4) for v in car_exen_vacanc_samples]
        car_exen_vacanc_n = len(car_exen_vacanc_scaled)
        car_exen_vacanc_mean = sum(car_exen_vacanc_scaled) / float(car_exen_vacanc_n)
        car_exen_vacanc_var = sum((x - car_exen_vacanc_mean) ** 2 for x in car_exen_vacanc_scaled) / float(car_exen_vacanc_n)
        car_exen_vacanc_std = math.sqrt(car_exen_vacanc_var) or 1e-6
        car_exen_vacanc_outliers = sum(1 for x in car_exen_vacanc_scaled if abs(x - car_exen_vacanc_mean) > 2.0 * car_exen_vacanc_std)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "count": car_exen_vacanc_n,
            "mean": round(car_exen_vacanc_mean, 4),
            "std_dev": round(car_exen_vacanc_std, 4),
            "outliers": car_exen_vacanc_outliers,
        }

    def filter_vacancy_match_above_exen(self, min_salary_band: float = 10.0) -> List[CareerExportEngineVacancyMatchRecord]:
        """Return VacancyMatch records in export_engine where salary_band_exen >= threshold."""
        return [r for r in self._car_exen_vacanc_registry.values() if r.salary_band_exen >= min_salary_band]

    def export_vacancy_match_snapshot_exen(self) -> str:
        """Serialize VacancyMatch export_engine registry state as JSON snapshot."""
        car_exen_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_exen_stage,
                "salary_band": r.salary_band_exen,
                "score": r.compute_vacancy_match_score_exen(),
            }
            for r in self._car_exen_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "export_engine", "entity": "VacancyMatch", "rows": car_exen_vacanc_rows}, indent=2)

@dataclass
class CareerExportEngineResumeKeywordRecord:
    """Multi-Format Export Engine record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_exen_stage: str = "PLACED"
    pathway_cost_exen: float = 15.7
    car_exen_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "exen", "resume_keyword"])
    car_exen_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_exen(self, weight: float = 1.26) -> float:
        """Evaluate exen weighted pathway_cost score for ResumeKeyword."""
        car_exen_resume_raw = (self.pathway_cost_exen * weight) + 1.7
        car_exen_resume_clamped = max(14.0, min(67.0, car_exen_resume_raw))
        return round(car_exen_resume_clamped, 4)

    def validate_resume_keyword_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword export_engine invariants and pathway_cost bounds [14.0, 67.0]."""
        car_exen_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_exen_resume_issues.append("CAR-exen-04: missing resume_keyword_id")
        if self.pathway_cost_exen < 14.0 or self.pathway_cost_exen > 67.0:
            car_exen_resume_issues.append(f"CAR-exen-04: pathway_cost={self.pathway_cost_exen} outside [14.0, 67.0]")
        if self.career_exen_stage not in CAR_EXPORT_ENGINE_STATES:
            car_exen_resume_issues.append(f"CAR-exen-04: invalid stage {self.career_exen_stage}")
        return len(car_exen_resume_issues) == 0, car_exen_resume_issues


class CareerExportEngineResumeKeywordProcessor:
    """Multi-Format Export Engine processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 67
    CAR_RESUME_KEYWORD_FACTOR = 1.26

    def __init__(self):
        self._car_exen_resume_registry: Dict[str, CareerExportEngineResumeKeywordRecord] = {}
        self._car_exen_resume_audit: List[str] = []

    def upsert_resume_keyword_exen(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerExportEngineResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in export_engine."""
        car_exen_resume_rec = CareerExportEngineResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_exen_stage=stage,
            pathway_cost_exen=float(value),
        )
        self._car_exen_resume_registry[rec_id] = car_exen_resume_rec
        self._car_exen_resume_audit.append(f"CAR:exen:ResumeKeyword:{rec_id}={value:.2f}")
        return car_exen_resume_rec

    def smooth_resume_keyword_series(self, car_exen_resume_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over ResumeKeyword pathway_cost time series."""
        if not car_exen_resume_series:
            return {"entity": "ResumeKeyword", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        car_exen_resume_ema = car_exen_resume_series[0] * self.CAR_RESUME_KEYWORD_FACTOR
        car_exen_resume_prev = car_exen_resume_ema
        for car_exen_resume_pt in car_exen_resume_series[1:]:
            car_exen_resume_prev = car_exen_resume_ema
            car_exen_resume_adj = (car_exen_resume_pt * self.CAR_RESUME_KEYWORD_FACTOR) + 1.7
            car_exen_resume_ema = (alpha * car_exen_resume_adj) + ((1.0 - alpha) * car_exen_resume_ema)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "ema": round(car_exen_resume_ema, 4),
            "slope": round(car_exen_resume_ema - car_exen_resume_prev, 4),
        }

    def filter_resume_keyword_above_exen(self, min_pathway_cost: float = 24.5) -> List[CareerExportEngineResumeKeywordRecord]:
        """Return ResumeKeyword records in export_engine where pathway_cost_exen >= threshold."""
        return [r for r in self._car_exen_resume_registry.values() if r.pathway_cost_exen >= min_pathway_cost]

    def export_resume_keyword_snapshot_exen(self) -> str:
        """Serialize ResumeKeyword export_engine registry state as JSON snapshot."""
        car_exen_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_exen_stage,
                "pathway_cost": r.pathway_cost_exen,
                "score": r.compute_resume_keyword_score_exen(),
            }
            for r in self._car_exen_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "export_engine", "entity": "ResumeKeyword", "rows": car_exen_resume_rows}, indent=2)

@dataclass
class CareerExportEngineAdvisorTargetRecord:
    """Multi-Format Export Engine record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_exen_stage: str = "DISCOVERED"
    match_index_exen: float = 26.2
    car_exen_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "exen", "advisor_target"])
    car_exen_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_exen(self, weight: float = 1.43) -> float:
        """Evaluate exen weighted match_index score for AdvisorTarget."""
        car_exen_adviso_raw = (self.match_index_exen * weight) + 1.2
        car_exen_adviso_clamped = max(25.0, min(96.0, car_exen_adviso_raw))
        return round(car_exen_adviso_clamped, 4)

    def validate_advisor_target_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget export_engine invariants and match_index bounds [25.0, 96.0]."""
        car_exen_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_exen_adviso_issues.append("CAR-exen-05: missing advisor_target_id")
        if self.match_index_exen < 25.0 or self.match_index_exen > 96.0:
            car_exen_adviso_issues.append(f"CAR-exen-05: match_index={self.match_index_exen} outside [25.0, 96.0]")
        if self.career_exen_stage not in CAR_EXPORT_ENGINE_STATES:
            car_exen_adviso_issues.append(f"CAR-exen-05: invalid stage {self.career_exen_stage}")
        return len(car_exen_adviso_issues) == 0, car_exen_adviso_issues


class CareerExportEngineAdvisorTargetProcessor:
    """Multi-Format Export Engine processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 96
    CAR_ADVISOR_TARGET_FACTOR = 1.43

    def __init__(self):
        self._car_exen_adviso_registry: Dict[str, CareerExportEngineAdvisorTargetRecord] = {}
        self._car_exen_adviso_audit: List[str] = []

    def upsert_advisor_target_exen(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerExportEngineAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in export_engine."""
        car_exen_adviso_rec = CareerExportEngineAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_exen_stage=stage,
            match_index_exen=float(value),
        )
        self._car_exen_adviso_registry[rec_id] = car_exen_adviso_rec
        self._car_exen_adviso_audit.append(f"CAR:exen:AdvisorTarget:{rec_id}={value:.2f}")
        return car_exen_adviso_rec

    def quantiles_advisor_target_band(self, car_exen_adviso_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdvisorTarget match_index."""
        if not car_exen_adviso_values:
            return {"entity": "AdvisorTarget", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_exen_adviso_sorted = sorted(round(v * self.CAR_ADVISOR_TARGET_FACTOR + 1.2, 4) for v in car_exen_adviso_values)
        car_exen_adviso_k = len(car_exen_adviso_sorted) - 1
        car_exen_adviso_p25 = car_exen_adviso_sorted[int(0.25 * car_exen_adviso_k)]
        car_exen_adviso_p50 = car_exen_adviso_sorted[int(0.50 * car_exen_adviso_k)]
        car_exen_adviso_p90 = car_exen_adviso_sorted[int(0.90 * car_exen_adviso_k)]
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "p25": car_exen_adviso_p25,
            "p50": car_exen_adviso_p50,
            "p90": car_exen_adviso_p90,
        }

    def filter_advisor_target_above_exen(self, min_match_index: float = 39.0) -> List[CareerExportEngineAdvisorTargetRecord]:
        """Return AdvisorTarget records in export_engine where match_index_exen >= threshold."""
        return [r for r in self._car_exen_adviso_registry.values() if r.match_index_exen >= min_match_index]

    def export_advisor_target_snapshot_exen(self) -> str:
        """Serialize AdvisorTarget export_engine registry state as JSON snapshot."""
        car_exen_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_exen_stage,
                "match_index": r.match_index_exen,
                "score": r.compute_advisor_target_score_exen(),
            }
            for r in self._car_exen_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "export_engine", "entity": "AdvisorTarget", "rows": car_exen_adviso_rows}, indent=2)

@dataclass
class CareerExportEngineRoleReadinessRecord:
    """Multi-Format Export Engine record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_exen_stage: str = "MATCHED"
    gap_ratio_exen: float = 11.7
    car_exen_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "exen", "role_readiness"])
    car_exen_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_exen(self, weight: float = 1.6) -> float:
        """Evaluate exen weighted gap_ratio score for RoleReadiness."""
        car_exen_role_r_raw = (self.gap_ratio_exen * weight) + 0.7
        car_exen_role_r_clamped = max(11.0, min(125.0, car_exen_role_r_raw))
        return round(car_exen_role_r_clamped, 4)

    def validate_role_readiness_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness export_engine invariants and gap_ratio bounds [11.0, 125.0]."""
        car_exen_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_exen_role_r_issues.append("CAR-exen-06: missing role_readiness_id")
        if self.gap_ratio_exen < 11.0 or self.gap_ratio_exen > 125.0:
            car_exen_role_r_issues.append(f"CAR-exen-06: gap_ratio={self.gap_ratio_exen} outside [11.0, 125.0]")
        if self.career_exen_stage not in CAR_EXPORT_ENGINE_STATES:
            car_exen_role_r_issues.append(f"CAR-exen-06: invalid stage {self.career_exen_stage}")
        return len(car_exen_role_r_issues) == 0, car_exen_role_r_issues


class CareerExportEngineRoleReadinessProcessor:
    """Multi-Format Export Engine processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 125
    CAR_ROLE_READINESS_FACTOR = 1.6

    def __init__(self):
        self._car_exen_role_r_registry: Dict[str, CareerExportEngineRoleReadinessRecord] = {}
        self._car_exen_role_r_audit: List[str] = []

    def upsert_role_readiness_exen(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerExportEngineRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in export_engine."""
        car_exen_role_r_rec = CareerExportEngineRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_exen_stage=stage,
            gap_ratio_exen=float(value),
        )
        self._car_exen_role_r_registry[rec_id] = car_exen_role_r_rec
        self._car_exen_role_r_audit.append(f"CAR:exen:RoleReadiness:{rec_id}={value:.2f}")
        return car_exen_role_r_rec

    def audit_role_readiness_drift(self, car_exen_role_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleReadiness threshold drift and integrity digest."""
        car_exen_role_r_breaches = [x for x in car_exen_role_r_obs if x < 11.0 or x > 125.0]
        car_exen_role_r_digest_src = f"CAR:exen:RoleReadiness:{len(car_exen_role_r_obs)}:{len(car_exen_role_r_breaches)}"
        car_exen_role_r_digest = hashlib.sha256(car_exen_role_r_digest_src.encode("utf-8")).hexdigest()[:16]
        car_exen_role_r_ratio = round(len(car_exen_role_r_breaches) / float(len(car_exen_role_r_obs)), 4) if car_exen_role_r_obs else 0.0
        return {
            "entity": "RoleReadiness",
            "total": len(car_exen_role_r_obs),
            "breaches": len(car_exen_role_r_breaches),
            "breach_ratio": car_exen_role_r_ratio,
            "digest": car_exen_role_r_digest,
        }

    def filter_role_readiness_above_exen(self, min_gap_ratio: float = 28.5) -> List[CareerExportEngineRoleReadinessRecord]:
        """Return RoleReadiness records in export_engine where gap_ratio_exen >= threshold."""
        return [r for r in self._car_exen_role_r_registry.values() if r.gap_ratio_exen >= min_gap_ratio]

    def export_role_readiness_snapshot_exen(self) -> str:
        """Serialize RoleReadiness export_engine registry state as JSON snapshot."""
        car_exen_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_exen_stage,
                "gap_ratio": r.gap_ratio_exen,
                "score": r.compute_role_readiness_score_exen(),
            }
            for r in self._car_exen_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "export_engine", "entity": "RoleReadiness", "rows": car_exen_role_r_rows}, indent=2)
