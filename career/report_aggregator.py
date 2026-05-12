"""Enterprise LMS Career: Analytical Report Aggregator.

Domain Code: CAR | Module: career.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_REPORT_AGGREGATOR_VERSION = "2.6.1"
CAR_REPORT_AGGREGATOR_SEED = 181
CAR_REPORT_AGGREGATOR_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_REPORT_AGGREGATOR_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerReportAggregatorDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.56
    gap_ratio: float = 1.05
    salary_band: float = 11.0
    pathway_cost: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["career", "car", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_report_aggregator_181"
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

class CareerReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Career (CAR)."""

    def __init__(self, capacity: int = 281):
        self.capacity = capacity
        self._career_report_aggregator_items: Dict[str, CareerReportAggregatorDescriptor] = {}
        self._career_report_aggregator_events: List[str] = []

    def register_skill_profile_car(self, item: CareerReportAggregatorDescriptor) -> CareerReportAggregatorDescriptor:
        """Register SkillProfile descriptor inside Career report_aggregator."""
        uid = item.career_uid
        self._career_report_aggregator_items[uid] = item
        self._career_report_aggregator_events.append(f"CAR:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_report_aggregator_items.values())
        if not items:
            return {"domain": "career", "archetype": "report_aggregator", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "report_aggregator",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerReportAggregatorSkillProfileRecord:
    """Analytical Report Aggregator record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_reag_stage: str = "DISCOVERED"
    match_index_reag: float = 9.6
    car_reag_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "reag", "skill_profile"])
    car_reag_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_reag(self, weight: float = 1.11) -> float:
        """Evaluate reag weighted match_index score for SkillProfile."""
        car_reag_skill__raw = (self.match_index_reag * weight) + 2.6
        car_reag_skill__clamped = max(7.0, min(81.0, car_reag_skill__raw))
        return round(car_reag_skill__clamped, 4)

    def validate_skill_profile_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile report_aggregator invariants and match_index bounds [7.0, 81.0]."""
        car_reag_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_reag_skill__issues.append("CAR-reag-01: missing skill_profile_id")
        if self.match_index_reag < 7.0 or self.match_index_reag > 81.0:
            car_reag_skill__issues.append(f"CAR-reag-01: match_index={self.match_index_reag} outside [7.0, 81.0]")
        if self.career_reag_stage not in CAR_REPORT_AGGREGATOR_STATES:
            car_reag_skill__issues.append(f"CAR-reag-01: invalid stage {self.career_reag_stage}")
        return len(car_reag_skill__issues) == 0, car_reag_skill__issues


class CareerReportAggregatorSkillProfileProcessor:
    """Analytical Report Aggregator processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 81
    CAR_SKILL_PROFILE_FACTOR = 1.11

    def __init__(self):
        self._car_reag_skill__registry: Dict[str, CareerReportAggregatorSkillProfileRecord] = {}
        self._car_reag_skill__audit: List[str] = []

    def upsert_skill_profile_reag(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerReportAggregatorSkillProfileRecord:
        """Create or update SkillProfile record with match_index in report_aggregator."""
        car_reag_skill__rec = CareerReportAggregatorSkillProfileRecord(
            skill_profile_id=rec_id,
            career_reag_stage=stage,
            match_index_reag=float(value),
        )
        self._car_reag_skill__registry[rec_id] = car_reag_skill__rec
        self._car_reag_skill__audit.append(f"CAR:reag:SkillProfile:{rec_id}={value:.2f}")
        return car_reag_skill__rec

    def smooth_skill_profile_series(self, car_reag_skill__series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over SkillProfile match_index time series."""
        if not car_reag_skill__series:
            return {"entity": "SkillProfile", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        car_reag_skill__ema = car_reag_skill__series[0] * self.CAR_SKILL_PROFILE_FACTOR
        car_reag_skill__prev = car_reag_skill__ema
        for car_reag_skill__pt in car_reag_skill__series[1:]:
            car_reag_skill__prev = car_reag_skill__ema
            car_reag_skill__adj = (car_reag_skill__pt * self.CAR_SKILL_PROFILE_FACTOR) + 2.6
            car_reag_skill__ema = (alpha * car_reag_skill__adj) + ((1.0 - alpha) * car_reag_skill__ema)
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "ema": round(car_reag_skill__ema, 4),
            "slope": round(car_reag_skill__ema - car_reag_skill__prev, 4),
        }

    def filter_skill_profile_above_reag(self, min_match_index: float = 7.0) -> List[CareerReportAggregatorSkillProfileRecord]:
        """Return SkillProfile records in report_aggregator where match_index_reag >= threshold."""
        return [r for r in self._car_reag_skill__registry.values() if r.match_index_reag >= min_match_index]

    def export_skill_profile_snapshot_reag(self) -> str:
        """Serialize SkillProfile report_aggregator registry state as JSON snapshot."""
        car_reag_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_reag_stage,
                "match_index": r.match_index_reag,
                "score": r.compute_skill_profile_score_reag(),
            }
            for r in self._car_reag_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "report_aggregator", "entity": "SkillProfile", "rows": car_reag_skill__rows}, indent=2)

@dataclass
class CareerReportAggregatorPathwayEdgeRecord:
    """Analytical Report Aggregator record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_reag_stage: str = "MATCHED"
    gap_ratio_reag: float = 19.9
    car_reag_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "reag", "pathway_edge"])
    car_reag_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_reag(self, weight: float = 1.28) -> float:
        """Evaluate reag weighted gap_ratio score for PathwayEdge."""
        car_reag_pathwa_raw = (self.gap_ratio_reag * weight) + 1.9
        car_reag_pathwa_clamped = max(18.0, min(110.0, car_reag_pathwa_raw))
        return round(car_reag_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge report_aggregator invariants and gap_ratio bounds [18.0, 110.0]."""
        car_reag_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_reag_pathwa_issues.append("CAR-reag-02: missing pathway_edge_id")
        if self.gap_ratio_reag < 18.0 or self.gap_ratio_reag > 110.0:
            car_reag_pathwa_issues.append(f"CAR-reag-02: gap_ratio={self.gap_ratio_reag} outside [18.0, 110.0]")
        if self.career_reag_stage not in CAR_REPORT_AGGREGATOR_STATES:
            car_reag_pathwa_issues.append(f"CAR-reag-02: invalid stage {self.career_reag_stage}")
        return len(car_reag_pathwa_issues) == 0, car_reag_pathwa_issues


class CareerReportAggregatorPathwayEdgeProcessor:
    """Analytical Report Aggregator processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 110
    CAR_PATHWAY_EDGE_FACTOR = 1.28

    def __init__(self):
        self._car_reag_pathwa_registry: Dict[str, CareerReportAggregatorPathwayEdgeRecord] = {}
        self._car_reag_pathwa_audit: List[str] = []

    def upsert_pathway_edge_reag(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerReportAggregatorPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in report_aggregator."""
        car_reag_pathwa_rec = CareerReportAggregatorPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_reag_stage=stage,
            gap_ratio_reag=float(value),
        )
        self._car_reag_pathwa_registry[rec_id] = car_reag_pathwa_rec
        self._car_reag_pathwa_audit.append(f"CAR:reag:PathwayEdge:{rec_id}={value:.2f}")
        return car_reag_pathwa_rec

    def quantiles_pathway_edge_band(self, car_reag_pathwa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PathwayEdge gap_ratio."""
        if not car_reag_pathwa_values:
            return {"entity": "PathwayEdge", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_reag_pathwa_sorted = sorted(round(v * self.CAR_PATHWAY_EDGE_FACTOR + 1.9, 4) for v in car_reag_pathwa_values)
        car_reag_pathwa_k = len(car_reag_pathwa_sorted) - 1
        car_reag_pathwa_p25 = car_reag_pathwa_sorted[int(0.25 * car_reag_pathwa_k)]
        car_reag_pathwa_p50 = car_reag_pathwa_sorted[int(0.50 * car_reag_pathwa_k)]
        car_reag_pathwa_p90 = car_reag_pathwa_sorted[int(0.90 * car_reag_pathwa_k)]
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "p25": car_reag_pathwa_p25,
            "p50": car_reag_pathwa_p50,
            "p90": car_reag_pathwa_p90,
        }

    def filter_pathway_edge_above_reag(self, min_gap_ratio: float = 21.5) -> List[CareerReportAggregatorPathwayEdgeRecord]:
        """Return PathwayEdge records in report_aggregator where gap_ratio_reag >= threshold."""
        return [r for r in self._car_reag_pathwa_registry.values() if r.gap_ratio_reag >= min_gap_ratio]

    def export_pathway_edge_snapshot_reag(self) -> str:
        """Serialize PathwayEdge report_aggregator registry state as JSON snapshot."""
        car_reag_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_reag_stage,
                "gap_ratio": r.gap_ratio_reag,
                "score": r.compute_pathway_edge_score_reag(),
            }
            for r in self._car_reag_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "report_aggregator", "entity": "PathwayEdge", "rows": car_reag_pathwa_rows}, indent=2)

@dataclass
class CareerReportAggregatorVacancyMatchRecord:
    """Analytical Report Aggregator record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_reag_stage: str = "ENDORSED"
    salary_band_reag: float = 5.2
    car_reag_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "reag", "vacancy_match"])
    car_reag_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_reag(self, weight: float = 1.45) -> float:
        """Evaluate reag weighted salary_band score for VacancyMatch."""
        car_reag_vacanc_raw = (self.salary_band_reag * weight) + 1.2
        car_reag_vacanc_clamped = max(4.0, min(139.0, car_reag_vacanc_raw))
        return round(car_reag_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch report_aggregator invariants and salary_band bounds [4.0, 139.0]."""
        car_reag_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_reag_vacanc_issues.append("CAR-reag-03: missing vacancy_match_id")
        if self.salary_band_reag < 4.0 or self.salary_band_reag > 139.0:
            car_reag_vacanc_issues.append(f"CAR-reag-03: salary_band={self.salary_band_reag} outside [4.0, 139.0]")
        if self.career_reag_stage not in CAR_REPORT_AGGREGATOR_STATES:
            car_reag_vacanc_issues.append(f"CAR-reag-03: invalid stage {self.career_reag_stage}")
        return len(car_reag_vacanc_issues) == 0, car_reag_vacanc_issues


class CareerReportAggregatorVacancyMatchProcessor:
    """Analytical Report Aggregator processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 139
    CAR_VACANCY_MATCH_FACTOR = 1.45

    def __init__(self):
        self._car_reag_vacanc_registry: Dict[str, CareerReportAggregatorVacancyMatchRecord] = {}
        self._car_reag_vacanc_audit: List[str] = []

    def upsert_vacancy_match_reag(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerReportAggregatorVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in report_aggregator."""
        car_reag_vacanc_rec = CareerReportAggregatorVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_reag_stage=stage,
            salary_band_reag=float(value),
        )
        self._car_reag_vacanc_registry[rec_id] = car_reag_vacanc_rec
        self._car_reag_vacanc_audit.append(f"CAR:reag:VacancyMatch:{rec_id}={value:.2f}")
        return car_reag_vacanc_rec

    def audit_vacancy_match_drift(self, car_reag_vacanc_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VacancyMatch threshold drift and integrity digest."""
        car_reag_vacanc_breaches = [x for x in car_reag_vacanc_obs if x < 4.0 or x > 139.0]
        car_reag_vacanc_digest_src = f"CAR:reag:VacancyMatch:{len(car_reag_vacanc_obs)}:{len(car_reag_vacanc_breaches)}"
        car_reag_vacanc_digest = hashlib.sha256(car_reag_vacanc_digest_src.encode("utf-8")).hexdigest()[:16]
        car_reag_vacanc_ratio = round(len(car_reag_vacanc_breaches) / float(len(car_reag_vacanc_obs)), 4) if car_reag_vacanc_obs else 0.0
        return {
            "entity": "VacancyMatch",
            "total": len(car_reag_vacanc_obs),
            "breaches": len(car_reag_vacanc_breaches),
            "breach_ratio": car_reag_vacanc_ratio,
            "digest": car_reag_vacanc_digest,
        }

    def filter_vacancy_match_above_reag(self, min_salary_band: float = 11.0) -> List[CareerReportAggregatorVacancyMatchRecord]:
        """Return VacancyMatch records in report_aggregator where salary_band_reag >= threshold."""
        return [r for r in self._car_reag_vacanc_registry.values() if r.salary_band_reag >= min_salary_band]

    def export_vacancy_match_snapshot_reag(self) -> str:
        """Serialize VacancyMatch report_aggregator registry state as JSON snapshot."""
        car_reag_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_reag_stage,
                "salary_band": r.salary_band_reag,
                "score": r.compute_vacancy_match_score_reag(),
            }
            for r in self._car_reag_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "report_aggregator", "entity": "VacancyMatch", "rows": car_reag_vacanc_rows}, indent=2)

@dataclass
class CareerReportAggregatorResumeKeywordRecord:
    """Analytical Report Aggregator record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_reag_stage: str = "PLACED"
    pathway_cost_reag: float = 15.5
    car_reag_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "reag", "resume_keyword"])
    car_reag_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_reag(self, weight: float = 1.62) -> float:
        """Evaluate reag weighted pathway_cost score for ResumeKeyword."""
        car_reag_resume_raw = (self.pathway_cost_reag * weight) + 0.5
        car_reag_resume_clamped = max(15.0, min(168.0, car_reag_resume_raw))
        return round(car_reag_resume_clamped, 4)

    def validate_resume_keyword_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword report_aggregator invariants and pathway_cost bounds [15.0, 168.0]."""
        car_reag_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_reag_resume_issues.append("CAR-reag-04: missing resume_keyword_id")
        if self.pathway_cost_reag < 15.0 or self.pathway_cost_reag > 168.0:
            car_reag_resume_issues.append(f"CAR-reag-04: pathway_cost={self.pathway_cost_reag} outside [15.0, 168.0]")
        if self.career_reag_stage not in CAR_REPORT_AGGREGATOR_STATES:
            car_reag_resume_issues.append(f"CAR-reag-04: invalid stage {self.career_reag_stage}")
        return len(car_reag_resume_issues) == 0, car_reag_resume_issues


class CareerReportAggregatorResumeKeywordProcessor:
    """Analytical Report Aggregator processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 168
    CAR_RESUME_KEYWORD_FACTOR = 1.62

    def __init__(self):
        self._car_reag_resume_registry: Dict[str, CareerReportAggregatorResumeKeywordRecord] = {}
        self._car_reag_resume_audit: List[str] = []

    def upsert_resume_keyword_reag(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerReportAggregatorResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in report_aggregator."""
        car_reag_resume_rec = CareerReportAggregatorResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_reag_stage=stage,
            pathway_cost_reag=float(value),
        )
        self._car_reag_resume_registry[rec_id] = car_reag_resume_rec
        self._car_reag_resume_audit.append(f"CAR:reag:ResumeKeyword:{rec_id}={value:.2f}")
        return car_reag_resume_rec

    def entropy_resume_keyword_buckets(self, car_reag_resume_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ResumeKeyword."""
        if not car_reag_resume_points:
            return {"entity": "ResumeKeyword", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        car_reag_resume_lo, car_reag_resume_hi = min(car_reag_resume_points), max(car_reag_resume_points)
        car_reag_resume_span = (car_reag_resume_hi - car_reag_resume_lo) or 1.0
        car_reag_resume_hist = [0] * bins
        for car_reag_resume_p in car_reag_resume_points:
            car_reag_resume_bi = min(bins - 1, int(((car_reag_resume_p - car_reag_resume_lo) / car_reag_resume_span) * bins))
            car_reag_resume_hist[car_reag_resume_bi] += 1
        car_reag_resume_tot = float(len(car_reag_resume_points))
        car_reag_resume_ent = -sum((c / car_reag_resume_tot) * math.log2(c / car_reag_resume_tot) for c in car_reag_resume_hist if c > 0)
        return {
            "entity": "ResumeKeyword",
            "bins": car_reag_resume_hist,
            "entropy": round(car_reag_resume_ent, 4),
        }

    def filter_resume_keyword_above_reag(self, min_pathway_cost: float = 25.5) -> List[CareerReportAggregatorResumeKeywordRecord]:
        """Return ResumeKeyword records in report_aggregator where pathway_cost_reag >= threshold."""
        return [r for r in self._car_reag_resume_registry.values() if r.pathway_cost_reag >= min_pathway_cost]

    def export_resume_keyword_snapshot_reag(self) -> str:
        """Serialize ResumeKeyword report_aggregator registry state as JSON snapshot."""
        car_reag_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_reag_stage,
                "pathway_cost": r.pathway_cost_reag,
                "score": r.compute_resume_keyword_score_reag(),
            }
            for r in self._car_reag_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "report_aggregator", "entity": "ResumeKeyword", "rows": car_reag_resume_rows}, indent=2)

@dataclass
class CareerReportAggregatorAdvisorTargetRecord:
    """Analytical Report Aggregator record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_reag_stage: str = "DISCOVERED"
    match_index_reag: float = 5.5
    car_reag_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "reag", "advisor_target"])
    car_reag_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_reag(self, weight: float = 1.79) -> float:
        """Evaluate reag weighted match_index score for AdvisorTarget."""
        car_reag_adviso_raw = (self.match_index_reag * weight) + 4.5
        car_reag_adviso_clamped = max(1.0, min(197.0, car_reag_adviso_raw))
        return round(car_reag_adviso_clamped, 4)

    def validate_advisor_target_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget report_aggregator invariants and match_index bounds [1.0, 197.0]."""
        car_reag_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_reag_adviso_issues.append("CAR-reag-05: missing advisor_target_id")
        if self.match_index_reag < 1.0 or self.match_index_reag > 197.0:
            car_reag_adviso_issues.append(f"CAR-reag-05: match_index={self.match_index_reag} outside [1.0, 197.0]")
        if self.career_reag_stage not in CAR_REPORT_AGGREGATOR_STATES:
            car_reag_adviso_issues.append(f"CAR-reag-05: invalid stage {self.career_reag_stage}")
        return len(car_reag_adviso_issues) == 0, car_reag_adviso_issues


class CareerReportAggregatorAdvisorTargetProcessor:
    """Analytical Report Aggregator processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 197
    CAR_ADVISOR_TARGET_FACTOR = 1.79

    def __init__(self):
        self._car_reag_adviso_registry: Dict[str, CareerReportAggregatorAdvisorTargetRecord] = {}
        self._car_reag_adviso_audit: List[str] = []

    def upsert_advisor_target_reag(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerReportAggregatorAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in report_aggregator."""
        car_reag_adviso_rec = CareerReportAggregatorAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_reag_stage=stage,
            match_index_reag=float(value),
        )
        self._car_reag_adviso_registry[rec_id] = car_reag_adviso_rec
        self._car_reag_adviso_audit.append(f"CAR:reag:AdvisorTarget:{rec_id}={value:.2f}")
        return car_reag_adviso_rec

    def evaluate_advisor_target_cohort(self, car_reag_adviso_samples: List[float]) -> Dict[str, Any]:
        """Compute AdvisorTarget cohort dispersion and z-score outlier count."""
        if not car_reag_adviso_samples:
            return {"entity": "AdvisorTarget", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        car_reag_adviso_scaled = [round((v * self.CAR_ADVISOR_TARGET_FACTOR) + 4.5, 4) for v in car_reag_adviso_samples]
        car_reag_adviso_n = len(car_reag_adviso_scaled)
        car_reag_adviso_mean = sum(car_reag_adviso_scaled) / float(car_reag_adviso_n)
        car_reag_adviso_var = sum((x - car_reag_adviso_mean) ** 2 for x in car_reag_adviso_scaled) / float(car_reag_adviso_n)
        car_reag_adviso_std = math.sqrt(car_reag_adviso_var) or 1e-6
        car_reag_adviso_outliers = sum(1 for x in car_reag_adviso_scaled if abs(x - car_reag_adviso_mean) > 2.0 * car_reag_adviso_std)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "count": car_reag_adviso_n,
            "mean": round(car_reag_adviso_mean, 4),
            "std_dev": round(car_reag_adviso_std, 4),
            "outliers": car_reag_adviso_outliers,
        }

    def filter_advisor_target_above_reag(self, min_match_index: float = 15.0) -> List[CareerReportAggregatorAdvisorTargetRecord]:
        """Return AdvisorTarget records in report_aggregator where match_index_reag >= threshold."""
        return [r for r in self._car_reag_adviso_registry.values() if r.match_index_reag >= min_match_index]

    def export_advisor_target_snapshot_reag(self) -> str:
        """Serialize AdvisorTarget report_aggregator registry state as JSON snapshot."""
        car_reag_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_reag_stage,
                "match_index": r.match_index_reag,
                "score": r.compute_advisor_target_score_reag(),
            }
            for r in self._car_reag_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "report_aggregator", "entity": "AdvisorTarget", "rows": car_reag_adviso_rows}, indent=2)

@dataclass
class CareerReportAggregatorRoleReadinessRecord:
    """Analytical Report Aggregator record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_reag_stage: str = "MATCHED"
    gap_ratio_reag: float = 15.8
    car_reag_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "reag", "role_readiness"])
    car_reag_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_reag(self, weight: float = 1.11) -> float:
        """Evaluate reag weighted gap_ratio score for RoleReadiness."""
        car_reag_role_r_raw = (self.gap_ratio_reag * weight) + 3.8
        car_reag_role_r_clamped = max(12.0, min(76.0, car_reag_role_r_raw))
        return round(car_reag_role_r_clamped, 4)

    def validate_role_readiness_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness report_aggregator invariants and gap_ratio bounds [12.0, 76.0]."""
        car_reag_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_reag_role_r_issues.append("CAR-reag-06: missing role_readiness_id")
        if self.gap_ratio_reag < 12.0 or self.gap_ratio_reag > 76.0:
            car_reag_role_r_issues.append(f"CAR-reag-06: gap_ratio={self.gap_ratio_reag} outside [12.0, 76.0]")
        if self.career_reag_stage not in CAR_REPORT_AGGREGATOR_STATES:
            car_reag_role_r_issues.append(f"CAR-reag-06: invalid stage {self.career_reag_stage}")
        return len(car_reag_role_r_issues) == 0, car_reag_role_r_issues


class CareerReportAggregatorRoleReadinessProcessor:
    """Analytical Report Aggregator processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 76
    CAR_ROLE_READINESS_FACTOR = 1.11

    def __init__(self):
        self._car_reag_role_r_registry: Dict[str, CareerReportAggregatorRoleReadinessRecord] = {}
        self._car_reag_role_r_audit: List[str] = []

    def upsert_role_readiness_reag(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerReportAggregatorRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in report_aggregator."""
        car_reag_role_r_rec = CareerReportAggregatorRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_reag_stage=stage,
            gap_ratio_reag=float(value),
        )
        self._car_reag_role_r_registry[rec_id] = car_reag_role_r_rec
        self._car_reag_role_r_audit.append(f"CAR:reag:RoleReadiness:{rec_id}={value:.2f}")
        return car_reag_role_r_rec

    def smooth_role_readiness_series(self, car_reag_role_r_series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleReadiness gap_ratio time series."""
        if not car_reag_role_r_series:
            return {"entity": "RoleReadiness", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        car_reag_role_r_ema = car_reag_role_r_series[0] * self.CAR_ROLE_READINESS_FACTOR
        car_reag_role_r_prev = car_reag_role_r_ema
        for car_reag_role_r_pt in car_reag_role_r_series[1:]:
            car_reag_role_r_prev = car_reag_role_r_ema
            car_reag_role_r_adj = (car_reag_role_r_pt * self.CAR_ROLE_READINESS_FACTOR) + 3.8
            car_reag_role_r_ema = (alpha * car_reag_role_r_adj) + ((1.0 - alpha) * car_reag_role_r_ema)
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "ema": round(car_reag_role_r_ema, 4),
            "slope": round(car_reag_role_r_ema - car_reag_role_r_prev, 4),
        }

    def filter_role_readiness_above_reag(self, min_gap_ratio: float = 29.5) -> List[CareerReportAggregatorRoleReadinessRecord]:
        """Return RoleReadiness records in report_aggregator where gap_ratio_reag >= threshold."""
        return [r for r in self._car_reag_role_r_registry.values() if r.gap_ratio_reag >= min_gap_ratio]

    def export_role_readiness_snapshot_reag(self) -> str:
        """Serialize RoleReadiness report_aggregator registry state as JSON snapshot."""
        car_reag_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_reag_stage,
                "gap_ratio": r.gap_ratio_reag,
                "score": r.compute_role_readiness_score_reag(),
            }
            for r in self._car_reag_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "report_aggregator", "entity": "RoleReadiness", "rows": car_reag_role_r_rows}, indent=2)
