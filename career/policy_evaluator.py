"""Enterprise LMS Career: Institutional Policy Evaluator.

Domain Code: CAR | Module: career.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_POLICY_EVALUATOR_VERSION = "2.6.6"
CAR_POLICY_EVALUATOR_SEED = 216
CAR_POLICY_EVALUATOR_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_POLICY_EVALUATOR_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerPolicyEvaluatorDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.41
    gap_ratio: float = 1.3
    salary_band: float = 46.0
    pathway_cost: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["career", "car", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_policy_evaluator_216"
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

class CareerPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Career (CAR)."""

    def __init__(self, capacity: int = 316):
        self.capacity = capacity
        self._career_policy_evaluator_items: Dict[str, CareerPolicyEvaluatorDescriptor] = {}
        self._career_policy_evaluator_events: List[str] = []

    def register_skill_profile_car(self, item: CareerPolicyEvaluatorDescriptor) -> CareerPolicyEvaluatorDescriptor:
        """Register SkillProfile descriptor inside Career policy_evaluator."""
        uid = item.career_uid
        self._career_policy_evaluator_items[uid] = item
        self._career_policy_evaluator_events.append(f"CAR:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_policy_evaluator_items.values())
        if not items:
            return {"domain": "career", "archetype": "policy_evaluator", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "policy_evaluator",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerPolicyEvaluatorSkillProfileRecord:
    """Institutional Policy Evaluator record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_poev_stage: str = "DISCOVERED"
    match_index_poev: float = 20.7
    car_poev_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "poev", "skill_profile"])
    car_poev_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_poev(self, weight: float = 1.46) -> float:
        """Evaluate poev weighted match_index score for SkillProfile."""
        car_poev_skill__raw = (self.match_index_poev * weight) + 3.7
        car_poev_skill__clamped = max(17.0, min(116.0, car_poev_skill__raw))
        return round(car_poev_skill__clamped, 4)

    def validate_skill_profile_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile policy_evaluator invariants and match_index bounds [17.0, 116.0]."""
        car_poev_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_poev_skill__issues.append("CAR-poev-01: missing skill_profile_id")
        if self.match_index_poev < 17.0 or self.match_index_poev > 116.0:
            car_poev_skill__issues.append(f"CAR-poev-01: match_index={self.match_index_poev} outside [17.0, 116.0]")
        if self.career_poev_stage not in CAR_POLICY_EVALUATOR_STATES:
            car_poev_skill__issues.append(f"CAR-poev-01: invalid stage {self.career_poev_stage}")
        return len(car_poev_skill__issues) == 0, car_poev_skill__issues


class CareerPolicyEvaluatorSkillProfileProcessor:
    """Institutional Policy Evaluator processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 116
    CAR_SKILL_PROFILE_FACTOR = 1.46

    def __init__(self):
        self._car_poev_skill__registry: Dict[str, CareerPolicyEvaluatorSkillProfileRecord] = {}
        self._car_poev_skill__audit: List[str] = []

    def upsert_skill_profile_poev(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerPolicyEvaluatorSkillProfileRecord:
        """Create or update SkillProfile record with match_index in policy_evaluator."""
        car_poev_skill__rec = CareerPolicyEvaluatorSkillProfileRecord(
            skill_profile_id=rec_id,
            career_poev_stage=stage,
            match_index_poev=float(value),
        )
        self._car_poev_skill__registry[rec_id] = car_poev_skill__rec
        self._car_poev_skill__audit.append(f"CAR:poev:SkillProfile:{rec_id}={value:.2f}")
        return car_poev_skill__rec

    def smooth_skill_profile_series(self, car_poev_skill__series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over SkillProfile match_index time series."""
        if not car_poev_skill__series:
            return {"entity": "SkillProfile", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        car_poev_skill__ema = car_poev_skill__series[0] * self.CAR_SKILL_PROFILE_FACTOR
        car_poev_skill__prev = car_poev_skill__ema
        for car_poev_skill__pt in car_poev_skill__series[1:]:
            car_poev_skill__prev = car_poev_skill__ema
            car_poev_skill__adj = (car_poev_skill__pt * self.CAR_SKILL_PROFILE_FACTOR) + 3.7
            car_poev_skill__ema = (alpha * car_poev_skill__adj) + ((1.0 - alpha) * car_poev_skill__ema)
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "ema": round(car_poev_skill__ema, 4),
            "slope": round(car_poev_skill__ema - car_poev_skill__prev, 4),
        }

    def filter_skill_profile_above_poev(self, min_match_index: float = 17.0) -> List[CareerPolicyEvaluatorSkillProfileRecord]:
        """Return SkillProfile records in policy_evaluator where match_index_poev >= threshold."""
        return [r for r in self._car_poev_skill__registry.values() if r.match_index_poev >= min_match_index]

    def export_skill_profile_snapshot_poev(self) -> str:
        """Serialize SkillProfile policy_evaluator registry state as JSON snapshot."""
        car_poev_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_poev_stage,
                "match_index": r.match_index_poev,
                "score": r.compute_skill_profile_score_poev(),
            }
            for r in self._car_poev_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "policy_evaluator", "entity": "SkillProfile", "rows": car_poev_skill__rows}, indent=2)

@dataclass
class CareerPolicyEvaluatorPathwayEdgeRecord:
    """Institutional Policy Evaluator record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_poev_stage: str = "MATCHED"
    gap_ratio_poev: float = 4.8
    car_poev_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "poev", "pathway_edge"])
    car_poev_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_poev(self, weight: float = 1.63) -> float:
        """Evaluate poev weighted gap_ratio score for PathwayEdge."""
        car_poev_pathwa_raw = (self.gap_ratio_poev * weight) + 1.8
        car_poev_pathwa_clamped = max(3.0, min(145.0, car_poev_pathwa_raw))
        return round(car_poev_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge policy_evaluator invariants and gap_ratio bounds [3.0, 145.0]."""
        car_poev_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_poev_pathwa_issues.append("CAR-poev-02: missing pathway_edge_id")
        if self.gap_ratio_poev < 3.0 or self.gap_ratio_poev > 145.0:
            car_poev_pathwa_issues.append(f"CAR-poev-02: gap_ratio={self.gap_ratio_poev} outside [3.0, 145.0]")
        if self.career_poev_stage not in CAR_POLICY_EVALUATOR_STATES:
            car_poev_pathwa_issues.append(f"CAR-poev-02: invalid stage {self.career_poev_stage}")
        return len(car_poev_pathwa_issues) == 0, car_poev_pathwa_issues


class CareerPolicyEvaluatorPathwayEdgeProcessor:
    """Institutional Policy Evaluator processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 145
    CAR_PATHWAY_EDGE_FACTOR = 1.63

    def __init__(self):
        self._car_poev_pathwa_registry: Dict[str, CareerPolicyEvaluatorPathwayEdgeRecord] = {}
        self._car_poev_pathwa_audit: List[str] = []

    def upsert_pathway_edge_poev(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerPolicyEvaluatorPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in policy_evaluator."""
        car_poev_pathwa_rec = CareerPolicyEvaluatorPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_poev_stage=stage,
            gap_ratio_poev=float(value),
        )
        self._car_poev_pathwa_registry[rec_id] = car_poev_pathwa_rec
        self._car_poev_pathwa_audit.append(f"CAR:poev:PathwayEdge:{rec_id}={value:.2f}")
        return car_poev_pathwa_rec

    def quantiles_pathway_edge_band(self, car_poev_pathwa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PathwayEdge gap_ratio."""
        if not car_poev_pathwa_values:
            return {"entity": "PathwayEdge", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_poev_pathwa_sorted = sorted(round(v * self.CAR_PATHWAY_EDGE_FACTOR + 1.8, 4) for v in car_poev_pathwa_values)
        car_poev_pathwa_k = len(car_poev_pathwa_sorted) - 1
        car_poev_pathwa_p25 = car_poev_pathwa_sorted[int(0.25 * car_poev_pathwa_k)]
        car_poev_pathwa_p50 = car_poev_pathwa_sorted[int(0.50 * car_poev_pathwa_k)]
        car_poev_pathwa_p90 = car_poev_pathwa_sorted[int(0.90 * car_poev_pathwa_k)]
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "p25": car_poev_pathwa_p25,
            "p50": car_poev_pathwa_p50,
            "p90": car_poev_pathwa_p90,
        }

    def filter_pathway_edge_above_poev(self, min_gap_ratio: float = 6.5) -> List[CareerPolicyEvaluatorPathwayEdgeRecord]:
        """Return PathwayEdge records in policy_evaluator where gap_ratio_poev >= threshold."""
        return [r for r in self._car_poev_pathwa_registry.values() if r.gap_ratio_poev >= min_gap_ratio]

    def export_pathway_edge_snapshot_poev(self) -> str:
        """Serialize PathwayEdge policy_evaluator registry state as JSON snapshot."""
        car_poev_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_poev_stage,
                "gap_ratio": r.gap_ratio_poev,
                "score": r.compute_pathway_edge_score_poev(),
            }
            for r in self._car_poev_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "policy_evaluator", "entity": "PathwayEdge", "rows": car_poev_pathwa_rows}, indent=2)

@dataclass
class CareerPolicyEvaluatorVacancyMatchRecord:
    """Institutional Policy Evaluator record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_poev_stage: str = "ENDORSED"
    salary_band_poev: float = 18.6
    car_poev_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "poev", "vacancy_match"])
    car_poev_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_poev(self, weight: float = 1.8) -> float:
        """Evaluate poev weighted salary_band score for VacancyMatch."""
        car_poev_vacanc_raw = (self.salary_band_poev * weight) + 4.6
        car_poev_vacanc_clamped = max(14.0, min(174.0, car_poev_vacanc_raw))
        return round(car_poev_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch policy_evaluator invariants and salary_band bounds [14.0, 174.0]."""
        car_poev_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_poev_vacanc_issues.append("CAR-poev-03: missing vacancy_match_id")
        if self.salary_band_poev < 14.0 or self.salary_band_poev > 174.0:
            car_poev_vacanc_issues.append(f"CAR-poev-03: salary_band={self.salary_band_poev} outside [14.0, 174.0]")
        if self.career_poev_stage not in CAR_POLICY_EVALUATOR_STATES:
            car_poev_vacanc_issues.append(f"CAR-poev-03: invalid stage {self.career_poev_stage}")
        return len(car_poev_vacanc_issues) == 0, car_poev_vacanc_issues


class CareerPolicyEvaluatorVacancyMatchProcessor:
    """Institutional Policy Evaluator processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 174
    CAR_VACANCY_MATCH_FACTOR = 1.8

    def __init__(self):
        self._car_poev_vacanc_registry: Dict[str, CareerPolicyEvaluatorVacancyMatchRecord] = {}
        self._car_poev_vacanc_audit: List[str] = []

    def upsert_vacancy_match_poev(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerPolicyEvaluatorVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in policy_evaluator."""
        car_poev_vacanc_rec = CareerPolicyEvaluatorVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_poev_stage=stage,
            salary_band_poev=float(value),
        )
        self._car_poev_vacanc_registry[rec_id] = car_poev_vacanc_rec
        self._car_poev_vacanc_audit.append(f"CAR:poev:VacancyMatch:{rec_id}={value:.2f}")
        return car_poev_vacanc_rec

    def audit_vacancy_match_drift(self, car_poev_vacanc_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VacancyMatch threshold drift and integrity digest."""
        car_poev_vacanc_breaches = [x for x in car_poev_vacanc_obs if x < 14.0 or x > 174.0]
        car_poev_vacanc_digest_src = f"CAR:poev:VacancyMatch:{len(car_poev_vacanc_obs)}:{len(car_poev_vacanc_breaches)}"
        car_poev_vacanc_digest = hashlib.sha256(car_poev_vacanc_digest_src.encode("utf-8")).hexdigest()[:16]
        car_poev_vacanc_ratio = round(len(car_poev_vacanc_breaches) / float(len(car_poev_vacanc_obs)), 4) if car_poev_vacanc_obs else 0.0
        return {
            "entity": "VacancyMatch",
            "total": len(car_poev_vacanc_obs),
            "breaches": len(car_poev_vacanc_breaches),
            "breach_ratio": car_poev_vacanc_ratio,
            "digest": car_poev_vacanc_digest,
        }

    def filter_vacancy_match_above_poev(self, min_salary_band: float = 21.0) -> List[CareerPolicyEvaluatorVacancyMatchRecord]:
        """Return VacancyMatch records in policy_evaluator where salary_band_poev >= threshold."""
        return [r for r in self._car_poev_vacanc_registry.values() if r.salary_band_poev >= min_salary_band]

    def export_vacancy_match_snapshot_poev(self) -> str:
        """Serialize VacancyMatch policy_evaluator registry state as JSON snapshot."""
        car_poev_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_poev_stage,
                "salary_band": r.salary_band_poev,
                "score": r.compute_vacancy_match_score_poev(),
            }
            for r in self._car_poev_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "policy_evaluator", "entity": "VacancyMatch", "rows": car_poev_vacanc_rows}, indent=2)

@dataclass
class CareerPolicyEvaluatorResumeKeywordRecord:
    """Institutional Policy Evaluator record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_poev_stage: str = "PLACED"
    pathway_cost_poev: float = 27.7
    car_poev_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "poev", "resume_keyword"])
    car_poev_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_poev(self, weight: float = 1.12) -> float:
        """Evaluate poev weighted pathway_cost score for ResumeKeyword."""
        car_poev_resume_raw = (self.pathway_cost_poev * weight) + 2.7
        car_poev_resume_clamped = max(25.0, min(53.0, car_poev_resume_raw))
        return round(car_poev_resume_clamped, 4)

    def validate_resume_keyword_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword policy_evaluator invariants and pathway_cost bounds [25.0, 53.0]."""
        car_poev_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_poev_resume_issues.append("CAR-poev-04: missing resume_keyword_id")
        if self.pathway_cost_poev < 25.0 or self.pathway_cost_poev > 53.0:
            car_poev_resume_issues.append(f"CAR-poev-04: pathway_cost={self.pathway_cost_poev} outside [25.0, 53.0]")
        if self.career_poev_stage not in CAR_POLICY_EVALUATOR_STATES:
            car_poev_resume_issues.append(f"CAR-poev-04: invalid stage {self.career_poev_stage}")
        return len(car_poev_resume_issues) == 0, car_poev_resume_issues


class CareerPolicyEvaluatorResumeKeywordProcessor:
    """Institutional Policy Evaluator processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 53
    CAR_RESUME_KEYWORD_FACTOR = 1.12

    def __init__(self):
        self._car_poev_resume_registry: Dict[str, CareerPolicyEvaluatorResumeKeywordRecord] = {}
        self._car_poev_resume_audit: List[str] = []

    def upsert_resume_keyword_poev(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerPolicyEvaluatorResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in policy_evaluator."""
        car_poev_resume_rec = CareerPolicyEvaluatorResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_poev_stage=stage,
            pathway_cost_poev=float(value),
        )
        self._car_poev_resume_registry[rec_id] = car_poev_resume_rec
        self._car_poev_resume_audit.append(f"CAR:poev:ResumeKeyword:{rec_id}={value:.2f}")
        return car_poev_resume_rec

    def entropy_resume_keyword_buckets(self, car_poev_resume_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ResumeKeyword."""
        if not car_poev_resume_points:
            return {"entity": "ResumeKeyword", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        car_poev_resume_lo, car_poev_resume_hi = min(car_poev_resume_points), max(car_poev_resume_points)
        car_poev_resume_span = (car_poev_resume_hi - car_poev_resume_lo) or 1.0
        car_poev_resume_hist = [0] * bins
        for car_poev_resume_p in car_poev_resume_points:
            car_poev_resume_bi = min(bins - 1, int(((car_poev_resume_p - car_poev_resume_lo) / car_poev_resume_span) * bins))
            car_poev_resume_hist[car_poev_resume_bi] += 1
        car_poev_resume_tot = float(len(car_poev_resume_points))
        car_poev_resume_ent = -sum((c / car_poev_resume_tot) * math.log2(c / car_poev_resume_tot) for c in car_poev_resume_hist if c > 0)
        return {
            "entity": "ResumeKeyword",
            "bins": car_poev_resume_hist,
            "entropy": round(car_poev_resume_ent, 4),
        }

    def filter_resume_keyword_above_poev(self, min_pathway_cost: float = 35.5) -> List[CareerPolicyEvaluatorResumeKeywordRecord]:
        """Return ResumeKeyword records in policy_evaluator where pathway_cost_poev >= threshold."""
        return [r for r in self._car_poev_resume_registry.values() if r.pathway_cost_poev >= min_pathway_cost]

    def export_resume_keyword_snapshot_poev(self) -> str:
        """Serialize ResumeKeyword policy_evaluator registry state as JSON snapshot."""
        car_poev_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_poev_stage,
                "pathway_cost": r.pathway_cost_poev,
                "score": r.compute_resume_keyword_score_poev(),
            }
            for r in self._car_poev_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "policy_evaluator", "entity": "ResumeKeyword", "rows": car_poev_resume_rows}, indent=2)

@dataclass
class CareerPolicyEvaluatorAdvisorTargetRecord:
    """Institutional Policy Evaluator record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_poev_stage: str = "DISCOVERED"
    match_index_poev: float = 11.8
    car_poev_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "poev", "advisor_target"])
    car_poev_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_poev(self, weight: float = 1.29) -> float:
        """Evaluate poev weighted match_index score for AdvisorTarget."""
        car_poev_adviso_raw = (self.match_index_poev * weight) + 0.8
        car_poev_adviso_clamped = max(11.0, min(82.0, car_poev_adviso_raw))
        return round(car_poev_adviso_clamped, 4)

    def validate_advisor_target_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget policy_evaluator invariants and match_index bounds [11.0, 82.0]."""
        car_poev_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_poev_adviso_issues.append("CAR-poev-05: missing advisor_target_id")
        if self.match_index_poev < 11.0 or self.match_index_poev > 82.0:
            car_poev_adviso_issues.append(f"CAR-poev-05: match_index={self.match_index_poev} outside [11.0, 82.0]")
        if self.career_poev_stage not in CAR_POLICY_EVALUATOR_STATES:
            car_poev_adviso_issues.append(f"CAR-poev-05: invalid stage {self.career_poev_stage}")
        return len(car_poev_adviso_issues) == 0, car_poev_adviso_issues


class CareerPolicyEvaluatorAdvisorTargetProcessor:
    """Institutional Policy Evaluator processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 82
    CAR_ADVISOR_TARGET_FACTOR = 1.29

    def __init__(self):
        self._car_poev_adviso_registry: Dict[str, CareerPolicyEvaluatorAdvisorTargetRecord] = {}
        self._car_poev_adviso_audit: List[str] = []

    def upsert_advisor_target_poev(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerPolicyEvaluatorAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in policy_evaluator."""
        car_poev_adviso_rec = CareerPolicyEvaluatorAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_poev_stage=stage,
            match_index_poev=float(value),
        )
        self._car_poev_adviso_registry[rec_id] = car_poev_adviso_rec
        self._car_poev_adviso_audit.append(f"CAR:poev:AdvisorTarget:{rec_id}={value:.2f}")
        return car_poev_adviso_rec

    def evaluate_advisor_target_cohort(self, car_poev_adviso_samples: List[float]) -> Dict[str, Any]:
        """Compute AdvisorTarget cohort dispersion and z-score outlier count."""
        if not car_poev_adviso_samples:
            return {"entity": "AdvisorTarget", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        car_poev_adviso_scaled = [round((v * self.CAR_ADVISOR_TARGET_FACTOR) + 0.8, 4) for v in car_poev_adviso_samples]
        car_poev_adviso_n = len(car_poev_adviso_scaled)
        car_poev_adviso_mean = sum(car_poev_adviso_scaled) / float(car_poev_adviso_n)
        car_poev_adviso_var = sum((x - car_poev_adviso_mean) ** 2 for x in car_poev_adviso_scaled) / float(car_poev_adviso_n)
        car_poev_adviso_std = math.sqrt(car_poev_adviso_var) or 1e-6
        car_poev_adviso_outliers = sum(1 for x in car_poev_adviso_scaled if abs(x - car_poev_adviso_mean) > 2.0 * car_poev_adviso_std)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "count": car_poev_adviso_n,
            "mean": round(car_poev_adviso_mean, 4),
            "std_dev": round(car_poev_adviso_std, 4),
            "outliers": car_poev_adviso_outliers,
        }

    def filter_advisor_target_above_poev(self, min_match_index: float = 25.0) -> List[CareerPolicyEvaluatorAdvisorTargetRecord]:
        """Return AdvisorTarget records in policy_evaluator where match_index_poev >= threshold."""
        return [r for r in self._car_poev_adviso_registry.values() if r.match_index_poev >= min_match_index]

    def export_advisor_target_snapshot_poev(self) -> str:
        """Serialize AdvisorTarget policy_evaluator registry state as JSON snapshot."""
        car_poev_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_poev_stage,
                "match_index": r.match_index_poev,
                "score": r.compute_advisor_target_score_poev(),
            }
            for r in self._car_poev_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "policy_evaluator", "entity": "AdvisorTarget", "rows": car_poev_adviso_rows}, indent=2)

@dataclass
class CareerPolicyEvaluatorRoleReadinessRecord:
    """Institutional Policy Evaluator record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_poev_stage: str = "MATCHED"
    gap_ratio_poev: float = 25.6
    car_poev_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "poev", "role_readiness"])
    car_poev_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_poev(self, weight: float = 1.46) -> float:
        """Evaluate poev weighted gap_ratio score for RoleReadiness."""
        car_poev_role_r_raw = (self.gap_ratio_poev * weight) + 3.6
        car_poev_role_r_clamped = max(22.0, min(111.0, car_poev_role_r_raw))
        return round(car_poev_role_r_clamped, 4)

    def validate_role_readiness_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness policy_evaluator invariants and gap_ratio bounds [22.0, 111.0]."""
        car_poev_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_poev_role_r_issues.append("CAR-poev-06: missing role_readiness_id")
        if self.gap_ratio_poev < 22.0 or self.gap_ratio_poev > 111.0:
            car_poev_role_r_issues.append(f"CAR-poev-06: gap_ratio={self.gap_ratio_poev} outside [22.0, 111.0]")
        if self.career_poev_stage not in CAR_POLICY_EVALUATOR_STATES:
            car_poev_role_r_issues.append(f"CAR-poev-06: invalid stage {self.career_poev_stage}")
        return len(car_poev_role_r_issues) == 0, car_poev_role_r_issues


class CareerPolicyEvaluatorRoleReadinessProcessor:
    """Institutional Policy Evaluator processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 111
    CAR_ROLE_READINESS_FACTOR = 1.46

    def __init__(self):
        self._car_poev_role_r_registry: Dict[str, CareerPolicyEvaluatorRoleReadinessRecord] = {}
        self._car_poev_role_r_audit: List[str] = []

    def upsert_role_readiness_poev(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerPolicyEvaluatorRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in policy_evaluator."""
        car_poev_role_r_rec = CareerPolicyEvaluatorRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_poev_stage=stage,
            gap_ratio_poev=float(value),
        )
        self._car_poev_role_r_registry[rec_id] = car_poev_role_r_rec
        self._car_poev_role_r_audit.append(f"CAR:poev:RoleReadiness:{rec_id}={value:.2f}")
        return car_poev_role_r_rec

    def smooth_role_readiness_series(self, car_poev_role_r_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleReadiness gap_ratio time series."""
        if not car_poev_role_r_series:
            return {"entity": "RoleReadiness", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        car_poev_role_r_ema = car_poev_role_r_series[0] * self.CAR_ROLE_READINESS_FACTOR
        car_poev_role_r_prev = car_poev_role_r_ema
        for car_poev_role_r_pt in car_poev_role_r_series[1:]:
            car_poev_role_r_prev = car_poev_role_r_ema
            car_poev_role_r_adj = (car_poev_role_r_pt * self.CAR_ROLE_READINESS_FACTOR) + 3.6
            car_poev_role_r_ema = (alpha * car_poev_role_r_adj) + ((1.0 - alpha) * car_poev_role_r_ema)
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "ema": round(car_poev_role_r_ema, 4),
            "slope": round(car_poev_role_r_ema - car_poev_role_r_prev, 4),
        }

    def filter_role_readiness_above_poev(self, min_gap_ratio: float = 39.5) -> List[CareerPolicyEvaluatorRoleReadinessRecord]:
        """Return RoleReadiness records in policy_evaluator where gap_ratio_poev >= threshold."""
        return [r for r in self._car_poev_role_r_registry.values() if r.gap_ratio_poev >= min_gap_ratio]

    def export_role_readiness_snapshot_poev(self) -> str:
        """Serialize RoleReadiness policy_evaluator registry state as JSON snapshot."""
        car_poev_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_poev_stage,
                "gap_ratio": r.gap_ratio_poev,
                "score": r.compute_role_readiness_score_poev(),
            }
            for r in self._car_poev_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "policy_evaluator", "entity": "RoleReadiness", "rows": car_poev_role_r_rows}, indent=2)
