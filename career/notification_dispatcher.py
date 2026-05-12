"""Enterprise LMS Career: Alert & Notification Dispatcher.

Domain Code: CAR | Module: career.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
CAR_NOTIFICATION_DISPATCHER_SEED = 258
CAR_NOTIFICATION_DISPATCHER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_NOTIFICATION_DISPATCHER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerNotificationDispatcherDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.33
    gap_ratio: float = 1.9
    salary_band: float = 88.0
    pathway_cost: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["career", "car", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_notification_dispatcher_258"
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

class CareerNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Career (CAR)."""

    def __init__(self, capacity: int = 358):
        self.capacity = capacity
        self._career_notification_dispatcher_items: Dict[str, CareerNotificationDispatcherDescriptor] = {}
        self._career_notification_dispatcher_events: List[str] = []

    def register_skill_profile_car(self, item: CareerNotificationDispatcherDescriptor) -> CareerNotificationDispatcherDescriptor:
        """Register SkillProfile descriptor inside Career notification_dispatcher."""
        uid = item.career_uid
        self._career_notification_dispatcher_items[uid] = item
        self._career_notification_dispatcher_events.append(f"CAR:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_notification_dispatcher_items.values())
        if not items:
            return {"domain": "career", "archetype": "notification_dispatcher", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerNotificationDispatcherSkillProfileRecord:
    """Alert & Notification Dispatcher record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_nodi_stage: str = "DISCOVERED"
    match_index_nodi: float = 11.2
    car_nodi_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "nodi", "skill_profile"])
    car_nodi_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_nodi(self, weight: float = 1.03) -> float:
        """Evaluate nodi weighted match_index score for SkillProfile."""
        car_nodi_skill__raw = (self.match_index_nodi * weight) + 2.2
        car_nodi_skill__clamped = max(9.0, min(158.0, car_nodi_skill__raw))
        return round(car_nodi_skill__clamped, 4)

    def validate_skill_profile_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile notification_dispatcher invariants and match_index bounds [9.0, 158.0]."""
        car_nodi_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_nodi_skill__issues.append("CAR-nodi-01: missing skill_profile_id")
        if self.match_index_nodi < 9.0 or self.match_index_nodi > 158.0:
            car_nodi_skill__issues.append(f"CAR-nodi-01: match_index={self.match_index_nodi} outside [9.0, 158.0]")
        if self.career_nodi_stage not in CAR_NOTIFICATION_DISPATCHER_STATES:
            car_nodi_skill__issues.append(f"CAR-nodi-01: invalid stage {self.career_nodi_stage}")
        return len(car_nodi_skill__issues) == 0, car_nodi_skill__issues


class CareerNotificationDispatcherSkillProfileProcessor:
    """Alert & Notification Dispatcher processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 158
    CAR_SKILL_PROFILE_FACTOR = 1.03

    def __init__(self):
        self._car_nodi_skill__registry: Dict[str, CareerNotificationDispatcherSkillProfileRecord] = {}
        self._car_nodi_skill__audit: List[str] = []

    def upsert_skill_profile_nodi(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerNotificationDispatcherSkillProfileRecord:
        """Create or update SkillProfile record with match_index in notification_dispatcher."""
        car_nodi_skill__rec = CareerNotificationDispatcherSkillProfileRecord(
            skill_profile_id=rec_id,
            career_nodi_stage=stage,
            match_index_nodi=float(value),
        )
        self._car_nodi_skill__registry[rec_id] = car_nodi_skill__rec
        self._car_nodi_skill__audit.append(f"CAR:nodi:SkillProfile:{rec_id}={value:.2f}")
        return car_nodi_skill__rec

    def quantiles_skill_profile_band(self, car_nodi_skill__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SkillProfile match_index."""
        if not car_nodi_skill__values:
            return {"entity": "SkillProfile", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_nodi_skill__sorted = sorted(round(v * self.CAR_SKILL_PROFILE_FACTOR + 2.2, 4) for v in car_nodi_skill__values)
        car_nodi_skill__k = len(car_nodi_skill__sorted) - 1
        car_nodi_skill__p25 = car_nodi_skill__sorted[int(0.25 * car_nodi_skill__k)]
        car_nodi_skill__p50 = car_nodi_skill__sorted[int(0.50 * car_nodi_skill__k)]
        car_nodi_skill__p90 = car_nodi_skill__sorted[int(0.90 * car_nodi_skill__k)]
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "p25": car_nodi_skill__p25,
            "p50": car_nodi_skill__p50,
            "p90": car_nodi_skill__p90,
        }

    def filter_skill_profile_above_nodi(self, min_match_index: float = 9.0) -> List[CareerNotificationDispatcherSkillProfileRecord]:
        """Return SkillProfile records in notification_dispatcher where match_index_nodi >= threshold."""
        return [r for r in self._car_nodi_skill__registry.values() if r.match_index_nodi >= min_match_index]

    def export_skill_profile_snapshot_nodi(self) -> str:
        """Serialize SkillProfile notification_dispatcher registry state as JSON snapshot."""
        car_nodi_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_nodi_stage,
                "match_index": r.match_index_nodi,
                "score": r.compute_skill_profile_score_nodi(),
            }
            for r in self._car_nodi_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "notification_dispatcher", "entity": "SkillProfile", "rows": car_nodi_skill__rows}, indent=2)

@dataclass
class CareerNotificationDispatcherPathwayEdgeRecord:
    """Alert & Notification Dispatcher record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_nodi_stage: str = "MATCHED"
    gap_ratio_nodi: float = 24.5
    car_nodi_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "nodi", "pathway_edge"])
    car_nodi_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_nodi(self, weight: float = 1.2) -> float:
        """Evaluate nodi weighted gap_ratio score for PathwayEdge."""
        car_nodi_pathwa_raw = (self.gap_ratio_nodi * weight) + 4.5
        car_nodi_pathwa_clamped = max(20.0, min(187.0, car_nodi_pathwa_raw))
        return round(car_nodi_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge notification_dispatcher invariants and gap_ratio bounds [20.0, 187.0]."""
        car_nodi_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_nodi_pathwa_issues.append("CAR-nodi-02: missing pathway_edge_id")
        if self.gap_ratio_nodi < 20.0 or self.gap_ratio_nodi > 187.0:
            car_nodi_pathwa_issues.append(f"CAR-nodi-02: gap_ratio={self.gap_ratio_nodi} outside [20.0, 187.0]")
        if self.career_nodi_stage not in CAR_NOTIFICATION_DISPATCHER_STATES:
            car_nodi_pathwa_issues.append(f"CAR-nodi-02: invalid stage {self.career_nodi_stage}")
        return len(car_nodi_pathwa_issues) == 0, car_nodi_pathwa_issues


class CareerNotificationDispatcherPathwayEdgeProcessor:
    """Alert & Notification Dispatcher processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 187
    CAR_PATHWAY_EDGE_FACTOR = 1.2

    def __init__(self):
        self._car_nodi_pathwa_registry: Dict[str, CareerNotificationDispatcherPathwayEdgeRecord] = {}
        self._car_nodi_pathwa_audit: List[str] = []

    def upsert_pathway_edge_nodi(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerNotificationDispatcherPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in notification_dispatcher."""
        car_nodi_pathwa_rec = CareerNotificationDispatcherPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_nodi_stage=stage,
            gap_ratio_nodi=float(value),
        )
        self._car_nodi_pathwa_registry[rec_id] = car_nodi_pathwa_rec
        self._car_nodi_pathwa_audit.append(f"CAR:nodi:PathwayEdge:{rec_id}={value:.2f}")
        return car_nodi_pathwa_rec

    def audit_pathway_edge_drift(self, car_nodi_pathwa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PathwayEdge threshold drift and integrity digest."""
        car_nodi_pathwa_breaches = [x for x in car_nodi_pathwa_obs if x < 20.0 or x > 187.0]
        car_nodi_pathwa_digest_src = f"CAR:nodi:PathwayEdge:{len(car_nodi_pathwa_obs)}:{len(car_nodi_pathwa_breaches)}"
        car_nodi_pathwa_digest = hashlib.sha256(car_nodi_pathwa_digest_src.encode("utf-8")).hexdigest()[:16]
        car_nodi_pathwa_ratio = round(len(car_nodi_pathwa_breaches) / float(len(car_nodi_pathwa_obs)), 4) if car_nodi_pathwa_obs else 0.0
        return {
            "entity": "PathwayEdge",
            "total": len(car_nodi_pathwa_obs),
            "breaches": len(car_nodi_pathwa_breaches),
            "breach_ratio": car_nodi_pathwa_ratio,
            "digest": car_nodi_pathwa_digest,
        }

    def filter_pathway_edge_above_nodi(self, min_gap_ratio: float = 23.5) -> List[CareerNotificationDispatcherPathwayEdgeRecord]:
        """Return PathwayEdge records in notification_dispatcher where gap_ratio_nodi >= threshold."""
        return [r for r in self._car_nodi_pathwa_registry.values() if r.gap_ratio_nodi >= min_gap_ratio]

    def export_pathway_edge_snapshot_nodi(self) -> str:
        """Serialize PathwayEdge notification_dispatcher registry state as JSON snapshot."""
        car_nodi_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_nodi_stage,
                "gap_ratio": r.gap_ratio_nodi,
                "score": r.compute_pathway_edge_score_nodi(),
            }
            for r in self._car_nodi_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "notification_dispatcher", "entity": "PathwayEdge", "rows": car_nodi_pathwa_rows}, indent=2)

@dataclass
class CareerNotificationDispatcherVacancyMatchRecord:
    """Alert & Notification Dispatcher record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_nodi_stage: str = "ENDORSED"
    salary_band_nodi: float = 8.1
    car_nodi_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "nodi", "vacancy_match"])
    car_nodi_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_nodi(self, weight: float = 1.37) -> float:
        """Evaluate nodi weighted salary_band score for VacancyMatch."""
        car_nodi_vacanc_raw = (self.salary_band_nodi * weight) + 2.1
        car_nodi_vacanc_clamped = max(6.0, min(66.0, car_nodi_vacanc_raw))
        return round(car_nodi_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch notification_dispatcher invariants and salary_band bounds [6.0, 66.0]."""
        car_nodi_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_nodi_vacanc_issues.append("CAR-nodi-03: missing vacancy_match_id")
        if self.salary_band_nodi < 6.0 or self.salary_band_nodi > 66.0:
            car_nodi_vacanc_issues.append(f"CAR-nodi-03: salary_band={self.salary_band_nodi} outside [6.0, 66.0]")
        if self.career_nodi_stage not in CAR_NOTIFICATION_DISPATCHER_STATES:
            car_nodi_vacanc_issues.append(f"CAR-nodi-03: invalid stage {self.career_nodi_stage}")
        return len(car_nodi_vacanc_issues) == 0, car_nodi_vacanc_issues


class CareerNotificationDispatcherVacancyMatchProcessor:
    """Alert & Notification Dispatcher processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 66
    CAR_VACANCY_MATCH_FACTOR = 1.37

    def __init__(self):
        self._car_nodi_vacanc_registry: Dict[str, CareerNotificationDispatcherVacancyMatchRecord] = {}
        self._car_nodi_vacanc_audit: List[str] = []

    def upsert_vacancy_match_nodi(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerNotificationDispatcherVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in notification_dispatcher."""
        car_nodi_vacanc_rec = CareerNotificationDispatcherVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_nodi_stage=stage,
            salary_band_nodi=float(value),
        )
        self._car_nodi_vacanc_registry[rec_id] = car_nodi_vacanc_rec
        self._car_nodi_vacanc_audit.append(f"CAR:nodi:VacancyMatch:{rec_id}={value:.2f}")
        return car_nodi_vacanc_rec

    def entropy_vacancy_match_buckets(self, car_nodi_vacanc_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for VacancyMatch."""
        if not car_nodi_vacanc_points:
            return {"entity": "VacancyMatch", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        car_nodi_vacanc_lo, car_nodi_vacanc_hi = min(car_nodi_vacanc_points), max(car_nodi_vacanc_points)
        car_nodi_vacanc_span = (car_nodi_vacanc_hi - car_nodi_vacanc_lo) or 1.0
        car_nodi_vacanc_hist = [0] * bins
        for car_nodi_vacanc_p in car_nodi_vacanc_points:
            car_nodi_vacanc_bi = min(bins - 1, int(((car_nodi_vacanc_p - car_nodi_vacanc_lo) / car_nodi_vacanc_span) * bins))
            car_nodi_vacanc_hist[car_nodi_vacanc_bi] += 1
        car_nodi_vacanc_tot = float(len(car_nodi_vacanc_points))
        car_nodi_vacanc_ent = -sum((c / car_nodi_vacanc_tot) * math.log2(c / car_nodi_vacanc_tot) for c in car_nodi_vacanc_hist if c > 0)
        return {
            "entity": "VacancyMatch",
            "bins": car_nodi_vacanc_hist,
            "entropy": round(car_nodi_vacanc_ent, 4),
        }

    def filter_vacancy_match_above_nodi(self, min_salary_band: float = 13.0) -> List[CareerNotificationDispatcherVacancyMatchRecord]:
        """Return VacancyMatch records in notification_dispatcher where salary_band_nodi >= threshold."""
        return [r for r in self._car_nodi_vacanc_registry.values() if r.salary_band_nodi >= min_salary_band]

    def export_vacancy_match_snapshot_nodi(self) -> str:
        """Serialize VacancyMatch notification_dispatcher registry state as JSON snapshot."""
        car_nodi_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_nodi_stage,
                "salary_band": r.salary_band_nodi,
                "score": r.compute_vacancy_match_score_nodi(),
            }
            for r in self._car_nodi_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "notification_dispatcher", "entity": "VacancyMatch", "rows": car_nodi_vacanc_rows}, indent=2)

@dataclass
class CareerNotificationDispatcherResumeKeywordRecord:
    """Alert & Notification Dispatcher record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_nodi_stage: str = "PLACED"
    pathway_cost_nodi: float = 21.4
    car_nodi_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "nodi", "resume_keyword"])
    car_nodi_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_nodi(self, weight: float = 1.54) -> float:
        """Evaluate nodi weighted pathway_cost score for ResumeKeyword."""
        car_nodi_resume_raw = (self.pathway_cost_nodi * weight) + 4.4
        car_nodi_resume_clamped = max(17.0, min(95.0, car_nodi_resume_raw))
        return round(car_nodi_resume_clamped, 4)

    def validate_resume_keyword_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword notification_dispatcher invariants and pathway_cost bounds [17.0, 95.0]."""
        car_nodi_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_nodi_resume_issues.append("CAR-nodi-04: missing resume_keyword_id")
        if self.pathway_cost_nodi < 17.0 or self.pathway_cost_nodi > 95.0:
            car_nodi_resume_issues.append(f"CAR-nodi-04: pathway_cost={self.pathway_cost_nodi} outside [17.0, 95.0]")
        if self.career_nodi_stage not in CAR_NOTIFICATION_DISPATCHER_STATES:
            car_nodi_resume_issues.append(f"CAR-nodi-04: invalid stage {self.career_nodi_stage}")
        return len(car_nodi_resume_issues) == 0, car_nodi_resume_issues


class CareerNotificationDispatcherResumeKeywordProcessor:
    """Alert & Notification Dispatcher processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 95
    CAR_RESUME_KEYWORD_FACTOR = 1.54

    def __init__(self):
        self._car_nodi_resume_registry: Dict[str, CareerNotificationDispatcherResumeKeywordRecord] = {}
        self._car_nodi_resume_audit: List[str] = []

    def upsert_resume_keyword_nodi(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerNotificationDispatcherResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in notification_dispatcher."""
        car_nodi_resume_rec = CareerNotificationDispatcherResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_nodi_stage=stage,
            pathway_cost_nodi=float(value),
        )
        self._car_nodi_resume_registry[rec_id] = car_nodi_resume_rec
        self._car_nodi_resume_audit.append(f"CAR:nodi:ResumeKeyword:{rec_id}={value:.2f}")
        return car_nodi_resume_rec

    def evaluate_resume_keyword_cohort(self, car_nodi_resume_samples: List[float]) -> Dict[str, Any]:
        """Compute ResumeKeyword cohort dispersion and z-score outlier count."""
        if not car_nodi_resume_samples:
            return {"entity": "ResumeKeyword", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        car_nodi_resume_scaled = [round((v * self.CAR_RESUME_KEYWORD_FACTOR) + 4.4, 4) for v in car_nodi_resume_samples]
        car_nodi_resume_n = len(car_nodi_resume_scaled)
        car_nodi_resume_mean = sum(car_nodi_resume_scaled) / float(car_nodi_resume_n)
        car_nodi_resume_var = sum((x - car_nodi_resume_mean) ** 2 for x in car_nodi_resume_scaled) / float(car_nodi_resume_n)
        car_nodi_resume_std = math.sqrt(car_nodi_resume_var) or 1e-6
        car_nodi_resume_outliers = sum(1 for x in car_nodi_resume_scaled if abs(x - car_nodi_resume_mean) > 2.0 * car_nodi_resume_std)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "count": car_nodi_resume_n,
            "mean": round(car_nodi_resume_mean, 4),
            "std_dev": round(car_nodi_resume_std, 4),
            "outliers": car_nodi_resume_outliers,
        }

    def filter_resume_keyword_above_nodi(self, min_pathway_cost: float = 27.5) -> List[CareerNotificationDispatcherResumeKeywordRecord]:
        """Return ResumeKeyword records in notification_dispatcher where pathway_cost_nodi >= threshold."""
        return [r for r in self._car_nodi_resume_registry.values() if r.pathway_cost_nodi >= min_pathway_cost]

    def export_resume_keyword_snapshot_nodi(self) -> str:
        """Serialize ResumeKeyword notification_dispatcher registry state as JSON snapshot."""
        car_nodi_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_nodi_stage,
                "pathway_cost": r.pathway_cost_nodi,
                "score": r.compute_resume_keyword_score_nodi(),
            }
            for r in self._car_nodi_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "notification_dispatcher", "entity": "ResumeKeyword", "rows": car_nodi_resume_rows}, indent=2)

@dataclass
class CareerNotificationDispatcherAdvisorTargetRecord:
    """Alert & Notification Dispatcher record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_nodi_stage: str = "DISCOVERED"
    match_index_nodi: float = 5.0
    car_nodi_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "nodi", "advisor_target"])
    car_nodi_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_nodi(self, weight: float = 1.71) -> float:
        """Evaluate nodi weighted match_index score for AdvisorTarget."""
        car_nodi_adviso_raw = (self.match_index_nodi * weight) + 2.0
        car_nodi_adviso_clamped = max(3.0, min(124.0, car_nodi_adviso_raw))
        return round(car_nodi_adviso_clamped, 4)

    def validate_advisor_target_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget notification_dispatcher invariants and match_index bounds [3.0, 124.0]."""
        car_nodi_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_nodi_adviso_issues.append("CAR-nodi-05: missing advisor_target_id")
        if self.match_index_nodi < 3.0 or self.match_index_nodi > 124.0:
            car_nodi_adviso_issues.append(f"CAR-nodi-05: match_index={self.match_index_nodi} outside [3.0, 124.0]")
        if self.career_nodi_stage not in CAR_NOTIFICATION_DISPATCHER_STATES:
            car_nodi_adviso_issues.append(f"CAR-nodi-05: invalid stage {self.career_nodi_stage}")
        return len(car_nodi_adviso_issues) == 0, car_nodi_adviso_issues


class CareerNotificationDispatcherAdvisorTargetProcessor:
    """Alert & Notification Dispatcher processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 124
    CAR_ADVISOR_TARGET_FACTOR = 1.71

    def __init__(self):
        self._car_nodi_adviso_registry: Dict[str, CareerNotificationDispatcherAdvisorTargetRecord] = {}
        self._car_nodi_adviso_audit: List[str] = []

    def upsert_advisor_target_nodi(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerNotificationDispatcherAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in notification_dispatcher."""
        car_nodi_adviso_rec = CareerNotificationDispatcherAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_nodi_stage=stage,
            match_index_nodi=float(value),
        )
        self._car_nodi_adviso_registry[rec_id] = car_nodi_adviso_rec
        self._car_nodi_adviso_audit.append(f"CAR:nodi:AdvisorTarget:{rec_id}={value:.2f}")
        return car_nodi_adviso_rec

    def smooth_advisor_target_series(self, car_nodi_adviso_series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over AdvisorTarget match_index time series."""
        if not car_nodi_adviso_series:
            return {"entity": "AdvisorTarget", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        car_nodi_adviso_ema = car_nodi_adviso_series[0] * self.CAR_ADVISOR_TARGET_FACTOR
        car_nodi_adviso_prev = car_nodi_adviso_ema
        for car_nodi_adviso_pt in car_nodi_adviso_series[1:]:
            car_nodi_adviso_prev = car_nodi_adviso_ema
            car_nodi_adviso_adj = (car_nodi_adviso_pt * self.CAR_ADVISOR_TARGET_FACTOR) + 2.0
            car_nodi_adviso_ema = (alpha * car_nodi_adviso_adj) + ((1.0 - alpha) * car_nodi_adviso_ema)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "ema": round(car_nodi_adviso_ema, 4),
            "slope": round(car_nodi_adviso_ema - car_nodi_adviso_prev, 4),
        }

    def filter_advisor_target_above_nodi(self, min_match_index: float = 17.0) -> List[CareerNotificationDispatcherAdvisorTargetRecord]:
        """Return AdvisorTarget records in notification_dispatcher where match_index_nodi >= threshold."""
        return [r for r in self._car_nodi_adviso_registry.values() if r.match_index_nodi >= min_match_index]

    def export_advisor_target_snapshot_nodi(self) -> str:
        """Serialize AdvisorTarget notification_dispatcher registry state as JSON snapshot."""
        car_nodi_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_nodi_stage,
                "match_index": r.match_index_nodi,
                "score": r.compute_advisor_target_score_nodi(),
            }
            for r in self._car_nodi_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "notification_dispatcher", "entity": "AdvisorTarget", "rows": car_nodi_adviso_rows}, indent=2)

@dataclass
class CareerNotificationDispatcherRoleReadinessRecord:
    """Alert & Notification Dispatcher record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_nodi_stage: str = "MATCHED"
    gap_ratio_nodi: float = 18.3
    car_nodi_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "nodi", "role_readiness"])
    car_nodi_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_nodi(self, weight: float = 1.03) -> float:
        """Evaluate nodi weighted gap_ratio score for RoleReadiness."""
        car_nodi_role_r_raw = (self.gap_ratio_nodi * weight) + 4.3
        car_nodi_role_r_clamped = max(14.0, min(153.0, car_nodi_role_r_raw))
        return round(car_nodi_role_r_clamped, 4)

    def validate_role_readiness_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness notification_dispatcher invariants and gap_ratio bounds [14.0, 153.0]."""
        car_nodi_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_nodi_role_r_issues.append("CAR-nodi-06: missing role_readiness_id")
        if self.gap_ratio_nodi < 14.0 or self.gap_ratio_nodi > 153.0:
            car_nodi_role_r_issues.append(f"CAR-nodi-06: gap_ratio={self.gap_ratio_nodi} outside [14.0, 153.0]")
        if self.career_nodi_stage not in CAR_NOTIFICATION_DISPATCHER_STATES:
            car_nodi_role_r_issues.append(f"CAR-nodi-06: invalid stage {self.career_nodi_stage}")
        return len(car_nodi_role_r_issues) == 0, car_nodi_role_r_issues


class CareerNotificationDispatcherRoleReadinessProcessor:
    """Alert & Notification Dispatcher processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 153
    CAR_ROLE_READINESS_FACTOR = 1.03

    def __init__(self):
        self._car_nodi_role_r_registry: Dict[str, CareerNotificationDispatcherRoleReadinessRecord] = {}
        self._car_nodi_role_r_audit: List[str] = []

    def upsert_role_readiness_nodi(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerNotificationDispatcherRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in notification_dispatcher."""
        car_nodi_role_r_rec = CareerNotificationDispatcherRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_nodi_stage=stage,
            gap_ratio_nodi=float(value),
        )
        self._car_nodi_role_r_registry[rec_id] = car_nodi_role_r_rec
        self._car_nodi_role_r_audit.append(f"CAR:nodi:RoleReadiness:{rec_id}={value:.2f}")
        return car_nodi_role_r_rec

    def quantiles_role_readiness_band(self, car_nodi_role_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleReadiness gap_ratio."""
        if not car_nodi_role_r_values:
            return {"entity": "RoleReadiness", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_nodi_role_r_sorted = sorted(round(v * self.CAR_ROLE_READINESS_FACTOR + 4.3, 4) for v in car_nodi_role_r_values)
        car_nodi_role_r_k = len(car_nodi_role_r_sorted) - 1
        car_nodi_role_r_p25 = car_nodi_role_r_sorted[int(0.25 * car_nodi_role_r_k)]
        car_nodi_role_r_p50 = car_nodi_role_r_sorted[int(0.50 * car_nodi_role_r_k)]
        car_nodi_role_r_p90 = car_nodi_role_r_sorted[int(0.90 * car_nodi_role_r_k)]
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "p25": car_nodi_role_r_p25,
            "p50": car_nodi_role_r_p50,
            "p90": car_nodi_role_r_p90,
        }

    def filter_role_readiness_above_nodi(self, min_gap_ratio: float = 31.5) -> List[CareerNotificationDispatcherRoleReadinessRecord]:
        """Return RoleReadiness records in notification_dispatcher where gap_ratio_nodi >= threshold."""
        return [r for r in self._car_nodi_role_r_registry.values() if r.gap_ratio_nodi >= min_gap_ratio]

    def export_role_readiness_snapshot_nodi(self) -> str:
        """Serialize RoleReadiness notification_dispatcher registry state as JSON snapshot."""
        car_nodi_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_nodi_stage,
                "gap_ratio": r.gap_ratio_nodi,
                "score": r.compute_role_readiness_score_nodi(),
            }
            for r in self._car_nodi_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "notification_dispatcher", "entity": "RoleReadiness", "rows": car_nodi_role_r_rows}, indent=2)
