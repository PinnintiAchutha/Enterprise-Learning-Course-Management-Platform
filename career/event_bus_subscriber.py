"""Enterprise LMS Career: Domain Event Bus Subscriber.

Domain Code: CAR | Module: career.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
CAR_EVENT_BUS_SUBSCRIBER_SEED = 160
CAR_EVENT_BUS_SUBSCRIBER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_EVENT_BUS_SUBSCRIBER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerEventBusSubscriberDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.35
    gap_ratio: float = 1.5
    salary_band: float = 80.0
    pathway_cost: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["career", "car", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_event_bus_subscriber_160"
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

class CareerEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Career (CAR)."""

    def __init__(self, capacity: int = 260):
        self.capacity = capacity
        self._career_event_bus_subscriber_items: Dict[str, CareerEventBusSubscriberDescriptor] = {}
        self._career_event_bus_subscriber_events: List[str] = []

    def register_skill_profile_car(self, item: CareerEventBusSubscriberDescriptor) -> CareerEventBusSubscriberDescriptor:
        """Register SkillProfile descriptor inside Career event_bus_subscriber."""
        uid = item.career_uid
        self._career_event_bus_subscriber_items[uid] = item
        self._career_event_bus_subscriber_events.append(f"CAR:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_pathway_edge_car(self) -> Dict[str, Any]:
        """Summarize match_index and gap_ratio across registered PathwayEdge records."""
        items = list(self._career_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "career", "archetype": "event_bus_subscriber", "count": 0, "match_index_avg": 0.0}
        avg_m0 = sum(getattr(it, "match_index", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "gap_ratio", 0.0) for it in items) / len(items)
        return {
            "domain": "career",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "match_index_avg": round(avg_m0, 4),
            "gap_ratio_avg": round(avg_m1, 4),
        }

@dataclass
class CareerEventBusSubscriberSkillProfileRecord:
    """Domain Event Bus Subscriber record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_evbusu_stage: str = "DISCOVERED"
    match_index_evbusu: float = 12.0
    car_evbusu_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "evbusu", "skill_profile"])
    car_evbusu_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_evbusu(self, weight: float = 1.75) -> float:
        """Evaluate evbusu weighted match_index score for SkillProfile."""
        car_evbusu_skill__raw = (self.match_index_evbusu * weight) + 1.0
        car_evbusu_skill__clamped = max(11.0, min(60.0, car_evbusu_skill__raw))
        return round(car_evbusu_skill__clamped, 4)

    def validate_skill_profile_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile event_bus_subscriber invariants and match_index bounds [11.0, 60.0]."""
        car_evbusu_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_evbusu_skill__issues.append("CAR-evbusu-01: missing skill_profile_id")
        if self.match_index_evbusu < 11.0 or self.match_index_evbusu > 60.0:
            car_evbusu_skill__issues.append(f"CAR-evbusu-01: match_index={self.match_index_evbusu} outside [11.0, 60.0]")
        if self.career_evbusu_stage not in CAR_EVENT_BUS_SUBSCRIBER_STATES:
            car_evbusu_skill__issues.append(f"CAR-evbusu-01: invalid stage {self.career_evbusu_stage}")
        return len(car_evbusu_skill__issues) == 0, car_evbusu_skill__issues


class CareerEventBusSubscriberSkillProfileProcessor:
    """Domain Event Bus Subscriber processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 60
    CAR_SKILL_PROFILE_FACTOR = 1.75

    def __init__(self):
        self._car_evbusu_skill__registry: Dict[str, CareerEventBusSubscriberSkillProfileRecord] = {}
        self._car_evbusu_skill__audit: List[str] = []

    def upsert_skill_profile_evbusu(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerEventBusSubscriberSkillProfileRecord:
        """Create or update SkillProfile record with match_index in event_bus_subscriber."""
        car_evbusu_skill__rec = CareerEventBusSubscriberSkillProfileRecord(
            skill_profile_id=rec_id,
            career_evbusu_stage=stage,
            match_index_evbusu=float(value),
        )
        self._car_evbusu_skill__registry[rec_id] = car_evbusu_skill__rec
        self._car_evbusu_skill__audit.append(f"CAR:evbusu:SkillProfile:{rec_id}={value:.2f}")
        return car_evbusu_skill__rec

    def audit_skill_profile_drift(self, car_evbusu_skill__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SkillProfile threshold drift and integrity digest."""
        car_evbusu_skill__breaches = [x for x in car_evbusu_skill__obs if x < 11.0 or x > 60.0]
        car_evbusu_skill__digest_src = f"CAR:evbusu:SkillProfile:{len(car_evbusu_skill__obs)}:{len(car_evbusu_skill__breaches)}"
        car_evbusu_skill__digest = hashlib.sha256(car_evbusu_skill__digest_src.encode("utf-8")).hexdigest()[:16]
        car_evbusu_skill__ratio = round(len(car_evbusu_skill__breaches) / float(len(car_evbusu_skill__obs)), 4) if car_evbusu_skill__obs else 0.0
        return {
            "entity": "SkillProfile",
            "total": len(car_evbusu_skill__obs),
            "breaches": len(car_evbusu_skill__breaches),
            "breach_ratio": car_evbusu_skill__ratio,
            "digest": car_evbusu_skill__digest,
        }

    def filter_skill_profile_above_evbusu(self, min_match_index: float = 11.0) -> List[CareerEventBusSubscriberSkillProfileRecord]:
        """Return SkillProfile records in event_bus_subscriber where match_index_evbusu >= threshold."""
        return [r for r in self._car_evbusu_skill__registry.values() if r.match_index_evbusu >= min_match_index]

    def export_skill_profile_snapshot_evbusu(self) -> str:
        """Serialize SkillProfile event_bus_subscriber registry state as JSON snapshot."""
        car_evbusu_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_evbusu_stage,
                "match_index": r.match_index_evbusu,
                "score": r.compute_skill_profile_score_evbusu(),
            }
            for r in self._car_evbusu_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "event_bus_subscriber", "entity": "SkillProfile", "rows": car_evbusu_skill__rows}, indent=2)

@dataclass
class CareerEventBusSubscriberPathwayEdgeRecord:
    """Domain Event Bus Subscriber record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_evbusu_stage: str = "MATCHED"
    gap_ratio_evbusu: float = 24.9
    car_evbusu_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "evbusu", "pathway_edge"])
    car_evbusu_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_evbusu(self, weight: float = 1.07) -> float:
        """Evaluate evbusu weighted gap_ratio score for PathwayEdge."""
        car_evbusu_pathwa_raw = (self.gap_ratio_evbusu * weight) + 2.9
        car_evbusu_pathwa_clamped = max(22.0, min(89.0, car_evbusu_pathwa_raw))
        return round(car_evbusu_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge event_bus_subscriber invariants and gap_ratio bounds [22.0, 89.0]."""
        car_evbusu_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_evbusu_pathwa_issues.append("CAR-evbusu-02: missing pathway_edge_id")
        if self.gap_ratio_evbusu < 22.0 or self.gap_ratio_evbusu > 89.0:
            car_evbusu_pathwa_issues.append(f"CAR-evbusu-02: gap_ratio={self.gap_ratio_evbusu} outside [22.0, 89.0]")
        if self.career_evbusu_stage not in CAR_EVENT_BUS_SUBSCRIBER_STATES:
            car_evbusu_pathwa_issues.append(f"CAR-evbusu-02: invalid stage {self.career_evbusu_stage}")
        return len(car_evbusu_pathwa_issues) == 0, car_evbusu_pathwa_issues


class CareerEventBusSubscriberPathwayEdgeProcessor:
    """Domain Event Bus Subscriber processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 89
    CAR_PATHWAY_EDGE_FACTOR = 1.07

    def __init__(self):
        self._car_evbusu_pathwa_registry: Dict[str, CareerEventBusSubscriberPathwayEdgeRecord] = {}
        self._car_evbusu_pathwa_audit: List[str] = []

    def upsert_pathway_edge_evbusu(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerEventBusSubscriberPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in event_bus_subscriber."""
        car_evbusu_pathwa_rec = CareerEventBusSubscriberPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_evbusu_stage=stage,
            gap_ratio_evbusu=float(value),
        )
        self._car_evbusu_pathwa_registry[rec_id] = car_evbusu_pathwa_rec
        self._car_evbusu_pathwa_audit.append(f"CAR:evbusu:PathwayEdge:{rec_id}={value:.2f}")
        return car_evbusu_pathwa_rec

    def entropy_pathway_edge_buckets(self, car_evbusu_pathwa_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PathwayEdge."""
        if not car_evbusu_pathwa_points:
            return {"entity": "PathwayEdge", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        car_evbusu_pathwa_lo, car_evbusu_pathwa_hi = min(car_evbusu_pathwa_points), max(car_evbusu_pathwa_points)
        car_evbusu_pathwa_span = (car_evbusu_pathwa_hi - car_evbusu_pathwa_lo) or 1.0
        car_evbusu_pathwa_hist = [0] * bins
        for car_evbusu_pathwa_p in car_evbusu_pathwa_points:
            car_evbusu_pathwa_bi = min(bins - 1, int(((car_evbusu_pathwa_p - car_evbusu_pathwa_lo) / car_evbusu_pathwa_span) * bins))
            car_evbusu_pathwa_hist[car_evbusu_pathwa_bi] += 1
        car_evbusu_pathwa_tot = float(len(car_evbusu_pathwa_points))
        car_evbusu_pathwa_ent = -sum((c / car_evbusu_pathwa_tot) * math.log2(c / car_evbusu_pathwa_tot) for c in car_evbusu_pathwa_hist if c > 0)
        return {
            "entity": "PathwayEdge",
            "bins": car_evbusu_pathwa_hist,
            "entropy": round(car_evbusu_pathwa_ent, 4),
        }

    def filter_pathway_edge_above_evbusu(self, min_gap_ratio: float = 25.5) -> List[CareerEventBusSubscriberPathwayEdgeRecord]:
        """Return PathwayEdge records in event_bus_subscriber where gap_ratio_evbusu >= threshold."""
        return [r for r in self._car_evbusu_pathwa_registry.values() if r.gap_ratio_evbusu >= min_gap_ratio]

    def export_pathway_edge_snapshot_evbusu(self) -> str:
        """Serialize PathwayEdge event_bus_subscriber registry state as JSON snapshot."""
        car_evbusu_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_evbusu_stage,
                "gap_ratio": r.gap_ratio_evbusu,
                "score": r.compute_pathway_edge_score_evbusu(),
            }
            for r in self._car_evbusu_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "event_bus_subscriber", "entity": "PathwayEdge", "rows": car_evbusu_pathwa_rows}, indent=2)

@dataclass
class CareerEventBusSubscriberVacancyMatchRecord:
    """Domain Event Bus Subscriber record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_evbusu_stage: str = "ENDORSED"
    salary_band_evbusu: float = 8.1
    car_evbusu_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "evbusu", "vacancy_match"])
    car_evbusu_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_evbusu(self, weight: float = 1.24) -> float:
        """Evaluate evbusu weighted salary_band score for VacancyMatch."""
        car_evbusu_vacanc_raw = (self.salary_band_evbusu * weight) + 0.1
        car_evbusu_vacanc_clamped = max(8.0, min(118.0, car_evbusu_vacanc_raw))
        return round(car_evbusu_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch event_bus_subscriber invariants and salary_band bounds [8.0, 118.0]."""
        car_evbusu_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_evbusu_vacanc_issues.append("CAR-evbusu-03: missing vacancy_match_id")
        if self.salary_band_evbusu < 8.0 or self.salary_band_evbusu > 118.0:
            car_evbusu_vacanc_issues.append(f"CAR-evbusu-03: salary_band={self.salary_band_evbusu} outside [8.0, 118.0]")
        if self.career_evbusu_stage not in CAR_EVENT_BUS_SUBSCRIBER_STATES:
            car_evbusu_vacanc_issues.append(f"CAR-evbusu-03: invalid stage {self.career_evbusu_stage}")
        return len(car_evbusu_vacanc_issues) == 0, car_evbusu_vacanc_issues


class CareerEventBusSubscriberVacancyMatchProcessor:
    """Domain Event Bus Subscriber processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 118
    CAR_VACANCY_MATCH_FACTOR = 1.24

    def __init__(self):
        self._car_evbusu_vacanc_registry: Dict[str, CareerEventBusSubscriberVacancyMatchRecord] = {}
        self._car_evbusu_vacanc_audit: List[str] = []

    def upsert_vacancy_match_evbusu(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerEventBusSubscriberVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in event_bus_subscriber."""
        car_evbusu_vacanc_rec = CareerEventBusSubscriberVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_evbusu_stage=stage,
            salary_band_evbusu=float(value),
        )
        self._car_evbusu_vacanc_registry[rec_id] = car_evbusu_vacanc_rec
        self._car_evbusu_vacanc_audit.append(f"CAR:evbusu:VacancyMatch:{rec_id}={value:.2f}")
        return car_evbusu_vacanc_rec

    def evaluate_vacancy_match_cohort(self, car_evbusu_vacanc_samples: List[float]) -> Dict[str, Any]:
        """Compute VacancyMatch cohort dispersion and z-score outlier count."""
        if not car_evbusu_vacanc_samples:
            return {"entity": "VacancyMatch", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        car_evbusu_vacanc_scaled = [round((v * self.CAR_VACANCY_MATCH_FACTOR) + 0.1, 4) for v in car_evbusu_vacanc_samples]
        car_evbusu_vacanc_n = len(car_evbusu_vacanc_scaled)
        car_evbusu_vacanc_mean = sum(car_evbusu_vacanc_scaled) / float(car_evbusu_vacanc_n)
        car_evbusu_vacanc_var = sum((x - car_evbusu_vacanc_mean) ** 2 for x in car_evbusu_vacanc_scaled) / float(car_evbusu_vacanc_n)
        car_evbusu_vacanc_std = math.sqrt(car_evbusu_vacanc_var) or 1e-6
        car_evbusu_vacanc_outliers = sum(1 for x in car_evbusu_vacanc_scaled if abs(x - car_evbusu_vacanc_mean) > 2.0 * car_evbusu_vacanc_std)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "count": car_evbusu_vacanc_n,
            "mean": round(car_evbusu_vacanc_mean, 4),
            "std_dev": round(car_evbusu_vacanc_std, 4),
            "outliers": car_evbusu_vacanc_outliers,
        }

    def filter_vacancy_match_above_evbusu(self, min_salary_band: float = 15.0) -> List[CareerEventBusSubscriberVacancyMatchRecord]:
        """Return VacancyMatch records in event_bus_subscriber where salary_band_evbusu >= threshold."""
        return [r for r in self._car_evbusu_vacanc_registry.values() if r.salary_band_evbusu >= min_salary_band]

    def export_vacancy_match_snapshot_evbusu(self) -> str:
        """Serialize VacancyMatch event_bus_subscriber registry state as JSON snapshot."""
        car_evbusu_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_evbusu_stage,
                "salary_band": r.salary_band_evbusu,
                "score": r.compute_vacancy_match_score_evbusu(),
            }
            for r in self._car_evbusu_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "event_bus_subscriber", "entity": "VacancyMatch", "rows": car_evbusu_vacanc_rows}, indent=2)

@dataclass
class CareerEventBusSubscriberResumeKeywordRecord:
    """Domain Event Bus Subscriber record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_evbusu_stage: str = "PLACED"
    pathway_cost_evbusu: float = 21.0
    car_evbusu_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "evbusu", "resume_keyword"])
    car_evbusu_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_evbusu(self, weight: float = 1.41) -> float:
        """Evaluate evbusu weighted pathway_cost score for ResumeKeyword."""
        car_evbusu_resume_raw = (self.pathway_cost_evbusu * weight) + 2.0
        car_evbusu_resume_clamped = max(19.0, min(147.0, car_evbusu_resume_raw))
        return round(car_evbusu_resume_clamped, 4)

    def validate_resume_keyword_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword event_bus_subscriber invariants and pathway_cost bounds [19.0, 147.0]."""
        car_evbusu_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_evbusu_resume_issues.append("CAR-evbusu-04: missing resume_keyword_id")
        if self.pathway_cost_evbusu < 19.0 or self.pathway_cost_evbusu > 147.0:
            car_evbusu_resume_issues.append(f"CAR-evbusu-04: pathway_cost={self.pathway_cost_evbusu} outside [19.0, 147.0]")
        if self.career_evbusu_stage not in CAR_EVENT_BUS_SUBSCRIBER_STATES:
            car_evbusu_resume_issues.append(f"CAR-evbusu-04: invalid stage {self.career_evbusu_stage}")
        return len(car_evbusu_resume_issues) == 0, car_evbusu_resume_issues


class CareerEventBusSubscriberResumeKeywordProcessor:
    """Domain Event Bus Subscriber processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 147
    CAR_RESUME_KEYWORD_FACTOR = 1.41

    def __init__(self):
        self._car_evbusu_resume_registry: Dict[str, CareerEventBusSubscriberResumeKeywordRecord] = {}
        self._car_evbusu_resume_audit: List[str] = []

    def upsert_resume_keyword_evbusu(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerEventBusSubscriberResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in event_bus_subscriber."""
        car_evbusu_resume_rec = CareerEventBusSubscriberResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_evbusu_stage=stage,
            pathway_cost_evbusu=float(value),
        )
        self._car_evbusu_resume_registry[rec_id] = car_evbusu_resume_rec
        self._car_evbusu_resume_audit.append(f"CAR:evbusu:ResumeKeyword:{rec_id}={value:.2f}")
        return car_evbusu_resume_rec

    def smooth_resume_keyword_series(self, car_evbusu_resume_series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over ResumeKeyword pathway_cost time series."""
        if not car_evbusu_resume_series:
            return {"entity": "ResumeKeyword", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        car_evbusu_resume_ema = car_evbusu_resume_series[0] * self.CAR_RESUME_KEYWORD_FACTOR
        car_evbusu_resume_prev = car_evbusu_resume_ema
        for car_evbusu_resume_pt in car_evbusu_resume_series[1:]:
            car_evbusu_resume_prev = car_evbusu_resume_ema
            car_evbusu_resume_adj = (car_evbusu_resume_pt * self.CAR_RESUME_KEYWORD_FACTOR) + 2.0
            car_evbusu_resume_ema = (alpha * car_evbusu_resume_adj) + ((1.0 - alpha) * car_evbusu_resume_ema)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "ema": round(car_evbusu_resume_ema, 4),
            "slope": round(car_evbusu_resume_ema - car_evbusu_resume_prev, 4),
        }

    def filter_resume_keyword_above_evbusu(self, min_pathway_cost: float = 29.5) -> List[CareerEventBusSubscriberResumeKeywordRecord]:
        """Return ResumeKeyword records in event_bus_subscriber where pathway_cost_evbusu >= threshold."""
        return [r for r in self._car_evbusu_resume_registry.values() if r.pathway_cost_evbusu >= min_pathway_cost]

    def export_resume_keyword_snapshot_evbusu(self) -> str:
        """Serialize ResumeKeyword event_bus_subscriber registry state as JSON snapshot."""
        car_evbusu_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_evbusu_stage,
                "pathway_cost": r.pathway_cost_evbusu,
                "score": r.compute_resume_keyword_score_evbusu(),
            }
            for r in self._car_evbusu_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "event_bus_subscriber", "entity": "ResumeKeyword", "rows": car_evbusu_resume_rows}, indent=2)

@dataclass
class CareerEventBusSubscriberAdvisorTargetRecord:
    """Domain Event Bus Subscriber record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_evbusu_stage: str = "DISCOVERED"
    match_index_evbusu: float = 8.9
    car_evbusu_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "evbusu", "advisor_target"])
    car_evbusu_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_evbusu(self, weight: float = 1.58) -> float:
        """Evaluate evbusu weighted match_index score for AdvisorTarget."""
        car_evbusu_adviso_raw = (self.match_index_evbusu * weight) + 3.9
        car_evbusu_adviso_clamped = max(5.0, min(176.0, car_evbusu_adviso_raw))
        return round(car_evbusu_adviso_clamped, 4)

    def validate_advisor_target_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget event_bus_subscriber invariants and match_index bounds [5.0, 176.0]."""
        car_evbusu_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_evbusu_adviso_issues.append("CAR-evbusu-05: missing advisor_target_id")
        if self.match_index_evbusu < 5.0 or self.match_index_evbusu > 176.0:
            car_evbusu_adviso_issues.append(f"CAR-evbusu-05: match_index={self.match_index_evbusu} outside [5.0, 176.0]")
        if self.career_evbusu_stage not in CAR_EVENT_BUS_SUBSCRIBER_STATES:
            car_evbusu_adviso_issues.append(f"CAR-evbusu-05: invalid stage {self.career_evbusu_stage}")
        return len(car_evbusu_adviso_issues) == 0, car_evbusu_adviso_issues


class CareerEventBusSubscriberAdvisorTargetProcessor:
    """Domain Event Bus Subscriber processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 176
    CAR_ADVISOR_TARGET_FACTOR = 1.58

    def __init__(self):
        self._car_evbusu_adviso_registry: Dict[str, CareerEventBusSubscriberAdvisorTargetRecord] = {}
        self._car_evbusu_adviso_audit: List[str] = []

    def upsert_advisor_target_evbusu(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerEventBusSubscriberAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in event_bus_subscriber."""
        car_evbusu_adviso_rec = CareerEventBusSubscriberAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_evbusu_stage=stage,
            match_index_evbusu=float(value),
        )
        self._car_evbusu_adviso_registry[rec_id] = car_evbusu_adviso_rec
        self._car_evbusu_adviso_audit.append(f"CAR:evbusu:AdvisorTarget:{rec_id}={value:.2f}")
        return car_evbusu_adviso_rec

    def quantiles_advisor_target_band(self, car_evbusu_adviso_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdvisorTarget match_index."""
        if not car_evbusu_adviso_values:
            return {"entity": "AdvisorTarget", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_evbusu_adviso_sorted = sorted(round(v * self.CAR_ADVISOR_TARGET_FACTOR + 3.9, 4) for v in car_evbusu_adviso_values)
        car_evbusu_adviso_k = len(car_evbusu_adviso_sorted) - 1
        car_evbusu_adviso_p25 = car_evbusu_adviso_sorted[int(0.25 * car_evbusu_adviso_k)]
        car_evbusu_adviso_p50 = car_evbusu_adviso_sorted[int(0.50 * car_evbusu_adviso_k)]
        car_evbusu_adviso_p90 = car_evbusu_adviso_sorted[int(0.90 * car_evbusu_adviso_k)]
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "p25": car_evbusu_adviso_p25,
            "p50": car_evbusu_adviso_p50,
            "p90": car_evbusu_adviso_p90,
        }

    def filter_advisor_target_above_evbusu(self, min_match_index: float = 19.0) -> List[CareerEventBusSubscriberAdvisorTargetRecord]:
        """Return AdvisorTarget records in event_bus_subscriber where match_index_evbusu >= threshold."""
        return [r for r in self._car_evbusu_adviso_registry.values() if r.match_index_evbusu >= min_match_index]

    def export_advisor_target_snapshot_evbusu(self) -> str:
        """Serialize AdvisorTarget event_bus_subscriber registry state as JSON snapshot."""
        car_evbusu_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_evbusu_stage,
                "match_index": r.match_index_evbusu,
                "score": r.compute_advisor_target_score_evbusu(),
            }
            for r in self._car_evbusu_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "event_bus_subscriber", "entity": "AdvisorTarget", "rows": car_evbusu_adviso_rows}, indent=2)

@dataclass
class CareerEventBusSubscriberRoleReadinessRecord:
    """Domain Event Bus Subscriber record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_evbusu_stage: str = "MATCHED"
    gap_ratio_evbusu: float = 17.1
    car_evbusu_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "evbusu", "role_readiness"])
    car_evbusu_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_evbusu(self, weight: float = 1.75) -> float:
        """Evaluate evbusu weighted gap_ratio score for RoleReadiness."""
        car_evbusu_role_r_raw = (self.gap_ratio_evbusu * weight) + 1.1
        car_evbusu_role_r_clamped = max(16.0, min(55.0, car_evbusu_role_r_raw))
        return round(car_evbusu_role_r_clamped, 4)

    def validate_role_readiness_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness event_bus_subscriber invariants and gap_ratio bounds [16.0, 55.0]."""
        car_evbusu_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_evbusu_role_r_issues.append("CAR-evbusu-06: missing role_readiness_id")
        if self.gap_ratio_evbusu < 16.0 or self.gap_ratio_evbusu > 55.0:
            car_evbusu_role_r_issues.append(f"CAR-evbusu-06: gap_ratio={self.gap_ratio_evbusu} outside [16.0, 55.0]")
        if self.career_evbusu_stage not in CAR_EVENT_BUS_SUBSCRIBER_STATES:
            car_evbusu_role_r_issues.append(f"CAR-evbusu-06: invalid stage {self.career_evbusu_stage}")
        return len(car_evbusu_role_r_issues) == 0, car_evbusu_role_r_issues


class CareerEventBusSubscriberRoleReadinessProcessor:
    """Domain Event Bus Subscriber processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 55
    CAR_ROLE_READINESS_FACTOR = 1.75

    def __init__(self):
        self._car_evbusu_role_r_registry: Dict[str, CareerEventBusSubscriberRoleReadinessRecord] = {}
        self._car_evbusu_role_r_audit: List[str] = []

    def upsert_role_readiness_evbusu(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerEventBusSubscriberRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in event_bus_subscriber."""
        car_evbusu_role_r_rec = CareerEventBusSubscriberRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_evbusu_stage=stage,
            gap_ratio_evbusu=float(value),
        )
        self._car_evbusu_role_r_registry[rec_id] = car_evbusu_role_r_rec
        self._car_evbusu_role_r_audit.append(f"CAR:evbusu:RoleReadiness:{rec_id}={value:.2f}")
        return car_evbusu_role_r_rec

    def audit_role_readiness_drift(self, car_evbusu_role_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleReadiness threshold drift and integrity digest."""
        car_evbusu_role_r_breaches = [x for x in car_evbusu_role_r_obs if x < 16.0 or x > 55.0]
        car_evbusu_role_r_digest_src = f"CAR:evbusu:RoleReadiness:{len(car_evbusu_role_r_obs)}:{len(car_evbusu_role_r_breaches)}"
        car_evbusu_role_r_digest = hashlib.sha256(car_evbusu_role_r_digest_src.encode("utf-8")).hexdigest()[:16]
        car_evbusu_role_r_ratio = round(len(car_evbusu_role_r_breaches) / float(len(car_evbusu_role_r_obs)), 4) if car_evbusu_role_r_obs else 0.0
        return {
            "entity": "RoleReadiness",
            "total": len(car_evbusu_role_r_obs),
            "breaches": len(car_evbusu_role_r_breaches),
            "breach_ratio": car_evbusu_role_r_ratio,
            "digest": car_evbusu_role_r_digest,
        }

    def filter_role_readiness_above_evbusu(self, min_gap_ratio: float = 33.5) -> List[CareerEventBusSubscriberRoleReadinessRecord]:
        """Return RoleReadiness records in event_bus_subscriber where gap_ratio_evbusu >= threshold."""
        return [r for r in self._car_evbusu_role_r_registry.values() if r.gap_ratio_evbusu >= min_gap_ratio]

    def export_role_readiness_snapshot_evbusu(self) -> str:
        """Serialize RoleReadiness event_bus_subscriber registry state as JSON snapshot."""
        car_evbusu_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_evbusu_stage,
                "gap_ratio": r.gap_ratio_evbusu,
                "score": r.compute_role_readiness_score_evbusu(),
            }
            for r in self._car_evbusu_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "event_bus_subscriber", "entity": "RoleReadiness", "rows": car_evbusu_role_r_rows}, indent=2)
