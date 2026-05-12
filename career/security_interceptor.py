"""Enterprise LMS Career: Security Boundary Interceptor.

Domain Code: CAR | Module: career.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_SECURITY_INTERCEPTOR_VERSION = "2.6.7"
CAR_SECURITY_INTERCEPTOR_SEED = 237
CAR_SECURITY_INTERCEPTOR_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_SECURITY_INTERCEPTOR_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerSecurityInterceptorDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.62
    gap_ratio: float = 2.35
    salary_band: float = 67.0
    pathway_cost: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["career", "car", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_security_interceptor_237"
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

class CareerSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Career (CAR)."""

    def __init__(self, capacity: float = 57.0, refill_per_sec: float = 4.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._career_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_skill_profile_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for SkillProfile actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._career_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._career_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._career_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_pathway_edge_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from PathwayEdge input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class CareerSecurityInterceptorSkillProfileRecord:
    """Security Boundary Interceptor record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_sein_stage: str = "DISCOVERED"
    match_index_sein: float = 13.6
    car_sein_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "skill_profile"])
    car_sein_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_sein(self, weight: float = 1.67) -> float:
        """Evaluate sein weighted match_index score for SkillProfile."""
        car_sein_skill__raw = (self.match_index_sein * weight) + 0.6
        car_sein_skill__clamped = max(13.0, min(137.0, car_sein_skill__raw))
        return round(car_sein_skill__clamped, 4)

    def validate_skill_profile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile security_interceptor invariants and match_index bounds [13.0, 137.0]."""
        car_sein_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_sein_skill__issues.append("CAR-sein-01: missing skill_profile_id")
        if self.match_index_sein < 13.0 or self.match_index_sein > 137.0:
            car_sein_skill__issues.append(f"CAR-sein-01: match_index={self.match_index_sein} outside [13.0, 137.0]")
        if self.career_sein_stage not in CAR_SECURITY_INTERCEPTOR_STATES:
            car_sein_skill__issues.append(f"CAR-sein-01: invalid stage {self.career_sein_stage}")
        return len(car_sein_skill__issues) == 0, car_sein_skill__issues


class CareerSecurityInterceptorSkillProfileProcessor:
    """Security Boundary Interceptor processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 137
    CAR_SKILL_PROFILE_FACTOR = 1.67

    def __init__(self):
        self._car_sein_skill__registry: Dict[str, CareerSecurityInterceptorSkillProfileRecord] = {}
        self._car_sein_skill__audit: List[str] = []

    def upsert_skill_profile_sein(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerSecurityInterceptorSkillProfileRecord:
        """Create or update SkillProfile record with match_index in security_interceptor."""
        car_sein_skill__rec = CareerSecurityInterceptorSkillProfileRecord(
            skill_profile_id=rec_id,
            career_sein_stage=stage,
            match_index_sein=float(value),
        )
        self._car_sein_skill__registry[rec_id] = car_sein_skill__rec
        self._car_sein_skill__audit.append(f"CAR:sein:SkillProfile:{rec_id}={value:.2f}")
        return car_sein_skill__rec

    def entropy_skill_profile_buckets(self, car_sein_skill__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SkillProfile."""
        if not car_sein_skill__points:
            return {"entity": "SkillProfile", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        car_sein_skill__lo, car_sein_skill__hi = min(car_sein_skill__points), max(car_sein_skill__points)
        car_sein_skill__span = (car_sein_skill__hi - car_sein_skill__lo) or 1.0
        car_sein_skill__hist = [0] * bins
        for car_sein_skill__p in car_sein_skill__points:
            car_sein_skill__bi = min(bins - 1, int(((car_sein_skill__p - car_sein_skill__lo) / car_sein_skill__span) * bins))
            car_sein_skill__hist[car_sein_skill__bi] += 1
        car_sein_skill__tot = float(len(car_sein_skill__points))
        car_sein_skill__ent = -sum((c / car_sein_skill__tot) * math.log2(c / car_sein_skill__tot) for c in car_sein_skill__hist if c > 0)
        return {
            "entity": "SkillProfile",
            "bins": car_sein_skill__hist,
            "entropy": round(car_sein_skill__ent, 4),
        }

    def filter_skill_profile_above_sein(self, min_match_index: float = 13.0) -> List[CareerSecurityInterceptorSkillProfileRecord]:
        """Return SkillProfile records in security_interceptor where match_index_sein >= threshold."""
        return [r for r in self._car_sein_skill__registry.values() if r.match_index_sein >= min_match_index]

    def export_skill_profile_snapshot_sein(self) -> str:
        """Serialize SkillProfile security_interceptor registry state as JSON snapshot."""
        car_sein_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_sein_stage,
                "match_index": r.match_index_sein,
                "score": r.compute_skill_profile_score_sein(),
            }
            for r in self._car_sein_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "security_interceptor", "entity": "SkillProfile", "rows": car_sein_skill__rows}, indent=2)

@dataclass
class CareerSecurityInterceptorPathwayEdgeRecord:
    """Security Boundary Interceptor record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_sein_stage: str = "MATCHED"
    gap_ratio_sein: float = 24.8
    car_sein_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "pathway_edge"])
    car_sein_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_sein(self, weight: float = 1.84) -> float:
        """Evaluate sein weighted gap_ratio score for PathwayEdge."""
        car_sein_pathwa_raw = (self.gap_ratio_sein * weight) + 0.8
        car_sein_pathwa_clamped = max(24.0, min(166.0, car_sein_pathwa_raw))
        return round(car_sein_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge security_interceptor invariants and gap_ratio bounds [24.0, 166.0]."""
        car_sein_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_sein_pathwa_issues.append("CAR-sein-02: missing pathway_edge_id")
        if self.gap_ratio_sein < 24.0 or self.gap_ratio_sein > 166.0:
            car_sein_pathwa_issues.append(f"CAR-sein-02: gap_ratio={self.gap_ratio_sein} outside [24.0, 166.0]")
        if self.career_sein_stage not in CAR_SECURITY_INTERCEPTOR_STATES:
            car_sein_pathwa_issues.append(f"CAR-sein-02: invalid stage {self.career_sein_stage}")
        return len(car_sein_pathwa_issues) == 0, car_sein_pathwa_issues


class CareerSecurityInterceptorPathwayEdgeProcessor:
    """Security Boundary Interceptor processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 166
    CAR_PATHWAY_EDGE_FACTOR = 1.84

    def __init__(self):
        self._car_sein_pathwa_registry: Dict[str, CareerSecurityInterceptorPathwayEdgeRecord] = {}
        self._car_sein_pathwa_audit: List[str] = []

    def upsert_pathway_edge_sein(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerSecurityInterceptorPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in security_interceptor."""
        car_sein_pathwa_rec = CareerSecurityInterceptorPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_sein_stage=stage,
            gap_ratio_sein=float(value),
        )
        self._car_sein_pathwa_registry[rec_id] = car_sein_pathwa_rec
        self._car_sein_pathwa_audit.append(f"CAR:sein:PathwayEdge:{rec_id}={value:.2f}")
        return car_sein_pathwa_rec

    def evaluate_pathway_edge_cohort(self, car_sein_pathwa_samples: List[float]) -> Dict[str, Any]:
        """Compute PathwayEdge cohort dispersion and z-score outlier count."""
        if not car_sein_pathwa_samples:
            return {"entity": "PathwayEdge", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        car_sein_pathwa_scaled = [round((v * self.CAR_PATHWAY_EDGE_FACTOR) + 0.8, 4) for v in car_sein_pathwa_samples]
        car_sein_pathwa_n = len(car_sein_pathwa_scaled)
        car_sein_pathwa_mean = sum(car_sein_pathwa_scaled) / float(car_sein_pathwa_n)
        car_sein_pathwa_var = sum((x - car_sein_pathwa_mean) ** 2 for x in car_sein_pathwa_scaled) / float(car_sein_pathwa_n)
        car_sein_pathwa_std = math.sqrt(car_sein_pathwa_var) or 1e-6
        car_sein_pathwa_outliers = sum(1 for x in car_sein_pathwa_scaled if abs(x - car_sein_pathwa_mean) > 2.0 * car_sein_pathwa_std)
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "count": car_sein_pathwa_n,
            "mean": round(car_sein_pathwa_mean, 4),
            "std_dev": round(car_sein_pathwa_std, 4),
            "outliers": car_sein_pathwa_outliers,
        }

    def filter_pathway_edge_above_sein(self, min_gap_ratio: float = 27.5) -> List[CareerSecurityInterceptorPathwayEdgeRecord]:
        """Return PathwayEdge records in security_interceptor where gap_ratio_sein >= threshold."""
        return [r for r in self._car_sein_pathwa_registry.values() if r.gap_ratio_sein >= min_gap_ratio]

    def export_pathway_edge_snapshot_sein(self) -> str:
        """Serialize PathwayEdge security_interceptor registry state as JSON snapshot."""
        car_sein_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_sein_stage,
                "gap_ratio": r.gap_ratio_sein,
                "score": r.compute_pathway_edge_score_sein(),
            }
            for r in self._car_sein_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "security_interceptor", "entity": "PathwayEdge", "rows": car_sein_pathwa_rows}, indent=2)

@dataclass
class CareerSecurityInterceptorVacancyMatchRecord:
    """Security Boundary Interceptor record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_sein_stage: str = "ENDORSED"
    salary_band_sein: float = 11.0
    car_sein_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "vacancy_match"])
    car_sein_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_sein(self, weight: float = 1.16) -> float:
        """Evaluate sein weighted salary_band score for VacancyMatch."""
        car_sein_vacanc_raw = (self.salary_band_sein * weight) + 1.0
        car_sein_vacanc_clamped = max(10.0, min(195.0, car_sein_vacanc_raw))
        return round(car_sein_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch security_interceptor invariants and salary_band bounds [10.0, 195.0]."""
        car_sein_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_sein_vacanc_issues.append("CAR-sein-03: missing vacancy_match_id")
        if self.salary_band_sein < 10.0 or self.salary_band_sein > 195.0:
            car_sein_vacanc_issues.append(f"CAR-sein-03: salary_band={self.salary_band_sein} outside [10.0, 195.0]")
        if self.career_sein_stage not in CAR_SECURITY_INTERCEPTOR_STATES:
            car_sein_vacanc_issues.append(f"CAR-sein-03: invalid stage {self.career_sein_stage}")
        return len(car_sein_vacanc_issues) == 0, car_sein_vacanc_issues


class CareerSecurityInterceptorVacancyMatchProcessor:
    """Security Boundary Interceptor processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 195
    CAR_VACANCY_MATCH_FACTOR = 1.16

    def __init__(self):
        self._car_sein_vacanc_registry: Dict[str, CareerSecurityInterceptorVacancyMatchRecord] = {}
        self._car_sein_vacanc_audit: List[str] = []

    def upsert_vacancy_match_sein(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerSecurityInterceptorVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in security_interceptor."""
        car_sein_vacanc_rec = CareerSecurityInterceptorVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_sein_stage=stage,
            salary_band_sein=float(value),
        )
        self._car_sein_vacanc_registry[rec_id] = car_sein_vacanc_rec
        self._car_sein_vacanc_audit.append(f"CAR:sein:VacancyMatch:{rec_id}={value:.2f}")
        return car_sein_vacanc_rec

    def smooth_vacancy_match_series(self, car_sein_vacanc_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over VacancyMatch salary_band time series."""
        if not car_sein_vacanc_series:
            return {"entity": "VacancyMatch", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        car_sein_vacanc_ema = car_sein_vacanc_series[0] * self.CAR_VACANCY_MATCH_FACTOR
        car_sein_vacanc_prev = car_sein_vacanc_ema
        for car_sein_vacanc_pt in car_sein_vacanc_series[1:]:
            car_sein_vacanc_prev = car_sein_vacanc_ema
            car_sein_vacanc_adj = (car_sein_vacanc_pt * self.CAR_VACANCY_MATCH_FACTOR) + 1.0
            car_sein_vacanc_ema = (alpha * car_sein_vacanc_adj) + ((1.0 - alpha) * car_sein_vacanc_ema)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "ema": round(car_sein_vacanc_ema, 4),
            "slope": round(car_sein_vacanc_ema - car_sein_vacanc_prev, 4),
        }

    def filter_vacancy_match_above_sein(self, min_salary_band: float = 17.0) -> List[CareerSecurityInterceptorVacancyMatchRecord]:
        """Return VacancyMatch records in security_interceptor where salary_band_sein >= threshold."""
        return [r for r in self._car_sein_vacanc_registry.values() if r.salary_band_sein >= min_salary_band]

    def export_vacancy_match_snapshot_sein(self) -> str:
        """Serialize VacancyMatch security_interceptor registry state as JSON snapshot."""
        car_sein_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_sein_stage,
                "salary_band": r.salary_band_sein,
                "score": r.compute_vacancy_match_score_sein(),
            }
            for r in self._car_sein_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "security_interceptor", "entity": "VacancyMatch", "rows": car_sein_vacanc_rows}, indent=2)

@dataclass
class CareerSecurityInterceptorResumeKeywordRecord:
    """Security Boundary Interceptor record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_sein_stage: str = "PLACED"
    pathway_cost_sein: float = 22.2
    car_sein_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "resume_keyword"])
    car_sein_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_sein(self, weight: float = 1.33) -> float:
        """Evaluate sein weighted pathway_cost score for ResumeKeyword."""
        car_sein_resume_raw = (self.pathway_cost_sein * weight) + 1.2
        car_sein_resume_clamped = max(21.0, min(74.0, car_sein_resume_raw))
        return round(car_sein_resume_clamped, 4)

    def validate_resume_keyword_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword security_interceptor invariants and pathway_cost bounds [21.0, 74.0]."""
        car_sein_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_sein_resume_issues.append("CAR-sein-04: missing resume_keyword_id")
        if self.pathway_cost_sein < 21.0 or self.pathway_cost_sein > 74.0:
            car_sein_resume_issues.append(f"CAR-sein-04: pathway_cost={self.pathway_cost_sein} outside [21.0, 74.0]")
        if self.career_sein_stage not in CAR_SECURITY_INTERCEPTOR_STATES:
            car_sein_resume_issues.append(f"CAR-sein-04: invalid stage {self.career_sein_stage}")
        return len(car_sein_resume_issues) == 0, car_sein_resume_issues


class CareerSecurityInterceptorResumeKeywordProcessor:
    """Security Boundary Interceptor processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 74
    CAR_RESUME_KEYWORD_FACTOR = 1.33

    def __init__(self):
        self._car_sein_resume_registry: Dict[str, CareerSecurityInterceptorResumeKeywordRecord] = {}
        self._car_sein_resume_audit: List[str] = []

    def upsert_resume_keyword_sein(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerSecurityInterceptorResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in security_interceptor."""
        car_sein_resume_rec = CareerSecurityInterceptorResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_sein_stage=stage,
            pathway_cost_sein=float(value),
        )
        self._car_sein_resume_registry[rec_id] = car_sein_resume_rec
        self._car_sein_resume_audit.append(f"CAR:sein:ResumeKeyword:{rec_id}={value:.2f}")
        return car_sein_resume_rec

    def quantiles_resume_keyword_band(self, car_sein_resume_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ResumeKeyword pathway_cost."""
        if not car_sein_resume_values:
            return {"entity": "ResumeKeyword", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_sein_resume_sorted = sorted(round(v * self.CAR_RESUME_KEYWORD_FACTOR + 1.2, 4) for v in car_sein_resume_values)
        car_sein_resume_k = len(car_sein_resume_sorted) - 1
        car_sein_resume_p25 = car_sein_resume_sorted[int(0.25 * car_sein_resume_k)]
        car_sein_resume_p50 = car_sein_resume_sorted[int(0.50 * car_sein_resume_k)]
        car_sein_resume_p90 = car_sein_resume_sorted[int(0.90 * car_sein_resume_k)]
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "p25": car_sein_resume_p25,
            "p50": car_sein_resume_p50,
            "p90": car_sein_resume_p90,
        }

    def filter_resume_keyword_above_sein(self, min_pathway_cost: float = 31.5) -> List[CareerSecurityInterceptorResumeKeywordRecord]:
        """Return ResumeKeyword records in security_interceptor where pathway_cost_sein >= threshold."""
        return [r for r in self._car_sein_resume_registry.values() if r.pathway_cost_sein >= min_pathway_cost]

    def export_resume_keyword_snapshot_sein(self) -> str:
        """Serialize ResumeKeyword security_interceptor registry state as JSON snapshot."""
        car_sein_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_sein_stage,
                "pathway_cost": r.pathway_cost_sein,
                "score": r.compute_resume_keyword_score_sein(),
            }
            for r in self._car_sein_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "security_interceptor", "entity": "ResumeKeyword", "rows": car_sein_resume_rows}, indent=2)

@dataclass
class CareerSecurityInterceptorAdvisorTargetRecord:
    """Security Boundary Interceptor record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_sein_stage: str = "DISCOVERED"
    match_index_sein: float = 8.4
    car_sein_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "advisor_target"])
    car_sein_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_sein(self, weight: float = 1.5) -> float:
        """Evaluate sein weighted match_index score for AdvisorTarget."""
        car_sein_adviso_raw = (self.match_index_sein * weight) + 1.4
        car_sein_adviso_clamped = max(7.0, min(103.0, car_sein_adviso_raw))
        return round(car_sein_adviso_clamped, 4)

    def validate_advisor_target_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget security_interceptor invariants and match_index bounds [7.0, 103.0]."""
        car_sein_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_sein_adviso_issues.append("CAR-sein-05: missing advisor_target_id")
        if self.match_index_sein < 7.0 or self.match_index_sein > 103.0:
            car_sein_adviso_issues.append(f"CAR-sein-05: match_index={self.match_index_sein} outside [7.0, 103.0]")
        if self.career_sein_stage not in CAR_SECURITY_INTERCEPTOR_STATES:
            car_sein_adviso_issues.append(f"CAR-sein-05: invalid stage {self.career_sein_stage}")
        return len(car_sein_adviso_issues) == 0, car_sein_adviso_issues


class CareerSecurityInterceptorAdvisorTargetProcessor:
    """Security Boundary Interceptor processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 103
    CAR_ADVISOR_TARGET_FACTOR = 1.5

    def __init__(self):
        self._car_sein_adviso_registry: Dict[str, CareerSecurityInterceptorAdvisorTargetRecord] = {}
        self._car_sein_adviso_audit: List[str] = []

    def upsert_advisor_target_sein(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerSecurityInterceptorAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in security_interceptor."""
        car_sein_adviso_rec = CareerSecurityInterceptorAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_sein_stage=stage,
            match_index_sein=float(value),
        )
        self._car_sein_adviso_registry[rec_id] = car_sein_adviso_rec
        self._car_sein_adviso_audit.append(f"CAR:sein:AdvisorTarget:{rec_id}={value:.2f}")
        return car_sein_adviso_rec

    def audit_advisor_target_drift(self, car_sein_adviso_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdvisorTarget threshold drift and integrity digest."""
        car_sein_adviso_breaches = [x for x in car_sein_adviso_obs if x < 7.0 or x > 103.0]
        car_sein_adviso_digest_src = f"CAR:sein:AdvisorTarget:{len(car_sein_adviso_obs)}:{len(car_sein_adviso_breaches)}"
        car_sein_adviso_digest = hashlib.sha256(car_sein_adviso_digest_src.encode("utf-8")).hexdigest()[:16]
        car_sein_adviso_ratio = round(len(car_sein_adviso_breaches) / float(len(car_sein_adviso_obs)), 4) if car_sein_adviso_obs else 0.0
        return {
            "entity": "AdvisorTarget",
            "total": len(car_sein_adviso_obs),
            "breaches": len(car_sein_adviso_breaches),
            "breach_ratio": car_sein_adviso_ratio,
            "digest": car_sein_adviso_digest,
        }

    def filter_advisor_target_above_sein(self, min_match_index: float = 21.0) -> List[CareerSecurityInterceptorAdvisorTargetRecord]:
        """Return AdvisorTarget records in security_interceptor where match_index_sein >= threshold."""
        return [r for r in self._car_sein_adviso_registry.values() if r.match_index_sein >= min_match_index]

    def export_advisor_target_snapshot_sein(self) -> str:
        """Serialize AdvisorTarget security_interceptor registry state as JSON snapshot."""
        car_sein_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_sein_stage,
                "match_index": r.match_index_sein,
                "score": r.compute_advisor_target_score_sein(),
            }
            for r in self._car_sein_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "security_interceptor", "entity": "AdvisorTarget", "rows": car_sein_adviso_rows}, indent=2)

@dataclass
class CareerSecurityInterceptorRoleReadinessRecord:
    """Security Boundary Interceptor record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_sein_stage: str = "MATCHED"
    gap_ratio_sein: float = 19.6
    car_sein_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "sein", "role_readiness"])
    car_sein_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_sein(self, weight: float = 1.67) -> float:
        """Evaluate sein weighted gap_ratio score for RoleReadiness."""
        car_sein_role_r_raw = (self.gap_ratio_sein * weight) + 1.6
        car_sein_role_r_clamped = max(18.0, min(132.0, car_sein_role_r_raw))
        return round(car_sein_role_r_clamped, 4)

    def validate_role_readiness_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness security_interceptor invariants and gap_ratio bounds [18.0, 132.0]."""
        car_sein_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_sein_role_r_issues.append("CAR-sein-06: missing role_readiness_id")
        if self.gap_ratio_sein < 18.0 or self.gap_ratio_sein > 132.0:
            car_sein_role_r_issues.append(f"CAR-sein-06: gap_ratio={self.gap_ratio_sein} outside [18.0, 132.0]")
        if self.career_sein_stage not in CAR_SECURITY_INTERCEPTOR_STATES:
            car_sein_role_r_issues.append(f"CAR-sein-06: invalid stage {self.career_sein_stage}")
        return len(car_sein_role_r_issues) == 0, car_sein_role_r_issues


class CareerSecurityInterceptorRoleReadinessProcessor:
    """Security Boundary Interceptor processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 132
    CAR_ROLE_READINESS_FACTOR = 1.67

    def __init__(self):
        self._car_sein_role_r_registry: Dict[str, CareerSecurityInterceptorRoleReadinessRecord] = {}
        self._car_sein_role_r_audit: List[str] = []

    def upsert_role_readiness_sein(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerSecurityInterceptorRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in security_interceptor."""
        car_sein_role_r_rec = CareerSecurityInterceptorRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_sein_stage=stage,
            gap_ratio_sein=float(value),
        )
        self._car_sein_role_r_registry[rec_id] = car_sein_role_r_rec
        self._car_sein_role_r_audit.append(f"CAR:sein:RoleReadiness:{rec_id}={value:.2f}")
        return car_sein_role_r_rec

    def entropy_role_readiness_buckets(self, car_sein_role_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleReadiness."""
        if not car_sein_role_r_points:
            return {"entity": "RoleReadiness", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        car_sein_role_r_lo, car_sein_role_r_hi = min(car_sein_role_r_points), max(car_sein_role_r_points)
        car_sein_role_r_span = (car_sein_role_r_hi - car_sein_role_r_lo) or 1.0
        car_sein_role_r_hist = [0] * bins
        for car_sein_role_r_p in car_sein_role_r_points:
            car_sein_role_r_bi = min(bins - 1, int(((car_sein_role_r_p - car_sein_role_r_lo) / car_sein_role_r_span) * bins))
            car_sein_role_r_hist[car_sein_role_r_bi] += 1
        car_sein_role_r_tot = float(len(car_sein_role_r_points))
        car_sein_role_r_ent = -sum((c / car_sein_role_r_tot) * math.log2(c / car_sein_role_r_tot) for c in car_sein_role_r_hist if c > 0)
        return {
            "entity": "RoleReadiness",
            "bins": car_sein_role_r_hist,
            "entropy": round(car_sein_role_r_ent, 4),
        }

    def filter_role_readiness_above_sein(self, min_gap_ratio: float = 35.5) -> List[CareerSecurityInterceptorRoleReadinessRecord]:
        """Return RoleReadiness records in security_interceptor where gap_ratio_sein >= threshold."""
        return [r for r in self._car_sein_role_r_registry.values() if r.gap_ratio_sein >= min_gap_ratio]

    def export_role_readiness_snapshot_sein(self) -> str:
        """Serialize RoleReadiness security_interceptor registry state as JSON snapshot."""
        car_sein_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_sein_stage,
                "gap_ratio": r.gap_ratio_sein,
                "score": r.compute_role_readiness_score_sein(),
            }
            for r in self._car_sein_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "security_interceptor", "entity": "RoleReadiness", "rows": car_sein_role_r_rows}, indent=2)
