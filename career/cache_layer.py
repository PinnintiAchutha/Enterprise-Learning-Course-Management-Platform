"""Enterprise LMS Career: Distributed Cache Adapter.

Domain Code: CAR | Module: career.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_CACHE_LAYER_VERSION = "2.6.8"
CAR_CACHE_LAYER_SEED = 188
CAR_CACHE_LAYER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_CACHE_LAYER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerCacheLayerDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.63
    gap_ratio: float = 1.4
    salary_band: float = 18.0
    pathway_cost: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["career", "car", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_cache_layer_188"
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

class CareerCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Career (CAR)."""

    def __init__(self, max_entries: int = 444, default_ttl: float = 128.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._career_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_skill_profile(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store SkillProfile payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._career_store:
            self._career_store.move_to_end(key)
        self._career_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._career_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._career_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_skill_profile(self, key: str, default: Any = None) -> Any:
        """Fetch cached SkillProfile entry if present and unexpired."""
        entry = self._career_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._career_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._career_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_pathway_edge_tag(self, tag: str) -> int:
        """Invalidate all PathwayEdge keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._career_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_car(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "career",
            "entries": len(self._career_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class CareerCacheLayerSkillProfileRecord:
    """Distributed Cache Adapter record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_cala_stage: str = "DISCOVERED"
    match_index_cala: float = 14.0
    car_cala_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "cala", "skill_profile"])
    car_cala_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_cala(self, weight: float = 1.18) -> float:
        """Evaluate cala weighted match_index score for SkillProfile."""
        car_cala_skill__raw = (self.match_index_cala * weight) + 0.0
        car_cala_skill__clamped = max(14.0, min(88.0, car_cala_skill__raw))
        return round(car_cala_skill__clamped, 4)

    def validate_skill_profile_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile cache_layer invariants and match_index bounds [14.0, 88.0]."""
        car_cala_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_cala_skill__issues.append("CAR-cala-01: missing skill_profile_id")
        if self.match_index_cala < 14.0 or self.match_index_cala > 88.0:
            car_cala_skill__issues.append(f"CAR-cala-01: match_index={self.match_index_cala} outside [14.0, 88.0]")
        if self.career_cala_stage not in CAR_CACHE_LAYER_STATES:
            car_cala_skill__issues.append(f"CAR-cala-01: invalid stage {self.career_cala_stage}")
        return len(car_cala_skill__issues) == 0, car_cala_skill__issues


class CareerCacheLayerSkillProfileProcessor:
    """Distributed Cache Adapter processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 88
    CAR_SKILL_PROFILE_FACTOR = 1.18

    def __init__(self):
        self._car_cala_skill__registry: Dict[str, CareerCacheLayerSkillProfileRecord] = {}
        self._car_cala_skill__audit: List[str] = []

    def upsert_skill_profile_cala(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerCacheLayerSkillProfileRecord:
        """Create or update SkillProfile record with match_index in cache_layer."""
        car_cala_skill__rec = CareerCacheLayerSkillProfileRecord(
            skill_profile_id=rec_id,
            career_cala_stage=stage,
            match_index_cala=float(value),
        )
        self._car_cala_skill__registry[rec_id] = car_cala_skill__rec
        self._car_cala_skill__audit.append(f"CAR:cala:SkillProfile:{rec_id}={value:.2f}")
        return car_cala_skill__rec

    def quantiles_skill_profile_band(self, car_cala_skill__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SkillProfile match_index."""
        if not car_cala_skill__values:
            return {"entity": "SkillProfile", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_cala_skill__sorted = sorted(round(v * self.CAR_SKILL_PROFILE_FACTOR + 0.0, 4) for v in car_cala_skill__values)
        car_cala_skill__k = len(car_cala_skill__sorted) - 1
        car_cala_skill__p25 = car_cala_skill__sorted[int(0.25 * car_cala_skill__k)]
        car_cala_skill__p50 = car_cala_skill__sorted[int(0.50 * car_cala_skill__k)]
        car_cala_skill__p90 = car_cala_skill__sorted[int(0.90 * car_cala_skill__k)]
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "p25": car_cala_skill__p25,
            "p50": car_cala_skill__p50,
            "p90": car_cala_skill__p90,
        }

    def filter_skill_profile_above_cala(self, min_match_index: float = 14.0) -> List[CareerCacheLayerSkillProfileRecord]:
        """Return SkillProfile records in cache_layer where match_index_cala >= threshold."""
        return [r for r in self._car_cala_skill__registry.values() if r.match_index_cala >= min_match_index]

    def export_skill_profile_snapshot_cala(self) -> str:
        """Serialize SkillProfile cache_layer registry state as JSON snapshot."""
        car_cala_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_cala_stage,
                "match_index": r.match_index_cala,
                "score": r.compute_skill_profile_score_cala(),
            }
            for r in self._car_cala_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "cache_layer", "entity": "SkillProfile", "rows": car_cala_skill__rows}, indent=2)

@dataclass
class CareerCacheLayerPathwayEdgeRecord:
    """Distributed Cache Adapter record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_cala_stage: str = "MATCHED"
    gap_ratio_cala: float = 25.0
    car_cala_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "cala", "pathway_edge"])
    car_cala_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_cala(self, weight: float = 1.35) -> float:
        """Evaluate cala weighted gap_ratio score for PathwayEdge."""
        car_cala_pathwa_raw = (self.gap_ratio_cala * weight) + 0.0
        car_cala_pathwa_clamped = max(25.0, min(117.0, car_cala_pathwa_raw))
        return round(car_cala_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge cache_layer invariants and gap_ratio bounds [25.0, 117.0]."""
        car_cala_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_cala_pathwa_issues.append("CAR-cala-02: missing pathway_edge_id")
        if self.gap_ratio_cala < 25.0 or self.gap_ratio_cala > 117.0:
            car_cala_pathwa_issues.append(f"CAR-cala-02: gap_ratio={self.gap_ratio_cala} outside [25.0, 117.0]")
        if self.career_cala_stage not in CAR_CACHE_LAYER_STATES:
            car_cala_pathwa_issues.append(f"CAR-cala-02: invalid stage {self.career_cala_stage}")
        return len(car_cala_pathwa_issues) == 0, car_cala_pathwa_issues


class CareerCacheLayerPathwayEdgeProcessor:
    """Distributed Cache Adapter processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 117
    CAR_PATHWAY_EDGE_FACTOR = 1.35

    def __init__(self):
        self._car_cala_pathwa_registry: Dict[str, CareerCacheLayerPathwayEdgeRecord] = {}
        self._car_cala_pathwa_audit: List[str] = []

    def upsert_pathway_edge_cala(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerCacheLayerPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in cache_layer."""
        car_cala_pathwa_rec = CareerCacheLayerPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_cala_stage=stage,
            gap_ratio_cala=float(value),
        )
        self._car_cala_pathwa_registry[rec_id] = car_cala_pathwa_rec
        self._car_cala_pathwa_audit.append(f"CAR:cala:PathwayEdge:{rec_id}={value:.2f}")
        return car_cala_pathwa_rec

    def audit_pathway_edge_drift(self, car_cala_pathwa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PathwayEdge threshold drift and integrity digest."""
        car_cala_pathwa_breaches = [x for x in car_cala_pathwa_obs if x < 25.0 or x > 117.0]
        car_cala_pathwa_digest_src = f"CAR:cala:PathwayEdge:{len(car_cala_pathwa_obs)}:{len(car_cala_pathwa_breaches)}"
        car_cala_pathwa_digest = hashlib.sha256(car_cala_pathwa_digest_src.encode("utf-8")).hexdigest()[:16]
        car_cala_pathwa_ratio = round(len(car_cala_pathwa_breaches) / float(len(car_cala_pathwa_obs)), 4) if car_cala_pathwa_obs else 0.0
        return {
            "entity": "PathwayEdge",
            "total": len(car_cala_pathwa_obs),
            "breaches": len(car_cala_pathwa_breaches),
            "breach_ratio": car_cala_pathwa_ratio,
            "digest": car_cala_pathwa_digest,
        }

    def filter_pathway_edge_above_cala(self, min_gap_ratio: float = 28.5) -> List[CareerCacheLayerPathwayEdgeRecord]:
        """Return PathwayEdge records in cache_layer where gap_ratio_cala >= threshold."""
        return [r for r in self._car_cala_pathwa_registry.values() if r.gap_ratio_cala >= min_gap_ratio]

    def export_pathway_edge_snapshot_cala(self) -> str:
        """Serialize PathwayEdge cache_layer registry state as JSON snapshot."""
        car_cala_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_cala_stage,
                "gap_ratio": r.gap_ratio_cala,
                "score": r.compute_pathway_edge_score_cala(),
            }
            for r in self._car_cala_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "cache_layer", "entity": "PathwayEdge", "rows": car_cala_pathwa_rows}, indent=2)

@dataclass
class CareerCacheLayerVacancyMatchRecord:
    """Distributed Cache Adapter record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_cala_stage: str = "ENDORSED"
    salary_band_cala: float = 11.0
    car_cala_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "cala", "vacancy_match"])
    car_cala_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_cala(self, weight: float = 1.52) -> float:
        """Evaluate cala weighted salary_band score for VacancyMatch."""
        car_cala_vacanc_raw = (self.salary_band_cala * weight) + 0.0
        car_cala_vacanc_clamped = max(11.0, min(146.0, car_cala_vacanc_raw))
        return round(car_cala_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch cache_layer invariants and salary_band bounds [11.0, 146.0]."""
        car_cala_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_cala_vacanc_issues.append("CAR-cala-03: missing vacancy_match_id")
        if self.salary_band_cala < 11.0 or self.salary_band_cala > 146.0:
            car_cala_vacanc_issues.append(f"CAR-cala-03: salary_band={self.salary_band_cala} outside [11.0, 146.0]")
        if self.career_cala_stage not in CAR_CACHE_LAYER_STATES:
            car_cala_vacanc_issues.append(f"CAR-cala-03: invalid stage {self.career_cala_stage}")
        return len(car_cala_vacanc_issues) == 0, car_cala_vacanc_issues


class CareerCacheLayerVacancyMatchProcessor:
    """Distributed Cache Adapter processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 146
    CAR_VACANCY_MATCH_FACTOR = 1.52

    def __init__(self):
        self._car_cala_vacanc_registry: Dict[str, CareerCacheLayerVacancyMatchRecord] = {}
        self._car_cala_vacanc_audit: List[str] = []

    def upsert_vacancy_match_cala(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerCacheLayerVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in cache_layer."""
        car_cala_vacanc_rec = CareerCacheLayerVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_cala_stage=stage,
            salary_band_cala=float(value),
        )
        self._car_cala_vacanc_registry[rec_id] = car_cala_vacanc_rec
        self._car_cala_vacanc_audit.append(f"CAR:cala:VacancyMatch:{rec_id}={value:.2f}")
        return car_cala_vacanc_rec

    def entropy_vacancy_match_buckets(self, car_cala_vacanc_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for VacancyMatch."""
        if not car_cala_vacanc_points:
            return {"entity": "VacancyMatch", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        car_cala_vacanc_lo, car_cala_vacanc_hi = min(car_cala_vacanc_points), max(car_cala_vacanc_points)
        car_cala_vacanc_span = (car_cala_vacanc_hi - car_cala_vacanc_lo) or 1.0
        car_cala_vacanc_hist = [0] * bins
        for car_cala_vacanc_p in car_cala_vacanc_points:
            car_cala_vacanc_bi = min(bins - 1, int(((car_cala_vacanc_p - car_cala_vacanc_lo) / car_cala_vacanc_span) * bins))
            car_cala_vacanc_hist[car_cala_vacanc_bi] += 1
        car_cala_vacanc_tot = float(len(car_cala_vacanc_points))
        car_cala_vacanc_ent = -sum((c / car_cala_vacanc_tot) * math.log2(c / car_cala_vacanc_tot) for c in car_cala_vacanc_hist if c > 0)
        return {
            "entity": "VacancyMatch",
            "bins": car_cala_vacanc_hist,
            "entropy": round(car_cala_vacanc_ent, 4),
        }

    def filter_vacancy_match_above_cala(self, min_salary_band: float = 18.0) -> List[CareerCacheLayerVacancyMatchRecord]:
        """Return VacancyMatch records in cache_layer where salary_band_cala >= threshold."""
        return [r for r in self._car_cala_vacanc_registry.values() if r.salary_band_cala >= min_salary_band]

    def export_vacancy_match_snapshot_cala(self) -> str:
        """Serialize VacancyMatch cache_layer registry state as JSON snapshot."""
        car_cala_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_cala_stage,
                "salary_band": r.salary_band_cala,
                "score": r.compute_vacancy_match_score_cala(),
            }
            for r in self._car_cala_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "cache_layer", "entity": "VacancyMatch", "rows": car_cala_vacanc_rows}, indent=2)

@dataclass
class CareerCacheLayerResumeKeywordRecord:
    """Distributed Cache Adapter record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_cala_stage: str = "PLACED"
    pathway_cost_cala: float = 22.0
    car_cala_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "cala", "resume_keyword"])
    car_cala_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_cala(self, weight: float = 1.69) -> float:
        """Evaluate cala weighted pathway_cost score for ResumeKeyword."""
        car_cala_resume_raw = (self.pathway_cost_cala * weight) + 0.0
        car_cala_resume_clamped = max(22.0, min(175.0, car_cala_resume_raw))
        return round(car_cala_resume_clamped, 4)

    def validate_resume_keyword_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword cache_layer invariants and pathway_cost bounds [22.0, 175.0]."""
        car_cala_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_cala_resume_issues.append("CAR-cala-04: missing resume_keyword_id")
        if self.pathway_cost_cala < 22.0 or self.pathway_cost_cala > 175.0:
            car_cala_resume_issues.append(f"CAR-cala-04: pathway_cost={self.pathway_cost_cala} outside [22.0, 175.0]")
        if self.career_cala_stage not in CAR_CACHE_LAYER_STATES:
            car_cala_resume_issues.append(f"CAR-cala-04: invalid stage {self.career_cala_stage}")
        return len(car_cala_resume_issues) == 0, car_cala_resume_issues


class CareerCacheLayerResumeKeywordProcessor:
    """Distributed Cache Adapter processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 175
    CAR_RESUME_KEYWORD_FACTOR = 1.69

    def __init__(self):
        self._car_cala_resume_registry: Dict[str, CareerCacheLayerResumeKeywordRecord] = {}
        self._car_cala_resume_audit: List[str] = []

    def upsert_resume_keyword_cala(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerCacheLayerResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in cache_layer."""
        car_cala_resume_rec = CareerCacheLayerResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_cala_stage=stage,
            pathway_cost_cala=float(value),
        )
        self._car_cala_resume_registry[rec_id] = car_cala_resume_rec
        self._car_cala_resume_audit.append(f"CAR:cala:ResumeKeyword:{rec_id}={value:.2f}")
        return car_cala_resume_rec

    def evaluate_resume_keyword_cohort(self, car_cala_resume_samples: List[float]) -> Dict[str, Any]:
        """Compute ResumeKeyword cohort dispersion and z-score outlier count."""
        if not car_cala_resume_samples:
            return {"entity": "ResumeKeyword", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        car_cala_resume_scaled = [round((v * self.CAR_RESUME_KEYWORD_FACTOR) + 0.0, 4) for v in car_cala_resume_samples]
        car_cala_resume_n = len(car_cala_resume_scaled)
        car_cala_resume_mean = sum(car_cala_resume_scaled) / float(car_cala_resume_n)
        car_cala_resume_var = sum((x - car_cala_resume_mean) ** 2 for x in car_cala_resume_scaled) / float(car_cala_resume_n)
        car_cala_resume_std = math.sqrt(car_cala_resume_var) or 1e-6
        car_cala_resume_outliers = sum(1 for x in car_cala_resume_scaled if abs(x - car_cala_resume_mean) > 2.0 * car_cala_resume_std)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "count": car_cala_resume_n,
            "mean": round(car_cala_resume_mean, 4),
            "std_dev": round(car_cala_resume_std, 4),
            "outliers": car_cala_resume_outliers,
        }

    def filter_resume_keyword_above_cala(self, min_pathway_cost: float = 32.5) -> List[CareerCacheLayerResumeKeywordRecord]:
        """Return ResumeKeyword records in cache_layer where pathway_cost_cala >= threshold."""
        return [r for r in self._car_cala_resume_registry.values() if r.pathway_cost_cala >= min_pathway_cost]

    def export_resume_keyword_snapshot_cala(self) -> str:
        """Serialize ResumeKeyword cache_layer registry state as JSON snapshot."""
        car_cala_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_cala_stage,
                "pathway_cost": r.pathway_cost_cala,
                "score": r.compute_resume_keyword_score_cala(),
            }
            for r in self._car_cala_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "cache_layer", "entity": "ResumeKeyword", "rows": car_cala_resume_rows}, indent=2)

@dataclass
class CareerCacheLayerAdvisorTargetRecord:
    """Distributed Cache Adapter record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_cala_stage: str = "DISCOVERED"
    match_index_cala: float = 8.0
    car_cala_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "cala", "advisor_target"])
    car_cala_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_cala(self, weight: float = 1.01) -> float:
        """Evaluate cala weighted match_index score for AdvisorTarget."""
        car_cala_adviso_raw = (self.match_index_cala * weight) + 0.0
        car_cala_adviso_clamped = max(8.0, min(54.0, car_cala_adviso_raw))
        return round(car_cala_adviso_clamped, 4)

    def validate_advisor_target_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget cache_layer invariants and match_index bounds [8.0, 54.0]."""
        car_cala_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_cala_adviso_issues.append("CAR-cala-05: missing advisor_target_id")
        if self.match_index_cala < 8.0 or self.match_index_cala > 54.0:
            car_cala_adviso_issues.append(f"CAR-cala-05: match_index={self.match_index_cala} outside [8.0, 54.0]")
        if self.career_cala_stage not in CAR_CACHE_LAYER_STATES:
            car_cala_adviso_issues.append(f"CAR-cala-05: invalid stage {self.career_cala_stage}")
        return len(car_cala_adviso_issues) == 0, car_cala_adviso_issues


class CareerCacheLayerAdvisorTargetProcessor:
    """Distributed Cache Adapter processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 54
    CAR_ADVISOR_TARGET_FACTOR = 1.01

    def __init__(self):
        self._car_cala_adviso_registry: Dict[str, CareerCacheLayerAdvisorTargetRecord] = {}
        self._car_cala_adviso_audit: List[str] = []

    def upsert_advisor_target_cala(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerCacheLayerAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in cache_layer."""
        car_cala_adviso_rec = CareerCacheLayerAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_cala_stage=stage,
            match_index_cala=float(value),
        )
        self._car_cala_adviso_registry[rec_id] = car_cala_adviso_rec
        self._car_cala_adviso_audit.append(f"CAR:cala:AdvisorTarget:{rec_id}={value:.2f}")
        return car_cala_adviso_rec

    def smooth_advisor_target_series(self, car_cala_adviso_series: List[float], alpha: float = 0.27) -> Dict[str, Any]:
        """Apply exponential smoothing over AdvisorTarget match_index time series."""
        if not car_cala_adviso_series:
            return {"entity": "AdvisorTarget", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        car_cala_adviso_ema = car_cala_adviso_series[0] * self.CAR_ADVISOR_TARGET_FACTOR
        car_cala_adviso_prev = car_cala_adviso_ema
        for car_cala_adviso_pt in car_cala_adviso_series[1:]:
            car_cala_adviso_prev = car_cala_adviso_ema
            car_cala_adviso_adj = (car_cala_adviso_pt * self.CAR_ADVISOR_TARGET_FACTOR) + 0.0
            car_cala_adviso_ema = (alpha * car_cala_adviso_adj) + ((1.0 - alpha) * car_cala_adviso_ema)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "ema": round(car_cala_adviso_ema, 4),
            "slope": round(car_cala_adviso_ema - car_cala_adviso_prev, 4),
        }

    def filter_advisor_target_above_cala(self, min_match_index: float = 22.0) -> List[CareerCacheLayerAdvisorTargetRecord]:
        """Return AdvisorTarget records in cache_layer where match_index_cala >= threshold."""
        return [r for r in self._car_cala_adviso_registry.values() if r.match_index_cala >= min_match_index]

    def export_advisor_target_snapshot_cala(self) -> str:
        """Serialize AdvisorTarget cache_layer registry state as JSON snapshot."""
        car_cala_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_cala_stage,
                "match_index": r.match_index_cala,
                "score": r.compute_advisor_target_score_cala(),
            }
            for r in self._car_cala_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "cache_layer", "entity": "AdvisorTarget", "rows": car_cala_adviso_rows}, indent=2)

@dataclass
class CareerCacheLayerRoleReadinessRecord:
    """Distributed Cache Adapter record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_cala_stage: str = "MATCHED"
    gap_ratio_cala: float = 19.0
    car_cala_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "cala", "role_readiness"])
    car_cala_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_cala(self, weight: float = 1.18) -> float:
        """Evaluate cala weighted gap_ratio score for RoleReadiness."""
        car_cala_role_r_raw = (self.gap_ratio_cala * weight) + 0.0
        car_cala_role_r_clamped = max(19.0, min(83.0, car_cala_role_r_raw))
        return round(car_cala_role_r_clamped, 4)

    def validate_role_readiness_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness cache_layer invariants and gap_ratio bounds [19.0, 83.0]."""
        car_cala_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_cala_role_r_issues.append("CAR-cala-06: missing role_readiness_id")
        if self.gap_ratio_cala < 19.0 or self.gap_ratio_cala > 83.0:
            car_cala_role_r_issues.append(f"CAR-cala-06: gap_ratio={self.gap_ratio_cala} outside [19.0, 83.0]")
        if self.career_cala_stage not in CAR_CACHE_LAYER_STATES:
            car_cala_role_r_issues.append(f"CAR-cala-06: invalid stage {self.career_cala_stage}")
        return len(car_cala_role_r_issues) == 0, car_cala_role_r_issues


class CareerCacheLayerRoleReadinessProcessor:
    """Distributed Cache Adapter processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 83
    CAR_ROLE_READINESS_FACTOR = 1.18

    def __init__(self):
        self._car_cala_role_r_registry: Dict[str, CareerCacheLayerRoleReadinessRecord] = {}
        self._car_cala_role_r_audit: List[str] = []

    def upsert_role_readiness_cala(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerCacheLayerRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in cache_layer."""
        car_cala_role_r_rec = CareerCacheLayerRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_cala_stage=stage,
            gap_ratio_cala=float(value),
        )
        self._car_cala_role_r_registry[rec_id] = car_cala_role_r_rec
        self._car_cala_role_r_audit.append(f"CAR:cala:RoleReadiness:{rec_id}={value:.2f}")
        return car_cala_role_r_rec

    def quantiles_role_readiness_band(self, car_cala_role_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleReadiness gap_ratio."""
        if not car_cala_role_r_values:
            return {"entity": "RoleReadiness", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_cala_role_r_sorted = sorted(round(v * self.CAR_ROLE_READINESS_FACTOR + 0.0, 4) for v in car_cala_role_r_values)
        car_cala_role_r_k = len(car_cala_role_r_sorted) - 1
        car_cala_role_r_p25 = car_cala_role_r_sorted[int(0.25 * car_cala_role_r_k)]
        car_cala_role_r_p50 = car_cala_role_r_sorted[int(0.50 * car_cala_role_r_k)]
        car_cala_role_r_p90 = car_cala_role_r_sorted[int(0.90 * car_cala_role_r_k)]
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "p25": car_cala_role_r_p25,
            "p50": car_cala_role_r_p50,
            "p90": car_cala_role_r_p90,
        }

    def filter_role_readiness_above_cala(self, min_gap_ratio: float = 36.5) -> List[CareerCacheLayerRoleReadinessRecord]:
        """Return RoleReadiness records in cache_layer where gap_ratio_cala >= threshold."""
        return [r for r in self._car_cala_role_r_registry.values() if r.gap_ratio_cala >= min_gap_ratio]

    def export_role_readiness_snapshot_cala(self) -> str:
        """Serialize RoleReadiness cache_layer registry state as JSON snapshot."""
        car_cala_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_cala_stage,
                "gap_ratio": r.gap_ratio_cala,
                "score": r.compute_role_readiness_score_cala(),
            }
            for r in self._car_cala_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "cache_layer", "entity": "RoleReadiness", "rows": car_cala_role_r_rows}, indent=2)
