"""Enterprise LMS Career: Performance Telemetry Collector.

Domain Code: CAR | Module: career.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
CAR_TELEMETRY_COLLECTOR_SEED = 223
CAR_TELEMETRY_COLLECTOR_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_TELEMETRY_COLLECTOR_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerTelemetryCollectorDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.48
    gap_ratio: float = 1.65
    salary_band: float = 53.0
    pathway_cost: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["career", "car", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_telemetry_collector_223"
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

class CareerTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Career (CAR)."""

    def __init__(self, window_limit: int = 423):
        self.window_limit = window_limit
        self._career_samples: Dict[str, List[float]] = defaultdict(list)
        self._career_counters: Dict[str, int] = defaultdict(int)

    def record_skill_profile_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._career_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._career_counters[operation] += 1

    def percentiles_pathway_edge(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for PathwayEdge."""
        vals = sorted(self._career_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class CareerTelemetryCollectorSkillProfileRecord:
    """Performance Telemetry Collector record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_teco_stage: str = "DISCOVERED"
    match_index_teco: float = 25.1
    car_teco_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "teco", "skill_profile"])
    car_teco_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_teco(self, weight: float = 1.53) -> float:
        """Evaluate teco weighted match_index score for SkillProfile."""
        car_teco_skill__raw = (self.match_index_teco * weight) + 1.1
        car_teco_skill__clamped = max(24.0, min(123.0, car_teco_skill__raw))
        return round(car_teco_skill__clamped, 4)

    def validate_skill_profile_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile telemetry_collector invariants and match_index bounds [24.0, 123.0]."""
        car_teco_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_teco_skill__issues.append("CAR-teco-01: missing skill_profile_id")
        if self.match_index_teco < 24.0 or self.match_index_teco > 123.0:
            car_teco_skill__issues.append(f"CAR-teco-01: match_index={self.match_index_teco} outside [24.0, 123.0]")
        if self.career_teco_stage not in CAR_TELEMETRY_COLLECTOR_STATES:
            car_teco_skill__issues.append(f"CAR-teco-01: invalid stage {self.career_teco_stage}")
        return len(car_teco_skill__issues) == 0, car_teco_skill__issues


class CareerTelemetryCollectorSkillProfileProcessor:
    """Performance Telemetry Collector processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 123
    CAR_SKILL_PROFILE_FACTOR = 1.53

    def __init__(self):
        self._car_teco_skill__registry: Dict[str, CareerTelemetryCollectorSkillProfileRecord] = {}
        self._car_teco_skill__audit: List[str] = []

    def upsert_skill_profile_teco(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerTelemetryCollectorSkillProfileRecord:
        """Create or update SkillProfile record with match_index in telemetry_collector."""
        car_teco_skill__rec = CareerTelemetryCollectorSkillProfileRecord(
            skill_profile_id=rec_id,
            career_teco_stage=stage,
            match_index_teco=float(value),
        )
        self._car_teco_skill__registry[rec_id] = car_teco_skill__rec
        self._car_teco_skill__audit.append(f"CAR:teco:SkillProfile:{rec_id}={value:.2f}")
        return car_teco_skill__rec

    def quantiles_skill_profile_band(self, car_teco_skill__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SkillProfile match_index."""
        if not car_teco_skill__values:
            return {"entity": "SkillProfile", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_teco_skill__sorted = sorted(round(v * self.CAR_SKILL_PROFILE_FACTOR + 1.1, 4) for v in car_teco_skill__values)
        car_teco_skill__k = len(car_teco_skill__sorted) - 1
        car_teco_skill__p25 = car_teco_skill__sorted[int(0.25 * car_teco_skill__k)]
        car_teco_skill__p50 = car_teco_skill__sorted[int(0.50 * car_teco_skill__k)]
        car_teco_skill__p90 = car_teco_skill__sorted[int(0.90 * car_teco_skill__k)]
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "p25": car_teco_skill__p25,
            "p50": car_teco_skill__p50,
            "p90": car_teco_skill__p90,
        }

    def filter_skill_profile_above_teco(self, min_match_index: float = 24.0) -> List[CareerTelemetryCollectorSkillProfileRecord]:
        """Return SkillProfile records in telemetry_collector where match_index_teco >= threshold."""
        return [r for r in self._car_teco_skill__registry.values() if r.match_index_teco >= min_match_index]

    def export_skill_profile_snapshot_teco(self) -> str:
        """Serialize SkillProfile telemetry_collector registry state as JSON snapshot."""
        car_teco_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_teco_stage,
                "match_index": r.match_index_teco,
                "score": r.compute_skill_profile_score_teco(),
            }
            for r in self._car_teco_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "telemetry_collector", "entity": "SkillProfile", "rows": car_teco_skill__rows}, indent=2)

@dataclass
class CareerTelemetryCollectorPathwayEdgeRecord:
    """Performance Telemetry Collector record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_teco_stage: str = "MATCHED"
    gap_ratio_teco: float = 14.6
    car_teco_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "teco", "pathway_edge"])
    car_teco_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_teco(self, weight: float = 1.7) -> float:
        """Evaluate teco weighted gap_ratio score for PathwayEdge."""
        car_teco_pathwa_raw = (self.gap_ratio_teco * weight) + 4.6
        car_teco_pathwa_clamped = max(10.0, min(152.0, car_teco_pathwa_raw))
        return round(car_teco_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge telemetry_collector invariants and gap_ratio bounds [10.0, 152.0]."""
        car_teco_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_teco_pathwa_issues.append("CAR-teco-02: missing pathway_edge_id")
        if self.gap_ratio_teco < 10.0 or self.gap_ratio_teco > 152.0:
            car_teco_pathwa_issues.append(f"CAR-teco-02: gap_ratio={self.gap_ratio_teco} outside [10.0, 152.0]")
        if self.career_teco_stage not in CAR_TELEMETRY_COLLECTOR_STATES:
            car_teco_pathwa_issues.append(f"CAR-teco-02: invalid stage {self.career_teco_stage}")
        return len(car_teco_pathwa_issues) == 0, car_teco_pathwa_issues


class CareerTelemetryCollectorPathwayEdgeProcessor:
    """Performance Telemetry Collector processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 152
    CAR_PATHWAY_EDGE_FACTOR = 1.7

    def __init__(self):
        self._car_teco_pathwa_registry: Dict[str, CareerTelemetryCollectorPathwayEdgeRecord] = {}
        self._car_teco_pathwa_audit: List[str] = []

    def upsert_pathway_edge_teco(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerTelemetryCollectorPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in telemetry_collector."""
        car_teco_pathwa_rec = CareerTelemetryCollectorPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_teco_stage=stage,
            gap_ratio_teco=float(value),
        )
        self._car_teco_pathwa_registry[rec_id] = car_teco_pathwa_rec
        self._car_teco_pathwa_audit.append(f"CAR:teco:PathwayEdge:{rec_id}={value:.2f}")
        return car_teco_pathwa_rec

    def audit_pathway_edge_drift(self, car_teco_pathwa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PathwayEdge threshold drift and integrity digest."""
        car_teco_pathwa_breaches = [x for x in car_teco_pathwa_obs if x < 10.0 or x > 152.0]
        car_teco_pathwa_digest_src = f"CAR:teco:PathwayEdge:{len(car_teco_pathwa_obs)}:{len(car_teco_pathwa_breaches)}"
        car_teco_pathwa_digest = hashlib.sha256(car_teco_pathwa_digest_src.encode("utf-8")).hexdigest()[:16]
        car_teco_pathwa_ratio = round(len(car_teco_pathwa_breaches) / float(len(car_teco_pathwa_obs)), 4) if car_teco_pathwa_obs else 0.0
        return {
            "entity": "PathwayEdge",
            "total": len(car_teco_pathwa_obs),
            "breaches": len(car_teco_pathwa_breaches),
            "breach_ratio": car_teco_pathwa_ratio,
            "digest": car_teco_pathwa_digest,
        }

    def filter_pathway_edge_above_teco(self, min_gap_ratio: float = 13.5) -> List[CareerTelemetryCollectorPathwayEdgeRecord]:
        """Return PathwayEdge records in telemetry_collector where gap_ratio_teco >= threshold."""
        return [r for r in self._car_teco_pathwa_registry.values() if r.gap_ratio_teco >= min_gap_ratio]

    def export_pathway_edge_snapshot_teco(self) -> str:
        """Serialize PathwayEdge telemetry_collector registry state as JSON snapshot."""
        car_teco_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_teco_stage,
                "gap_ratio": r.gap_ratio_teco,
                "score": r.compute_pathway_edge_score_teco(),
            }
            for r in self._car_teco_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "telemetry_collector", "entity": "PathwayEdge", "rows": car_teco_pathwa_rows}, indent=2)

@dataclass
class CareerTelemetryCollectorVacancyMatchRecord:
    """Performance Telemetry Collector record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_teco_stage: str = "ENDORSED"
    salary_band_teco: float = 24.4
    car_teco_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "teco", "vacancy_match"])
    car_teco_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_teco(self, weight: float = 1.02) -> float:
        """Evaluate teco weighted salary_band score for VacancyMatch."""
        car_teco_vacanc_raw = (self.salary_band_teco * weight) + 3.4
        car_teco_vacanc_clamped = max(21.0, min(181.0, car_teco_vacanc_raw))
        return round(car_teco_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch telemetry_collector invariants and salary_band bounds [21.0, 181.0]."""
        car_teco_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_teco_vacanc_issues.append("CAR-teco-03: missing vacancy_match_id")
        if self.salary_band_teco < 21.0 or self.salary_band_teco > 181.0:
            car_teco_vacanc_issues.append(f"CAR-teco-03: salary_band={self.salary_band_teco} outside [21.0, 181.0]")
        if self.career_teco_stage not in CAR_TELEMETRY_COLLECTOR_STATES:
            car_teco_vacanc_issues.append(f"CAR-teco-03: invalid stage {self.career_teco_stage}")
        return len(car_teco_vacanc_issues) == 0, car_teco_vacanc_issues


class CareerTelemetryCollectorVacancyMatchProcessor:
    """Performance Telemetry Collector processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 181
    CAR_VACANCY_MATCH_FACTOR = 1.02

    def __init__(self):
        self._car_teco_vacanc_registry: Dict[str, CareerTelemetryCollectorVacancyMatchRecord] = {}
        self._car_teco_vacanc_audit: List[str] = []

    def upsert_vacancy_match_teco(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerTelemetryCollectorVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in telemetry_collector."""
        car_teco_vacanc_rec = CareerTelemetryCollectorVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_teco_stage=stage,
            salary_band_teco=float(value),
        )
        self._car_teco_vacanc_registry[rec_id] = car_teco_vacanc_rec
        self._car_teco_vacanc_audit.append(f"CAR:teco:VacancyMatch:{rec_id}={value:.2f}")
        return car_teco_vacanc_rec

    def entropy_vacancy_match_buckets(self, car_teco_vacanc_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for VacancyMatch."""
        if not car_teco_vacanc_points:
            return {"entity": "VacancyMatch", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        car_teco_vacanc_lo, car_teco_vacanc_hi = min(car_teco_vacanc_points), max(car_teco_vacanc_points)
        car_teco_vacanc_span = (car_teco_vacanc_hi - car_teco_vacanc_lo) or 1.0
        car_teco_vacanc_hist = [0] * bins
        for car_teco_vacanc_p in car_teco_vacanc_points:
            car_teco_vacanc_bi = min(bins - 1, int(((car_teco_vacanc_p - car_teco_vacanc_lo) / car_teco_vacanc_span) * bins))
            car_teco_vacanc_hist[car_teco_vacanc_bi] += 1
        car_teco_vacanc_tot = float(len(car_teco_vacanc_points))
        car_teco_vacanc_ent = -sum((c / car_teco_vacanc_tot) * math.log2(c / car_teco_vacanc_tot) for c in car_teco_vacanc_hist if c > 0)
        return {
            "entity": "VacancyMatch",
            "bins": car_teco_vacanc_hist,
            "entropy": round(car_teco_vacanc_ent, 4),
        }

    def filter_vacancy_match_above_teco(self, min_salary_band: float = 28.0) -> List[CareerTelemetryCollectorVacancyMatchRecord]:
        """Return VacancyMatch records in telemetry_collector where salary_band_teco >= threshold."""
        return [r for r in self._car_teco_vacanc_registry.values() if r.salary_band_teco >= min_salary_band]

    def export_vacancy_match_snapshot_teco(self) -> str:
        """Serialize VacancyMatch telemetry_collector registry state as JSON snapshot."""
        car_teco_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_teco_stage,
                "salary_band": r.salary_band_teco,
                "score": r.compute_vacancy_match_score_teco(),
            }
            for r in self._car_teco_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "telemetry_collector", "entity": "VacancyMatch", "rows": car_teco_vacanc_rows}, indent=2)

@dataclass
class CareerTelemetryCollectorResumeKeywordRecord:
    """Performance Telemetry Collector record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_teco_stage: str = "PLACED"
    pathway_cost_teco: float = 9.2
    car_teco_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "teco", "resume_keyword"])
    car_teco_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_teco(self, weight: float = 1.19) -> float:
        """Evaluate teco weighted pathway_cost score for ResumeKeyword."""
        car_teco_resume_raw = (self.pathway_cost_teco * weight) + 2.2
        car_teco_resume_clamped = max(7.0, min(60.0, car_teco_resume_raw))
        return round(car_teco_resume_clamped, 4)

    def validate_resume_keyword_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword telemetry_collector invariants and pathway_cost bounds [7.0, 60.0]."""
        car_teco_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_teco_resume_issues.append("CAR-teco-04: missing resume_keyword_id")
        if self.pathway_cost_teco < 7.0 or self.pathway_cost_teco > 60.0:
            car_teco_resume_issues.append(f"CAR-teco-04: pathway_cost={self.pathway_cost_teco} outside [7.0, 60.0]")
        if self.career_teco_stage not in CAR_TELEMETRY_COLLECTOR_STATES:
            car_teco_resume_issues.append(f"CAR-teco-04: invalid stage {self.career_teco_stage}")
        return len(car_teco_resume_issues) == 0, car_teco_resume_issues


class CareerTelemetryCollectorResumeKeywordProcessor:
    """Performance Telemetry Collector processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 60
    CAR_RESUME_KEYWORD_FACTOR = 1.19

    def __init__(self):
        self._car_teco_resume_registry: Dict[str, CareerTelemetryCollectorResumeKeywordRecord] = {}
        self._car_teco_resume_audit: List[str] = []

    def upsert_resume_keyword_teco(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerTelemetryCollectorResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in telemetry_collector."""
        car_teco_resume_rec = CareerTelemetryCollectorResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_teco_stage=stage,
            pathway_cost_teco=float(value),
        )
        self._car_teco_resume_registry[rec_id] = car_teco_resume_rec
        self._car_teco_resume_audit.append(f"CAR:teco:ResumeKeyword:{rec_id}={value:.2f}")
        return car_teco_resume_rec

    def evaluate_resume_keyword_cohort(self, car_teco_resume_samples: List[float]) -> Dict[str, Any]:
        """Compute ResumeKeyword cohort dispersion and z-score outlier count."""
        if not car_teco_resume_samples:
            return {"entity": "ResumeKeyword", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        car_teco_resume_scaled = [round((v * self.CAR_RESUME_KEYWORD_FACTOR) + 2.2, 4) for v in car_teco_resume_samples]
        car_teco_resume_n = len(car_teco_resume_scaled)
        car_teco_resume_mean = sum(car_teco_resume_scaled) / float(car_teco_resume_n)
        car_teco_resume_var = sum((x - car_teco_resume_mean) ** 2 for x in car_teco_resume_scaled) / float(car_teco_resume_n)
        car_teco_resume_std = math.sqrt(car_teco_resume_var) or 1e-6
        car_teco_resume_outliers = sum(1 for x in car_teco_resume_scaled if abs(x - car_teco_resume_mean) > 2.0 * car_teco_resume_std)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "count": car_teco_resume_n,
            "mean": round(car_teco_resume_mean, 4),
            "std_dev": round(car_teco_resume_std, 4),
            "outliers": car_teco_resume_outliers,
        }

    def filter_resume_keyword_above_teco(self, min_pathway_cost: float = 17.5) -> List[CareerTelemetryCollectorResumeKeywordRecord]:
        """Return ResumeKeyword records in telemetry_collector where pathway_cost_teco >= threshold."""
        return [r for r in self._car_teco_resume_registry.values() if r.pathway_cost_teco >= min_pathway_cost]

    def export_resume_keyword_snapshot_teco(self) -> str:
        """Serialize ResumeKeyword telemetry_collector registry state as JSON snapshot."""
        car_teco_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_teco_stage,
                "pathway_cost": r.pathway_cost_teco,
                "score": r.compute_resume_keyword_score_teco(),
            }
            for r in self._car_teco_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "telemetry_collector", "entity": "ResumeKeyword", "rows": car_teco_resume_rows}, indent=2)

@dataclass
class CareerTelemetryCollectorAdvisorTargetRecord:
    """Performance Telemetry Collector record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_teco_stage: str = "DISCOVERED"
    match_index_teco: float = 19.0
    car_teco_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "teco", "advisor_target"])
    car_teco_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_teco(self, weight: float = 1.36) -> float:
        """Evaluate teco weighted match_index score for AdvisorTarget."""
        car_teco_adviso_raw = (self.match_index_teco * weight) + 1.0
        car_teco_adviso_clamped = max(18.0, min(89.0, car_teco_adviso_raw))
        return round(car_teco_adviso_clamped, 4)

    def validate_advisor_target_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget telemetry_collector invariants and match_index bounds [18.0, 89.0]."""
        car_teco_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_teco_adviso_issues.append("CAR-teco-05: missing advisor_target_id")
        if self.match_index_teco < 18.0 or self.match_index_teco > 89.0:
            car_teco_adviso_issues.append(f"CAR-teco-05: match_index={self.match_index_teco} outside [18.0, 89.0]")
        if self.career_teco_stage not in CAR_TELEMETRY_COLLECTOR_STATES:
            car_teco_adviso_issues.append(f"CAR-teco-05: invalid stage {self.career_teco_stage}")
        return len(car_teco_adviso_issues) == 0, car_teco_adviso_issues


class CareerTelemetryCollectorAdvisorTargetProcessor:
    """Performance Telemetry Collector processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 89
    CAR_ADVISOR_TARGET_FACTOR = 1.36

    def __init__(self):
        self._car_teco_adviso_registry: Dict[str, CareerTelemetryCollectorAdvisorTargetRecord] = {}
        self._car_teco_adviso_audit: List[str] = []

    def upsert_advisor_target_teco(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerTelemetryCollectorAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in telemetry_collector."""
        car_teco_adviso_rec = CareerTelemetryCollectorAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_teco_stage=stage,
            match_index_teco=float(value),
        )
        self._car_teco_adviso_registry[rec_id] = car_teco_adviso_rec
        self._car_teco_adviso_audit.append(f"CAR:teco:AdvisorTarget:{rec_id}={value:.2f}")
        return car_teco_adviso_rec

    def smooth_advisor_target_series(self, car_teco_adviso_series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over AdvisorTarget match_index time series."""
        if not car_teco_adviso_series:
            return {"entity": "AdvisorTarget", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        car_teco_adviso_ema = car_teco_adviso_series[0] * self.CAR_ADVISOR_TARGET_FACTOR
        car_teco_adviso_prev = car_teco_adviso_ema
        for car_teco_adviso_pt in car_teco_adviso_series[1:]:
            car_teco_adviso_prev = car_teco_adviso_ema
            car_teco_adviso_adj = (car_teco_adviso_pt * self.CAR_ADVISOR_TARGET_FACTOR) + 1.0
            car_teco_adviso_ema = (alpha * car_teco_adviso_adj) + ((1.0 - alpha) * car_teco_adviso_ema)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "ema": round(car_teco_adviso_ema, 4),
            "slope": round(car_teco_adviso_ema - car_teco_adviso_prev, 4),
        }

    def filter_advisor_target_above_teco(self, min_match_index: float = 32.0) -> List[CareerTelemetryCollectorAdvisorTargetRecord]:
        """Return AdvisorTarget records in telemetry_collector where match_index_teco >= threshold."""
        return [r for r in self._car_teco_adviso_registry.values() if r.match_index_teco >= min_match_index]

    def export_advisor_target_snapshot_teco(self) -> str:
        """Serialize AdvisorTarget telemetry_collector registry state as JSON snapshot."""
        car_teco_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_teco_stage,
                "match_index": r.match_index_teco,
                "score": r.compute_advisor_target_score_teco(),
            }
            for r in self._car_teco_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "telemetry_collector", "entity": "AdvisorTarget", "rows": car_teco_adviso_rows}, indent=2)

@dataclass
class CareerTelemetryCollectorRoleReadinessRecord:
    """Performance Telemetry Collector record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_teco_stage: str = "MATCHED"
    gap_ratio_teco: float = 8.5
    car_teco_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "teco", "role_readiness"])
    car_teco_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_teco(self, weight: float = 1.53) -> float:
        """Evaluate teco weighted gap_ratio score for RoleReadiness."""
        car_teco_role_r_raw = (self.gap_ratio_teco * weight) + 4.5
        car_teco_role_r_clamped = max(4.0, min(118.0, car_teco_role_r_raw))
        return round(car_teco_role_r_clamped, 4)

    def validate_role_readiness_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness telemetry_collector invariants and gap_ratio bounds [4.0, 118.0]."""
        car_teco_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_teco_role_r_issues.append("CAR-teco-06: missing role_readiness_id")
        if self.gap_ratio_teco < 4.0 or self.gap_ratio_teco > 118.0:
            car_teco_role_r_issues.append(f"CAR-teco-06: gap_ratio={self.gap_ratio_teco} outside [4.0, 118.0]")
        if self.career_teco_stage not in CAR_TELEMETRY_COLLECTOR_STATES:
            car_teco_role_r_issues.append(f"CAR-teco-06: invalid stage {self.career_teco_stage}")
        return len(car_teco_role_r_issues) == 0, car_teco_role_r_issues


class CareerTelemetryCollectorRoleReadinessProcessor:
    """Performance Telemetry Collector processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 118
    CAR_ROLE_READINESS_FACTOR = 1.53

    def __init__(self):
        self._car_teco_role_r_registry: Dict[str, CareerTelemetryCollectorRoleReadinessRecord] = {}
        self._car_teco_role_r_audit: List[str] = []

    def upsert_role_readiness_teco(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerTelemetryCollectorRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in telemetry_collector."""
        car_teco_role_r_rec = CareerTelemetryCollectorRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_teco_stage=stage,
            gap_ratio_teco=float(value),
        )
        self._car_teco_role_r_registry[rec_id] = car_teco_role_r_rec
        self._car_teco_role_r_audit.append(f"CAR:teco:RoleReadiness:{rec_id}={value:.2f}")
        return car_teco_role_r_rec

    def quantiles_role_readiness_band(self, car_teco_role_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleReadiness gap_ratio."""
        if not car_teco_role_r_values:
            return {"entity": "RoleReadiness", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_teco_role_r_sorted = sorted(round(v * self.CAR_ROLE_READINESS_FACTOR + 4.5, 4) for v in car_teco_role_r_values)
        car_teco_role_r_k = len(car_teco_role_r_sorted) - 1
        car_teco_role_r_p25 = car_teco_role_r_sorted[int(0.25 * car_teco_role_r_k)]
        car_teco_role_r_p50 = car_teco_role_r_sorted[int(0.50 * car_teco_role_r_k)]
        car_teco_role_r_p90 = car_teco_role_r_sorted[int(0.90 * car_teco_role_r_k)]
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "p25": car_teco_role_r_p25,
            "p50": car_teco_role_r_p50,
            "p90": car_teco_role_r_p90,
        }

    def filter_role_readiness_above_teco(self, min_gap_ratio: float = 21.5) -> List[CareerTelemetryCollectorRoleReadinessRecord]:
        """Return RoleReadiness records in telemetry_collector where gap_ratio_teco >= threshold."""
        return [r for r in self._car_teco_role_r_registry.values() if r.gap_ratio_teco >= min_gap_ratio]

    def export_role_readiness_snapshot_teco(self) -> str:
        """Serialize RoleReadiness telemetry_collector registry state as JSON snapshot."""
        car_teco_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_teco_stage,
                "gap_ratio": r.gap_ratio_teco,
                "score": r.compute_role_readiness_score_teco(),
            }
            for r in self._car_teco_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "telemetry_collector", "entity": "RoleReadiness", "rows": car_teco_role_r_rows}, indent=2)
