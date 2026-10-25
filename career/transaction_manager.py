"""Enterprise LMS Career: Transaction & Rollback Manager.

Domain Code: CAR | Module: career.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_TRANSACTION_MANAGER_VERSION = "2.6.3"
CAR_TRANSACTION_MANAGER_SEED = 153
CAR_TRANSACTION_MANAGER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_TRANSACTION_MANAGER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerTransactionManagerDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.28
    gap_ratio: float = 1.15
    salary_band: float = 73.0
    pathway_cost: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["career", "car", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_transaction_manager_153"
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

class CareerTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Career (CAR)."""

    def __init__(self):
        self._career_locks: Dict[str, str] = {}
        self._career_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_skill_profile_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on SkillProfile resource_key for tx_id."""
        holder = self._career_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._career_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._career_journal)
        return True

    def record_pathway_edge_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._career_journal.append((tx_id, key, dict(previous_state)))

    def rollback_pathway_edge(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo PathwayEdge mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._career_journal) > mark:
            j_tx, j_key, prev = self._career_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._career_locks.items() if v == tx_id]:
            del self._career_locks[rk]
        return reverted

@dataclass
class CareerTransactionManagerSkillProfileRecord:
    """Transaction & Rollback Manager record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_trma_stage: str = "DISCOVERED"
    match_index_trma: float = 7.6
    car_trma_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "trma", "skill_profile"])
    car_trma_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_trma(self, weight: float = 1.68) -> float:
        """Evaluate trma weighted match_index score for SkillProfile."""
        car_trma_skill__raw = (self.match_index_trma * weight) + 3.6
        car_trma_skill__clamped = max(4.0, min(53.0, car_trma_skill__raw))
        return round(car_trma_skill__clamped, 4)

    def validate_skill_profile_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile transaction_manager invariants and match_index bounds [4.0, 53.0]."""
        car_trma_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_trma_skill__issues.append("CAR-trma-01: missing skill_profile_id")
        if self.match_index_trma < 4.0 or self.match_index_trma > 53.0:
            car_trma_skill__issues.append(f"CAR-trma-01: match_index={self.match_index_trma} outside [4.0, 53.0]")
        if self.career_trma_stage not in CAR_TRANSACTION_MANAGER_STATES:
            car_trma_skill__issues.append(f"CAR-trma-01: invalid stage {self.career_trma_stage}")
        return len(car_trma_skill__issues) == 0, car_trma_skill__issues


class CareerTransactionManagerSkillProfileProcessor:
    """Transaction & Rollback Manager processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 53
    CAR_SKILL_PROFILE_FACTOR = 1.68

    def __init__(self):
        self._car_trma_skill__registry: Dict[str, CareerTransactionManagerSkillProfileRecord] = {}
        self._car_trma_skill__audit: List[str] = []

    def upsert_skill_profile_trma(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerTransactionManagerSkillProfileRecord:
        """Create or update SkillProfile record with match_index in transaction_manager."""
        car_trma_skill__rec = CareerTransactionManagerSkillProfileRecord(
            skill_profile_id=rec_id,
            career_trma_stage=stage,
            match_index_trma=float(value),
        )
        self._car_trma_skill__registry[rec_id] = car_trma_skill__rec
        self._car_trma_skill__audit.append(f"CAR:trma:SkillProfile:{rec_id}={value:.2f}")
        return car_trma_skill__rec

    def quantiles_skill_profile_band(self, car_trma_skill__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SkillProfile match_index."""
        if not car_trma_skill__values:
            return {"entity": "SkillProfile", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_trma_skill__sorted = sorted(round(v * self.CAR_SKILL_PROFILE_FACTOR + 3.6, 4) for v in car_trma_skill__values)
        car_trma_skill__k = len(car_trma_skill__sorted) - 1
        car_trma_skill__p25 = car_trma_skill__sorted[int(0.25 * car_trma_skill__k)]
        car_trma_skill__p50 = car_trma_skill__sorted[int(0.50 * car_trma_skill__k)]
        car_trma_skill__p90 = car_trma_skill__sorted[int(0.90 * car_trma_skill__k)]
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "p25": car_trma_skill__p25,
            "p50": car_trma_skill__p50,
            "p90": car_trma_skill__p90,
        }

    def filter_skill_profile_above_trma(self, min_match_index: float = 4.0) -> List[CareerTransactionManagerSkillProfileRecord]:
        """Return SkillProfile records in transaction_manager where match_index_trma >= threshold."""
        return [r for r in self._car_trma_skill__registry.values() if r.match_index_trma >= min_match_index]

    def export_skill_profile_snapshot_trma(self) -> str:
        """Serialize SkillProfile transaction_manager registry state as JSON snapshot."""
        car_trma_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_trma_stage,
                "match_index": r.match_index_trma,
                "score": r.compute_skill_profile_score_trma(),
            }
            for r in self._car_trma_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "transaction_manager", "entity": "SkillProfile", "rows": car_trma_skill__rows}, indent=2)

@dataclass
class CareerTransactionManagerPathwayEdgeRecord:
    """Transaction & Rollback Manager record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_trma_stage: str = "MATCHED"
    gap_ratio_trma: float = 15.1
    car_trma_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "trma", "pathway_edge"])
    car_trma_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_trma(self, weight: float = 1.0) -> float:
        """Evaluate trma weighted gap_ratio score for PathwayEdge."""
        car_trma_pathwa_raw = (self.gap_ratio_trma * weight) + 0.1
        car_trma_pathwa_clamped = max(15.0, min(82.0, car_trma_pathwa_raw))
        return round(car_trma_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge transaction_manager invariants and gap_ratio bounds [15.0, 82.0]."""
        car_trma_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_trma_pathwa_issues.append("CAR-trma-02: missing pathway_edge_id")
        if self.gap_ratio_trma < 15.0 or self.gap_ratio_trma > 82.0:
            car_trma_pathwa_issues.append(f"CAR-trma-02: gap_ratio={self.gap_ratio_trma} outside [15.0, 82.0]")
        if self.career_trma_stage not in CAR_TRANSACTION_MANAGER_STATES:
            car_trma_pathwa_issues.append(f"CAR-trma-02: invalid stage {self.career_trma_stage}")
        return len(car_trma_pathwa_issues) == 0, car_trma_pathwa_issues


class CareerTransactionManagerPathwayEdgeProcessor:
    """Transaction & Rollback Manager processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 82
    CAR_PATHWAY_EDGE_FACTOR = 1.0

    def __init__(self):
        self._car_trma_pathwa_registry: Dict[str, CareerTransactionManagerPathwayEdgeRecord] = {}
        self._car_trma_pathwa_audit: List[str] = []

    def upsert_pathway_edge_trma(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerTransactionManagerPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in transaction_manager."""
        car_trma_pathwa_rec = CareerTransactionManagerPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_trma_stage=stage,
            gap_ratio_trma=float(value),
        )
        self._car_trma_pathwa_registry[rec_id] = car_trma_pathwa_rec
        self._car_trma_pathwa_audit.append(f"CAR:trma:PathwayEdge:{rec_id}={value:.2f}")
        return car_trma_pathwa_rec

    def audit_pathway_edge_drift(self, car_trma_pathwa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PathwayEdge threshold drift and integrity digest."""
        car_trma_pathwa_breaches = [x for x in car_trma_pathwa_obs if x < 15.0 or x > 82.0]
        car_trma_pathwa_digest_src = f"CAR:trma:PathwayEdge:{len(car_trma_pathwa_obs)}:{len(car_trma_pathwa_breaches)}"
        car_trma_pathwa_digest = hashlib.sha256(car_trma_pathwa_digest_src.encode("utf-8")).hexdigest()[:16]
        car_trma_pathwa_ratio = round(len(car_trma_pathwa_breaches) / float(len(car_trma_pathwa_obs)), 4) if car_trma_pathwa_obs else 0.0
        return {
            "entity": "PathwayEdge",
            "total": len(car_trma_pathwa_obs),
            "breaches": len(car_trma_pathwa_breaches),
            "breach_ratio": car_trma_pathwa_ratio,
            "digest": car_trma_pathwa_digest,
        }

    def filter_pathway_edge_above_trma(self, min_gap_ratio: float = 18.5) -> List[CareerTransactionManagerPathwayEdgeRecord]:
        """Return PathwayEdge records in transaction_manager where gap_ratio_trma >= threshold."""
        return [r for r in self._car_trma_pathwa_registry.values() if r.gap_ratio_trma >= min_gap_ratio]

    def export_pathway_edge_snapshot_trma(self) -> str:
        """Serialize PathwayEdge transaction_manager registry state as JSON snapshot."""
        car_trma_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_trma_stage,
                "gap_ratio": r.gap_ratio_trma,
                "score": r.compute_pathway_edge_score_trma(),
            }
            for r in self._car_trma_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "transaction_manager", "entity": "PathwayEdge", "rows": car_trma_pathwa_rows}, indent=2)

@dataclass
class CareerTransactionManagerVacancyMatchRecord:
    """Transaction & Rollback Manager record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_trma_stage: str = "ENDORSED"
    salary_band_trma: float = 2.3
    car_trma_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "trma", "vacancy_match"])
    car_trma_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_trma(self, weight: float = 1.17) -> float:
        """Evaluate trma weighted salary_band score for VacancyMatch."""
        car_trma_vacanc_raw = (self.salary_band_trma * weight) + 1.3
        car_trma_vacanc_clamped = max(1.0, min(111.0, car_trma_vacanc_raw))
        return round(car_trma_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch transaction_manager invariants and salary_band bounds [1.0, 111.0]."""
        car_trma_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_trma_vacanc_issues.append("CAR-trma-03: missing vacancy_match_id")
        if self.salary_band_trma < 1.0 or self.salary_band_trma > 111.0:
            car_trma_vacanc_issues.append(f"CAR-trma-03: salary_band={self.salary_band_trma} outside [1.0, 111.0]")
        if self.career_trma_stage not in CAR_TRANSACTION_MANAGER_STATES:
            car_trma_vacanc_issues.append(f"CAR-trma-03: invalid stage {self.career_trma_stage}")
        return len(car_trma_vacanc_issues) == 0, car_trma_vacanc_issues


class CareerTransactionManagerVacancyMatchProcessor:
    """Transaction & Rollback Manager processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 111
    CAR_VACANCY_MATCH_FACTOR = 1.17

    def __init__(self):
        self._car_trma_vacanc_registry: Dict[str, CareerTransactionManagerVacancyMatchRecord] = {}
        self._car_trma_vacanc_audit: List[str] = []

    def upsert_vacancy_match_trma(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerTransactionManagerVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in transaction_manager."""
        car_trma_vacanc_rec = CareerTransactionManagerVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_trma_stage=stage,
            salary_band_trma=float(value),
        )
        self._car_trma_vacanc_registry[rec_id] = car_trma_vacanc_rec
        self._car_trma_vacanc_audit.append(f"CAR:trma:VacancyMatch:{rec_id}={value:.2f}")
        return car_trma_vacanc_rec

    def entropy_vacancy_match_buckets(self, car_trma_vacanc_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for VacancyMatch."""
        if not car_trma_vacanc_points:
            return {"entity": "VacancyMatch", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        car_trma_vacanc_lo, car_trma_vacanc_hi = min(car_trma_vacanc_points), max(car_trma_vacanc_points)
        car_trma_vacanc_span = (car_trma_vacanc_hi - car_trma_vacanc_lo) or 1.0
        car_trma_vacanc_hist = [0] * bins
        for car_trma_vacanc_p in car_trma_vacanc_points:
            car_trma_vacanc_bi = min(bins - 1, int(((car_trma_vacanc_p - car_trma_vacanc_lo) / car_trma_vacanc_span) * bins))
            car_trma_vacanc_hist[car_trma_vacanc_bi] += 1
        car_trma_vacanc_tot = float(len(car_trma_vacanc_points))
        car_trma_vacanc_ent = -sum((c / car_trma_vacanc_tot) * math.log2(c / car_trma_vacanc_tot) for c in car_trma_vacanc_hist if c > 0)
        return {
            "entity": "VacancyMatch",
            "bins": car_trma_vacanc_hist,
            "entropy": round(car_trma_vacanc_ent, 4),
        }

    def filter_vacancy_match_above_trma(self, min_salary_band: float = 8.0) -> List[CareerTransactionManagerVacancyMatchRecord]:
        """Return VacancyMatch records in transaction_manager where salary_band_trma >= threshold."""
        return [r for r in self._car_trma_vacanc_registry.values() if r.salary_band_trma >= min_salary_band]

    def export_vacancy_match_snapshot_trma(self) -> str:
        """Serialize VacancyMatch transaction_manager registry state as JSON snapshot."""
        car_trma_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_trma_stage,
                "salary_band": r.salary_band_trma,
                "score": r.compute_vacancy_match_score_trma(),
            }
            for r in self._car_trma_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "transaction_manager", "entity": "VacancyMatch", "rows": car_trma_vacanc_rows}, indent=2)

@dataclass
class CareerTransactionManagerResumeKeywordRecord:
    """Transaction & Rollback Manager record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_trma_stage: str = "PLACED"
    pathway_cost_trma: float = 14.5
    car_trma_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "trma", "resume_keyword"])
    car_trma_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_trma(self, weight: float = 1.34) -> float:
        """Evaluate trma weighted pathway_cost score for ResumeKeyword."""
        car_trma_resume_raw = (self.pathway_cost_trma * weight) + 2.5
        car_trma_resume_clamped = max(12.0, min(140.0, car_trma_resume_raw))
        return round(car_trma_resume_clamped, 4)

    def validate_resume_keyword_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword transaction_manager invariants and pathway_cost bounds [12.0, 140.0]."""
        car_trma_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_trma_resume_issues.append("CAR-trma-04: missing resume_keyword_id")
        if self.pathway_cost_trma < 12.0 or self.pathway_cost_trma > 140.0:
            car_trma_resume_issues.append(f"CAR-trma-04: pathway_cost={self.pathway_cost_trma} outside [12.0, 140.0]")
        if self.career_trma_stage not in CAR_TRANSACTION_MANAGER_STATES:
            car_trma_resume_issues.append(f"CAR-trma-04: invalid stage {self.career_trma_stage}")
        return len(car_trma_resume_issues) == 0, car_trma_resume_issues


class CareerTransactionManagerResumeKeywordProcessor:
    """Transaction & Rollback Manager processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 140
    CAR_RESUME_KEYWORD_FACTOR = 1.34

    def __init__(self):
        self._car_trma_resume_registry: Dict[str, CareerTransactionManagerResumeKeywordRecord] = {}
        self._car_trma_resume_audit: List[str] = []

    def upsert_resume_keyword_trma(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerTransactionManagerResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in transaction_manager."""
        car_trma_resume_rec = CareerTransactionManagerResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_trma_stage=stage,
            pathway_cost_trma=float(value),
        )
        self._car_trma_resume_registry[rec_id] = car_trma_resume_rec
        self._car_trma_resume_audit.append(f"CAR:trma:ResumeKeyword:{rec_id}={value:.2f}")
        return car_trma_resume_rec

    def evaluate_resume_keyword_cohort(self, car_trma_resume_samples: List[float]) -> Dict[str, Any]:
        """Compute ResumeKeyword cohort dispersion and z-score outlier count."""
        if not car_trma_resume_samples:
            return {"entity": "ResumeKeyword", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        car_trma_resume_scaled = [round((v * self.CAR_RESUME_KEYWORD_FACTOR) + 2.5, 4) for v in car_trma_resume_samples]
        car_trma_resume_n = len(car_trma_resume_scaled)
        car_trma_resume_mean = sum(car_trma_resume_scaled) / float(car_trma_resume_n)
        car_trma_resume_var = sum((x - car_trma_resume_mean) ** 2 for x in car_trma_resume_scaled) / float(car_trma_resume_n)
        car_trma_resume_std = math.sqrt(car_trma_resume_var) or 1e-6
        car_trma_resume_outliers = sum(1 for x in car_trma_resume_scaled if abs(x - car_trma_resume_mean) > 2.0 * car_trma_resume_std)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "count": car_trma_resume_n,
            "mean": round(car_trma_resume_mean, 4),
            "std_dev": round(car_trma_resume_std, 4),
            "outliers": car_trma_resume_outliers,
        }

    def filter_resume_keyword_above_trma(self, min_pathway_cost: float = 22.5) -> List[CareerTransactionManagerResumeKeywordRecord]:
        """Return ResumeKeyword records in transaction_manager where pathway_cost_trma >= threshold."""
        return [r for r in self._car_trma_resume_registry.values() if r.pathway_cost_trma >= min_pathway_cost]

    def export_resume_keyword_snapshot_trma(self) -> str:
        """Serialize ResumeKeyword transaction_manager registry state as JSON snapshot."""
        car_trma_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_trma_stage,
                "pathway_cost": r.pathway_cost_trma,
                "score": r.compute_resume_keyword_score_trma(),
            }
            for r in self._car_trma_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "transaction_manager", "entity": "ResumeKeyword", "rows": car_trma_resume_rows}, indent=2)

@dataclass
class CareerTransactionManagerAdvisorTargetRecord:
    """Transaction & Rollback Manager record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_trma_stage: str = "DISCOVERED"
    match_index_trma: float = 26.7
    car_trma_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "trma", "advisor_target"])
    car_trma_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_trma(self, weight: float = 1.51) -> float:
        """Evaluate trma weighted match_index score for AdvisorTarget."""
        car_trma_adviso_raw = (self.match_index_trma * weight) + 3.7
        car_trma_adviso_clamped = max(23.0, min(169.0, car_trma_adviso_raw))
        return round(car_trma_adviso_clamped, 4)

    def validate_advisor_target_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget transaction_manager invariants and match_index bounds [23.0, 169.0]."""
        car_trma_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_trma_adviso_issues.append("CAR-trma-05: missing advisor_target_id")
        if self.match_index_trma < 23.0 or self.match_index_trma > 169.0:
            car_trma_adviso_issues.append(f"CAR-trma-05: match_index={self.match_index_trma} outside [23.0, 169.0]")
        if self.career_trma_stage not in CAR_TRANSACTION_MANAGER_STATES:
            car_trma_adviso_issues.append(f"CAR-trma-05: invalid stage {self.career_trma_stage}")
        return len(car_trma_adviso_issues) == 0, car_trma_adviso_issues


class CareerTransactionManagerAdvisorTargetProcessor:
    """Transaction & Rollback Manager processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 169
    CAR_ADVISOR_TARGET_FACTOR = 1.51

    def __init__(self):
        self._car_trma_adviso_registry: Dict[str, CareerTransactionManagerAdvisorTargetRecord] = {}
        self._car_trma_adviso_audit: List[str] = []

    def upsert_advisor_target_trma(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerTransactionManagerAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in transaction_manager."""
        car_trma_adviso_rec = CareerTransactionManagerAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_trma_stage=stage,
            match_index_trma=float(value),
        )
        self._car_trma_adviso_registry[rec_id] = car_trma_adviso_rec
        self._car_trma_adviso_audit.append(f"CAR:trma:AdvisorTarget:{rec_id}={value:.2f}")
        return car_trma_adviso_rec

    def smooth_advisor_target_series(self, car_trma_adviso_series: List[float], alpha: float = 0.52) -> Dict[str, Any]:
        """Apply exponential smoothing over AdvisorTarget match_index time series."""
        if not car_trma_adviso_series:
            return {"entity": "AdvisorTarget", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        car_trma_adviso_ema = car_trma_adviso_series[0] * self.CAR_ADVISOR_TARGET_FACTOR
        car_trma_adviso_prev = car_trma_adviso_ema
        for car_trma_adviso_pt in car_trma_adviso_series[1:]:
            car_trma_adviso_prev = car_trma_adviso_ema
            car_trma_adviso_adj = (car_trma_adviso_pt * self.CAR_ADVISOR_TARGET_FACTOR) + 3.7
            car_trma_adviso_ema = (alpha * car_trma_adviso_adj) + ((1.0 - alpha) * car_trma_adviso_ema)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "ema": round(car_trma_adviso_ema, 4),
            "slope": round(car_trma_adviso_ema - car_trma_adviso_prev, 4),
        }

    def filter_advisor_target_above_trma(self, min_match_index: float = 37.0) -> List[CareerTransactionManagerAdvisorTargetRecord]:
        """Return AdvisorTarget records in transaction_manager where match_index_trma >= threshold."""
        return [r for r in self._car_trma_adviso_registry.values() if r.match_index_trma >= min_match_index]

    def export_advisor_target_snapshot_trma(self) -> str:
        """Serialize AdvisorTarget transaction_manager registry state as JSON snapshot."""
        car_trma_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_trma_stage,
                "match_index": r.match_index_trma,
                "score": r.compute_advisor_target_score_trma(),
            }
            for r in self._car_trma_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "transaction_manager", "entity": "AdvisorTarget", "rows": car_trma_adviso_rows}, indent=2)

@dataclass
class CareerTransactionManagerRoleReadinessRecord:
    """Transaction & Rollback Manager record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_trma_stage: str = "MATCHED"
    gap_ratio_trma: float = 9.2
    car_trma_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "trma", "role_readiness"])
    car_trma_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_trma(self, weight: float = 1.68) -> float:
        """Evaluate trma weighted gap_ratio score for RoleReadiness."""
        car_trma_role_r_raw = (self.gap_ratio_trma * weight) + 0.2
        car_trma_role_r_clamped = max(9.0, min(198.0, car_trma_role_r_raw))
        return round(car_trma_role_r_clamped, 4)

    def validate_role_readiness_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness transaction_manager invariants and gap_ratio bounds [9.0, 198.0]."""
        car_trma_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_trma_role_r_issues.append("CAR-trma-06: missing role_readiness_id")
        if self.gap_ratio_trma < 9.0 or self.gap_ratio_trma > 198.0:
            car_trma_role_r_issues.append(f"CAR-trma-06: gap_ratio={self.gap_ratio_trma} outside [9.0, 198.0]")
        if self.career_trma_stage not in CAR_TRANSACTION_MANAGER_STATES:
            car_trma_role_r_issues.append(f"CAR-trma-06: invalid stage {self.career_trma_stage}")
        return len(car_trma_role_r_issues) == 0, car_trma_role_r_issues


class CareerTransactionManagerRoleReadinessProcessor:
    """Transaction & Rollback Manager processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 198
    CAR_ROLE_READINESS_FACTOR = 1.68

    def __init__(self):
        self._car_trma_role_r_registry: Dict[str, CareerTransactionManagerRoleReadinessRecord] = {}
        self._car_trma_role_r_audit: List[str] = []

    def upsert_role_readiness_trma(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerTransactionManagerRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in transaction_manager."""
        car_trma_role_r_rec = CareerTransactionManagerRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_trma_stage=stage,
            gap_ratio_trma=float(value),
        )
        self._car_trma_role_r_registry[rec_id] = car_trma_role_r_rec
        self._car_trma_role_r_audit.append(f"CAR:trma:RoleReadiness:{rec_id}={value:.2f}")
        return car_trma_role_r_rec

    def quantiles_role_readiness_band(self, car_trma_role_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleReadiness gap_ratio."""
        if not car_trma_role_r_values:
            return {"entity": "RoleReadiness", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_trma_role_r_sorted = sorted(round(v * self.CAR_ROLE_READINESS_FACTOR + 0.2, 4) for v in car_trma_role_r_values)
        car_trma_role_r_k = len(car_trma_role_r_sorted) - 1
        car_trma_role_r_p25 = car_trma_role_r_sorted[int(0.25 * car_trma_role_r_k)]
        car_trma_role_r_p50 = car_trma_role_r_sorted[int(0.50 * car_trma_role_r_k)]
        car_trma_role_r_p90 = car_trma_role_r_sorted[int(0.90 * car_trma_role_r_k)]
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "p25": car_trma_role_r_p25,
            "p50": car_trma_role_r_p50,
            "p90": car_trma_role_r_p90,
        }

    def filter_role_readiness_above_trma(self, min_gap_ratio: float = 26.5) -> List[CareerTransactionManagerRoleReadinessRecord]:
        """Return RoleReadiness records in transaction_manager where gap_ratio_trma >= threshold."""
        return [r for r in self._car_trma_role_r_registry.values() if r.gap_ratio_trma >= min_gap_ratio]

    def export_role_readiness_snapshot_trma(self) -> str:
        """Serialize RoleReadiness transaction_manager registry state as JSON snapshot."""
        car_trma_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_trma_stage,
                "gap_ratio": r.gap_ratio_trma,
                "score": r.compute_role_readiness_score_trma(),
            }
            for r in self._car_trma_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "transaction_manager", "entity": "RoleReadiness", "rows": car_trma_role_r_rows}, indent=2)
