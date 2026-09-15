"""Enterprise LMS Career: Finite State Machine Engine.

Domain Code: CAR | Module: career.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
CAR_WORKFLOW_STATE_MACHINE_SEED = 251
CAR_WORKFLOW_STATE_MACHINE_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_WORKFLOW_STATE_MACHINE_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerWorkflowStateMachineDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.26
    gap_ratio: float = 1.55
    salary_band: float = 81.0
    pathway_cost: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["career", "car", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_workflow_state_machine_251"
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

class CareerWorkflowStateMachineMachine:
    """Deterministic finite state machine for Career (CAR)."""

    TRANSITIONS_CAR: Dict[str, Set[str]] = {
        "DISCOVERED": {"MATCHED", "PLACED"},
        "MATCHED": {"ENDORSED", "PLACED"},
        "ENDORSED": {"PLACED", "MATCHED"},
        "PLACED": set(),
    }

    def __init__(self):
        self._career_states: Dict[str, str] = {}
        self._career_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_skill_profile_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_pathway_edge(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for PathwayEdge to target_state."""
        current = self._career_states.get(entity_id, "DISCOVERED")
        allowed = self.TRANSITIONS_CAR.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed career transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked career transition {current} -> {target_state}"
        self._career_states[entity_id] = target_state
        self._career_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CareerWorkflowStateMachineSkillProfileRecord:
    """Finite State Machine Engine record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_wostma_stage: str = "DISCOVERED"
    match_index_wostma: float = 2.1
    car_wostma_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "wostma", "skill_profile"])
    car_wostma_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_wostma(self, weight: float = 1.81) -> float:
        """Evaluate wostma weighted match_index score for SkillProfile."""
        car_wostma_skill__raw = (self.match_index_wostma * weight) + 0.1
        car_wostma_skill__clamped = max(2.0, min(151.0, car_wostma_skill__raw))
        return round(car_wostma_skill__clamped, 4)

    def validate_skill_profile_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile workflow_state_machine invariants and match_index bounds [2.0, 151.0]."""
        car_wostma_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_wostma_skill__issues.append("CAR-wostma-01: missing skill_profile_id")
        if self.match_index_wostma < 2.0 or self.match_index_wostma > 151.0:
            car_wostma_skill__issues.append(f"CAR-wostma-01: match_index={self.match_index_wostma} outside [2.0, 151.0]")
        if self.career_wostma_stage not in CAR_WORKFLOW_STATE_MACHINE_STATES:
            car_wostma_skill__issues.append(f"CAR-wostma-01: invalid stage {self.career_wostma_stage}")
        return len(car_wostma_skill__issues) == 0, car_wostma_skill__issues


class CareerWorkflowStateMachineSkillProfileProcessor:
    """Finite State Machine Engine processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 151
    CAR_SKILL_PROFILE_FACTOR = 1.81

    def __init__(self):
        self._car_wostma_skill__registry: Dict[str, CareerWorkflowStateMachineSkillProfileRecord] = {}
        self._car_wostma_skill__audit: List[str] = []

    def upsert_skill_profile_wostma(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerWorkflowStateMachineSkillProfileRecord:
        """Create or update SkillProfile record with match_index in workflow_state_machine."""
        car_wostma_skill__rec = CareerWorkflowStateMachineSkillProfileRecord(
            skill_profile_id=rec_id,
            career_wostma_stage=stage,
            match_index_wostma=float(value),
        )
        self._car_wostma_skill__registry[rec_id] = car_wostma_skill__rec
        self._car_wostma_skill__audit.append(f"CAR:wostma:SkillProfile:{rec_id}={value:.2f}")
        return car_wostma_skill__rec

    def smooth_skill_profile_series(self, car_wostma_skill__series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over SkillProfile match_index time series."""
        if not car_wostma_skill__series:
            return {"entity": "SkillProfile", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        car_wostma_skill__ema = car_wostma_skill__series[0] * self.CAR_SKILL_PROFILE_FACTOR
        car_wostma_skill__prev = car_wostma_skill__ema
        for car_wostma_skill__pt in car_wostma_skill__series[1:]:
            car_wostma_skill__prev = car_wostma_skill__ema
            car_wostma_skill__adj = (car_wostma_skill__pt * self.CAR_SKILL_PROFILE_FACTOR) + 0.1
            car_wostma_skill__ema = (alpha * car_wostma_skill__adj) + ((1.0 - alpha) * car_wostma_skill__ema)
        return {
            "entity": "SkillProfile",
            "metric": "match_index",
            "ema": round(car_wostma_skill__ema, 4),
            "slope": round(car_wostma_skill__ema - car_wostma_skill__prev, 4),
        }

    def filter_skill_profile_above_wostma(self, min_match_index: float = 2.0) -> List[CareerWorkflowStateMachineSkillProfileRecord]:
        """Return SkillProfile records in workflow_state_machine where match_index_wostma >= threshold."""
        return [r for r in self._car_wostma_skill__registry.values() if r.match_index_wostma >= min_match_index]

    def export_skill_profile_snapshot_wostma(self) -> str:
        """Serialize SkillProfile workflow_state_machine registry state as JSON snapshot."""
        car_wostma_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_wostma_stage,
                "match_index": r.match_index_wostma,
                "score": r.compute_skill_profile_score_wostma(),
            }
            for r in self._car_wostma_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "workflow_state_machine", "entity": "SkillProfile", "rows": car_wostma_skill__rows}, indent=2)

@dataclass
class CareerWorkflowStateMachinePathwayEdgeRecord:
    """Finite State Machine Engine record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_wostma_stage: str = "MATCHED"
    gap_ratio_wostma: float = 14.7
    car_wostma_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "wostma", "pathway_edge"])
    car_wostma_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_wostma(self, weight: float = 1.13) -> float:
        """Evaluate wostma weighted gap_ratio score for PathwayEdge."""
        car_wostma_pathwa_raw = (self.gap_ratio_wostma * weight) + 1.7
        car_wostma_pathwa_clamped = max(13.0, min(180.0, car_wostma_pathwa_raw))
        return round(car_wostma_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge workflow_state_machine invariants and gap_ratio bounds [13.0, 180.0]."""
        car_wostma_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_wostma_pathwa_issues.append("CAR-wostma-02: missing pathway_edge_id")
        if self.gap_ratio_wostma < 13.0 or self.gap_ratio_wostma > 180.0:
            car_wostma_pathwa_issues.append(f"CAR-wostma-02: gap_ratio={self.gap_ratio_wostma} outside [13.0, 180.0]")
        if self.career_wostma_stage not in CAR_WORKFLOW_STATE_MACHINE_STATES:
            car_wostma_pathwa_issues.append(f"CAR-wostma-02: invalid stage {self.career_wostma_stage}")
        return len(car_wostma_pathwa_issues) == 0, car_wostma_pathwa_issues


class CareerWorkflowStateMachinePathwayEdgeProcessor:
    """Finite State Machine Engine processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 180
    CAR_PATHWAY_EDGE_FACTOR = 1.13

    def __init__(self):
        self._car_wostma_pathwa_registry: Dict[str, CareerWorkflowStateMachinePathwayEdgeRecord] = {}
        self._car_wostma_pathwa_audit: List[str] = []

    def upsert_pathway_edge_wostma(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerWorkflowStateMachinePathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in workflow_state_machine."""
        car_wostma_pathwa_rec = CareerWorkflowStateMachinePathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_wostma_stage=stage,
            gap_ratio_wostma=float(value),
        )
        self._car_wostma_pathwa_registry[rec_id] = car_wostma_pathwa_rec
        self._car_wostma_pathwa_audit.append(f"CAR:wostma:PathwayEdge:{rec_id}={value:.2f}")
        return car_wostma_pathwa_rec

    def quantiles_pathway_edge_band(self, car_wostma_pathwa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PathwayEdge gap_ratio."""
        if not car_wostma_pathwa_values:
            return {"entity": "PathwayEdge", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_wostma_pathwa_sorted = sorted(round(v * self.CAR_PATHWAY_EDGE_FACTOR + 1.7, 4) for v in car_wostma_pathwa_values)
        car_wostma_pathwa_k = len(car_wostma_pathwa_sorted) - 1
        car_wostma_pathwa_p25 = car_wostma_pathwa_sorted[int(0.25 * car_wostma_pathwa_k)]
        car_wostma_pathwa_p50 = car_wostma_pathwa_sorted[int(0.50 * car_wostma_pathwa_k)]
        car_wostma_pathwa_p90 = car_wostma_pathwa_sorted[int(0.90 * car_wostma_pathwa_k)]
        return {
            "entity": "PathwayEdge",
            "metric": "gap_ratio",
            "p25": car_wostma_pathwa_p25,
            "p50": car_wostma_pathwa_p50,
            "p90": car_wostma_pathwa_p90,
        }

    def filter_pathway_edge_above_wostma(self, min_gap_ratio: float = 16.5) -> List[CareerWorkflowStateMachinePathwayEdgeRecord]:
        """Return PathwayEdge records in workflow_state_machine where gap_ratio_wostma >= threshold."""
        return [r for r in self._car_wostma_pathwa_registry.values() if r.gap_ratio_wostma >= min_gap_ratio]

    def export_pathway_edge_snapshot_wostma(self) -> str:
        """Serialize PathwayEdge workflow_state_machine registry state as JSON snapshot."""
        car_wostma_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_wostma_stage,
                "gap_ratio": r.gap_ratio_wostma,
                "score": r.compute_pathway_edge_score_wostma(),
            }
            for r in self._car_wostma_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "workflow_state_machine", "entity": "PathwayEdge", "rows": car_wostma_pathwa_rows}, indent=2)

@dataclass
class CareerWorkflowStateMachineVacancyMatchRecord:
    """Finite State Machine Engine record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_wostma_stage: str = "ENDORSED"
    salary_band_wostma: float = 27.3
    car_wostma_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "wostma", "vacancy_match"])
    car_wostma_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_wostma(self, weight: float = 1.3) -> float:
        """Evaluate wostma weighted salary_band score for VacancyMatch."""
        car_wostma_vacanc_raw = (self.salary_band_wostma * weight) + 3.3
        car_wostma_vacanc_clamped = max(24.0, min(59.0, car_wostma_vacanc_raw))
        return round(car_wostma_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch workflow_state_machine invariants and salary_band bounds [24.0, 59.0]."""
        car_wostma_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_wostma_vacanc_issues.append("CAR-wostma-03: missing vacancy_match_id")
        if self.salary_band_wostma < 24.0 or self.salary_band_wostma > 59.0:
            car_wostma_vacanc_issues.append(f"CAR-wostma-03: salary_band={self.salary_band_wostma} outside [24.0, 59.0]")
        if self.career_wostma_stage not in CAR_WORKFLOW_STATE_MACHINE_STATES:
            car_wostma_vacanc_issues.append(f"CAR-wostma-03: invalid stage {self.career_wostma_stage}")
        return len(car_wostma_vacanc_issues) == 0, car_wostma_vacanc_issues


class CareerWorkflowStateMachineVacancyMatchProcessor:
    """Finite State Machine Engine processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 59
    CAR_VACANCY_MATCH_FACTOR = 1.3

    def __init__(self):
        self._car_wostma_vacanc_registry: Dict[str, CareerWorkflowStateMachineVacancyMatchRecord] = {}
        self._car_wostma_vacanc_audit: List[str] = []

    def upsert_vacancy_match_wostma(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerWorkflowStateMachineVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in workflow_state_machine."""
        car_wostma_vacanc_rec = CareerWorkflowStateMachineVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_wostma_stage=stage,
            salary_band_wostma=float(value),
        )
        self._car_wostma_vacanc_registry[rec_id] = car_wostma_vacanc_rec
        self._car_wostma_vacanc_audit.append(f"CAR:wostma:VacancyMatch:{rec_id}={value:.2f}")
        return car_wostma_vacanc_rec

    def audit_vacancy_match_drift(self, car_wostma_vacanc_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VacancyMatch threshold drift and integrity digest."""
        car_wostma_vacanc_breaches = [x for x in car_wostma_vacanc_obs if x < 24.0 or x > 59.0]
        car_wostma_vacanc_digest_src = f"CAR:wostma:VacancyMatch:{len(car_wostma_vacanc_obs)}:{len(car_wostma_vacanc_breaches)}"
        car_wostma_vacanc_digest = hashlib.sha256(car_wostma_vacanc_digest_src.encode("utf-8")).hexdigest()[:16]
        car_wostma_vacanc_ratio = round(len(car_wostma_vacanc_breaches) / float(len(car_wostma_vacanc_obs)), 4) if car_wostma_vacanc_obs else 0.0
        return {
            "entity": "VacancyMatch",
            "total": len(car_wostma_vacanc_obs),
            "breaches": len(car_wostma_vacanc_breaches),
            "breach_ratio": car_wostma_vacanc_ratio,
            "digest": car_wostma_vacanc_digest,
        }

    def filter_vacancy_match_above_wostma(self, min_salary_band: float = 31.0) -> List[CareerWorkflowStateMachineVacancyMatchRecord]:
        """Return VacancyMatch records in workflow_state_machine where salary_band_wostma >= threshold."""
        return [r for r in self._car_wostma_vacanc_registry.values() if r.salary_band_wostma >= min_salary_band]

    def export_vacancy_match_snapshot_wostma(self) -> str:
        """Serialize VacancyMatch workflow_state_machine registry state as JSON snapshot."""
        car_wostma_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_wostma_stage,
                "salary_band": r.salary_band_wostma,
                "score": r.compute_vacancy_match_score_wostma(),
            }
            for r in self._car_wostma_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "workflow_state_machine", "entity": "VacancyMatch", "rows": car_wostma_vacanc_rows}, indent=2)

@dataclass
class CareerWorkflowStateMachineResumeKeywordRecord:
    """Finite State Machine Engine record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_wostma_stage: str = "PLACED"
    pathway_cost_wostma: float = 10.2
    car_wostma_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "wostma", "resume_keyword"])
    car_wostma_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_wostma(self, weight: float = 1.47) -> float:
        """Evaluate wostma weighted pathway_cost score for ResumeKeyword."""
        car_wostma_resume_raw = (self.pathway_cost_wostma * weight) + 0.2
        car_wostma_resume_clamped = max(10.0, min(88.0, car_wostma_resume_raw))
        return round(car_wostma_resume_clamped, 4)

    def validate_resume_keyword_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword workflow_state_machine invariants and pathway_cost bounds [10.0, 88.0]."""
        car_wostma_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_wostma_resume_issues.append("CAR-wostma-04: missing resume_keyword_id")
        if self.pathway_cost_wostma < 10.0 or self.pathway_cost_wostma > 88.0:
            car_wostma_resume_issues.append(f"CAR-wostma-04: pathway_cost={self.pathway_cost_wostma} outside [10.0, 88.0]")
        if self.career_wostma_stage not in CAR_WORKFLOW_STATE_MACHINE_STATES:
            car_wostma_resume_issues.append(f"CAR-wostma-04: invalid stage {self.career_wostma_stage}")
        return len(car_wostma_resume_issues) == 0, car_wostma_resume_issues


class CareerWorkflowStateMachineResumeKeywordProcessor:
    """Finite State Machine Engine processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 88
    CAR_RESUME_KEYWORD_FACTOR = 1.47

    def __init__(self):
        self._car_wostma_resume_registry: Dict[str, CareerWorkflowStateMachineResumeKeywordRecord] = {}
        self._car_wostma_resume_audit: List[str] = []

    def upsert_resume_keyword_wostma(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerWorkflowStateMachineResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in workflow_state_machine."""
        car_wostma_resume_rec = CareerWorkflowStateMachineResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_wostma_stage=stage,
            pathway_cost_wostma=float(value),
        )
        self._car_wostma_resume_registry[rec_id] = car_wostma_resume_rec
        self._car_wostma_resume_audit.append(f"CAR:wostma:ResumeKeyword:{rec_id}={value:.2f}")
        return car_wostma_resume_rec

    def entropy_resume_keyword_buckets(self, car_wostma_resume_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ResumeKeyword."""
        if not car_wostma_resume_points:
            return {"entity": "ResumeKeyword", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        car_wostma_resume_lo, car_wostma_resume_hi = min(car_wostma_resume_points), max(car_wostma_resume_points)
        car_wostma_resume_span = (car_wostma_resume_hi - car_wostma_resume_lo) or 1.0
        car_wostma_resume_hist = [0] * bins
        for car_wostma_resume_p in car_wostma_resume_points:
            car_wostma_resume_bi = min(bins - 1, int(((car_wostma_resume_p - car_wostma_resume_lo) / car_wostma_resume_span) * bins))
            car_wostma_resume_hist[car_wostma_resume_bi] += 1
        car_wostma_resume_tot = float(len(car_wostma_resume_points))
        car_wostma_resume_ent = -sum((c / car_wostma_resume_tot) * math.log2(c / car_wostma_resume_tot) for c in car_wostma_resume_hist if c > 0)
        return {
            "entity": "ResumeKeyword",
            "bins": car_wostma_resume_hist,
            "entropy": round(car_wostma_resume_ent, 4),
        }

    def filter_resume_keyword_above_wostma(self, min_pathway_cost: float = 20.5) -> List[CareerWorkflowStateMachineResumeKeywordRecord]:
        """Return ResumeKeyword records in workflow_state_machine where pathway_cost_wostma >= threshold."""
        return [r for r in self._car_wostma_resume_registry.values() if r.pathway_cost_wostma >= min_pathway_cost]

    def export_resume_keyword_snapshot_wostma(self) -> str:
        """Serialize ResumeKeyword workflow_state_machine registry state as JSON snapshot."""
        car_wostma_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_wostma_stage,
                "pathway_cost": r.pathway_cost_wostma,
                "score": r.compute_resume_keyword_score_wostma(),
            }
            for r in self._car_wostma_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "workflow_state_machine", "entity": "ResumeKeyword", "rows": car_wostma_resume_rows}, indent=2)

@dataclass
class CareerWorkflowStateMachineAdvisorTargetRecord:
    """Finite State Machine Engine record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_wostma_stage: str = "DISCOVERED"
    match_index_wostma: float = 22.8
    car_wostma_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "wostma", "advisor_target"])
    car_wostma_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_wostma(self, weight: float = 1.64) -> float:
        """Evaluate wostma weighted match_index score for AdvisorTarget."""
        car_wostma_adviso_raw = (self.match_index_wostma * weight) + 1.8
        car_wostma_adviso_clamped = max(21.0, min(117.0, car_wostma_adviso_raw))
        return round(car_wostma_adviso_clamped, 4)

    def validate_advisor_target_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget workflow_state_machine invariants and match_index bounds [21.0, 117.0]."""
        car_wostma_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_wostma_adviso_issues.append("CAR-wostma-05: missing advisor_target_id")
        if self.match_index_wostma < 21.0 or self.match_index_wostma > 117.0:
            car_wostma_adviso_issues.append(f"CAR-wostma-05: match_index={self.match_index_wostma} outside [21.0, 117.0]")
        if self.career_wostma_stage not in CAR_WORKFLOW_STATE_MACHINE_STATES:
            car_wostma_adviso_issues.append(f"CAR-wostma-05: invalid stage {self.career_wostma_stage}")
        return len(car_wostma_adviso_issues) == 0, car_wostma_adviso_issues


class CareerWorkflowStateMachineAdvisorTargetProcessor:
    """Finite State Machine Engine processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 117
    CAR_ADVISOR_TARGET_FACTOR = 1.64

    def __init__(self):
        self._car_wostma_adviso_registry: Dict[str, CareerWorkflowStateMachineAdvisorTargetRecord] = {}
        self._car_wostma_adviso_audit: List[str] = []

    def upsert_advisor_target_wostma(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerWorkflowStateMachineAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in workflow_state_machine."""
        car_wostma_adviso_rec = CareerWorkflowStateMachineAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_wostma_stage=stage,
            match_index_wostma=float(value),
        )
        self._car_wostma_adviso_registry[rec_id] = car_wostma_adviso_rec
        self._car_wostma_adviso_audit.append(f"CAR:wostma:AdvisorTarget:{rec_id}={value:.2f}")
        return car_wostma_adviso_rec

    def evaluate_advisor_target_cohort(self, car_wostma_adviso_samples: List[float]) -> Dict[str, Any]:
        """Compute AdvisorTarget cohort dispersion and z-score outlier count."""
        if not car_wostma_adviso_samples:
            return {"entity": "AdvisorTarget", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        car_wostma_adviso_scaled = [round((v * self.CAR_ADVISOR_TARGET_FACTOR) + 1.8, 4) for v in car_wostma_adviso_samples]
        car_wostma_adviso_n = len(car_wostma_adviso_scaled)
        car_wostma_adviso_mean = sum(car_wostma_adviso_scaled) / float(car_wostma_adviso_n)
        car_wostma_adviso_var = sum((x - car_wostma_adviso_mean) ** 2 for x in car_wostma_adviso_scaled) / float(car_wostma_adviso_n)
        car_wostma_adviso_std = math.sqrt(car_wostma_adviso_var) or 1e-6
        car_wostma_adviso_outliers = sum(1 for x in car_wostma_adviso_scaled if abs(x - car_wostma_adviso_mean) > 2.0 * car_wostma_adviso_std)
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "count": car_wostma_adviso_n,
            "mean": round(car_wostma_adviso_mean, 4),
            "std_dev": round(car_wostma_adviso_std, 4),
            "outliers": car_wostma_adviso_outliers,
        }

    def filter_advisor_target_above_wostma(self, min_match_index: float = 35.0) -> List[CareerWorkflowStateMachineAdvisorTargetRecord]:
        """Return AdvisorTarget records in workflow_state_machine where match_index_wostma >= threshold."""
        return [r for r in self._car_wostma_adviso_registry.values() if r.match_index_wostma >= min_match_index]

    def export_advisor_target_snapshot_wostma(self) -> str:
        """Serialize AdvisorTarget workflow_state_machine registry state as JSON snapshot."""
        car_wostma_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_wostma_stage,
                "match_index": r.match_index_wostma,
                "score": r.compute_advisor_target_score_wostma(),
            }
            for r in self._car_wostma_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "workflow_state_machine", "entity": "AdvisorTarget", "rows": car_wostma_adviso_rows}, indent=2)

@dataclass
class CareerWorkflowStateMachineRoleReadinessRecord:
    """Finite State Machine Engine record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_wostma_stage: str = "MATCHED"
    gap_ratio_wostma: float = 10.4
    car_wostma_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "wostma", "role_readiness"])
    car_wostma_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_wostma(self, weight: float = 1.81) -> float:
        """Evaluate wostma weighted gap_ratio score for RoleReadiness."""
        car_wostma_role_r_raw = (self.gap_ratio_wostma * weight) + 3.4
        car_wostma_role_r_clamped = max(7.0, min(146.0, car_wostma_role_r_raw))
        return round(car_wostma_role_r_clamped, 4)

    def validate_role_readiness_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness workflow_state_machine invariants and gap_ratio bounds [7.0, 146.0]."""
        car_wostma_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_wostma_role_r_issues.append("CAR-wostma-06: missing role_readiness_id")
        if self.gap_ratio_wostma < 7.0 or self.gap_ratio_wostma > 146.0:
            car_wostma_role_r_issues.append(f"CAR-wostma-06: gap_ratio={self.gap_ratio_wostma} outside [7.0, 146.0]")
        if self.career_wostma_stage not in CAR_WORKFLOW_STATE_MACHINE_STATES:
            car_wostma_role_r_issues.append(f"CAR-wostma-06: invalid stage {self.career_wostma_stage}")
        return len(car_wostma_role_r_issues) == 0, car_wostma_role_r_issues


class CareerWorkflowStateMachineRoleReadinessProcessor:
    """Finite State Machine Engine processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 146
    CAR_ROLE_READINESS_FACTOR = 1.81

    def __init__(self):
        self._car_wostma_role_r_registry: Dict[str, CareerWorkflowStateMachineRoleReadinessRecord] = {}
        self._car_wostma_role_r_audit: List[str] = []

    def upsert_role_readiness_wostma(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerWorkflowStateMachineRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in workflow_state_machine."""
        car_wostma_role_r_rec = CareerWorkflowStateMachineRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_wostma_stage=stage,
            gap_ratio_wostma=float(value),
        )
        self._car_wostma_role_r_registry[rec_id] = car_wostma_role_r_rec
        self._car_wostma_role_r_audit.append(f"CAR:wostma:RoleReadiness:{rec_id}={value:.2f}")
        return car_wostma_role_r_rec

    def smooth_role_readiness_series(self, car_wostma_role_r_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleReadiness gap_ratio time series."""
        if not car_wostma_role_r_series:
            return {"entity": "RoleReadiness", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        car_wostma_role_r_ema = car_wostma_role_r_series[0] * self.CAR_ROLE_READINESS_FACTOR
        car_wostma_role_r_prev = car_wostma_role_r_ema
        for car_wostma_role_r_pt in car_wostma_role_r_series[1:]:
            car_wostma_role_r_prev = car_wostma_role_r_ema
            car_wostma_role_r_adj = (car_wostma_role_r_pt * self.CAR_ROLE_READINESS_FACTOR) + 3.4
            car_wostma_role_r_ema = (alpha * car_wostma_role_r_adj) + ((1.0 - alpha) * car_wostma_role_r_ema)
        return {
            "entity": "RoleReadiness",
            "metric": "gap_ratio",
            "ema": round(car_wostma_role_r_ema, 4),
            "slope": round(car_wostma_role_r_ema - car_wostma_role_r_prev, 4),
        }

    def filter_role_readiness_above_wostma(self, min_gap_ratio: float = 24.5) -> List[CareerWorkflowStateMachineRoleReadinessRecord]:
        """Return RoleReadiness records in workflow_state_machine where gap_ratio_wostma >= threshold."""
        return [r for r in self._car_wostma_role_r_registry.values() if r.gap_ratio_wostma >= min_gap_ratio]

    def export_role_readiness_snapshot_wostma(self) -> str:
        """Serialize RoleReadiness workflow_state_machine registry state as JSON snapshot."""
        car_wostma_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_wostma_stage,
                "gap_ratio": r.gap_ratio_wostma,
                "score": r.compute_role_readiness_score_wostma(),
            }
            for r in self._car_wostma_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "workflow_state_machine", "entity": "RoleReadiness", "rows": car_wostma_role_r_rows}, indent=2)
