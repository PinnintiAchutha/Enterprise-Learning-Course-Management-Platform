"""Enterprise LMS Career: Cryptographic Audit Recorder.

Domain Code: CAR | Module: career.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for SkillProfile, PathwayEdge, and VacancyMatch.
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

CAR_AUDIT_RECORDER_VERSION = "2.6.5"
CAR_AUDIT_RECORDER_SEED = 195
CAR_AUDIT_RECORDER_STATES = ('DISCOVERED', 'MATCHED', 'ENDORSED', 'PLACED')
CAR_AUDIT_RECORDER_METRICS = ('match_index', 'gap_ratio', 'salary_band', 'pathway_cost')


@dataclass
class CareerAuditRecorderDescriptor:
    """Typed descriptor for Career SkillProfile (CAR)."""
    career_uid: str = field(default_factory=lambda: f"CAR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SkillProfile"
    lifecycle_state: str = "DISCOVERED"
    match_index: float = 0.7
    gap_ratio: float = 1.75
    salary_band: float = 25.0
    pathway_cost: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["career", "car", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_car(self) -> str:
        """Generate deterministic SHA-256 signature for SkillProfile."""
        raw_str = f"{self.career_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.match_index:.4f}|car_audit_recorder_195"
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

class CareerAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Career (CAR)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"car_audit_recorder_195_genesis").hexdigest()
        self._career_blocks: List[Dict[str, Any]] = []

    def append_skill_profile_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable SkillProfile audit block linked to previous SHA-256 digest."""
        prev = self._career_blocks[-1]["block_hash"] if self._career_blocks else self._genesis
        seq = len(self._career_blocks) + 1
        body = {
            "seq": seq,
            "domain": "career",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._career_blocks.append(body)
        return body

    def verify_pathway_edge_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full PathwayEdge ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._career_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class CareerAuditRecorderSkillProfileRecord:
    """Cryptographic Audit Recorder record for SkillProfile in Career (CAR)."""
    skill_profile_id: str
    career_aure_stage: str = "DISCOVERED"
    match_index_aure: float = 23.1
    car_aure_skill__tags: List[str] = field(default_factory=lambda: ["CAR", "aure", "skill_profile"])
    car_aure_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_profile_score_aure(self, weight: float = 1.25) -> float:
        """Evaluate aure weighted match_index score for SkillProfile."""
        car_aure_skill__raw = (self.match_index_aure * weight) + 2.1
        car_aure_skill__clamped = max(21.0, min(95.0, car_aure_skill__raw))
        return round(car_aure_skill__clamped, 4)

    def validate_skill_profile_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SkillProfile audit_recorder invariants and match_index bounds [21.0, 95.0]."""
        car_aure_skill__issues: List[str] = []
        if not self.skill_profile_id:
            car_aure_skill__issues.append("CAR-aure-01: missing skill_profile_id")
        if self.match_index_aure < 21.0 or self.match_index_aure > 95.0:
            car_aure_skill__issues.append(f"CAR-aure-01: match_index={self.match_index_aure} outside [21.0, 95.0]")
        if self.career_aure_stage not in CAR_AUDIT_RECORDER_STATES:
            car_aure_skill__issues.append(f"CAR-aure-01: invalid stage {self.career_aure_stage}")
        return len(car_aure_skill__issues) == 0, car_aure_skill__issues


class CareerAuditRecorderSkillProfileProcessor:
    """Cryptographic Audit Recorder processor for SkillProfile within Career (CAR)."""

    CAR_SKILL_PROFILE_LIMIT = 95
    CAR_SKILL_PROFILE_FACTOR = 1.25

    def __init__(self):
        self._car_aure_skill__registry: Dict[str, CareerAuditRecorderSkillProfileRecord] = {}
        self._car_aure_skill__audit: List[str] = []

    def upsert_skill_profile_aure(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerAuditRecorderSkillProfileRecord:
        """Create or update SkillProfile record with match_index in audit_recorder."""
        car_aure_skill__rec = CareerAuditRecorderSkillProfileRecord(
            skill_profile_id=rec_id,
            career_aure_stage=stage,
            match_index_aure=float(value),
        )
        self._car_aure_skill__registry[rec_id] = car_aure_skill__rec
        self._car_aure_skill__audit.append(f"CAR:aure:SkillProfile:{rec_id}={value:.2f}")
        return car_aure_skill__rec

    def audit_skill_profile_drift(self, car_aure_skill__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SkillProfile threshold drift and integrity digest."""
        car_aure_skill__breaches = [x for x in car_aure_skill__obs if x < 21.0 or x > 95.0]
        car_aure_skill__digest_src = f"CAR:aure:SkillProfile:{len(car_aure_skill__obs)}:{len(car_aure_skill__breaches)}"
        car_aure_skill__digest = hashlib.sha256(car_aure_skill__digest_src.encode("utf-8")).hexdigest()[:16]
        car_aure_skill__ratio = round(len(car_aure_skill__breaches) / float(len(car_aure_skill__obs)), 4) if car_aure_skill__obs else 0.0
        return {
            "entity": "SkillProfile",
            "total": len(car_aure_skill__obs),
            "breaches": len(car_aure_skill__breaches),
            "breach_ratio": car_aure_skill__ratio,
            "digest": car_aure_skill__digest,
        }

    def filter_skill_profile_above_aure(self, min_match_index: float = 21.0) -> List[CareerAuditRecorderSkillProfileRecord]:
        """Return SkillProfile records in audit_recorder where match_index_aure >= threshold."""
        return [r for r in self._car_aure_skill__registry.values() if r.match_index_aure >= min_match_index]

    def export_skill_profile_snapshot_aure(self) -> str:
        """Serialize SkillProfile audit_recorder registry state as JSON snapshot."""
        car_aure_skill__rows = [
            {
                "id": r.skill_profile_id,
                "stage": r.career_aure_stage,
                "match_index": r.match_index_aure,
                "score": r.compute_skill_profile_score_aure(),
            }
            for r in self._car_aure_skill__registry.values()
        ]
        return json.dumps({"domain": "career", "module": "audit_recorder", "entity": "SkillProfile", "rows": car_aure_skill__rows}, indent=2)

@dataclass
class CareerAuditRecorderPathwayEdgeRecord:
    """Cryptographic Audit Recorder record for PathwayEdge in Career (CAR)."""
    pathway_edge_id: str
    career_aure_stage: str = "MATCHED"
    gap_ratio_aure: float = 9.8
    car_aure_pathwa_tags: List[str] = field(default_factory=lambda: ["CAR", "aure", "pathway_edge"])
    car_aure_pathwa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pathway_edge_score_aure(self, weight: float = 1.42) -> float:
        """Evaluate aure weighted gap_ratio score for PathwayEdge."""
        car_aure_pathwa_raw = (self.gap_ratio_aure * weight) + 2.8
        car_aure_pathwa_clamped = max(7.0, min(124.0, car_aure_pathwa_raw))
        return round(car_aure_pathwa_clamped, 4)

    def validate_pathway_edge_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PathwayEdge audit_recorder invariants and gap_ratio bounds [7.0, 124.0]."""
        car_aure_pathwa_issues: List[str] = []
        if not self.pathway_edge_id:
            car_aure_pathwa_issues.append("CAR-aure-02: missing pathway_edge_id")
        if self.gap_ratio_aure < 7.0 or self.gap_ratio_aure > 124.0:
            car_aure_pathwa_issues.append(f"CAR-aure-02: gap_ratio={self.gap_ratio_aure} outside [7.0, 124.0]")
        if self.career_aure_stage not in CAR_AUDIT_RECORDER_STATES:
            car_aure_pathwa_issues.append(f"CAR-aure-02: invalid stage {self.career_aure_stage}")
        return len(car_aure_pathwa_issues) == 0, car_aure_pathwa_issues


class CareerAuditRecorderPathwayEdgeProcessor:
    """Cryptographic Audit Recorder processor for PathwayEdge within Career (CAR)."""

    CAR_PATHWAY_EDGE_LIMIT = 124
    CAR_PATHWAY_EDGE_FACTOR = 1.42

    def __init__(self):
        self._car_aure_pathwa_registry: Dict[str, CareerAuditRecorderPathwayEdgeRecord] = {}
        self._car_aure_pathwa_audit: List[str] = []

    def upsert_pathway_edge_aure(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerAuditRecorderPathwayEdgeRecord:
        """Create or update PathwayEdge record with gap_ratio in audit_recorder."""
        car_aure_pathwa_rec = CareerAuditRecorderPathwayEdgeRecord(
            pathway_edge_id=rec_id,
            career_aure_stage=stage,
            gap_ratio_aure=float(value),
        )
        self._car_aure_pathwa_registry[rec_id] = car_aure_pathwa_rec
        self._car_aure_pathwa_audit.append(f"CAR:aure:PathwayEdge:{rec_id}={value:.2f}")
        return car_aure_pathwa_rec

    def entropy_pathway_edge_buckets(self, car_aure_pathwa_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PathwayEdge."""
        if not car_aure_pathwa_points:
            return {"entity": "PathwayEdge", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        car_aure_pathwa_lo, car_aure_pathwa_hi = min(car_aure_pathwa_points), max(car_aure_pathwa_points)
        car_aure_pathwa_span = (car_aure_pathwa_hi - car_aure_pathwa_lo) or 1.0
        car_aure_pathwa_hist = [0] * bins
        for car_aure_pathwa_p in car_aure_pathwa_points:
            car_aure_pathwa_bi = min(bins - 1, int(((car_aure_pathwa_p - car_aure_pathwa_lo) / car_aure_pathwa_span) * bins))
            car_aure_pathwa_hist[car_aure_pathwa_bi] += 1
        car_aure_pathwa_tot = float(len(car_aure_pathwa_points))
        car_aure_pathwa_ent = -sum((c / car_aure_pathwa_tot) * math.log2(c / car_aure_pathwa_tot) for c in car_aure_pathwa_hist if c > 0)
        return {
            "entity": "PathwayEdge",
            "bins": car_aure_pathwa_hist,
            "entropy": round(car_aure_pathwa_ent, 4),
        }

    def filter_pathway_edge_above_aure(self, min_gap_ratio: float = 10.5) -> List[CareerAuditRecorderPathwayEdgeRecord]:
        """Return PathwayEdge records in audit_recorder where gap_ratio_aure >= threshold."""
        return [r for r in self._car_aure_pathwa_registry.values() if r.gap_ratio_aure >= min_gap_ratio]

    def export_pathway_edge_snapshot_aure(self) -> str:
        """Serialize PathwayEdge audit_recorder registry state as JSON snapshot."""
        car_aure_pathwa_rows = [
            {
                "id": r.pathway_edge_id,
                "stage": r.career_aure_stage,
                "gap_ratio": r.gap_ratio_aure,
                "score": r.compute_pathway_edge_score_aure(),
            }
            for r in self._car_aure_pathwa_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "audit_recorder", "entity": "PathwayEdge", "rows": car_aure_pathwa_rows}, indent=2)

@dataclass
class CareerAuditRecorderVacancyMatchRecord:
    """Cryptographic Audit Recorder record for VacancyMatch in Career (CAR)."""
    vacancy_match_id: str
    career_aure_stage: str = "ENDORSED"
    salary_band_aure: float = 21.5
    car_aure_vacanc_tags: List[str] = field(default_factory=lambda: ["CAR", "aure", "vacancy_match"])
    car_aure_vacanc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_vacancy_match_score_aure(self, weight: float = 1.59) -> float:
        """Evaluate aure weighted salary_band score for VacancyMatch."""
        car_aure_vacanc_raw = (self.salary_band_aure * weight) + 3.5
        car_aure_vacanc_clamped = max(18.0, min(153.0, car_aure_vacanc_raw))
        return round(car_aure_vacanc_clamped, 4)

    def validate_vacancy_match_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify VacancyMatch audit_recorder invariants and salary_band bounds [18.0, 153.0]."""
        car_aure_vacanc_issues: List[str] = []
        if not self.vacancy_match_id:
            car_aure_vacanc_issues.append("CAR-aure-03: missing vacancy_match_id")
        if self.salary_band_aure < 18.0 or self.salary_band_aure > 153.0:
            car_aure_vacanc_issues.append(f"CAR-aure-03: salary_band={self.salary_band_aure} outside [18.0, 153.0]")
        if self.career_aure_stage not in CAR_AUDIT_RECORDER_STATES:
            car_aure_vacanc_issues.append(f"CAR-aure-03: invalid stage {self.career_aure_stage}")
        return len(car_aure_vacanc_issues) == 0, car_aure_vacanc_issues


class CareerAuditRecorderVacancyMatchProcessor:
    """Cryptographic Audit Recorder processor for VacancyMatch within Career (CAR)."""

    CAR_VACANCY_MATCH_LIMIT = 153
    CAR_VACANCY_MATCH_FACTOR = 1.59

    def __init__(self):
        self._car_aure_vacanc_registry: Dict[str, CareerAuditRecorderVacancyMatchRecord] = {}
        self._car_aure_vacanc_audit: List[str] = []

    def upsert_vacancy_match_aure(self, rec_id: str, value: float, stage: str = "ENDORSED") -> CareerAuditRecorderVacancyMatchRecord:
        """Create or update VacancyMatch record with salary_band in audit_recorder."""
        car_aure_vacanc_rec = CareerAuditRecorderVacancyMatchRecord(
            vacancy_match_id=rec_id,
            career_aure_stage=stage,
            salary_band_aure=float(value),
        )
        self._car_aure_vacanc_registry[rec_id] = car_aure_vacanc_rec
        self._car_aure_vacanc_audit.append(f"CAR:aure:VacancyMatch:{rec_id}={value:.2f}")
        return car_aure_vacanc_rec

    def evaluate_vacancy_match_cohort(self, car_aure_vacanc_samples: List[float]) -> Dict[str, Any]:
        """Compute VacancyMatch cohort dispersion and z-score outlier count."""
        if not car_aure_vacanc_samples:
            return {"entity": "VacancyMatch", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        car_aure_vacanc_scaled = [round((v * self.CAR_VACANCY_MATCH_FACTOR) + 3.5, 4) for v in car_aure_vacanc_samples]
        car_aure_vacanc_n = len(car_aure_vacanc_scaled)
        car_aure_vacanc_mean = sum(car_aure_vacanc_scaled) / float(car_aure_vacanc_n)
        car_aure_vacanc_var = sum((x - car_aure_vacanc_mean) ** 2 for x in car_aure_vacanc_scaled) / float(car_aure_vacanc_n)
        car_aure_vacanc_std = math.sqrt(car_aure_vacanc_var) or 1e-6
        car_aure_vacanc_outliers = sum(1 for x in car_aure_vacanc_scaled if abs(x - car_aure_vacanc_mean) > 2.0 * car_aure_vacanc_std)
        return {
            "entity": "VacancyMatch",
            "metric": "salary_band",
            "count": car_aure_vacanc_n,
            "mean": round(car_aure_vacanc_mean, 4),
            "std_dev": round(car_aure_vacanc_std, 4),
            "outliers": car_aure_vacanc_outliers,
        }

    def filter_vacancy_match_above_aure(self, min_salary_band: float = 25.0) -> List[CareerAuditRecorderVacancyMatchRecord]:
        """Return VacancyMatch records in audit_recorder where salary_band_aure >= threshold."""
        return [r for r in self._car_aure_vacanc_registry.values() if r.salary_band_aure >= min_salary_band]

    def export_vacancy_match_snapshot_aure(self) -> str:
        """Serialize VacancyMatch audit_recorder registry state as JSON snapshot."""
        car_aure_vacanc_rows = [
            {
                "id": r.vacancy_match_id,
                "stage": r.career_aure_stage,
                "salary_band": r.salary_band_aure,
                "score": r.compute_vacancy_match_score_aure(),
            }
            for r in self._car_aure_vacanc_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "audit_recorder", "entity": "VacancyMatch", "rows": car_aure_vacanc_rows}, indent=2)

@dataclass
class CareerAuditRecorderResumeKeywordRecord:
    """Cryptographic Audit Recorder record for ResumeKeyword in Career (CAR)."""
    resume_keyword_id: str
    career_aure_stage: str = "PLACED"
    pathway_cost_aure: float = 8.2
    car_aure_resume_tags: List[str] = field(default_factory=lambda: ["CAR", "aure", "resume_keyword"])
    car_aure_resume_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_resume_keyword_score_aure(self, weight: float = 1.76) -> float:
        """Evaluate aure weighted pathway_cost score for ResumeKeyword."""
        car_aure_resume_raw = (self.pathway_cost_aure * weight) + 4.2
        car_aure_resume_clamped = max(4.0, min(182.0, car_aure_resume_raw))
        return round(car_aure_resume_clamped, 4)

    def validate_resume_keyword_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ResumeKeyword audit_recorder invariants and pathway_cost bounds [4.0, 182.0]."""
        car_aure_resume_issues: List[str] = []
        if not self.resume_keyword_id:
            car_aure_resume_issues.append("CAR-aure-04: missing resume_keyword_id")
        if self.pathway_cost_aure < 4.0 or self.pathway_cost_aure > 182.0:
            car_aure_resume_issues.append(f"CAR-aure-04: pathway_cost={self.pathway_cost_aure} outside [4.0, 182.0]")
        if self.career_aure_stage not in CAR_AUDIT_RECORDER_STATES:
            car_aure_resume_issues.append(f"CAR-aure-04: invalid stage {self.career_aure_stage}")
        return len(car_aure_resume_issues) == 0, car_aure_resume_issues


class CareerAuditRecorderResumeKeywordProcessor:
    """Cryptographic Audit Recorder processor for ResumeKeyword within Career (CAR)."""

    CAR_RESUME_KEYWORD_LIMIT = 182
    CAR_RESUME_KEYWORD_FACTOR = 1.76

    def __init__(self):
        self._car_aure_resume_registry: Dict[str, CareerAuditRecorderResumeKeywordRecord] = {}
        self._car_aure_resume_audit: List[str] = []

    def upsert_resume_keyword_aure(self, rec_id: str, value: float, stage: str = "PLACED") -> CareerAuditRecorderResumeKeywordRecord:
        """Create or update ResumeKeyword record with pathway_cost in audit_recorder."""
        car_aure_resume_rec = CareerAuditRecorderResumeKeywordRecord(
            resume_keyword_id=rec_id,
            career_aure_stage=stage,
            pathway_cost_aure=float(value),
        )
        self._car_aure_resume_registry[rec_id] = car_aure_resume_rec
        self._car_aure_resume_audit.append(f"CAR:aure:ResumeKeyword:{rec_id}={value:.2f}")
        return car_aure_resume_rec

    def smooth_resume_keyword_series(self, car_aure_resume_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over ResumeKeyword pathway_cost time series."""
        if not car_aure_resume_series:
            return {"entity": "ResumeKeyword", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        car_aure_resume_ema = car_aure_resume_series[0] * self.CAR_RESUME_KEYWORD_FACTOR
        car_aure_resume_prev = car_aure_resume_ema
        for car_aure_resume_pt in car_aure_resume_series[1:]:
            car_aure_resume_prev = car_aure_resume_ema
            car_aure_resume_adj = (car_aure_resume_pt * self.CAR_RESUME_KEYWORD_FACTOR) + 4.2
            car_aure_resume_ema = (alpha * car_aure_resume_adj) + ((1.0 - alpha) * car_aure_resume_ema)
        return {
            "entity": "ResumeKeyword",
            "metric": "pathway_cost",
            "ema": round(car_aure_resume_ema, 4),
            "slope": round(car_aure_resume_ema - car_aure_resume_prev, 4),
        }

    def filter_resume_keyword_above_aure(self, min_pathway_cost: float = 14.5) -> List[CareerAuditRecorderResumeKeywordRecord]:
        """Return ResumeKeyword records in audit_recorder where pathway_cost_aure >= threshold."""
        return [r for r in self._car_aure_resume_registry.values() if r.pathway_cost_aure >= min_pathway_cost]

    def export_resume_keyword_snapshot_aure(self) -> str:
        """Serialize ResumeKeyword audit_recorder registry state as JSON snapshot."""
        car_aure_resume_rows = [
            {
                "id": r.resume_keyword_id,
                "stage": r.career_aure_stage,
                "pathway_cost": r.pathway_cost_aure,
                "score": r.compute_resume_keyword_score_aure(),
            }
            for r in self._car_aure_resume_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "audit_recorder", "entity": "ResumeKeyword", "rows": car_aure_resume_rows}, indent=2)

@dataclass
class CareerAuditRecorderAdvisorTargetRecord:
    """Cryptographic Audit Recorder record for AdvisorTarget in Career (CAR)."""
    advisor_target_id: str
    career_aure_stage: str = "DISCOVERED"
    match_index_aure: float = 15.2
    car_aure_adviso_tags: List[str] = field(default_factory=lambda: ["CAR", "aure", "advisor_target"])
    car_aure_adviso_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_advisor_target_score_aure(self, weight: float = 1.08) -> float:
        """Evaluate aure weighted match_index score for AdvisorTarget."""
        car_aure_adviso_raw = (self.match_index_aure * weight) + 0.2
        car_aure_adviso_clamped = max(15.0, min(61.0, car_aure_adviso_raw))
        return round(car_aure_adviso_clamped, 4)

    def validate_advisor_target_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AdvisorTarget audit_recorder invariants and match_index bounds [15.0, 61.0]."""
        car_aure_adviso_issues: List[str] = []
        if not self.advisor_target_id:
            car_aure_adviso_issues.append("CAR-aure-05: missing advisor_target_id")
        if self.match_index_aure < 15.0 or self.match_index_aure > 61.0:
            car_aure_adviso_issues.append(f"CAR-aure-05: match_index={self.match_index_aure} outside [15.0, 61.0]")
        if self.career_aure_stage not in CAR_AUDIT_RECORDER_STATES:
            car_aure_adviso_issues.append(f"CAR-aure-05: invalid stage {self.career_aure_stage}")
        return len(car_aure_adviso_issues) == 0, car_aure_adviso_issues


class CareerAuditRecorderAdvisorTargetProcessor:
    """Cryptographic Audit Recorder processor for AdvisorTarget within Career (CAR)."""

    CAR_ADVISOR_TARGET_LIMIT = 61
    CAR_ADVISOR_TARGET_FACTOR = 1.08

    def __init__(self):
        self._car_aure_adviso_registry: Dict[str, CareerAuditRecorderAdvisorTargetRecord] = {}
        self._car_aure_adviso_audit: List[str] = []

    def upsert_advisor_target_aure(self, rec_id: str, value: float, stage: str = "DISCOVERED") -> CareerAuditRecorderAdvisorTargetRecord:
        """Create or update AdvisorTarget record with match_index in audit_recorder."""
        car_aure_adviso_rec = CareerAuditRecorderAdvisorTargetRecord(
            advisor_target_id=rec_id,
            career_aure_stage=stage,
            match_index_aure=float(value),
        )
        self._car_aure_adviso_registry[rec_id] = car_aure_adviso_rec
        self._car_aure_adviso_audit.append(f"CAR:aure:AdvisorTarget:{rec_id}={value:.2f}")
        return car_aure_adviso_rec

    def quantiles_advisor_target_band(self, car_aure_adviso_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdvisorTarget match_index."""
        if not car_aure_adviso_values:
            return {"entity": "AdvisorTarget", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        car_aure_adviso_sorted = sorted(round(v * self.CAR_ADVISOR_TARGET_FACTOR + 0.2, 4) for v in car_aure_adviso_values)
        car_aure_adviso_k = len(car_aure_adviso_sorted) - 1
        car_aure_adviso_p25 = car_aure_adviso_sorted[int(0.25 * car_aure_adviso_k)]
        car_aure_adviso_p50 = car_aure_adviso_sorted[int(0.50 * car_aure_adviso_k)]
        car_aure_adviso_p90 = car_aure_adviso_sorted[int(0.90 * car_aure_adviso_k)]
        return {
            "entity": "AdvisorTarget",
            "metric": "match_index",
            "p25": car_aure_adviso_p25,
            "p50": car_aure_adviso_p50,
            "p90": car_aure_adviso_p90,
        }

    def filter_advisor_target_above_aure(self, min_match_index: float = 29.0) -> List[CareerAuditRecorderAdvisorTargetRecord]:
        """Return AdvisorTarget records in audit_recorder where match_index_aure >= threshold."""
        return [r for r in self._car_aure_adviso_registry.values() if r.match_index_aure >= min_match_index]

    def export_advisor_target_snapshot_aure(self) -> str:
        """Serialize AdvisorTarget audit_recorder registry state as JSON snapshot."""
        car_aure_adviso_rows = [
            {
                "id": r.advisor_target_id,
                "stage": r.career_aure_stage,
                "match_index": r.match_index_aure,
                "score": r.compute_advisor_target_score_aure(),
            }
            for r in self._car_aure_adviso_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "audit_recorder", "entity": "AdvisorTarget", "rows": car_aure_adviso_rows}, indent=2)

@dataclass
class CareerAuditRecorderRoleReadinessRecord:
    """Cryptographic Audit Recorder record for RoleReadiness in Career (CAR)."""
    role_readiness_id: str
    career_aure_stage: str = "MATCHED"
    gap_ratio_aure: float = 1.9
    car_aure_role_r_tags: List[str] = field(default_factory=lambda: ["CAR", "aure", "role_readiness"])
    car_aure_role_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_readiness_score_aure(self, weight: float = 1.25) -> float:
        """Evaluate aure weighted gap_ratio score for RoleReadiness."""
        car_aure_role_r_raw = (self.gap_ratio_aure * weight) + 0.9
        car_aure_role_r_clamped = max(1.0, min(90.0, car_aure_role_r_raw))
        return round(car_aure_role_r_clamped, 4)

    def validate_role_readiness_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RoleReadiness audit_recorder invariants and gap_ratio bounds [1.0, 90.0]."""
        car_aure_role_r_issues: List[str] = []
        if not self.role_readiness_id:
            car_aure_role_r_issues.append("CAR-aure-06: missing role_readiness_id")
        if self.gap_ratio_aure < 1.0 or self.gap_ratio_aure > 90.0:
            car_aure_role_r_issues.append(f"CAR-aure-06: gap_ratio={self.gap_ratio_aure} outside [1.0, 90.0]")
        if self.career_aure_stage not in CAR_AUDIT_RECORDER_STATES:
            car_aure_role_r_issues.append(f"CAR-aure-06: invalid stage {self.career_aure_stage}")
        return len(car_aure_role_r_issues) == 0, car_aure_role_r_issues


class CareerAuditRecorderRoleReadinessProcessor:
    """Cryptographic Audit Recorder processor for RoleReadiness within Career (CAR)."""

    CAR_ROLE_READINESS_LIMIT = 90
    CAR_ROLE_READINESS_FACTOR = 1.25

    def __init__(self):
        self._car_aure_role_r_registry: Dict[str, CareerAuditRecorderRoleReadinessRecord] = {}
        self._car_aure_role_r_audit: List[str] = []

    def upsert_role_readiness_aure(self, rec_id: str, value: float, stage: str = "MATCHED") -> CareerAuditRecorderRoleReadinessRecord:
        """Create or update RoleReadiness record with gap_ratio in audit_recorder."""
        car_aure_role_r_rec = CareerAuditRecorderRoleReadinessRecord(
            role_readiness_id=rec_id,
            career_aure_stage=stage,
            gap_ratio_aure=float(value),
        )
        self._car_aure_role_r_registry[rec_id] = car_aure_role_r_rec
        self._car_aure_role_r_audit.append(f"CAR:aure:RoleReadiness:{rec_id}={value:.2f}")
        return car_aure_role_r_rec

    def audit_role_readiness_drift(self, car_aure_role_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleReadiness threshold drift and integrity digest."""
        car_aure_role_r_breaches = [x for x in car_aure_role_r_obs if x < 1.0 or x > 90.0]
        car_aure_role_r_digest_src = f"CAR:aure:RoleReadiness:{len(car_aure_role_r_obs)}:{len(car_aure_role_r_breaches)}"
        car_aure_role_r_digest = hashlib.sha256(car_aure_role_r_digest_src.encode("utf-8")).hexdigest()[:16]
        car_aure_role_r_ratio = round(len(car_aure_role_r_breaches) / float(len(car_aure_role_r_obs)), 4) if car_aure_role_r_obs else 0.0
        return {
            "entity": "RoleReadiness",
            "total": len(car_aure_role_r_obs),
            "breaches": len(car_aure_role_r_breaches),
            "breach_ratio": car_aure_role_r_ratio,
            "digest": car_aure_role_r_digest,
        }

    def filter_role_readiness_above_aure(self, min_gap_ratio: float = 18.5) -> List[CareerAuditRecorderRoleReadinessRecord]:
        """Return RoleReadiness records in audit_recorder where gap_ratio_aure >= threshold."""
        return [r for r in self._car_aure_role_r_registry.values() if r.gap_ratio_aure >= min_gap_ratio]

    def export_role_readiness_snapshot_aure(self) -> str:
        """Serialize RoleReadiness audit_recorder registry state as JSON snapshot."""
        car_aure_role_r_rows = [
            {
                "id": r.role_readiness_id,
                "stage": r.career_aure_stage,
                "gap_ratio": r.gap_ratio_aure,
                "score": r.compute_role_readiness_score_aure(),
            }
            for r in self._car_aure_role_r_registry.values()
        ]
        return json.dumps({"domain": "career", "module": "audit_recorder", "entity": "RoleReadiness", "rows": car_aure_role_r_rows}, indent=2)
