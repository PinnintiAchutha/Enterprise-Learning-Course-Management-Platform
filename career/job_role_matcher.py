"""Job Role Matching and Industry Skill Gap Analyzer."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class JobRoleRequirement:
    role_id: str
    title: str
    required_skills: Dict[str, float]  # skill_id -> target level (0.0 to 1.0)
    optional_skills: Dict[str, float] = field(default_factory=dict)
    average_salary_range: str = "$90,000 - $140,000"


@dataclass
class RoleMatchAssessment:
    role_id: str
    role_title: str
    match_percentage: float
    acquired_skills: List[str]
    missing_skills: List[str]
    readiness_level: str  # "Ready", "Near Ready", "Developing"


class JobRoleMatcherService:
    """Matches student skill profiles against industry career requirements."""

    def __init__(self):
        self.roles: Dict[str, JobRoleRequirement] = {}

    def register_role(self, role: JobRoleRequirement) -> None:
        self.roles[role.role_id] = role

    def evaluate_student(self, student_skills: Dict[str, float]) -> List[RoleMatchAssessment]:
        results = []
        for r_id, role in self.roles.items():
            req = role.required_skills
            if not req:
                continue

            total_weight = sum(req.values())
            earned = 0.0
            acquired = []
            missing = []

            for s_id, target in req.items():
                curr = student_skills.get(s_id, 0.0)
                if curr >= target:
                    earned += target
                    acquired.append(s_id)
                elif curr > 0.0:
                    earned += curr
                    missing.append(f"{s_id} (Partial: {int(curr*100)}% / {int(target*100)}%)")
                else:
                    missing.append(s_id)

            pct = (earned / total_weight * 100.0) if total_weight > 0 else 0.0
            readiness = "Developing"
            if pct >= 85.0:
                readiness = "Ready"
            elif pct >= 65.0:
                readiness = "Near Ready"

            results.append(RoleMatchAssessment(
                role_id=r_id,
                role_title=role.title,
                match_percentage=round(pct, 2),
                acquired_skills=acquired,
                missing_skills=missing,
                readiness_level=readiness,
            ))

        results.sort(key=lambda x: x.match_percentage, reverse=True)
        return results
