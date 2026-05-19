"""Hierarchical Competency Framework Management Engine.

Models institutional competency trees: Domain -> Competency -> Performance Indicator -> Mastery Level.
Calculates student competency mastery scores and evaluates learning outcome alignments.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


class MasteryLevel(str, Enum):
    NOVICE = "novice"
    DEVELOPING = "developing"
    PROFICIENT = "proficient"
    ADVANCED = "advanced"
    EXPERT = "expert"


@dataclass
class PerformanceIndicator:
    """Measurable behavioral indicator for an individual competency."""
    indicator_id: str
    code: str
    description: str
    weight: float = 1.0
    rubric_criteria_id: Optional[str] = None


@dataclass
class CompetencyNode:
    """An individual competency unit within a domain."""
    competency_id: str
    title: str
    code: str
    description: str
    indicators: List[PerformanceIndicator] = field(default_factory=list)
    passing_threshold_percent: float = 75.0


@dataclass
class CompetencyDomain:
    """A broad educational or professional domain containing multiple competencies."""
    domain_id: str
    title: str
    description: str
    competencies: List[CompetencyNode] = field(default_factory=list)


class CompetencyFrameworkManager:
    """Manages institutional framework hierarchies and student evaluations."""

    def __init__(self):
        self.domains: Dict[str, CompetencyDomain] = {}

    def add_domain(self, domain: CompetencyDomain) -> None:
        self.domains[domain.domain_id] = domain

    def calculate_student_mastery(
        self,
        student_indicator_scores: Dict[str, float], # indicator_id -> score [0.0, 100.0]
    ) -> Dict[str, Dict[str, Any]]:
        """Calculate weighted mastery scores for all competencies in the framework."""
        results = {}
        for d_id, domain in self.domains.items():
            for comp in domain.competencies:
                if not comp.indicators:
                    continue
                total_weight = sum(ind.weight for ind in comp.indicators)
                earned = 0.0
                scored_indicators = 0

                for ind in comp.indicators:
                    score = student_indicator_scores.get(ind.indicator_id)
                    if score is not None:
                        earned += score * ind.weight
                        scored_indicators += 1

                pct = (earned / total_weight) if total_weight > 0 else 0.0
                is_mastered = pct >= comp.passing_threshold_percent

                level = MasteryLevel.NOVICE
                if pct >= 90.0:
                    level = MasteryLevel.EXPERT
                elif pct >= 80.0:
                    level = MasteryLevel.ADVANCED
                elif pct >= 70.0:
                    level = MasteryLevel.PROFICIENT
                elif pct >= 50.0:
                    level = MasteryLevel.DEVELOPING

                results[comp.competency_id] = {
                    "competency_title": comp.title,
                    "domain_title": domain.title,
                    "mastery_percent": round(pct, 2),
                    "is_mastered": is_mastered,
                    "mastery_level": level.value,
                    "coverage_percent": round((scored_indicators / len(comp.indicators)) * 100.0, 1),
                }
        return results
