"""Analytic and Holistic Rubric Evaluation Engine.

Computes weighted multi-criteria scores, generates automated feedback suggestions,
and records qualitative evaluation matrix cells.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class RubricType(str, Enum):
    ANALYTIC = "analytic"
    HOLISTIC = "holistic"
    CHECKLIST = "checklist"


@dataclass
class RubricCriterionLevel:
    """A descriptor and score level for a criterion (e.g. Excellent, Good, Poor)."""
    level_id: str
    title: str
    points: float
    description: str
    feedback_snippet: str = ""


@dataclass
class RubricCriterion:
    """An evaluation dimension with multiple grading levels."""
    criterion_id: str
    title: str
    weight: float = 1.0
    levels: List[RubricCriterionLevel] = field(default_factory=list)


@dataclass
class RubricDefinition:
    """Complete rubric structure for an assignment or assessment."""
    rubric_id: str
    title: str
    rubric_type: RubricType = RubricType.ANALYTIC
    criteria: List[RubricCriterion] = field(default_factory=list)
    max_total_points: float = 100.0


class RubricEvaluator:
    """Evaluates student submissions against defined rubrics."""

    @staticmethod
    def evaluate_analytic_rubric(
        rubric: RubricDefinition,
        selected_levels: Dict[str, str], # criterion_id -> level_id
        custom_comments: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Compute weighted score and aggregate qualitative comments."""
        total_weight = sum(c.weight for c in rubric.criteria)
        earned_points = 0.0
        feedback_list: List[str] = []
        breakdown: List[Dict[str, Any]] = []

        for criterion in rubric.criteria:
            chosen_level_id = selected_levels.get(criterion.criterion_id)
            chosen_level = next((lvl for lvl in criterion.levels if lvl.level_id == chosen_level_id), None)

            if chosen_level:
                pts = chosen_level.points * criterion.weight
                earned_points += pts
                if chosen_level.feedback_snippet:
                    feedback_list.append(f"{criterion.title}: {chosen_level.feedback_snippet}")

                breakdown.append({
                    "criterion_id": criterion.criterion_id,
                    "criterion_title": criterion.title,
                    "level_title": chosen_level.title,
                    "points": chosen_level.points,
                    "weight": criterion.weight,
                })

        normalized_score = (earned_points / total_weight) if total_weight > 0 else 0.0
        return {
            "total_score": round(normalized_score, 2),
            "max_score": rubric.max_total_points,
            "percentage": round((normalized_score / rubric.max_total_points) * 100.0, 2),
            "feedback": feedback_list,
            "criteria_breakdown": breakdown,
        }
