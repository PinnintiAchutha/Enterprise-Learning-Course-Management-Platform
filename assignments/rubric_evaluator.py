"""Multidimensional Criterion Rubric Scoring and Feedback Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional


@dataclass
class RubricLevel:
    """Individual grading level within a rubric criterion."""
    title: str
    points: float
    description: str


@dataclass
class RubricCriterion:
    """Evaluation criterion with weighted scoring bands."""
    id: str
    title: str
    weight: float
    levels: List[RubricLevel]


@dataclass
class CriterionScore:
    """Evaluated score for a single criterion."""
    criterion_id: str
    selected_level_title: str
    points_awarded: float
    instructor_comment: Optional[str] = None


class RubricEvaluationEngine:
    """Calculates weighted scores and generates comprehensive narrative feedback."""

    @staticmethod
    def calculate_total_rubric_score(
        criteria: List[RubricCriterion],
        scores: List[CriterionScore]
    ) -> Dict[str, Any]:
        """Compute final percentage and aggregated feedback from rubric breakdown."""
        score_map = {s.criterion_id: s for s in scores}
        total_weighted_points = 0.0
        total_max_weighted_points = 0.0
        criterion_breakdown = []

        for crit in criteria:
            max_points = max(l.points for l in crit.levels) if crit.levels else 100.0
            max_weighted = max_points * crit.weight
            total_max_weighted_points += max_weighted

            user_score = score_map.get(crit.id)
            if user_score:
                awarded = user_score.points_awarded * crit.weight
                total_weighted_points += awarded
                criterion_breakdown.append({
                    "criterion": crit.title,
                    "awarded_points": user_score.points_awarded,
                    "max_points": max_points,
                    "weight": crit.weight,
                    "level": user_score.selected_level_title,
                    "comment": user_score.instructor_comment or ""
                })

        final_pct = (total_weighted_points / total_max_weighted_points * 100.0) if total_max_weighted_points > 0 else 0.0

        return {
            "final_percentage": round(final_pct, 2),
            "total_weighted_points": round(total_weighted_points, 2),
            "max_possible_weighted_points": round(total_max_weighted_points, 2),
            "breakdown": criterion_breakdown
        }
