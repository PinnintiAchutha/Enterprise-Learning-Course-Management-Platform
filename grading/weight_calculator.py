"""Weighted Category Gradebook Calculator with Drop-Lowest Support."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class GradeCategoryWeight:
    category_name: str
    weight_percentage: float  # e.g. 30.0 for 30%
    drop_lowest_n: int = 0


@dataclass
class ItemGrade:
    item_id: str
    category_name: str
    score_earned: float
    score_possible: float


class WeightedGradebookCalculator:
    """Calculates weighted cumulative course grades."""

    @classmethod
    def calculate_course_grade(
        cls,
        categories: List[GradeCategoryWeight],
        grades: List[ItemGrade],
    ) -> Tuple[float, str]:
        total_weight = sum(c.weight_percentage for c in categories)
        earned_weighted = 0.0

        for cat in categories:
            cat_grades = [g for g in grades if g.category_name == cat.category_name]
            if not cat_grades:
                continue

            # Sort by percentage
            percentages = [(g.score_earned / g.score_possible) * 100.0 for g in cat_grades if g.score_possible > 0]
            percentages.sort()

            if cat.drop_lowest_n > 0 and len(percentages) > cat.drop_lowest_n:
                percentages = percentages[cat.drop_lowest_n:]

            cat_avg = (sum(percentages) / len(percentages)) if percentages else 0.0
            earned_weighted += (cat_avg * (cat.weight_percentage / 100.0))

        final_pct = round(earned_weighted, 2)
        letter = cls.get_letter_grade(final_pct)
        return final_pct, letter

    @staticmethod
    def get_letter_grade(pct: float) -> str:
        if pct >= 93.0:
            return "A"
        elif pct >= 90.0:
            return "A-"
        elif pct >= 87.0:
            return "B+"
        elif pct >= 83.0:
            return "B"
        elif pct >= 80.0:
            return "B-"
        elif pct >= 77.0:
            return "C+"
        elif pct >= 73.0:
            return "C"
        elif pct >= 70.0:
            return "C-"
        elif pct >= 60.0:
            return "D"
        return "F"
