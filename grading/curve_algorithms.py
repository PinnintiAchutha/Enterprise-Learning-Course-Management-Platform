"""Parametric Grade Curving & Normalization Algorithms."""

from typing import List
import math


class GradeCurvingAlgorithms:
    """Implements standard institutional curving algorithms."""

    @staticmethod
    def square_root_curve(raw_grades: List[float]) -> List[float]:
        """Apply square root curve: new = sqrt(raw) * 10."""
        return [round(min(100.0, math.sqrt(max(0.0, g)) * 10.0), 2) for g in raw_grades]

    @staticmethod
    def flat_point_adjustment(raw_grades: List[float], bonus_points: float = 5.0) -> List[float]:
        """Add fixed points bounded by 100 max."""
        return [round(min(100.0, g + bonus_points), 2) for g in raw_grades]

    @staticmethod
    def top_score_benchmark_curve(raw_grades: List[float]) -> List[float]:
        """Scale all grades by highest achieved score in cohort."""
        if not raw_grades:
            return []
        top = max(raw_grades)
        if top <= 0:
            return raw_grades
        scale = 100.0 / top
        return [round(min(100.0, g * scale), 2) for g in raw_grades]
