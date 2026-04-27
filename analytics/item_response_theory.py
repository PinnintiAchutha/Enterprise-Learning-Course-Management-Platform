"""Item Response Theory (IRT) Assessment Analytics.

Implements 1-Parameter Logistic (Rasch) and 2-Parameter Logistic (2PL) models
to calibrate quiz question difficulty, discrimination power, and test reliability.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import math


@dataclass
class ItemCalibration:
    """Psychometric properties of an assessment question."""
    question_id: int
    difficulty_b: float
    discrimination_a: float
    total_attempts: int
    correct_count: int
    empirical_p_value: float
    point_biserial_r: float
    status: str


class IRTCalibrator:
    """Calibrates assessment items using 2-Parameter Logistic (2PL) IRT framework."""

    @staticmethod
    def probability_2pl(theta: float, b: float, a: float = 1.0) -> float:
        """Probability of correct answer given student ability theta, difficulty b, discrimination a."""
        z = a * (theta - b)
        if z < -30:
            return 0.0
        if z > 30:
            return 1.0
        return 1.0 / (1.0 + math.exp(-z))

    @classmethod
    def evaluate_question_metrics(
        cls,
        question_id: int,
        student_scores: List[Tuple[float, bool]]
    ) -> ItemCalibration:
        """Compute classical and psychometric item statistics from student response data."""
        total = len(student_scores)
        if total == 0:
            return ItemCalibration(
                question_id=question_id,
                difficulty_b=0.0,
                discrimination_a=1.0,
                total_attempts=0,
                correct_count=0,
                empirical_p_value=0.0,
                point_biserial_r=0.0,
                status="INSUFFICIENT_DATA"
            )

        correct_items = [s for s in student_scores if s[1]]
        correct_count = len(correct_items)
        p_val = correct_count / float(total)

        p_clipped = max(0.01, min(0.99, p_val))
        difficulty_b = round(-math.log(p_clipped / (1.0 - p_clipped)), 2)

        all_scores = [s[0] for s in student_scores]
        mean_tot = sum(all_scores) / total
        variance = sum((x - mean_tot) ** 2 for x in all_scores) / total
        std_tot = math.sqrt(variance) if variance > 0 else 1.0

        if correct_count > 0 and correct_count < total and std_tot > 0:
            mean_correct = sum(s[0] for s in correct_items) / correct_count
            mean_incorrect = sum(s[0] for s in student_scores if not s[1]) / (total - correct_count)
            p = p_val
            q = 1.0 - p
            r_pbis = ((mean_correct - mean_tot) / std_tot) * math.sqrt(p / q)
            r_pbis = max(-1.0, min(1.0, r_pbis))
        else:
            r_pbis = 0.0

        r_clipped = max(0.05, min(0.95, abs(r_pbis)))
        discrimination_a = round(r_clipped / math.sqrt(1.0 - r_clipped ** 2), 2)
        if r_pbis < 0:
            discrimination_a = -discrimination_a

        if p_val > 0.95:
            status = "TOO_EASY"
        elif p_val < 0.15:
            status = "TOO_HARD"
        elif r_pbis < 0.20:
            status = "POOR_DISCRIMINATION"
        else:
            status = "OPTIMAL"

        return ItemCalibration(
            question_id=question_id,
            difficulty_b=difficulty_b,
            discrimination_a=discrimination_a,
            total_attempts=total,
            correct_count=correct_count,
            empirical_p_value=round(p_val, 3),
            point_biserial_r=round(r_pbis, 3),
            status=status
        )
