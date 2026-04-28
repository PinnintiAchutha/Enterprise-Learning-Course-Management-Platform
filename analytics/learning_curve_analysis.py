"""Learning Curve & Practice Decay Analysis.

Implements DeJong Learning Formula and Wright's Cumulative Average Model for student
knowledge mastery pacing and cognitive load estimation.
"""

import math
from dataclasses import dataclass
from typing import Any, Dict, List, Optional


@dataclass
class MasteryTrajectory:
    """Estimated mastery curve progression for a student on a specific competency."""
    student_id: int
    skill_id: int
    initial_performance_score: float
    current_performance_score: float
    practice_trials_completed: int
    estimated_learning_rate: float
    predicted_trials_to_mastery: int
    retention_half_life_days: float


class LearningCurveAnalyzer:
    """Evaluates student skill acquisition rates using Power Law of Practice."""

    @staticmethod
    def power_law_estimate(trial_number: int, baseline_time: float, learning_rate: float) -> float:
        """Estimate completion time at trial N using T(N) = T(1) * N^(-b)."""
        if trial_number <= 0 or baseline_time <= 0:
            return baseline_time
        return baseline_time * (trial_number ** (-learning_rate))

    @classmethod
    def fit_learning_rate(cls, trial_times: List[float]) -> float:
        """Estimate power law slope parameter b from observed completion times."""
        if len(trial_times) < 2:
            return 0.32  # Default standard empirical rate for cognitive tasks

        log_n = [math.log(i + 1) for i in range(len(trial_times))]
        log_t = [math.log(max(1.0, t)) for t in trial_times]

        mean_n = sum(log_n) / len(log_n)
        mean_t = sum(log_t) / len(log_t)

        numerator = sum((log_n[i] - mean_n) * (log_t[i] - mean_t) for i in range(len(trial_times)))
        denominator = sum((log_n[i] - mean_n) ** 2 for i in range(len(log_n)))

        if denominator == 0:
            return 0.32

        slope = numerator / denominator
        # b is the negative slope
        return round(max(0.05, min(0.95, -slope)), 3)

    @classmethod
    def compute_mastery_trajectory(
        cls,
        student_id: int,
        skill_id: int,
        scores_history: List[float],
        mastery_threshold: float = 90.0
    ) -> MasteryTrajectory:
        """Compute full trajectory towards competency mastery."""
        if not scores_history:
            return MasteryTrajectory(
                student_id=student_id, skill_id=skill_id,
                initial_performance_score=0.0, current_performance_score=0.0,
                practice_trials_completed=0, estimated_learning_rate=0.32,
                predicted_trials_to_mastery=10, retention_half_life_days=14.0
            )

        initial = scores_history[0]
        current = scores_history[-1]
        trials = len(scores_history)

        rate = cls.fit_learning_rate(scores_history)

        # Estimate trials needed to hit mastery_threshold
        gap = max(0.0, mastery_threshold - current)
        if gap <= 0:
            needed = 0
        else:
            needed = max(1, int(math.ceil(gap / (rate * 10.0))))

        half_life = round(14.0 * (1.0 + (current / 100.0)), 1)

        return MasteryTrajectory(
            student_id=student_id,
            skill_id=skill_id,
            initial_performance_score=round(initial, 2),
            current_performance_score=round(current, 2),
            practice_trials_completed=trials,
            estimated_learning_rate=rate,
            predicted_trials_to_mastery=needed,
            retention_half_life_days=half_life
        )
