"""Mathematical Late Submission Decay Penalty Functions."""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List
import math


class LatePenaltyCalculator:
    """Calculates graded score deductions for late submissions across multiple decay curves."""

    @staticmethod
    def linear_daily_penalty(
        raw_score: float, hours_late: float, penalty_per_24h_pct: float = 10.0, max_penalty_pct: float = 50.0
    ) -> float:
        """Linear daily deduction: Score - (DaysLate * PenaltyPct)."""
        if hours_late <= 0:
            return raw_score
        days_late = hours_late / 24.0
        total_deduction_pct = min(max_penalty_pct, days_late * penalty_per_24h_pct)
        multiplier = max(0.0, 1.0 - (total_deduction_pct / 100.0))
        return round(raw_score * multiplier, 2)

    @staticmethod
    def exponential_decay_penalty(
        raw_score: float, hours_late: float, half_life_hours: float = 48.0
    ) -> float:
        """Continuous radioactive-style grade decay: Score * 2^(-t / half_life)."""
        if hours_late <= 0:
            return raw_score
        decay = 2.0 ** (-hours_late / half_life_hours)
        return round(raw_score * decay, 2)

    @staticmethod
    def stepped_grace_period_penalty(
        raw_score: float, hours_late: float, grace_period_hours: float = 1.0
    ) -> float:
        """Zero penalty within grace window, then stepped tier deductions."""
        if hours_late <= grace_period_hours:
            return raw_score
        elif hours_late <= 24.0:
            return round(raw_score * 0.90, 2)  # 10% penalty
        elif hours_late <= 48.0:
            return round(raw_score * 0.75, 2)  # 25% penalty
        elif hours_late <= 72.0:
            return round(raw_score * 0.50, 2)  # 50% penalty
        else:
            return 0.0  # Rejected
