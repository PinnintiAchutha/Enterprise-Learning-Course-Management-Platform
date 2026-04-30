"""Late Submission Penalty Calculator."""

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional, Tuple


class LatePenaltyPolicy(str, Enum):
    NONE = "none"
    FIXED_DEDUCTION = "fixed_deduction"
    DAILY_PERCENTAGE = "daily_percentage"
    HOURLY_PERCENTAGE = "hourly_percentage"
    STRICT_DEADLINE = "strict_deadline"


@dataclass
class LatePenaltyResult:
    is_late: bool
    lateness_hours: float
    original_score: float
    penalty_deduction: float
    final_score: float
    rationale: str


class LatePenaltyCalculator:
    """Calculates score reductions based on submission timestamp."""

    @classmethod
    def calculate_penalty(
        cls,
        due_date: datetime,
        submission_date: datetime,
        original_score: float,
        policy: LatePenaltyPolicy = LatePenaltyPolicy.DAILY_PERCENTAGE,
        penalty_rate: float = 10.0,  # 10% per day
        grace_period_minutes: int = 15,
        max_penalty_percent: float = 50.0,
    ) -> LatePenaltyResult:
        delta = (submission_date - due_date).total_seconds()
        grace_seconds = grace_period_minutes * 60

        if delta <= grace_seconds:
            return LatePenaltyResult(
                is_late=False,
                lateness_hours=0.0,
                original_score=original_score,
                penalty_deduction=0.0,
                final_score=original_score,
                rationale="Submitted on time (within grace period).",
            )

        late_seconds = delta - grace_seconds
        late_hours = late_seconds / 3600.0
        late_days = late_hours / 24.0

        if policy == LatePenaltyPolicy.STRICT_DEADLINE:
            return LatePenaltyResult(
                is_late=True,
                lateness_hours=late_hours,
                original_score=original_score,
                penalty_deduction=original_score,
                final_score=0.0,
                rationale="Submission rejected: Hard deadline passed.",
            )

        deduction_pct = 0.0
        if policy == LatePenaltyPolicy.DAILY_PERCENTAGE:
            deduction_pct = min(max_penalty_percent, math.ceil(late_days) * penalty_rate)
        elif policy == LatePenaltyPolicy.HOURLY_PERCENTAGE:
            deduction_pct = min(max_penalty_percent, math.ceil(late_hours) * (penalty_rate / 24.0))

        deduction = round(original_score * (deduction_pct / 100.0), 2)
        final_score = max(0.0, original_score - deduction)

        return LatePenaltyResult(
            is_late=True,
            lateness_hours=round(late_hours, 2),
            original_score=original_score,
            penalty_deduction=deduction,
            final_score=round(final_score, 2),
            rationale=f"Late by {round(late_hours, 1)} hours. Deducted {deduction_pct}%.",
        )
