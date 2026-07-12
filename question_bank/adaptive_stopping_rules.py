"""Computerized Adaptive Testing Stopping Rule Engine."""

from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class StoppingCriterionType(str, Enum):
    FIXED_LENGTH = "fixed_length"
    STANDARD_ERROR_THRESHOLD = "standard_error_threshold"
    CONFIDENCE_INTERVAL_CLASSIFICATION = "confidence_interval_classification"
    MAX_INFORMATION_DIMINISHING = "max_information_diminishing"


@dataclass
class StoppingEvaluationResult:
    should_stop: bool
    reason: str
    items_administered: int
    current_sem: float
    current_theta: float


class AdaptiveStoppingRuleEvaluator:
    """Evaluates multi-criteria stopping conditions for CAT examinations."""

    def __init__(
        self,
        min_items: int = 5,
        max_items: int = 30,
        target_sem: float = 0.28,
        pass_cut_theta: float = 0.0,
        ci_z_score: float = 1.96,
    ):
        self.min_items = min_items
        self.max_items = max_items
        self.target_sem = target_sem
        self.pass_cut_theta = pass_cut_theta
        self.ci_z_score = ci_z_score

    def evaluate(self, items_count: int, theta: float, sem: float) -> StoppingEvaluationResult:
        if items_count < self.min_items:
            return StoppingEvaluationResult(False, "Below minimum test length.", items_count, sem, theta)

        if items_count >= self.max_items:
            return StoppingEvaluationResult(True, "Maximum test length reached.", items_count, sem, theta)

        if sem <= self.target_sem:
            return StoppingEvaluationResult(True, f"Target precision reached (SEM={sem} <= {self.target_sem}).", items_count, sem, theta)

        # 95% Confidence interval check around passing cut score
        ci_lower = theta - self.ci_z_score * sem
        ci_upper = theta + self.ci_z_score * sem
        if ci_lower > self.pass_cut_theta or ci_upper < self.pass_cut_theta:
            decision = "Pass" if ci_lower > self.pass_cut_theta else "Fail"
            return StoppingEvaluationResult(True, f"Clear mastery classification achieved ({decision}).", items_count, sem, theta)

        return StoppingEvaluationResult(False, "Test in progress.", items_count, sem, theta)
