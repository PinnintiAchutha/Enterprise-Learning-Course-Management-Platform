"""Computerized Adaptive Testing (CAT) Dynamic Difficulty Adjustment Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import math


@dataclass
class AdaptiveQuestionCandidate:
    """Question candidate in adaptive item bank."""
    question_id: int
    difficulty_b: float
    discrimination_a: float
    prompt: str
    options: List[str]
    correct_idx: int


@dataclass
class AbilityEstimate:
    """Current estimate of student latent capability theta."""
    theta: float
    standard_error: float
    questions_answered: int
    is_stopping_criterion_met: bool


class AdaptiveTestingEngine:
    """Dynamic assessment runner adjusting item difficulty based on student responses."""

    def __init__(self, target_se: float = 0.35, max_items: int = 15):
        self.target_se = target_se
        self.max_items = max_items

    @staticmethod
    def _item_information(theta: float, b: float, a: float) -> float:
        """Fisher information for 2PL model: I(theta) = a^2 * P(theta) * Q(theta)."""
        z = a * (theta - b)
        p = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, z))))
        q = 1.0 - p
        return (a ** 2) * p * q

    def select_next_question(
        self, current_theta: float, item_bank: List[AdaptiveQuestionCandidate], answered_ids: List[int]
    ) -> Optional[AdaptiveQuestionCandidate]:
        """Select item that maximizes Fisher information at current ability theta."""
        available = [item for item in item_bank if item.question_id not in answered_ids]
        if not available:
            return None

        best_item = max(available, key=lambda item: self._item_information(current_theta, item.difficulty_b, item.discrimination_a))
        return best_item

    def update_ability_estimate(
        self,
        current_theta: float,
        answered_items: List[Tuple[AdaptiveQuestionCandidate, bool]]
    ) -> AbilityEstimate:
        """Update ability theta using Maximum Likelihood / Newton-Raphson approximation."""
        n = len(answered_items)
        if n == 0:
            return AbilityEstimate(0.0, 1.0, 0, False)

        # Total test information
        info_sum = sum(
            self._item_information(current_theta, item.difficulty_b, item.discrimination_a)
            for item, _ in answered_items
        )
        se = 1.0 / math.sqrt(max(0.01, info_sum))

        # Score residual update
        score_diff = 0.0
        for item, is_correct in answered_items:
            z = item.discrimination_a * (current_theta - item.difficulty_b)
            p = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, z))))
            score_diff += (1.0 if is_correct else 0.0) - p

        delta = score_diff / max(0.1, info_sum)
        new_theta = round(max(-3.5, min(3.5, current_theta + delta)), 3)

        stopping = se <= self.target_se or n >= self.max_items

        return AbilityEstimate(
            theta=new_theta,
            standard_error=round(se, 3),
            questions_answered=n,
            is_stopping_criterion_met=stopping
        )
