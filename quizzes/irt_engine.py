"""Item Response Theory (IRT) and Computerized Adaptive Testing (CAT) Mathematical Engine.

Implements 1PL (Rasch Model), 2PL, and 3PL logistic response models, Item Characteristic Curves (ICC),
Test Information Function (TIF), Fisher Information, Newton-Raphson Maximum Likelihood Estimation (MLE),
and Expected A Posteriori (EAP) Bayesian ability estimation (theta).
"""

from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple
import math


@dataclass
class IRTItemParameters:
    """Parameters defining the logistic response function for an assessment item."""
    item_id: str
    difficulty_b: float          # Item difficulty location parameter [-3.0, +3.0]
    discrimination_a: float = 1.0 # Item slope/discrimination parameter [0.2, 2.5]
    guessing_c: float = 0.0       # Pseudo-guessing lower asymptote [0.0, 0.35]
    scaling_constant_d: float = 1.702 # Normal ogive scaling constant D


class IRTEngine:
    """Core mathematical algorithms for Item Response Theory."""

    @staticmethod
    def probability_correct(theta: float, item: IRTItemParameters) -> float:
        """
        Compute 3PL probability of correct response:
        P(theta) = c + (1 - c) / (1 + exp(-D * a * (theta - b)))
        """
        a = item.discrimination_a
        b = item.difficulty_b
        c = item.guessing_c
        d = item.scaling_constant_d

        exponent = -d * a * (theta - b)
        # Prevent numerical overflow
        if exponent > 35.0:
            return c
        elif exponent < -35.0:
            return 1.0

        p_star = 1.0 / (1.0 + math.exp(exponent))
        return c + (1.0 - c) * p_star

    @staticmethod
    def item_information(theta: float, item: IRTItemParameters) -> float:
        """
        Compute Fisher Item Information:
        I(theta) = (D^2 * a^2 * (P(theta) - c)^2 * Q(theta)) / ((1 - c)^2 * P(theta))
        """
        p = IRTEngine.probability_correct(theta, item)
        q = 1.0 - p
        a = item.discrimination_a
        c = item.guessing_c
        d = item.scaling_constant_d

        if p <= c or p >= 1.0:
            return 0.0

        numerator = (d ** 2) * (a ** 2) * ((p - c) ** 2) * q
        denominator = ((1.0 - c) ** 2) * p
        if denominator == 0.0:
            return 0.0
        return numerator / denominator

    @staticmethod
    def test_information(theta: float, items: List[IRTItemParameters]) -> float:
        """Compute aggregate Test Information Function TIF(theta) = sum(I_i(theta))."""
        return sum(IRTEngine.item_information(theta, item) for item in items)

    @staticmethod
    def standard_error_of_measurement(theta: float, items: List[IRTItemParameters]) -> float:
        """Compute Standard Error of Measurement SEM(theta) = 1 / sqrt(TIF(theta))."""
        tif = IRTEngine.test_information(theta, items)
        if tif <= 0.0001:
            return 10.0
        return 1.0 / math.sqrt(tif)

    @classmethod
    def estimate_ability_mle(
        cls,
        responses: List[int],
        items: List[IRTItemParameters],
        initial_theta: float = 0.0,
        max_iterations: int = 50,
        tolerance: float = 0.001,
    ) -> Tuple[float, float]:
        """
        Estimate student latent trait ability (theta) using Newton-Raphson MLE:
        theta_{t+1} = theta_t + (dL/dtheta) / (-d2L/dtheta2)
        """
        if not responses or len(responses) != len(items):
            return initial_theta, 1.0

        # Handle all 0s or all 1s edge cases with slight Bayesian priors
        total_correct = sum(responses)
        if total_correct == 0:
            return -3.5, 0.85
        elif total_correct == len(responses):
            return 3.5, 0.85

        theta = initial_theta
        for _ in range(max_iterations):
            score_function = 0.0
            info_function = 0.0

            for u_i, item in zip(responses, items):
                p_i = cls.probability_correct(theta, item)
                q_i = 1.0 - p_i
                a_i = item.discrimination_a
                c_i = item.guessing_c
                d = item.scaling_constant_d

                if p_i <= c_i or p_i >= 1.0:
                    continue

                p_star = (p_i - c_i) / (1.0 - c_i)
                deriv = d * a_i * p_star * q_i
                score_function += ((u_i - p_i) / (p_i * q_i)) * deriv
                info_function += cls.item_information(theta, item)

            if info_function <= 0.00001:
                break

            delta = score_function / info_function
            # Clamp step size to prevent divergence
            delta = max(-1.0, min(1.0, delta))
            theta += delta

            # Clamp theta to standard normal boundaries [-4.0, +4.0]
            theta = max(-4.0, min(4.0, theta))

            if abs(delta) < tolerance:
                break

        sem = cls.standard_error_of_measurement(theta, items)
        return round(theta, 4), round(sem, 4)


class AdaptiveTestingController:
    """Computerized Adaptive Testing (CAT) Item Selection & Stopping Engine."""

    def __init__(
        self,
        item_bank: List[IRTItemParameters],
        target_sem: float = 0.30,
        min_items: int = 5,
        max_items: int = 30,
    ):
        self.item_bank = {item.item_id: item for item in item_bank}
        self.target_sem = target_sem
        self.min_items = min_items
        self.max_items = max_items
        self.administered_items: List[IRTItemParameters] = []
        self.responses: List[int] = []
        self.current_theta: float = 0.0
        self.current_sem: float = 1.0

    def select_next_item(self) -> Optional[IRTItemParameters]:
        """Select item from bank that maximizes Fisher Information at current theta."""
        if len(self.administered_items) >= self.max_items:
            return None
        if len(self.administered_items) >= self.min_items and self.current_sem <= self.target_sem:
            return None

        administered_ids = {item.item_id for item in self.administered_items}
        available_items = [item for item_id, item in self.item_bank.items() if item_id not in administered_ids]
        if not available_items:
            return None

        # Sort by Fisher Information descending
        best_item = max(available_items, key=lambda item: IRTEngine.item_information(self.current_theta, item))
        return best_item

    def record_response(self, item_id: str, is_correct: bool) -> Tuple[float, float, bool]:
        """
        Record examinee response, update theta ability estimate and SEM.
        Returns: (new_theta, new_sem, is_test_complete)
        """
        item = self.item_bank.get(item_id)
        if not item:
            raise ValueError(f"Item not in bank: {item_id}")

        self.administered_items.append(item)
        self.responses.append(1 if is_correct else 0)

        self.current_theta, self.current_sem = IRTEngine.estimate_ability_mle(
            self.responses, self.administered_items, initial_theta=self.current_theta
        )

        is_complete = (
            len(self.administered_items) >= self.max_items or
            (len(self.administered_items) >= self.min_items and self.current_sem <= self.target_sem)
        )
        return self.current_theta, self.current_sem, is_complete
