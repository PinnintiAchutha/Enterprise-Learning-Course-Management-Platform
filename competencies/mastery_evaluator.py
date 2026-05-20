"""Bayesian Knowledge Tracing (BKT) Student Mastery Estimation Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class BKTParameters:
    """Standard 4-parameter Bayesian Knowledge Tracing model."""
    p_init: float = 0.20   # P(L_0): Initial probability of knowing the skill
    p_transit: float = 0.15 # P(T): Probability of learning the skill on opportunity
    p_slip: float = 0.10    # P(S): Probability of slipping (knows but makes mistake)
    p_guess: float = 0.20   # P(G): Probability of guessing correctly without knowing


class BayesianKnowledgeTracingEngine:
    """Estimates posterior probability of student skill mastery over sequence of attempts."""

    @classmethod
    def update_mastery(cls, current_p_known: float, is_correct: bool, params: Optional[BKTParameters] = None) -> float:
        bkt = params or BKTParameters()
        p_l = current_p_known

        # 1. Update belief based on observed response
        if is_correct:
            # P(L_t | Correct) = (P(L_t) * (1 - P(S))) / (P(L_t) * (1 - P(S)) + (1 - P(L_t)) * P(G))
            numerator = p_l * (1.0 - bkt.p_slip)
            denominator = numerator + (1.0 - p_l) * bkt.p_guess
        else:
            # P(L_t | Incorrect) = (P(L_t) * P(S)) / (P(L_t) * P(S) + (1 - P(L_t)) * (1 - P(G)))
            numerator = p_l * bkt.p_slip
            denominator = numerator + (1.0 - p_l) * (1.0 - bkt.p_guess)

        p_learned_given_obs = (numerator / denominator) if denominator > 0 else p_l

        # 2. Account for transition to learned state
        # P(L_{t+1}) = P(L_t | Obs) + (1 - P(L_t | Obs)) * P(T)
        p_next = p_learned_given_obs + (1.0 - p_learned_given_obs) * bkt.p_transit
        return round(max(0.0, min(1.0, p_next)), 4)

    @classmethod
    def evaluate_attempt_history(cls, responses: List[bool], params: Optional[BKTParameters] = None) -> float:
        bkt = params or BKTParameters()
        p_known = bkt.p_init
        for resp in responses:
            p_known = cls.update_mastery(p_known, resp, bkt)
        return p_known
