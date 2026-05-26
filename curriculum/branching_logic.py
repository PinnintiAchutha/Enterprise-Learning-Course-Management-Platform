"""Adaptive Curriculum Branching Rules and Mastery Routing."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple


class BranchDecision(str, Enum):
    STANDARD_TRACK = "standard_track"
    ACCELERATED_HONORS = "accelerated_honors"
    REMEDIAL_SUPPORT = "remedial_support"


@dataclass
class BranchingEvaluationCondition:
    condition_id: str
    assessment_id: str
    min_score_percent: float
    max_score_percent: float
    target_module_id: str
    target_decision: BranchDecision


class CurriculumBranchingEngine:
    """Routes students along personalized curricular branches based on diagnostic results."""

    def __init__(self):
        self.rules: List[BranchingEvaluationCondition] = []

    def add_rule(self, rule: BranchingEvaluationCondition) -> None:
        self.rules.append(rule)

    def evaluate_routing(self, assessment_id: str, score_percent: float) -> Tuple[BranchDecision, str]:
        for rule in self.rules:
            if rule.assessment_id == assessment_id:
                if rule.min_score_percent <= score_percent <= rule.max_score_percent:
                    return rule.target_decision, rule.target_module_id

        if score_percent >= 85.0:
            return BranchDecision.ACCELERATED_HONORS, "module_honors_default"
        elif score_percent >= 60.0:
            return BranchDecision.STANDARD_TRACK, "module_standard_default"
        return BranchDecision.REMEDIAL_SUPPORT, "module_remedial_default"
