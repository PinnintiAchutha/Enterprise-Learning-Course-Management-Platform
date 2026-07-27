"""SCORM 2004 Sequencing and Navigation (SN) Rule Evaluator."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class SequencingRule:
    """Pre-condition or post-condition sequencing rule."""
    rule_type: str  # preConditionRule, postConditionRule, exitConditionRule
    action: str     # disabled, hiddenFromChoice, stopForwardTraversal, retry
    conditions: List[Dict[str, Any]]
    combination: str = "all"  # all, any


@dataclass
class ActivityNode:
    """Learning activity in the SCORM organization tree."""
    activity_id: str
    title: str
    is_leaf: bool = True
    children: List['ActivityNode'] = field(default_factory=list)
    rules: List[SequencingRule] = field(default_factory=list)
    completion_status: str = "unknown"
    success_status: str = "unknown"
    normalized_measure: Optional[float] = None


class SCORMSequencingEvaluator:
    """Evaluates SCORM 2004 4th Edition sequencing loop constraints."""

    @staticmethod
    def evaluate_pre_condition(node: ActivityNode) -> bool:
        """Determine if an activity can be selected or delivered."""
        for rule in node.rules:
            if rule.rule_type == "preConditionRule":
                if rule.action == "disabled":
                    return False
        return True

    @classmethod
    def evaluate_rollup_progress(cls, parent_node: ActivityNode) -> Dict[str, Any]:
        """Rollup completion and success measures from child nodes to parent container."""
        if not parent_node.children:
            return {
                "completion_status": parent_node.completion_status,
                "success_status": parent_node.success_status
            }

        completed_count = sum(1 for c in parent_node.children if c.completion_status == "completed")
        passed_count = sum(1 for c in parent_node.children if c.success_status == "passed")
        total_children = len(parent_node.children)

        all_completed = completed_count == total_children
        all_passed = passed_count == total_children

        parent_node.completion_status = "completed" if all_completed else "incomplete"
        parent_node.success_status = "passed" if all_passed else "unknown"

        return {
            "completion_status": parent_node.completion_status,
            "success_status": parent_node.success_status,
            "completion_percentage": round((completed_count / total_children) * 100.0, 1)
        }
