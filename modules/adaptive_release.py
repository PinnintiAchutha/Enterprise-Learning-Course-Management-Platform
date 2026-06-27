"""Adaptive Content Release and Prerequisite Rule Evaluator."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


class ReleaseRuleType(str, Enum):
    DATE_WINDOW = "date_window"
    GRADE_THRESHOLD = "grade_threshold"
    MEMBERSHIP_GROUP = "membership_group"
    PREREQUISITE_COMPLETION = "prerequisite_completion"
    BADGE_EARNED = "badge_earned"


@dataclass
class AdaptiveReleaseRule:
    rule_id: str
    rule_type: ReleaseRuleType
    parameters: Dict[str, Any]
    is_active: bool = True

    def evaluate(self, student_context: Dict[str, Any]) -> bool:
        """Evaluate rule against student profile and academic metrics."""
        if not self.is_active:
            return True

        if self.rule_type == ReleaseRuleType.DATE_WINDOW:
            now = datetime.now(timezone.utc)
            start_iso = self.parameters.get("start_date")
            end_iso = self.parameters.get("end_date")
            if start_iso and now < datetime.fromisoformat(start_iso):
                return False
            if end_iso and now > datetime.fromisoformat(end_iso):
                return False
            return True

        elif self.rule_type == ReleaseRuleType.GRADE_THRESHOLD:
            target_item = self.parameters.get("assessment_id")
            min_score = float(self.parameters.get("min_score", 0.0))
            student_grades = student_context.get("grades", {})
            earned = student_grades.get(target_item, 0.0)
            return earned >= min_score

        elif self.rule_type == ReleaseRuleType.PREREQUISITE_COMPLETION:
            req_lessons = set(self.parameters.get("required_lesson_ids", []))
            completed = set(student_context.get("completed_lesson_ids", []))
            return req_lessons.issubset(completed)

        elif self.rule_type == ReleaseRuleType.BADGE_EARNED:
            req_badge = self.parameters.get("badge_id")
            earned_badges = set(student_context.get("badges", []))
            return req_badge in earned_badges

        return True


class AdaptiveReleaseEngine:
    """Manages conditional visibility of curriculum modules and lessons."""

    def __init__(self):
        self._rules: Dict[str, List[AdaptiveReleaseRule]] = {} # item_id -> list of rules

    def set_rules(self, item_id: str, rules: List[AdaptiveReleaseRule]) -> None:
        self._rules[item_id] = rules

    def is_item_accessible(self, item_id: str, student_context: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """Verify all adaptive release rules are satisfied for an item."""
        rules = self._rules.get(item_id, [])
        if not rules:
            return True, []

        unmet_reasons = []
        for r in rules:
            if not r.evaluate(student_context):
                desc = r.parameters.get("description") or f"Rule '{r.rule_type.value}' not satisfied."
                unmet_reasons.append(desc)

        return len(unmet_reasons) == 0, unmet_reasons
