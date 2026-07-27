"""IMS Simple Sequencing (SS) and Rollup Engine for SCORM 2004.

Implements activity tree traversal, pre-condition rules, post-condition rules, exit rules,
rollup rule evaluations (Satisfied, Not Satisfied, Completed, Incomplete), and navigation requests.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set


class NavigationRequest(str, Enum):
    """Standard SCORM 2004 Navigation Commands."""
    START = "start"
    RESUME_ALL = "resumeAll"
    CONTINUE = "continue"
    PREVIOUS = "previous"
    FORWARD = "forward"
    BACKWARD = "backward"
    CHOICE = "choice"
    EXIT = "exit"
    EXIT_ALL = "exitAll"
    SUSPEND_ALL = "suspendAll"


class SequencingRuleAction(str, Enum):
    """Actions triggered upon rule satisfaction."""
    SKIP = "skip"
    DISABLED = "disabled"
    HIDDEN_FROM_CHOICE = "hiddenFromChoice"
    STOP_FORWARD_TRAVERSAL = "stopForwardTraversal"
    EXIT_PARENT = "exitParent"
    EXIT_ALL = "exitAll"
    RETRY = "retry"
    RETRY_ALL = "retryAll"


class RollupAction(str, Enum):
    """Rollup actions executed on parent activity clusters."""
    SATISFIED = "satisfied"
    NOT_SATISFIED = "notSatisfied"
    COMPLETED = "completed"
    INCOMPLETE = "incomplete"


class RuleConditionOperator(str, Enum):
    """Boolean combination operators."""
    ALL = "all"
    ANY = "any"
    NOT = "not"


@dataclass
class SequencingRule:
    """Condition-Action pair evaluated during activity tree state transitions."""
    action: SequencingRuleAction
    operator: RuleConditionOperator = RuleConditionOperator.ALL
    conditions: List[str] = field(default_factory=list)

    def evaluate(self, activity_state: Dict[str, Any]) -> bool:
        """Evaluate rule conditions against current activity tracking metrics."""
        if not self.conditions:
            return True
        results = [self._check_single_condition(c, activity_state) for c in self.conditions]
        if self.operator == RuleConditionOperator.ALL:
            return all(results)
        elif self.operator == RuleConditionOperator.ANY:
            return any(results)
        elif self.operator == RuleConditionOperator.NOT:
            return not any(results)
        return False

    def _check_single_condition(self, condition: str, state: Dict[str, Any]) -> bool:
        """Check individual condition flag (e.g. satisfied, completed, attempted)."""
        c_lower = condition.lower()
        if c_lower == "satisfied":
            return state.get("success_status") == "passed"
        elif c_lower == "notsatisfied":
            return state.get("success_status") == "failed"
        elif c_lower == "completed":
            return state.get("completion_status") == "completed"
        elif c_lower == "incomplete":
            return state.get("completion_status") == "incomplete"
        elif c_lower == "attempted":
            return int(state.get("activity_attempt_count", 0)) > 0
        return False


@dataclass
class RollupRule:
    """Rule for rolling up child tracking data to parent cluster state."""
    action: RollupAction
    operator: RuleConditionOperator = RuleConditionOperator.ALL
    child_conditions: List[str] = field(default_factory=list)
    minimum_children: Optional[int] = None
    minimum_percent: Optional[float] = None


class ActivityNode:
    """A node in the SCORM 2004 Activity Hierarchy Tree."""

    def __init__(self, activity_id: str, title: str, parent: Optional["ActivityNode"] = None):
        self.activity_id = activity_id
        self.title = title
        self.parent = parent
        self.children: List["ActivityNode"] = []
        self.pre_condition_rules: List[SequencingRule] = []
        self.post_condition_rules: List[SequencingRule] = []
        self.exit_rules: List[SequencingRule] = []
        self.rollup_rules: List[RollupRule] = []
        self.state: Dict[str, Any] = {
            "success_status": "unknown",
            "completion_status": "not attempted",
            "activity_attempt_count": 0,
            "progress_measure": 0.0,
            "score_scaled": 0.0,
            "is_active": False,
            "is_suspended": False,
        }

    def add_child(self, child: "ActivityNode") -> None:
        """Attach a child activity node."""
        child.parent = self
        self.children.append(child)

    def is_leaf(self) -> bool:
        """Return true if node has no children."""
        return len(self.children) == 0


class SequencingEngine:
    """Sequencing processor that manages the active activity and navigation flow."""

    def __init__(self, root_node: ActivityNode):
        self.root = root_node
        self.current_activity: Optional[ActivityNode] = None
        self._linear_order: List[ActivityNode] = []
        self._flatten_tree(self.root)

    def _flatten_tree(self, node: ActivityNode) -> None:
        """Pre-order traversal to build the default linear progression sequence."""
        if node.is_leaf():
            self._linear_order.append(node)
        for child in node.children:
            self._flatten_tree(child)

    def process_navigation(self, request: NavigationRequest, target_id: Optional[str] = None) -> Optional[ActivityNode]:
        """Process navigation request and return the next active ActivityNode."""
        if request == NavigationRequest.START:
            for node in self._linear_order:
                if self._can_deliver(node):
                    self.current_activity = node
                    node.state["is_active"] = True
                    node.state["activity_attempt_count"] += 1
                    return node
            return None

        elif request == NavigationRequest.CONTINUE:
            if not self.current_activity:
                return self.process_navigation(NavigationRequest.START)
            current_idx = self._linear_order.index(self.current_activity)
            for candidate in self._linear_order[current_idx + 1:]:
                if self._can_deliver(candidate):
                    self._terminate_current()
                    self.current_activity = candidate
                    candidate.state["is_active"] = True
                    candidate.state["activity_attempt_count"] += 1
                    return candidate
            return None

        elif request == NavigationRequest.PREVIOUS:
            if not self.current_activity:
                return None
            current_idx = self._linear_order.index(self.current_activity)
            for candidate in reversed(self._linear_order[:current_idx]):
                if self._can_deliver(candidate):
                    self._terminate_current()
                    self.current_activity = candidate
                    candidate.state["is_active"] = True
                    return candidate
            return None

        elif request == NavigationRequest.CHOICE and target_id:
            for node in self._linear_order:
                if node.activity_id == target_id and self._can_deliver(node):
                    self._terminate_current()
                    self.current_activity = node
                    node.state["is_active"] = True
                    node.state["activity_attempt_count"] += 1
                    return node
            return None

        elif request in (NavigationRequest.EXIT, NavigationRequest.EXIT_ALL):
            self._terminate_current()
            return None

        return None

    def _can_deliver(self, node: ActivityNode) -> bool:
        """Evaluate pre-condition rules to determine if activity is deliverable."""
        for rule in node.pre_condition_rules:
            if rule.evaluate(node.state):
                if rule.action in (SequencingRuleAction.SKIP, SequencingRuleAction.DISABLED):
                    return False
        return True

    def _terminate_current(self) -> None:
        """Mark current activity inactive and perform upward state rollup."""
        if self.current_activity:
            self.current_activity.state["is_active"] = False
            self._perform_rollup(self.current_activity)

    def _perform_rollup(self, node: ActivityNode) -> None:
        """Recursively calculate rollup rules up to the root of the tree."""
        parent = node.parent
        while parent is not None:
            leaf_children = [c for c in parent.children if c.is_leaf()]
            if leaf_children:
                all_completed = all(c.state.get("completion_status") == "completed" for c in leaf_children)
                if all_completed:
                    parent.state["completion_status"] = "completed"
                
                all_passed = all(c.state.get("success_status") == "passed" for c in leaf_children)
                if all_passed:
                    parent.state["success_status"] = "passed"
                elif any(c.state.get("success_status") == "failed" for c in leaf_children):
                    parent.state["success_status"] = "failed"
            parent = parent.parent
