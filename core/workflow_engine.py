"""State Transition Workflow Engine with Guards and Audit Hooks."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


class WorkflowState(str, Enum):
    DRAFT = "draft"
    SUBMITTED = "submitted"
    UNDER_REVIEW = "under_review"
    APPROVED = "approved"
    REJECTED = "rejected"
    ARCHIVED = "archived"


@dataclass
class WorkflowTransition:
    from_state: WorkflowState
    to_state: WorkflowState
    action_name: str
    guard_predicate: Optional[Callable[[Dict[str, Any]], bool]] = None
    on_transition_hook: Optional[Callable[[Dict[str, Any]], None]] = None


class WorkflowEngine:
    """Manages document and submission review state machines."""

    def __init__(self):
        self.transitions: List[WorkflowTransition] = []

    def register_transition(
        self,
        from_state: WorkflowState,
        to_state: WorkflowState,
        action_name: str,
        guard: Optional[Callable[[Dict[str, Any]], bool]] = None,
        hook: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        self.transitions.append(WorkflowTransition(from_state, to_state, action_name, guard, hook))

    def trigger_action(
        self,
        current_state: WorkflowState,
        action_name: str,
        context: Dict[str, Any],
    ) -> Tuple[bool, WorkflowState, str]:
        """Execute state transition if matching guard passes."""
        matching = [
            t for t in self.transitions
            if t.from_state == current_state and t.action_name == action_name
        ]
        if not matching:
            return False, current_state, f"Invalid action '{action_name}' for state '{current_state.value}'."

        t = matching[0]
        if t.guard_predicate and not t.guard_predicate(context):
            return False, current_state, f"Guard constraint failed for transition to '{t.to_state.value}'."

        if t.on_transition_hook:
            t.on_transition_hook(context)

        return True, t.to_state, f"Transitioned to {t.to_state.value}"
