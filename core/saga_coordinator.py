"""Distributed Saga Pattern Coordinator for Multi-Step Transactions."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple


class SagaStepStatus(str, Enum):
    PENDING = "pending"
    COMPLETED = "completed"
    FAILED = "failed"
    COMPENSATED = "compensated"


@dataclass
class SagaStep:
    step_id: str
    action_fn: Callable[[Dict[str, Any]], Dict[str, Any]]
    compensation_fn: Optional[Callable[[Dict[str, Any]], None]] = None
    status: SagaStepStatus = SagaStepStatus.PENDING
    result_data: Optional[Dict[str, Any]] = None
    error_message: Optional[str] = None


class DistributedSagaCoordinator:
    """Coordinates complex multi-step enterprise transactions with compensation rollbacks."""

    def __init__(self, saga_name: str):
        self.saga_name = saga_name
        self.steps: List[SagaStep] = []
        self.context: Dict[str, Any] = {}

    def add_step(
        self,
        step_id: str,
        action: Callable[[Dict[str, Any]], Dict[str, Any]],
        compensation: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> "DistributedSagaCoordinator":
        self.steps.append(SagaStep(step_id, action, compensation))
        return self

    def execute(self, initial_payload: Dict[str, Any]) -> Tuple[bool, Dict[str, Any]]:
        self.context = dict(initial_payload)
        completed_steps: List[SagaStep] = []

        for step in self.steps:
            try:
                out = step.action_fn(self.context)
                if isinstance(out, dict):
                    self.context.update(out)
                step.status = SagaStepStatus.COMPLETED
                step.result_data = out
                completed_steps.append(step)
            except Exception as e:
                step.status = SagaStepStatus.FAILED
                step.error_message = str(e)
                self._compensate(completed_steps)
                return False, {"error_step": step.step_id, "error": str(e), "context": self.context}

        return True, self.context

    def _compensate(self, completed_steps: List[SagaStep]) -> None:
        """Rollback all previously executed steps in reverse order."""
        for step in reversed(completed_steps):
            if step.compensation_fn:
                try:
                    step.compensation_fn(self.context)
                    step.status = SagaStepStatus.COMPENSATED
                except Exception as comp_err:
                    print(f"Compensation failed for step {step.step_id}: {comp_err}")
