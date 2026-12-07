"""Event dispatching and domain subscriber hooks for CodeExecution."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional
import uuid


@dataclass
class CodeExecutionDomainEvent:
    """Domain event emitted on state mutation for CodeExecution."""
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str = "code_runner.updated"
    aggregate_id: Optional[int] = None
    payload: Dict[str, Any] = field(default_factory=dict)
    occurred_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class CodeExecutionEventDispatcher:
    """Pub/Sub event dispatcher for CodeExecution domain lifecycle hooks."""

    def __init__(self):
        self._handlers: List[Callable[[CodeExecutionDomainEvent], None]] = []
        self._event_log: List[CodeExecutionDomainEvent] = []

    def subscribe(self, handler: Callable[[CodeExecutionDomainEvent], None]):
        """Register event listener handler."""
        self._handlers.append(handler)

    def publish(self, event_type: str, aggregate_id: Optional[int], payload: Dict[str, Any]) -> CodeExecutionDomainEvent:
        """Broadcast domain event to all registered listeners and audit store."""
        event = CodeExecutionDomainEvent(
            event_type=event_type,
            aggregate_id=aggregate_id,
            payload=payload
        )
        self._event_log.append(event)
        for handler in self._handlers:
            try:
                handler(event)
            except Exception:
                pass
        return event

    def get_event_history(self, limit: int = 50) -> List[CodeExecutionDomainEvent]:
        """Retrieve recent domain event trail."""
        return self._event_log[-limit:]
