"""Event dispatching and domain subscriber hooks for Compliance."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional
import uuid


@dataclass
class ComplianceDomainEvent:
    """Domain event emitted on state mutation for Compliance."""
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str = "compliance.updated"
    aggregate_id: Optional[int] = None
    payload: Dict[str, Any] = field(default_factory=dict)
    occurred_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class ComplianceEventDispatcher:
    """Pub/Sub event dispatcher for Compliance domain lifecycle hooks."""

    def __init__(self):
        self._handlers: List[Callable[[ComplianceDomainEvent], None]] = []
        self._event_log: List[ComplianceDomainEvent] = []

    def subscribe(self, handler: Callable[[ComplianceDomainEvent], None]):
        """Register event listener handler."""
        self._handlers.append(handler)

    def publish(self, event_type: str, aggregate_id: Optional[int], payload: Dict[str, Any]) -> ComplianceDomainEvent:
        """Broadcast domain event to all registered listeners and audit store."""
        event = ComplianceDomainEvent(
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

    def get_event_history(self, limit: int = 50) -> List[ComplianceDomainEvent]:
        """Retrieve recent domain event trail."""
        return self._event_log[-limit:]
