"""Event dispatching and domain subscriber hooks for LTIProvider."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional
import uuid


@dataclass
class LTIProviderDomainEvent:
    """Domain event emitted on state mutation for LTIProvider."""
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str = "lti.updated"
    aggregate_id: Optional[int] = None
    payload: Dict[str, Any] = field(default_factory=dict)
    occurred_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class LTIProviderEventDispatcher:
    """Pub/Sub event dispatcher for LTIProvider domain lifecycle hooks."""

    def __init__(self):
        self._handlers: List[Callable[[LTIProviderDomainEvent], None]] = []
        self._event_log: List[LTIProviderDomainEvent] = []

    def subscribe(self, handler: Callable[[LTIProviderDomainEvent], None]):
        """Register event listener handler."""
        self._handlers.append(handler)

    def publish(self, event_type: str, aggregate_id: Optional[int], payload: Dict[str, Any]) -> LTIProviderDomainEvent:
        """Broadcast domain event to all registered listeners and audit store."""
        event = LTIProviderDomainEvent(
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

    def get_event_history(self, limit: int = 50) -> List[LTIProviderDomainEvent]:
        """Retrieve recent domain event trail."""
        return self._event_log[-limit:]
