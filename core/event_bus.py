"""In-Memory and Asynchronous Domain Event Bus.

Implements the Publish-Subscribe pattern, synchronous/asynchronous listener dispatch,
event prioritization, error isolation, dead-letter logging, and event replay capability.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Type
import logging
import threading
import uuid

logger = logging.getLogger("enterprise_lms.event_bus")


class EventPriority(int, Enum):
    CRITICAL = 1
    HIGH = 2
    NORMAL = 3
    LOW = 4
    MONITORING = 5


@dataclass
class DomainEvent:
    """Base domain event model encapsulating system state changes."""
    event_name: str
    payload: Dict[str, Any]
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    actor_id: Optional[str] = None
    priority: EventPriority = EventPriority.NORMAL
    correlation_id: Optional[str] = None
    version: str = "1.0"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_name": self.event_name,
            "payload": self.payload,
            "timestamp": self.timestamp.isoformat(),
            "actor_id": self.actor_id,
            "priority": self.priority.value,
            "correlation_id": self.correlation_id,
            "version": self.version,
        }


EventHandler = Callable[[DomainEvent], None]


@dataclass
class SubscriptionRegistration:
    """Subscription record containing handler, priority, and predicate filters."""
    handler: EventHandler
    priority: EventPriority = EventPriority.NORMAL
    predicate: Optional[Callable[[DomainEvent], bool]] = None
    is_async: bool = False


class DomainEventBus:
    """Thread-safe synchronous and asynchronous domain event dispatcher."""

    def __init__(self):
        self._subscribers: Dict[str, List[SubscriptionRegistration]] = {}
        self._global_listeners: List[SubscriptionRegistration] = []
        self._event_history: List[DomainEvent] = []
        self._dead_letter_queue: List[Tuple[DomainEvent, Exception]] = []
        self._lock = threading.RLock()
        self.max_history_length: int = 10000

    def subscribe(
        self,
        event_name: str,
        handler: EventHandler,
        priority: EventPriority = EventPriority.NORMAL,
        predicate: Optional[Callable[[DomainEvent], bool]] = None,
        is_async: bool = False,
    ) -> None:
        """Register an event listener for a specific event topic."""
        with self._lock:
            if event_name not in self._subscribers:
                self._subscribers[event_name] = []
            reg = SubscriptionRegistration(handler, priority, predicate, is_async)
            self._subscribers[event_name].append(reg)
            self._subscribers[event_name].sort(key=lambda s: s.priority.value)

    def subscribe_all(self, handler: EventHandler, priority: EventPriority = EventPriority.MONITORING) -> None:
        """Register a global interceptor listening to all events (e.g. audit logger)."""
        with self._lock:
            reg = SubscriptionRegistration(handler, priority)
            self._global_listeners.append(reg)
            self._global_listeners.sort(key=lambda s: s.priority.value)

    def publish(self, event: DomainEvent) -> None:
        """Synchronously publish an event to all matching subscribers."""
        with self._lock:
            self._event_history.append(event)
            if len(self._event_history) > self.max_history_length:
                self._event_history.pop(0)

        # Retrieve registered listeners
        listeners: List[SubscriptionRegistration] = []
        with self._lock:
            listeners.extend(self._subscribers.get(event.event_name, []))
            listeners.extend(self._subscribers.get("*", []))
            listeners.extend(self._global_listeners)

        for sub in listeners:
            if sub.predicate and not sub.predicate(event):
                continue
            if sub.is_async:
                t = threading.Thread(target=self._invoke_safe, args=(sub.handler, event), daemon=True)
                t.start()
            else:
                self._invoke_safe(sub.handler, event)

    def _invoke_safe(self, handler: EventHandler, event: DomainEvent) -> None:
        """Execute handler with error capture and dead-letter queue isolation."""
        try:
            handler(event)
        except Exception as e:
            logger.error(f"Event handler failed for event {event.event_name} (ID: {event.event_id}): {e}", exc_info=True)
            with self._lock:
                self._dead_letter_queue.append((event, e))

    def replay_events(self, since: datetime, event_name_filter: Optional[str] = None) -> int:
        """Replay historical events matching criteria."""
        with self._lock:
            eligible = [
                e for e in self._event_history
                if e.timestamp >= since and (not event_name_filter or e.event_name == event_name_filter)
            ]
        for event in eligible:
            self.publish(event)
        return len(eligible)

    def get_dead_letter_count(self) -> int:
        """Return count of unhandled listener exceptions."""
        with self._lock:
            return len(self._dead_letter_queue)


# Global singleton instance
global_event_bus = DomainEventBus()
