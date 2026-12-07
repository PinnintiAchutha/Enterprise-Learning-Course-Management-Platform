"""Batch Notification Digest and Channel Prioritization Scheduler."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List


@dataclass
class PendingNotification:
    """Individual queued event alert."""
    recipient_id: int
    category: str  # ACADEMIC, DEADLINE, GRADE, FORUM, SYSTEM
    title: str
    message: str
    priority: str  # HIGH, MEDIUM, LOW
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class NotificationDigestScheduler:
    """Aggregates pending alerts into structured daily digest emails."""

    def __init__(self):
        self._queue: List[PendingNotification] = []

    def queue_notification(self, user_id: int, category: str, title: str, msg: str, priority: str = "MEDIUM"):
        """Enqueue alert for user."""
        self._queue.append(PendingNotification(user_id, category, title, msg, priority))

    def build_user_digest(self, user_id: int) -> Dict[str, Any]:
        """Compile consolidated digest summary for single recipient."""
        user_alerts = [n for n in self._queue if n.recipient_id == user_id]
        if not user_alerts:
            return {"user_id": user_id, "total_alerts": 0, "categories": {}}

        by_cat: Dict[str, List[Dict[str, str]]] = {}
        for a in user_alerts:
            if a.category not in by_cat:
                by_cat[a.category] = []
            by_cat[a.category].append({
                "title": a.title,
                "message": a.message,
                "priority": a.priority
            })

        return {
            "user_id": user_id,
            "total_alerts": len(user_alerts),
            "categories": by_cat,
            "compiled_at": datetime.now(timezone.utc).isoformat()
        }
