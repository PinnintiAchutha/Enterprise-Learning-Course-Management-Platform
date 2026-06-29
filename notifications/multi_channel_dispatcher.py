"""Multi-Channel Notification Dispatcher (Email, In-App, SMS, Push)."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple


class NotificationChannel(str, Enum):
    IN_APP = "in_app"
    EMAIL = "email"
    SMS = "sms"
    WEB_PUSH = "web_push"


@dataclass
class ChannelDispatchPayload:
    notification_id: str
    recipient_user_id: str
    recipient_email: str
    title: str
    body: str
    channel: NotificationChannel
    status: str = "QUEUED"
    sent_at: Optional[datetime] = None


class MultiChannelNotificationDispatcher:
    """Dispatches alerts across configured communication channels."""

    def __init__(self):
        self._queue: List[ChannelDispatchPayload] = []
        self._sent_ledger: List[ChannelDispatchPayload] = []

    def queue_notification(
        self,
        notif_id: str,
        user_id: str,
        email: str,
        title: str,
        body: str,
        channels: List[NotificationChannel],
    ) -> List[ChannelDispatchPayload]:
        created = []
        for ch in channels:
            payload = ChannelDispatchPayload(notif_id, user_id, email, title, body, ch)
            self._queue.append(payload)
            created.append(payload)
        return created

    def flush_channel_queue(self) -> int:
        count = 0
        while self._queue:
            payload = self._queue.pop(0)
            payload.status = "SENT"
            payload.sent_at = datetime.now(timezone.utc)
            self._sent_ledger.append(payload)
            count += 1
        return count
