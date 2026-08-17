"""xAPI Document and State Profile Management Engine."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import json


@dataclass
class DocumentRecord:
    """State document stored in LRS repository."""
    document_id: str
    activity_id: str
    agent_id: str
    document_data: str
    content_type: str = "application/json"
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class XAPIProfileManager:
    """Manages Agent Profile API, Activity Profile API, and State API stores."""

    def __init__(self):
        self._states: Dict[str, DocumentRecord] = {}

    def _state_key(self, activity_id: str, agent_id: str, state_id: str) -> str:
        return f"{activity_id}::{agent_id}::{state_id}"

    def set_state(self, activity_id: str, agent_id: str, state_id: str, payload: Dict[str, Any]):
        """Persist or update state document."""
        key = self._state_key(activity_id, agent_id, state_id)
        doc = DocumentRecord(
            document_id=state_id,
            activity_id=activity_id,
            agent_id=agent_id,
            document_data=json.dumps(payload)
        )
        self._states[key] = doc

    def get_state(self, activity_id: str, agent_id: str, state_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve state document."""
        key = self._state_key(activity_id, agent_id, state_id)
        doc = self._states.get(key)
        return json.loads(doc.document_data) if doc else None

    def delete_state(self, activity_id: str, agent_id: str, state_id: str):
        """Remove state document."""
        key = self._state_key(activity_id, agent_id, state_id)
        self._states.pop(key, None)
