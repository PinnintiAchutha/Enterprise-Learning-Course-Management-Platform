"""xAPI Activity State Document Storage Service."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import json

@dataclass
class ActivityStateDocument:
    """An activity state document for learner bookmarking."""
    activity_id: str
    agent_id: str
    state_id: str
    registration: Optional[str]
    state_data: Dict[str, Any]
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

class ActivityStateService:
    """Manages xAPI activity state documents conforming to IEEE 9274.1.1."""

    def __init__(self):
        self._states: Dict[str, ActivityStateDocument] = {}

    def _make_key(self, activity_id: str, agent_id: str, state_id: str, registration: Optional[str]) -> str:
        return f"{activity_id}::{agent_id}::{state_id}::{registration or 'none'}"

    def put_state(self, activity_id: str, agent_id: str, state_id: str, data: Dict[str, Any], registration: Optional[str] = None) -> None:
        """Store or overwrite activity state document."""
        key = self._make_key(activity_id, agent_id, state_id, registration)
        doc = ActivityStateDocument(
            activity_id=activity_id,
            agent_id=agent_id,
            state_id=state_id,
            registration=registration,
            state_data=dict(data),
        )
        self._states[key] = doc

    def get_state(self, activity_id: str, agent_id: str, state_id: str, registration: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """Retrieve activity state document."""
        key = self._make_key(activity_id, agent_id, state_id, registration)
        doc = self._states.get(key)
        return doc.state_data if doc else None

    def delete_state(self, activity_id: str, agent_id: str, state_id: str, registration: Optional[str] = None) -> bool:
        """Delete activity state document."""
        key = self._make_key(activity_id, agent_id, state_id, registration)
        return self._states.pop(key, None) is not None

    def list_state_ids(self, activity_id: str, agent_id: str, registration: Optional[str] = None) -> List[str]:
        """List all state IDs associated with an activity and agent."""
        prefix = f"{activity_id}::{agent_id}::"
        results = []
        for key, doc in self._states.items():
            if key.startswith(prefix):
                if registration is None or doc.registration == registration:
                    results.append(doc.state_id)
        return results
