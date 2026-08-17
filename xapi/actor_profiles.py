"""xAPI Actor Profile and Person Resolution Service."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set
import json
from xapi.statement_builder import XAPIActor

@dataclass
class AgentProfileDocument:
    """A JSON profile document attached to an Actor."""
    profile_id: str
    agent_json: str
    document_content: Dict[str, Any]
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

class ActorProfileManager:
    """Manages xAPI Agent Profile documents and IFI (Inverse Functional Identifier) matching."""

    def __init__(self):
        self._profiles: Dict[str, AgentProfileDocument] = {}
        self._personas: Dict[str, Set[str]] = {} # canonical_id -> set of IFIs

    def _get_key(self, actor: XAPIActor, profile_id: str) -> str:
        ifi = actor.mbox or actor.account_name or actor.openid or actor.name
        return f"{ifi}::{profile_id}"

    def save_profile(self, actor: XAPIActor, profile_id: str, document: Dict[str, Any]) -> None:
        """Store an actor profile document."""
        key = self._get_key(actor, profile_id)
        doc = AgentProfileDocument(
            profile_id=profile_id,
            agent_json=json.dumps(actor.to_dict()),
            document_content=dict(document),
        )
        self._profiles[key] = doc

    def get_profile(self, actor: XAPIActor, profile_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve actor profile document."""
        key = self._get_key(actor, profile_id)
        doc = self._profiles.get(key)
        return doc.document_content if doc else None

    def delete_profile(self, actor: XAPIActor, profile_id: str) -> bool:
        """Remove actor profile document."""
        key = self._get_key(actor, profile_id)
        return self._profiles.pop(key, None) is not None

    def link_personas(self, canonical_id: str, ifi_identifiers: List[str]) -> None:
        """Merge multiple inverse functional identifiers to a single canonical person."""
        if canonical_id not in self._personas:
            self._personas[canonical_id] = set()
        self._personas[canonical_id].update(ifi_identifiers)

    def get_canonical_person(self, ifi: str) -> Optional[str]:
        """Find canonical persona ID from any linked IFI."""
        for canonical_id, ifis in self._personas.items():
            if ifi in ifis:
                return canonical_id
        return None
