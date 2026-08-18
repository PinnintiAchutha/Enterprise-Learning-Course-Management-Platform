"""Learning Record Store (LRS) Statement Query and Pipeline Engine."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import json


@dataclass
class StoredStatement:
    """Internal database representation of an immutable xAPI statement."""
    statement_id: str
    actor_mbox: str
    verb_id: str
    activity_id: str
    raw_json: str
    stored_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class LRSPipelineEngine:
    """In-memory high performance query engine for xAPI learning statements."""

    def __init__(self):
        self._statements: List[StoredStatement] = []

    def store_statement(self, statement_id: str, payload: Dict[str, Any]) -> StoredStatement:
        """Persist statement into LRS registry."""
        actor_mbox = payload.get("actor", {}).get("mbox", "")
        verb_id = payload.get("verb", {}).get("id", "")
        activity_id = payload.get("object", {}).get("id", "")

        record = StoredStatement(
            statement_id=statement_id,
            actor_mbox=actor_mbox,
            verb_id=verb_id,
            activity_id=activity_id,
            raw_json=json.dumps(payload)
        )
        self._statements.append(record)
        return record

    def query_statements(
        self,
        actor_mbox: Optional[str] = None,
        verb_id: Optional[str] = None,
        activity_id: Optional[str] = None,
        limit: int = 50
    ) -> List[Dict[str, Any]]:
        """Filter learning statements matching query parameters."""
        results = []
        for s in reversed(self._statements):
            if actor_mbox and s.actor_mbox != actor_mbox:
                continue
            if verb_id and s.verb_id != verb_id:
                continue
            if activity_id and s.activity_id != activity_id:
                continue
            results.append(json.loads(s.raw_json))
            if len(results) >= limit:
                break
        return results

    def count_by_verb(self) -> Dict[str, int]:
        """Aggregate total statement counts grouped by verb URI."""
        counts: Dict[str, int] = {}
        for s in self._statements:
            counts[s.verb_id] = counts.get(s.verb_id, 0) + 1
        return counts
