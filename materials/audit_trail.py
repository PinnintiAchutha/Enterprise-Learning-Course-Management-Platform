"""Cryptographic audit trail and integrity verification for LessonMaterial."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import hashlib
import json


@dataclass
class LessonMaterialAuditEntry:
    """Immutable audit entry with cryptographic hash chain."""
    entry_id: int
    entity_id: int
    actor_user_id: Optional[int]
    action_type: str  # CREATE, UPDATE, DELETE, STATUS_CHANGE
    diff_payload: Dict[str, Any]
    previous_hash: str
    entry_hash: str
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class LessonMaterialAuditTrailManager:
    """Maintains tamper-evident hash-chained audit log for LessonMaterial domain mutations."""

    def __init__(self):
        self._entries: List[LessonMaterialAuditEntry] = []
        self._last_hash = "GENESIS_BLOCK_HASH_0000000000000000"

    def record_mutation(
        self, entity_id: int, actor_user_id: Optional[int], action: str, diff: Dict[str, Any]
    ) -> LessonMaterialAuditEntry:
        """Append immutable audit log entry."""
        entry_id = len(self._entries) + 1
        ts = datetime.now(timezone.utc).isoformat()
        raw_str = f"{entry_id}:{entity_id}:{actor_user_id}:{action}:{json.dumps(diff, sort_keys=True)}:{self._last_hash}:{ts}"
        h = hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

        entry = LessonMaterialAuditEntry(
            entry_id=entry_id,
            entity_id=entity_id,
            actor_user_id=actor_user_id,
            action_type=action,
            diff_payload=diff,
            previous_hash=self._last_hash,
            entry_hash=h,
            timestamp=ts
        )
        self._entries.append(entry)
        self._last_hash = h
        return entry

    def verify_integrity(self) -> bool:
        """Verify entire hash chain integrity."""
        last_h = "GENESIS_BLOCK_HASH_0000000000000000"
        for e in self._entries:
            if e.previous_hash != last_h:
                return False
            raw_str = f"{e.entry_id}:{e.entity_id}:{e.actor_user_id}:{e.action_type}:{json.dumps(e.diff_payload, sort_keys=True)}:{e.previous_hash}:{e.timestamp}"
            expected = hashlib.sha256(raw_str.encode("utf-8")).hexdigest()
            if e.entry_hash != expected:
                return False
            last_h = e.entry_hash
        return True

    def get_entries_for_entity(self, entity_id: int) -> List[LessonMaterialAuditEntry]:
        """Retrieve audit log for single entity."""
        return [e for e in self._entries if e.entity_id == entity_id]
