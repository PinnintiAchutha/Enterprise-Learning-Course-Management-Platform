"""Repository layer for LessonMaterial domain entity.

Provides high-performance CRUD abstraction, query filtering, and transaction boundaries
for course study guides, downloadable assets, and code snippet repositories.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import uuid


@dataclass
class LessonMaterialDTO:
    """Data Transfer Object representing LessonMaterial entity."""
    id: Optional[int] = None
    uuid: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = "Default LessonMaterial"
    status: str = "ACTIVE"
    metadata: Dict[str, Any] = field(default_factory=dict)
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_dict(self) -> Dict[str, Any]:
        """Serialize DTO to dictionary representation."""
        return {
            "id": self.id,
            "uuid": self.uuid,
            "name": self.name,
            "status": self.status,
            "metadata": self.metadata,
            "created_at": self.created_at,
            "updated_at": self.updated_at
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'LessonMaterialDTO':
        """Construct DTO instance from dictionary data."""
        return cls(
            id=data.get("id"),
            uuid=data.get("uuid", str(uuid.uuid4())),
            name=data.get("name", "Default LessonMaterial"),
            status=data.get("status", "ACTIVE"),
            metadata=data.get("metadata", {}),
            created_at=data.get("created_at", datetime.now(timezone.utc).isoformat()),
            updated_at=data.get("updated_at", datetime.now(timezone.utc).isoformat())
        )


class LessonMaterialRepository:
    """Data access and in-memory caching repository for LessonMaterial records."""

    def __init__(self):
        self._store: Dict[int, LessonMaterialDTO] = {}
        self._uuid_index: Dict[str, int] = {}
        self._next_id = 1

    def save(self, entity: LessonMaterialDTO) -> LessonMaterialDTO:
        """Persist or update entity in repository."""
        if entity.id is None:
            entity.id = self._next_id
            self._next_id += 1
        entity.updated_at = datetime.now(timezone.utc).isoformat()
        self._store[entity.id] = entity
        self._uuid_index[entity.uuid] = entity.id
        return entity

    def get_by_id(self, entity_id: int) -> Optional[LessonMaterialDTO]:
        """Retrieve entity by integer primary key."""
        return self._store.get(entity_id)

    def get_by_uuid(self, entity_uuid: str) -> Optional[LessonMaterialDTO]:
        """Retrieve entity by UUID identifier."""
        e_id = self._uuid_index.get(entity_uuid)
        return self._store.get(e_id) if e_id else None

    def list_all(self, status: Optional[str] = None, limit: int = 100, offset: int = 0) -> List[LessonMaterialDTO]:
        """List paginated records with optional status filter."""
        items = list(self._store.values())
        if status:
            items = [x for x in items if x.status == status]
        return items[offset : offset + limit]

    def count(self, status: Optional[str] = None) -> int:
        """Count total matching records."""
        if status:
            return sum(1 for x in self._store.values() if x.status == status)
        return len(self._store)

    def delete(self, entity_id: int) -> bool:
        """Remove entity from repository."""
        if entity_id in self._store:
            entity = self._store.pop(entity_id)
            self._uuid_index.pop(entity.uuid, None)
            return True
        return False
