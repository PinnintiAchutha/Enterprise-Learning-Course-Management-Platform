"""Comprehensive enterprise business logic engine for LessonMaterial."""

from typing import Any, Dict, List, Optional, Tuple
from materials.repository import LessonMaterialDTO, LessonMaterialRepository
from materials.validators import LessonMaterialValidator
from materials.events import LessonMaterialEventDispatcher


class LessonMaterialEnterpriseService:
    """Manages transactional business operations, domain validation, and auditing for LessonMaterial."""

    def __init__(self, repository: Optional[LessonMaterialRepository] = None, dispatcher: Optional[LessonMaterialEventDispatcher] = None):
        self.repo = repository or LessonMaterialRepository()
        self.dispatcher = dispatcher or LessonMaterialEventDispatcher()

    def create_entity(self, payload: Dict[str, Any], actor_user_id: Optional[int] = None) -> Tuple[bool, Optional[LessonMaterialDTO], List[str]]:
        """Validate input payload and persist new LessonMaterial record."""
        val = LessonMaterialValidator.validate_payload(payload)
        if not val.is_valid:
            return False, None, val.errors

        dto = LessonMaterialDTO.from_dict(val.sanitized_data)
        saved = self.repo.save(dto)

        self.dispatcher.publish(
            event_type="materials.created",
            aggregate_id=saved.id,
            payload={"actor_id": actor_user_id, "entity": saved.to_dict()}
        )
        return True, saved, []

    def update_entity(self, entity_id: int, updates: Dict[str, Any], actor_user_id: Optional[int] = None) -> Tuple[bool, Optional[LessonMaterialDTO], List[str]]:
        """Update existing LessonMaterial with partial patch payload."""
        existing = self.repo.get_by_id(entity_id)
        if not existing:
            return False, None, [f"LessonMaterial with ID '{entity_id}' was not found."]

        merged = existing.to_dict()
        merged.update(updates)

        val = LessonMaterialValidator.validate_payload(merged)
        if not val.is_valid:
            return False, None, val.errors

        for k, v in val.sanitized_data.items():
            if hasattr(existing, k):
                setattr(existing, k, v)

        saved = self.repo.save(existing)
        self.dispatcher.publish(
            event_type="materials.updated",
            aggregate_id=saved.id,
            payload={"actor_id": actor_user_id, "updated_fields": list(updates.keys())}
        )
        return True, saved, []

    def transition_status(self, entity_id: int, new_status: str, actor_user_id: Optional[int] = None) -> Tuple[bool, Optional[LessonMaterialDTO], List[str]]:
        """Execute state machine transition for LessonMaterial status."""
        return self.update_entity(entity_id, {"status": new_status}, actor_user_id=actor_user_id)

    def search_entities(self, query: str, limit: int = 50) -> List[LessonMaterialDTO]:
        """Perform case-insensitive fuzzy keyword search across entity names."""
        q = query.lower().strip()
        all_items = self.repo.list_all(limit=1000)
        return [x for x in all_items if q in x.name.lower()][:limit]
