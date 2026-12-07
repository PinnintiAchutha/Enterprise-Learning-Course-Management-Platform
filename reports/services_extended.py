"""Comprehensive enterprise business logic engine for Report."""

from typing import Any, Dict, List, Optional, Tuple
from reports.repository import ReportDTO, ReportRepository
from reports.validators import ReportValidator
from reports.events import ReportEventDispatcher


class ReportEnterpriseService:
    """Manages transactional business operations, domain validation, and auditing for Report."""

    def __init__(self, repository: Optional[ReportRepository] = None, dispatcher: Optional[ReportEventDispatcher] = None):
        self.repo = repository or ReportRepository()
        self.dispatcher = dispatcher or ReportEventDispatcher()

    def create_entity(self, payload: Dict[str, Any], actor_user_id: Optional[int] = None) -> Tuple[bool, Optional[ReportDTO], List[str]]:
        """Validate input payload and persist new Report record."""
        val = ReportValidator.validate_payload(payload)
        if not val.is_valid:
            return False, None, val.errors

        dto = ReportDTO.from_dict(val.sanitized_data)
        saved = self.repo.save(dto)

        self.dispatcher.publish(
            event_type="reports.created",
            aggregate_id=saved.id,
            payload={"actor_id": actor_user_id, "entity": saved.to_dict()}
        )
        return True, saved, []

    def update_entity(self, entity_id: int, updates: Dict[str, Any], actor_user_id: Optional[int] = None) -> Tuple[bool, Optional[ReportDTO], List[str]]:
        """Update existing Report with partial patch payload."""
        existing = self.repo.get_by_id(entity_id)
        if not existing:
            return False, None, [f"Report with ID '{entity_id}' was not found."]

        merged = existing.to_dict()
        merged.update(updates)

        val = ReportValidator.validate_payload(merged)
        if not val.is_valid:
            return False, None, val.errors

        for k, v in val.sanitized_data.items():
            if hasattr(existing, k):
                setattr(existing, k, v)

        saved = self.repo.save(existing)
        self.dispatcher.publish(
            event_type="reports.updated",
            aggregate_id=saved.id,
            payload={"actor_id": actor_user_id, "updated_fields": list(updates.keys())}
        )
        return True, saved, []

    def transition_status(self, entity_id: int, new_status: str, actor_user_id: Optional[int] = None) -> Tuple[bool, Optional[ReportDTO], List[str]]:
        """Execute state machine transition for Report status."""
        return self.update_entity(entity_id, {"status": new_status}, actor_user_id=actor_user_id)

    def search_entities(self, query: str, limit: int = 50) -> List[ReportDTO]:
        """Perform case-insensitive fuzzy keyword search across entity names."""
        q = query.lower().strip()
        all_items = self.repo.list_all(limit=1000)
        return [x for x in all_items if q in x.name.lower()][:limit]
