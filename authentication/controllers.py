"""REST API Resource Controller for Authentication endpoints."""

from typing import Any, Dict, List, Tuple
from authentication.services_extended import AuthenticationEnterpriseService


class AuthenticationAPIController:
    """HTTP endpoint request parser and JSON response builder for Authentication."""

    def __init__(self, service: Optional[AuthenticationEnterpriseService] = None):
        self.service = service or AuthenticationEnterpriseService()

    def handle_get_one(self, entity_id: int) -> Tuple[Dict[str, Any], int]:
        """GET /authentication/<id>"""
        dto = self.service.repo.get_by_id(entity_id)
        if not dto:
            return {"error": "Not Found", "message": f"Authentication '{entity_id}' not found"}, 404
        return {"status": "success", "data": dto.to_dict()}, 200

    def handle_get_list(self, status: Optional[str] = None, page: int = 1, page_size: int = 20) -> Tuple[Dict[str, Any], int]:
        """GET /authentication"""
        offset = max(0, (page - 1) * page_size)
        items = self.service.repo.list_all(status=status, limit=page_size, offset=offset)
        total = self.service.repo.count(status=status)
        return {
            "status": "success",
            "page": page,
            "page_size": page_size,
            "total_count": total,
            "data": [x.to_dict() for x in items]
        }, 200

    def handle_create(self, payload: Dict[str, Any], actor_id: Optional[int] = None) -> Tuple[Dict[str, Any], int]:
        """POST /authentication"""
        success, dto, errors = self.service.create_entity(payload, actor_user_id=actor_id)
        if not success:
            return {"error": "Bad Request", "validation_errors": errors}, 400
        return {"status": "created", "data": dto.to_dict()}, 201

    def handle_update(self, entity_id: int, payload: Dict[str, Any], actor_id: Optional[int] = None) -> Tuple[Dict[str, Any], int]:
        """PUT / PATCH /authentication/<id>"""
        success, dto, errors = self.service.update_entity(entity_id, payload, actor_user_id=actor_id)
        if not success:
            return {"error": "Bad Request", "validation_errors": errors}, 400
        return {"status": "updated", "data": dto.to_dict()}, 200

    def handle_delete(self, entity_id: int) -> Tuple[Dict[str, Any], int]:
        """DELETE /authentication/<id>"""
        deleted = self.service.repo.delete(entity_id)
        if not deleted:
            return {"error": "Not Found", "message": f"Authentication '{entity_id}' not found"}, 404
        return {"status": "deleted", "message": f"Authentication successfully removed"}, 200
