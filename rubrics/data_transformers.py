"""Data transformation and normalization pipelines for Rubric."""

from typing import Any, Dict, List
from rubrics.repository import RubricDTO


class RubricDataTransformer:
    """Transforms raw dictionaries and DTOs for client APIs and data pipelines."""

    @staticmethod
    def transform_for_frontend(dto: RubricDTO) -> Dict[str, Any]:
        """Convert DTO into formatted UI-ready presentation dictionary."""
        return {
            "id": dto.id,
            "uuid": dto.uuid,
            "displayName": dto.name,
            "statusBadge": dto.status,
            "isActive": dto.status in ("ACTIVE", "PUBLISHED"),
            "formattedCreatedAt": dto.created_at[:10] if dto.created_at else "",
            "rawMetadata": dto.metadata
        }

    @staticmethod
    def batch_transform_for_frontend(dtos: List[RubricDTO]) -> List[Dict[str, Any]]:
        """Transform list of DTOs for frontend table consumption."""
        return [RubricDataTransformer.transform_for_frontend(d) for d in dtos]
