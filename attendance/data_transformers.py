"""Data transformation and normalization pipelines for Attendance."""

from typing import Any, Dict, List
from attendance.repository import AttendanceDTO


class AttendanceDataTransformer:
    """Transforms raw dictionaries and DTOs for client APIs and data pipelines."""

    @staticmethod
    def transform_for_frontend(dto: AttendanceDTO) -> Dict[str, Any]:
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
    def batch_transform_for_frontend(dtos: List[AttendanceDTO]) -> List[Dict[str, Any]]:
        """Transform list of DTOs for frontend table consumption."""
        return [AttendanceDataTransformer.transform_for_frontend(d) for d in dtos]
